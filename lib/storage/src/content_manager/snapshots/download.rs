use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use collection::common::sha_256::hash_file;
use collection::shards::shard_holder::recovery_guard::RecoveryProgressHandle;
use common::tempfile_ext::MaybeTempPath;
use reqwest;
use segment::common::BYTES_IN_MB;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::SnapshotManifest;
use tap::Tap;
use tempfile::TempDir;
use url::Url;

use crate::StorageError;
use crate::content_manager::snapshots::download_result::DownloadResult;
use crate::content_manager::snapshots::download_tar::{
    UnpackedTar, download_and_unpack_tar, send_request, unpack_tar_response,
};

/// Timeout for a partial snapshot download, if the source sends no data for this long.
///
/// The source responds at once, but sends segments only after it applied all updates that
/// were queued before, and flushed its segments. With many updates that can take minutes.
/// The 60 seconds used for full snapshots could then expire on every attempt,
/// and the replica would never sync.
const PARTIAL_SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(5 * 60);

fn snapshot_prefix(url: &Url) -> OsString {
    Path::new(url.path())
        .file_name()
        .map(|x| OsString::from(x).tap_mut(|x| x.push("-")))
        .unwrap_or_default()
}

/// Download and unpack a snapshot from `url` into a temporary directory.
///
/// Returns a `TempDir` that will delete the downloaded file once it is dropped.
/// To persist the file, use [`keep()`](TempDir::keep).
#[must_use = "returns a TempDir, if dropped the downloaded file is deleted"]
async fn _download_snapshot(
    client: &reqwest::Client,
    url: &Url,
    dir_path: &Path,
    compute_checksum: bool,
    recovery_progress: Option<RecoveryProgressHandle>,
) -> Result<(TempDir, Option<String>), StorageError> {
    let download_start_time = tokio::time::Instant::now();

    let snapshot_name = snapshot_prefix(url);

    let tempdir = tempfile::Builder::new()
        .prefix(&snapshot_name)
        .suffix(".download")
        .tempdir_in(dir_path)?;

    let hash = download_and_unpack_tar(
        client,
        url,
        tempdir.path(),
        compute_checksum,
        recovery_progress,
    )
    .await?;

    let download_duration = download_start_time.elapsed();
    log::debug!(
        "Snapshot download completed: path={tempdir:?}, duration={:.2}s",
        download_duration.as_secs_f64(),
    );

    Ok((tempdir, hash))
}

/// Validate that the given path is within the allowed snapshots directory.
///
/// Canonicalizes both paths to resolve symlinks and `..` components,
/// then checks that `path` is a descendant of `allowed_dir`.
fn validate_snapshot_path(path: &Path, allowed_dir: &Path) -> Result<PathBuf, StorageError> {
    let canonical_path = fs_err::canonicalize(path).map_err(|err| {
        StorageError::bad_request(format!("Failed to resolve snapshot path {path:?}: {err}"))
    })?;

    let canonical_allowed = fs_err::canonicalize(allowed_dir).map_err(|err| {
        StorageError::service_error(format!(
            "Failed to resolve snapshots directory {allowed_dir:?}: {err}"
        ))
    })?;

    if !canonical_path.starts_with(&canonical_allowed) {
        return Err(StorageError::forbidden(format!(
            "Snapshot file path must be inside the snapshots directory {canonical_allowed:?}",
        )));
    }

    Ok(canonical_path)
}

/// Download a snapshot from the given URI.
///
/// Returns a `DownloadResult` containing the snapshot data and optional checksum.
///
/// For `file://` URLs, `snapshots_path` is used to validate that the referenced file
/// is within the snapshots directory. For `http`/`https` URLs, `download_dir` is used
/// as the temporary download location, and the downloaded bytes are counted into
/// `recovery_progress` if set.
pub async fn download_snapshot(
    client: &reqwest::Client,
    url: Url,
    download_dir: &Path,
    snapshots_path: &Path,
    compute_checksum: bool,
    recovery_progress: Option<RecoveryProgressHandle>,
) -> Result<DownloadResult, StorageError> {
    match url.scheme() {
        "file" => {
            let local_path = url.to_file_path().map_err(|_| {
                StorageError::bad_request(
                    "Invalid snapshot URI, file path must be absolute or on localhost",
                )
            })?;
            if !local_path.exists() {
                return Err(StorageError::bad_request(format!(
                    "Snapshot file {local_path:?} does not exist"
                )));
            }

            // Restrict file:// URLs to the snapshots directory
            let local_path = validate_snapshot_path(&local_path, snapshots_path)?;

            let hash = if compute_checksum {
                Some(hash_file(&local_path).await?)
            } else {
                None
            };

            Ok(DownloadResult {
                snapshot: SnapshotData::Packed(MaybeTempPath::Persistent(local_path)),
                hash,
            })
        }
        "http" | "https" => {
            let (snapshot_dir, hash) = _download_snapshot(
                client,
                &url,
                download_dir,
                compute_checksum,
                recovery_progress,
            )
            .await?;
            Ok(DownloadResult {
                snapshot: SnapshotData::Unpacked(snapshot_dir),
                hash,
            })
        }
        _ => Err(StorageError::bad_request(format!(
            "URL {url} with scheme {} is not supported",
            url.scheme(),
        ))),
    }
}

/// A partial snapshot that was unpacked while it was downloaded
#[derive(Debug)]
pub struct PartialSnapshot {
    pub snapshot_dir: TempDir,
    pub received_bytes: u64,
}

/// Request a partial snapshot from `url`, and unpack it into a temporary directory in `download_dir`
/// while it's downloaded.
///
/// `manifest` describes the data this node already has.
/// Returns `None` if there is nothing new for it.
pub async fn download_partial_snapshot(
    client: &reqwest::Client,
    url: &Url,
    manifest: &SnapshotManifest,
    download_dir: &Path,
) -> Result<Option<PartialSnapshot>, StorageError> {
    let download_start_time = tokio::time::Instant::now();

    let request = client.post(url.clone()).json(manifest);
    let response = send_request(request, url, PARTIAL_SNAPSHOT_TIMEOUT)
        .await?
        .error_for_status()?;

    if response.status() == reqwest::StatusCode::NOT_MODIFIED {
        return Ok(None);
    }

    let snapshot_dir = tempfile::Builder::new()
        .prefix("partial-snapshot-")
        .suffix(".download")
        .tempdir_in(download_dir)?;

    let UnpackedTar {
        hash: _,
        bytes: received_bytes,
    } = unpack_tar_response(
        response,
        snapshot_dir.path(),
        false,
        None,
        PARTIAL_SNAPSHOT_TIMEOUT,
    )
    .await?;

    let duration = download_start_time.elapsed().as_secs_f64();
    let size_mb = received_bytes as f64 / BYTES_IN_MB as f64;

    log::debug!(
        "Partial snapshot download completed: \
         url={url}, path={}, size={size_mb:.2} MB, duration={duration:.2}s, speed={:.2} MB/s",
        snapshot_dir.path().display(),
        size_mb / duration,
    );

    Ok(Some(PartialSnapshot {
        snapshot_dir,
        received_bytes,
    }))
}

#[cfg(test)]
mod tests {
    use common::ambient;

    use super::*;

    const SNAPSHOT: &[u8] = include_bytes!("./test-shard.snapshot");

    /// Respond with `status` and `body`, and return the result and what is left in `download_dir`
    async fn download(
        status: usize,
        body: &[u8],
    ) -> (Result<Option<PartialSnapshot>, StorageError>, TempDir) {
        let manifest = SnapshotManifest::default();
        let manifest_json = serde_json::to_value(&manifest).unwrap();

        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/partial/create")
            .match_body(mockito::Matcher::Json(manifest_json))
            .with_status(status)
            .with_body(body)
            .create();

        let url = Url::parse(&format!("{}/partial/create", server.url())).unwrap();
        let download_dir = tempfile::tempdir().unwrap();

        let result = download_partial_snapshot(
            &reqwest::Client::new(),
            &url,
            &manifest,
            download_dir.path(),
        )
        .await;

        mock.assert();
        (result, download_dir)
    }

    fn is_empty(dir: &TempDir) -> bool {
        fs_err::read_dir(dir.path()).unwrap().next().is_none()
    }

    #[tokio::test]
    async fn test_download_partial_snapshot() {
        let _scope = ambient::async_test_guard();
        let (result, _download_dir) = download(200, SNAPSHOT).await;
        let snapshot = result.unwrap().unwrap();

        assert!(snapshot.snapshot_dir.path().join("wal").is_dir());
        // The whole archive counts, with the padding at its end
        assert_eq!(snapshot.received_bytes, SNAPSHOT.len() as u64);
    }

    #[tokio::test]
    async fn test_download_partial_snapshot_not_modified() {
        let _scope = ambient::async_test_guard();
        let (result, download_dir) = download(304, &[]).await;

        assert!(result.unwrap().is_none());
        assert!(is_empty(&download_dir));
    }

    #[tokio::test]
    async fn test_download_partial_snapshot_fails() {
        let _scope = ambient::async_test_guard();

        // An error response, and an archive that ends in the middle of a file
        for (status, body) in [(500, SNAPSHOT), (200, &SNAPSHOT[..3000])] {
            let (result, download_dir) = download(status, body).await;

            result.unwrap_err();
            assert!(is_empty(&download_dir));
        }
    }
}
