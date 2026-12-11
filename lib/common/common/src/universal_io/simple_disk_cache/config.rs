use std::collections::HashMap;
use std::fs::TryLockError;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use fs_err as fs;
use parking_lot::Mutex;
use roaring::RoaringBitmap;

use crate::universal_io::{UioResult, UniversalIoError};

/// Suffix appended to every local cache file so local mirrors can't be
/// mistaken for the "real" (remote) copy.
const LOCAL_FILE_SUFFIX: &str = ".partial";

/// Held by the one [`MirrorMode::Persistent`] config of a `local_dir`, across processes too.
const PERSISTENT_LOCK_FILE: &str = ".persistent.lock";

/// What happens to a local mirror once its [`DiskCache`](super::DiskCache) is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorMode {
    /// Every open gets its own mirror, removed on drop.
    PerOpen,
    /// The mirror stays on disk after drop, and a later open of the same
    /// remote file reuses its blocks if the remote's etag and length still match.
    /// Live instances opened at the same etag share it, and the last one to drop keeps it.
    /// Nothing bounds the disk use: the caller deletes mirrors it no longer wants.
    /// A second config on the same `local_dir` stays [`MirrorMode::PerOpen`].
    Persistent,
}

/// Configuration for [`DiskCache`](super::DiskCache).
///
/// Remote files under `remote_dir` are mirrored under `local_dir`, preserving the
/// relative path with [`LOCAL_FILE_SUFFIX`] appended to the file name.
#[derive(Debug)]
pub struct DiskCacheConfig {
    remote_dir: PathBuf,
    local_dir: PathBuf,
    mirror_mode: MirrorMode,
    /// Stable mirror paths held by live [`DiskCache`](super::DiskCache)s.
    claims: Mutex<HashMap<PathBuf, Weak<MirrorClaim>>>,
    /// Never unlocked or deleted while held: the OS releases it with the process.
    _dir_lock: Option<fs::File>,
}

impl DiskCacheConfig {
    /// Initialize the config for [`DiskCacheConfig`]
    ///
    /// The `remote_dir` may be a network store, but `local_dir` must be a local path.
    pub fn new(remote_dir: PathBuf, local_dir: PathBuf) -> UioResult<Self> {
        let local_dir = fs::canonicalize(&local_dir)
            .map_err(|err| UniversalIoError::extract_not_found(err, &local_dir))?;
        Ok(Self {
            remote_dir: canonicalize_remote(&remote_dir),
            local_dir,
            mirror_mode: MirrorMode::PerOpen,
            claims: Mutex::new(HashMap::new()),
            _dir_lock: None,
        })
    }

    pub fn with_mirror_mode(self, mirror_mode: MirrorMode) -> UioResult<Self> {
        let Self {
            remote_dir,
            local_dir,
            mirror_mode: _,
            claims,
            _dir_lock: held_lock,
        } = self;
        let dir_lock = match (mirror_mode, held_lock) {
            (MirrorMode::PerOpen, Some(_) | None) => None,
            (MirrorMode::Persistent, Some(lock)) => Some(lock),
            (MirrorMode::Persistent, None) => lock_dir(&local_dir)?,
        };
        let mirror_mode = match dir_lock {
            Some(_) => mirror_mode,
            None => MirrorMode::PerOpen,
        };
        Ok(Self {
            remote_dir,
            local_dir,
            mirror_mode,
            claims,
            _dir_lock: dir_lock,
        })
    }

    pub fn local_dir(&self) -> &Path {
        &self.local_dir
    }

    pub fn mirror_mode(&self) -> MirrorMode {
        self.mirror_mode
    }

    /// Claim the stable mirror `path` for an open of the remote at `etag`. A live claim
    /// opened at the same etag is shared once its mirror is materialized.
    pub(super) fn claim(self: &Arc<Self>, path: PathBuf, etag: Option<&str>) -> Claim {
        let mut claims = self.claims.lock();
        if let Some(live) = claims.get(&path) {
            let live = live.upgrade();
            let claim = match &live {
                Some(live) if etag.is_some() && live.opened_etag.as_deref() == etag => {
                    match live.fetched.get() {
                        Some(fetched) => Claim::Shared(Arc::clone(live), Arc::clone(fetched)),
                        None => Claim::Busy,
                    }
                }
                // Dropping, or opened at another etag.
                Some(_) | None => Claim::Busy,
            };
            // `live` may have become the last reference, and its drop locks `claims`.
            drop(claims);
            drop(live);
            return claim;
        }
        let claim = Arc::new(MirrorClaim {
            config: Arc::clone(self),
            path: path.clone(),
            opened_etag: etag.map(str::to_owned),
            etag_moved: AtomicBool::new(false),
            fetched: OnceLock::new(),
        });
        claims.insert(path, Arc::downgrade(&claim));
        Claim::New(claim)
    }

    /// Maps a remote path to its local mirror (`<local_dir>/<rel>` + `.partial`);
    /// `NotFound` if `remote_path` isn't under `remote_dir`.
    pub fn local_path_for(&self, remote_path: &Path) -> UioResult<PathBuf> {
        let resolved = canonicalize_remote(remote_path);
        let rel =
            resolved
                .strip_prefix(&self.remote_dir)
                .map_err(|_| UniversalIoError::NotFound {
                    path: remote_path.to_path_buf(),
                })?;

        let mut local = self.local_dir.join(rel);
        local.as_mut_os_string().push(LOCAL_FILE_SUFFIX);
        Ok(local)
    }
}

pub(super) enum Claim {
    New(Arc<MirrorClaim>),
    /// A live mirror of the same remote version, with its fetched blocks.
    Shared(Arc<MirrorClaim>, Arc<Mutex<RoaringBitmap>>),
    /// Held by an instance that cannot share it.
    Busy,
}

/// A stable mirror path and the instances sharing it, released when the last one drops.
#[derive(Debug)]
pub(super) struct MirrorClaim {
    config: Arc<DiskCacheConfig>,
    path: PathBuf,
    pub opened_etag: Option<String>,
    /// Set by any holder that saw the remote change, so the last one removes the mirror.
    pub etag_moved: AtomicBool,
    /// The fetched blocks, once the first holder materialized the mirror.
    fetched: OnceLock<Arc<Mutex<RoaringBitmap>>>,
}

impl MirrorClaim {
    pub(super) fn publish(&self, fetched: &Arc<Mutex<RoaringBitmap>>) {
        let _ = self.fetched.set(Arc::clone(fetched));
    }

    pub(super) fn mark_etag_moved(&self) {
        self.etag_moved.store(true, Ordering::Relaxed);
    }
}

impl Drop for MirrorClaim {
    fn drop(&mut self) {
        self.config.claims.lock().remove(&self.path);
    }
}

/// `None` if another config, in this process or another, already keeps mirrors in `local_dir`.
fn lock_dir(local_dir: &Path) -> UioResult<Option<fs::File>> {
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(local_dir.join(PERSISTENT_LOCK_FILE))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => {
            log::warn!(
                "{} already keeps persistent mirrors, falling back to per-open mirrors",
                local_dir.display(),
            );
            Ok(None)
        }
        Err(TryLockError::Error(err)) => Err(err.into()),
    }
}

/// Canonicalise `path` if it's a real local path; otherwise keep it verbatim
/// (network/remote keys don't exist locally).
fn canonicalize_remote(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use fs_err as fs;

    use super::DiskCacheConfig;

    #[test]
    fn strips_remote_dir_and_appends_suffix() {
        let tmp = tempfile::Builder::new()
            .prefix("simplediskcache-tests")
            .tempdir()
            .unwrap();
        let remote_dir = tmp.path().join("remote");
        let local_dir = tmp.path().join("local");
        fs::create_dir_all(remote_dir.join("collections/c/segment")).unwrap();
        fs::create_dir_all(&local_dir).unwrap();
        let input = remote_dir.join("collections/c/segment/data.bin");
        fs::write(&input, b"").unwrap();

        let cfg = DiskCacheConfig::new(remote_dir, local_dir).unwrap();
        let local = cfg.local_path_for(&input).unwrap();

        assert_eq!(
            local,
            cfg.local_dir()
                .join("collections/c/segment/data.bin.partial"),
        );
    }

    #[test]
    fn rejects_path_outside_remote_dir() {
        let tmp = tempfile::Builder::new()
            .prefix("simplediskcache-tests")
            .tempdir()
            .unwrap();
        let remote_dir = tmp.path().join("remote");
        let other_dir = tmp.path().join("other");
        let local_dir = tmp.path().join("local");
        fs::create_dir_all(&remote_dir).unwrap();
        fs::create_dir_all(&other_dir).unwrap();
        fs::create_dir_all(&local_dir).unwrap();
        let outside = other_dir.join("data.bin");
        fs::write(&outside, b"").unwrap();

        let cfg = DiskCacheConfig::new(remote_dir, local_dir).unwrap();
        let err = cfg.local_path_for(&outside).unwrap_err();

        assert_matches!(err, crate::universal_io::UniversalIoError::NotFound { .. });
    }

    #[test]
    fn maps_logical_remote_key_without_local_canonicalize() {
        let tmp = tempfile::Builder::new()
            .prefix("simplediskcache-tests")
            .tempdir()
            .unwrap();
        let local_dir = tmp.path().join("local");
        fs::create_dir_all(&local_dir).unwrap();

        let cfg =
            DiskCacheConfig::new(std::path::PathBuf::from("bucket/segments"), local_dir).unwrap();
        let local = cfg
            .local_path_for(std::path::Path::new("bucket/segments/seg/abc/page_0.dat"))
            .unwrap();

        assert_eq!(local, cfg.local_dir().join("seg/abc/page_0.dat.partial"));
    }
}
