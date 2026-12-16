use std::path::{Path, PathBuf};

use fs_err as fs;

use super::meta;
use crate::universal_io::{UioResult, UniversalIoError};

/// Suffix appended to every local cache file so local mirrors can't be
/// mistaken for the "real" (remote) copy.
const LOCAL_FILE_SUFFIX: &str = ".partial";

/// What happens to a local mirror once its [`DiskCache`](super::DiskCache) is dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MirrorMode {
    /// Every open gets its own mirror, removed on drop.
    PerOpen,
    /// Every open still gets its own mirror, but on drop it stays on disk and a
    /// `.meta` next to the mirrors of that remote file names it. A later open
    /// takes the meta and reuses the mirror's blocks if the remote's etag and
    /// length still match. Nothing bounds the disk use: the caller deletes
    /// mirrors it no longer wants.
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
        })
    }

    pub fn with_mirror_mode(self, mirror_mode: MirrorMode) -> Self {
        let Self {
            remote_dir,
            local_dir,
            mirror_mode: _,
        } = self;
        Self {
            remote_dir,
            local_dir,
            mirror_mode,
        }
    }

    pub fn local_dir(&self) -> &Path {
        &self.local_dir
    }

    pub fn mirror_mode(&self) -> MirrorMode {
        self.mirror_mode
    }

    /// Maps a remote path to the base of its local mirrors (`<local_dir>/<rel>` + `.partial`),
    /// which each open suffixes with a random name;
    /// `NotFound` if `remote_path` isn't under `remote_dir`.
    pub fn local_path_for(&self, remote_path: &Path) -> UioResult<PathBuf> {
        let mut local = self.local_dir_for(remote_path)?;
        local.as_mut_os_string().push(LOCAL_FILE_SUFFIX);
        Ok(local)
    }

    /// Maps a remote directory to the local directory holding the mirrors of
    /// the files under it (`<local_dir>/<rel>`); `NotFound` if `remote_path`
    /// isn't under `remote_dir`.
    pub fn local_dir_for(&self, remote_path: &Path) -> UioResult<PathBuf> {
        let resolved = canonicalize_remote(remote_path);
        let rel =
            resolved
                .strip_prefix(&self.remote_dir)
                .map_err(|_| UniversalIoError::NotFound {
                    path: remote_path.to_path_buf(),
                })?;
        Ok(self.local_dir.join(rel))
    }

    /// Delete the kept mirror of `remote_path` if its meta names the version
    /// `etag`, which the caller knows the remote no longer has: no open would
    /// ever take it. A meta of any other version is put back. Best effort, and
    /// a no-op for [`MirrorMode::PerOpen`], which keeps nothing.
    ///
    /// A handle of that version still alive keeps its mirror; if it drops
    /// later, it leaves a meta this call cannot see.
    pub fn retire_mirror(&self, remote_path: &Path, etag: &str) {
        match self.mirror_mode {
            MirrorMode::PerOpen => return,
            MirrorMode::Persistent => {}
        }
        let Ok(base) = self.local_path_for(remote_path) else {
            return;
        };
        let meta = match meta::take(&base) {
            Ok(Some(meta)) => meta,
            Ok(None) => return,
            Err(err) => {
                log::warn!("Cannot take the meta of {}: {err}", base.display());
                return;
            }
        };
        if meta.etag == etag {
            let _ = fs::remove_file(&meta.mirror);
        } else if let Err(err) = meta::store(&base, &meta) {
            log::warn!("Cannot put back the meta of {}: {err}", base.display());
            // Nothing names the mirror anymore.
            let _ = fs::remove_file(&meta.mirror);
        }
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
