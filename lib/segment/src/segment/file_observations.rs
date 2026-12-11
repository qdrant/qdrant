//! Per-file versions for segment manifests, derived from each file's size and modification time.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, SystemTime};

use common::fs::MMAP_UPDATES_MTIME_CHECK_RESULT;
use parking_lot::Mutex;

use crate::types::SeqNumberType;

/// How long after a file's modification time its size and modification time are trusted to
/// identify its content.
///
/// File systems take the modification time from a coarse clock, so a write that keeps the size
/// and lands in the same clock tick leaves both unchanged. A file modified less than this long
/// ago could still change that way, so it is not remembered.
const RACY_WINDOW: Duration = Duration::from_secs(1);

/// Whether file observations are used at all.
///
/// Storages write through mmap, and a file's modification time must change on such writes for
/// observations to see the change. Windows doesn't update it, and the storage file system is
/// checked at startup. Without that check, as in tests, observations are used.
static ENABLED: LazyLock<bool> = LazyLock::new(|| {
    if cfg!(windows) {
        return false;
    }

    let mmap_updates_mtime = MMAP_UPDATES_MTIME_CHECK_RESULT
        .get()
        .copied()
        .unwrap_or(true);
    if !mmap_updates_mtime {
        log::warn!(
            "Writes through mmap don't update file modification times on the storage file system, \
             partial snapshots will send every file of a changed storage",
        );
    }

    mmap_updates_mtime
});

/// Remembers when each file of a segment was last seen changing.
///
/// A segment manifest gives each file a version: an upper bound on the operation that last
/// changed the file. Versions from the segment's version tracker cover a whole storage, so a
/// change to one page of a storage makes all its pages look changed. This keeps, per file, the
/// size and modification time it had when it was last seen changing, together with the
/// segment version at that moment. As long as both stay the same, that version still bounds
/// the file's last change.
///
/// Kept in memory only: after a restart every file is seen changing once.
#[derive(Debug, Default)]
pub struct FileObservations {
    observations: Mutex<HashMap<PathBuf, FileObservation>>,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
struct FileObservation {
    len: u64,
    modified: SystemTime,
    version: SeqNumberType,
}

impl FileObservations {
    /// The segment version at which the file was last seen changing.
    ///
    /// `key` identifies the file across calls, and `path` is where to read its metadata. If the
    /// file's size or modification time changed since the last call, or it wasn't seen before,
    /// it is recorded as changed now, at `current_version`, which is returned.
    ///
    /// Returns `None` if the file's metadata can't be read, e.g. because it doesn't exist, and
    /// always when observations are disabled, see [`ENABLED`].
    pub fn version(
        &self,
        key: &Path,
        path: &Path,
        current_version: SeqNumberType,
    ) -> Option<SeqNumberType> {
        if !*ENABLED {
            return None;
        }

        self.version_at(key, path, current_version, SystemTime::now())
    }

    fn version_at(
        &self,
        key: &Path,
        path: &Path,
        current_version: SeqNumberType,
        now: SystemTime,
    ) -> Option<SeqNumberType> {
        let metadata = fs_err::metadata(path).ok()?;
        let len = metadata.len();
        let modified = metadata.modified().ok()?;

        let mut observations = self.observations.lock();

        if let Some(observation) = observations.get(key)
            && observation.len == len
            && observation.modified == modified
        {
            return Some(observation.version);
        }

        // A modification time in the future is treated as recent
        let is_racy = now
            .duration_since(modified)
            .map_or(true, |age| age < RACY_WINDOW);

        if is_racy {
            // Seen as changed again on the next call
            observations.remove(key);
        } else {
            let observation = FileObservation {
                len,
                modified,
                version: current_version,
            };
            observations.insert(key.to_path_buf(), observation);
        }

        Some(current_version)
    }

    /// Forget the files `keep` returns `false` for, e.g. the ones a segment no longer has.
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) {
        self.observations.lock().retain(|key, _| keep(key));
    }
}

// Observations are disabled on Windows, see `FileObservations::version`
#[cfg(all(test, not(windows)))]
mod tests {
    use std::io::Write as _;

    use fs_err::File;
    use tempfile::Builder;

    use super::*;

    /// Write `content` to `path`, with its modification time set to `modified`
    fn write_file(path: &Path, content: &[u8], modified: SystemTime) {
        let mut file = File::create(path).unwrap();
        file.write_all(content).unwrap();
        file.file().set_modified(modified).unwrap();
    }

    #[test]
    fn test_unchanged_file_keeps_its_version() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();

        assert_eq!(observations.version(key, &path, 10), Some(10));
        assert_eq!(observations.version(key, &path, 20), Some(10));
    }

    #[test]
    fn test_changed_file_gets_current_version() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        assert_eq!(observations.version(key, &path, 10), Some(10));

        // Same size, different modification time
        write_file(&path, b"xyz", modified + Duration::from_secs(1));
        assert_eq!(observations.version(key, &path, 20), Some(20));

        // Different size, same modification time
        write_file(&path, b"xyzw", modified + Duration::from_secs(1));
        assert_eq!(observations.version(key, &path, 30), Some(30));

        assert_eq!(observations.version(key, &path, 40), Some(30));
    }

    /// A file modified within the racy window is seen as changed on every call, until it's old
    /// enough to be remembered
    #[test]
    fn test_recently_modified_file_is_not_remembered() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let racy_now = modified + RACY_WINDOW / 2;
        let later = modified + RACY_WINDOW * 2;

        assert_eq!(observations.version_at(key, &path, 10, racy_now), Some(10));
        assert_eq!(observations.version_at(key, &path, 20, racy_now), Some(20));
        assert_eq!(observations.version_at(key, &path, 30, later), Some(30));
        assert_eq!(observations.version_at(key, &path, 40, later), Some(30));
    }

    #[test]
    fn test_missing_file_has_no_version() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("missing.dat");

        let observations = FileObservations::default();

        assert_eq!(
            observations.version(Path::new("missing.dat"), &path, 10),
            None
        );
    }

    #[test]
    fn test_retain_forgets_other_files() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        assert_eq!(observations.version(key, &path, 10), Some(10));

        observations.retain(|_| false);

        assert_eq!(observations.version(key, &path, 20), Some(20));
    }
}
