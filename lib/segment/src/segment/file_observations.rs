//! Per-file versions for segment manifests, derived from each file's size and modification time.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime};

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

/// How far the wall clock may fall behind the monotonic clock between two calls without counting
/// as a step back, see `Observations::forget_if_clock_stepped_back`.
const CLOCK_STEP_TOLERANCE: Duration = Duration::from_millis(10);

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
///
/// This relies on the wall clock, which file systems take modification times from. If it steps
/// back, a later write can get a modification time that a recorded file already has. So when the
/// wall clock falls behind the monotonic clock between two calls, every recorded file is
/// forgotten, and is seen changing once, as after a restart.
#[derive(Debug, Default)]
pub struct FileObservations {
    observations: Mutex<Observations>,
}

#[derive(Debug, Default)]
struct Observations {
    files: HashMap<PathBuf, FileObservation>,
    /// The wall clock and the monotonic clock, read at the last call
    clocks: Option<(SystemTime, Instant)>,
}

/// Whether [`FileObservations::version`] records a file it sees changing.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Observe {
    /// Record files seen changing, at the current version.
    ///
    /// Only right after the segment was flushed. Linux updates a file's modification time only on
    /// the first write through mmap to a clean page, and later writes to a page that is already
    /// dirty keep it. If a file were recorded while a page is dirty, a later write to that page
    /// would keep its size and modification time, and the recorded version would miss it. After
    /// a flush every page is clean, so the next write updates the modification time.
    Record,
    /// Only use what was recorded before, and record nothing.
    Lookup,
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
    /// file kept the size and modification time it was recorded with, the recorded version is
    /// returned. Otherwise the file counts as changed now, at `current_version`:
    ///
    /// - [`Observe::Record`] records it at `current_version`, which is returned.
    /// - [`Observe::Lookup`] returns `None`.
    ///
    /// Also returns `None` if the file's metadata can't be read, e.g. because it doesn't exist,
    /// and always when observations are disabled, see [`ENABLED`].
    pub fn version(
        &self,
        key: &Path,
        path: &Path,
        current_version: SeqNumberType,
        observe: Observe,
    ) -> Option<SeqNumberType> {
        if !*ENABLED {
            return None;
        }

        self.version_at(
            key,
            path,
            current_version,
            observe,
            SystemTime::now(),
            Instant::now(),
        )
    }

    fn version_at(
        &self,
        key: &Path,
        path: &Path,
        current_version: SeqNumberType,
        observe: Observe,
        now: SystemTime,
        now_monotonic: Instant,
    ) -> Option<SeqNumberType> {
        let metadata = fs_err::metadata(path).ok()?;
        let len = metadata.len();
        let modified = metadata.modified().ok()?;

        // A modification time in the future is treated as recent
        let is_racy = now
            .duration_since(modified)
            .map_or(true, |age| age < RACY_WINDOW);

        let mut observations = self.observations.lock();
        observations.forget_if_clock_stepped_back(now, now_monotonic);

        // A recently modified file is never taken as unchanged, even if it matches what was
        // recorded: after the clock stepped back by less than `CLOCK_STEP_TOLERANCE`, which isn't
        // noticed, a write could have kept both
        if !is_racy
            && let Some(observation) = observations.files.get(key)
            && observation.len == len
            && observation.modified == modified
        {
            return Some(observation.version);
        }

        match observe {
            Observe::Lookup => None,

            Observe::Record => {
                if is_racy {
                    // Seen as changed again on the next call
                    observations.files.remove(key);
                } else {
                    let observation = FileObservation {
                        len,
                        modified,
                        version: current_version,
                    };
                    observations.files.insert(key.to_path_buf(), observation);
                }

                Some(current_version)
            }
        }
    }

    /// Forget the files `keep` returns `false` for, e.g. the ones a segment no longer has.
    pub fn retain(&self, keep: impl Fn(&Path) -> bool) {
        self.observations.lock().files.retain(|key, _| keep(key));
    }
}

impl Observations {
    /// Forget every file if the wall clock fell behind the monotonic clock by more than
    /// [`CLOCK_STEP_TOLERANCE`] since the last call, i.e. stepped back.
    ///
    /// Some file systems keep modification times in whole seconds, so a write in the same second
    /// as a recorded modification time gets exactly that time. After the clock steps back by any
    /// amount, a write can land in that second again, so any step back counts.
    ///
    /// On Linux, NTP adjusts the rate of the wall clock and of the monotonic clock alike, so the
    /// two only drift apart when the wall clock steps. The monotonic clock doesn't count
    /// suspended time, so a suspend only moves the wall clock forward and doesn't count. The
    /// tolerance covers the time between reading the two clocks, which a call does one right
    /// after the other. On macOS, the monotonic clock isn't adjusted, so a slowly adjusted wall
    /// clock can fall behind it if calls are far apart: then files are only seen changing once
    /// more.
    ///
    /// Concurrent calls read their clocks before taking the lock, so a call can come with clocks
    /// older than the ones of the last call. It's then skipped: compared with newer clocks, its
    /// wall clock would look behind.
    fn forget_if_clock_stepped_back(&mut self, now: SystemTime, now_monotonic: Instant) {
        if let Some((then, then_monotonic)) = self.clocks {
            if now_monotonic < then_monotonic {
                return;
            }

            let expected = then.checked_add(now_monotonic - then_monotonic);
            let stepped_back = expected
                .and_then(|expected| expected.duration_since(now).ok())
                .is_some_and(|behind| behind > CLOCK_STEP_TOLERANCE);

            if stepped_back {
                self.files.clear();
            }
        }

        self.clocks = Some((now, now_monotonic));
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

        assert_eq!(
            observations.version(key, &path, 10, Observe::Record),
            Some(10)
        );
        assert_eq!(
            observations.version(key, &path, 20, Observe::Record),
            Some(10)
        );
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
        assert_eq!(
            observations.version(key, &path, 10, Observe::Record),
            Some(10)
        );

        // Same size, different modification time
        write_file(&path, b"xyz", modified + Duration::from_secs(1));
        assert_eq!(
            observations.version(key, &path, 20, Observe::Record),
            Some(20)
        );

        // Different size, same modification time
        write_file(&path, b"xyzw", modified + Duration::from_secs(1));
        assert_eq!(
            observations.version(key, &path, 30, Observe::Record),
            Some(30)
        );

        assert_eq!(
            observations.version(key, &path, 40, Observe::Record),
            Some(30)
        );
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

        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, racy_now, Instant::now()),
            Some(10)
        );
        assert_eq!(
            observations.version_at(key, &path, 20, Observe::Record, racy_now, Instant::now()),
            Some(20)
        );
        assert_eq!(
            observations.version_at(key, &path, 30, Observe::Record, later, Instant::now()),
            Some(30)
        );
        assert_eq!(
            observations.version_at(key, &path, 40, Observe::Record, later, Instant::now()),
            Some(30)
        );
    }

    /// A lookup only uses what was recorded, and records nothing itself
    #[test]
    fn test_lookup_records_nothing() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();

        assert_eq!(observations.version(key, &path, 10, Observe::Lookup), None);
        assert_eq!(
            observations.version(key, &path, 20, Observe::Record),
            Some(20)
        );
        assert_eq!(
            observations.version(key, &path, 30, Observe::Lookup),
            Some(20)
        );

        write_file(&path, b"xyz", modified + Duration::from_secs(1));
        assert_eq!(observations.version(key, &path, 40, Observe::Lookup), None);
        assert_eq!(
            observations.version(key, &path, 50, Observe::Record),
            Some(50)
        );
    }

    /// A recorded file that now looks recently modified, e.g. after the clock stepped back, is
    /// taken as changed, even though its size and modification time match
    #[test]
    fn test_recently_modified_file_is_not_taken_as_unchanged() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let later = modified + RACY_WINDOW * 2;
        let stepped_back = modified + RACY_WINDOW / 2;

        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, later, Instant::now()),
            Some(10)
        );
        assert_eq!(
            observations.version_at(
                key,
                &path,
                20,
                Observe::Lookup,
                stepped_back,
                Instant::now()
            ),
            None
        );
        assert_eq!(
            observations.version_at(
                key,
                &path,
                30,
                Observe::Record,
                stepped_back,
                Instant::now()
            ),
            Some(30)
        );
    }

    /// A recorded file is forgotten when the wall clock steps back: a write after the step can
    /// keep the recorded size and modification time, and look unchanged once it's no longer
    /// recent
    #[test]
    fn test_clock_stepping_back_forgets_files() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let start = Instant::now();
        let recorded_at = modified + Duration::from_secs(60);

        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, recorded_at, start),
            Some(10)
        );

        // Ten seconds later on both clocks, the file is unchanged
        assert_eq!(
            observations.version_at(
                key,
                &path,
                20,
                Observe::Lookup,
                recorded_at + Duration::from_secs(10),
                start + Duration::from_secs(10),
            ),
            Some(10)
        );

        // Then the wall clock steps back to the file's modification time, and a write keeps the
        // file's size and modification time. Five seconds later the file is no longer recent.
        write_file(&path, b"xyz", modified);
        let now = modified + Duration::from_secs(5);
        let now_monotonic = start + Duration::from_secs(15);

        assert_eq!(
            observations.version_at(key, &path, 30, Observe::Lookup, now, now_monotonic),
            None
        );
        assert_eq!(
            observations.version_at(key, &path, 40, Observe::Record, now, now_monotonic),
            Some(40)
        );
    }

    /// A call that comes with clocks older than the last call's, as concurrent calls can, is
    /// not taken as the wall clock stepping back
    #[test]
    fn test_older_clocks_are_not_a_step_back() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let start = Instant::now();
        let recorded_at = modified + Duration::from_secs(30);

        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, recorded_at, start),
            Some(10)
        );

        // A call with clocks read 5 seconds later, then one with clocks read before it
        let later = Duration::from_secs(5);
        assert_eq!(
            observations.version_at(
                key,
                &path,
                20,
                Observe::Lookup,
                recorded_at + later,
                start + later,
            ),
            Some(10)
        );
        assert_eq!(
            observations.version_at(key, &path, 30, Observe::Lookup, recorded_at, start),
            Some(10)
        );
    }

    /// A recorded file is forgotten when the wall clock steps back by less than the racy window
    /// too: on a file system that keeps whole seconds, a write after the step can land in the
    /// second of the recorded modification time
    #[test]
    fn test_small_clock_step_back_forgets_files() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let start = Instant::now();

        // Recorded 1.1 seconds after the file's modification time
        let recorded_at = modified + Duration::from_millis(1100);
        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, recorded_at, start),
            Some(10)
        );

        // 0.1 seconds later the wall clock steps back by 0.5 seconds, and a write keeps the
        // file's size and modification time. The next call comes at 2 seconds after the file's
        // modification time, when the file is no longer recent.
        write_file(&path, b"xyz", modified);
        let now = modified + Duration::from_secs(2);
        let now_monotonic = start + Duration::from_millis(1400);

        assert_eq!(
            observations.version_at(key, &path, 20, Observe::Lookup, now, now_monotonic),
            None
        );
    }

    /// A wall clock a few milliseconds behind the monotonic one, as from reading the two clocks
    /// one after the other, isn't a step back
    #[test]
    fn test_clock_difference_within_tolerance_is_not_a_step_back() {
        let dir = Builder::new()
            .prefix("file_observations")
            .tempdir()
            .unwrap();
        let path = dir.path().join("page_0.dat");
        let key = Path::new("page_0.dat");
        let modified = SystemTime::now() - Duration::from_secs(60);
        write_file(&path, b"abc", modified);

        let observations = FileObservations::default();
        let start = Instant::now();
        let recorded_at = modified + Duration::from_secs(30);

        assert_eq!(
            observations.version_at(key, &path, 10, Observe::Record, recorded_at, start),
            Some(10)
        );

        let now = recorded_at + Duration::from_secs(5) - CLOCK_STEP_TOLERANCE / 2;
        let now_monotonic = start + Duration::from_secs(5);
        assert_eq!(
            observations.version_at(key, &path, 20, Observe::Lookup, now, now_monotonic),
            Some(10)
        );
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
            observations.version(Path::new("missing.dat"), &path, 10, Observe::Record),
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
        assert_eq!(
            observations.version(key, &path, 10, Observe::Record),
            Some(10)
        );

        observations.retain(|_| false);

        assert_eq!(
            observations.version(key, &path, 20, Observe::Record),
            Some(20)
        );
    }
}
