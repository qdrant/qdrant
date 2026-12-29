use std::io;
use std::path::Path;

#[cfg(unix)]
use fs_err::File;

/// Commits filesystem caches for the given directory.
///
/// On Linux, it commits the entire filesystem containing the directory.
///
/// On non-unix platforms (e.g. Windows) this is a no-op: we can neither `fsync`
/// a read-only file handle (`FlushFileBuffers` requires write access and fails
/// with `ERROR_ACCESS_DENIED`) nor a directory handle. See #9132.
pub fn bulk_sync_dir(dir: &Path) -> io::Result<()> {
    // Matches all platforms that have `nix::unistd::syncfs` function.
    // https://github.com/nix-rust/nix/blob/v0.30.1/src/unistd.rs#L1679
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "hurd"))]
    // If the directory contains a lot of small files, calling `syncfs` once
    // could be faster than calling `fsync` on each file individually.
    // See https://man7.org/linux/man-pages/man2/syncfs.2.html
    match nix::unistd::syncfs(File::open(dir)?) {
        Ok(()) => return Ok(()),
        // Don't return an error as it could be caused by issues outside our
        // control. Just log a warning.
        Err(e) => log::warn!("syncfs failed for {}: {e}", dir.display()),
    }

    // Fallback for the remaining unix platforms (e.g. macOS, *BSD).
    #[cfg(unix)]
    sync_dir_with_fsync(dir)?;

    // Nothing to sync on non-unix platforms (see the doc comment above).
    #[cfg(not(unix))]
    let _ = dir;

    Ok(())
}

/// How [`sync_dir_with_fsync_inner`] handles a directory disappearing (`NotFound`).
#[cfg(unix)]
#[derive(Clone, Copy)]
enum MissingDirBehavior {
    /// The caller-supplied root directory must exist.
    Error,
    /// A subdirectory discovered during traversal may vanish concurrently.
    Skip,
}

/// Calls `fsync` recursively.
///
/// Child entries that vanish concurrently while walking (for example temporary
/// WAL segments renamed from `tmp-open-*` to `open-*` or `.atomicwrite*`
/// directories removed by another thread) are skipped. A missing root directory
/// still returns an error.
#[cfg(unix)]
fn sync_dir_with_fsync(dir: &Path) -> io::Result<()> {
    sync_dir_with_fsync_inner(dir, MissingDirBehavior::Error)
}

#[cfg(unix)]
fn sync_dir_with_fsync_inner(dir: &Path, missing_dir: MissingDirBehavior) -> io::Result<()> {
    let entries = match fs_err::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if should_skip_missing(&err, missing_dir) => {
            log::debug!("Skipping vanished directory during sync: {}", dir.display());
            return Ok(());
        }
        Err(err) => return Err(err),
    };

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        let path = entry.path();
        let file_type = match entry.file_type() {
            Ok(file_type) => file_type,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                log::debug!("Skipping vanished entry during sync: {}", path.display());
                continue;
            }
            Err(err) => return Err(err),
        };

        if file_type.is_dir() {
            sync_dir_with_fsync_inner(&path, MissingDirBehavior::Skip)?;
        } else {
            match File::open(&path) {
                Ok(file) => file.sync_all()?,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    log::debug!("Skipping vanished file during sync: {}", path.display());
                }
                Err(err) => return Err(err),
            }
        }
    }

    match File::open(dir) {
        Ok(file) => file.sync_all()?,
        Err(err) if should_skip_missing(&err, missing_dir) => {
            log::debug!("Skipping vanished directory during sync: {}", dir.display());
        }
        Err(err) => return Err(err),
    }

    Ok(())
}

#[cfg(unix)]
fn should_skip_missing(err: &io::Error, missing_dir: MissingDirBehavior) -> bool {
    match missing_dir {
        MissingDirBehavior::Error => false,
        MissingDirBehavior::Skip => err.kind() == io::ErrorKind::NotFound,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Regression test for #9132: syncing files opened read-only failed on
    /// Windows with `ERROR_ACCESS_DENIED (os error 5)`. `bulk_sync_dir` must
    /// succeed on every platform for a freshly written directory tree.
    #[test]
    fn bulk_sync_dir_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        fs_err::write(dir.path().join("applied_seq.json"), b"{}").unwrap();
        fs_err::create_dir(dir.path().join("sub")).unwrap();
        fs_err::write(dir.path().join("sub").join("data"), b"x").unwrap();
        bulk_sync_dir(dir.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn sync_dir_with_fsync_missing_root_errors() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");

        let err = sync_dir_with_fsync(&missing).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);

        let err = bulk_sync_dir(&missing).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    /// Regression test for #11514: concurrent WAL segment renames (`tmp-open-*` -> `open-*`)
    /// and atomic-write temp directory removals must not fail recursive directory fsync.
    #[cfg(unix)]
    #[test]
    fn sync_dir_with_fsync_tolerates_vanished_entries() {
        use std::sync::Barrier;
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let wal_dir = dir.path().join("wal");
        fs_err::create_dir(&wal_dir).unwrap();
        fs_err::write(wal_dir.join("open-1"), b"steady").unwrap();

        // Pre-populate temporary files and temp subdirectories so the initial read_dir
        // sees entries that disappear while sync_dir_with_fsync is fsyncing earlier files.
        const COUNT: usize = 32;
        const MIN_SYNC_PASSES: usize = 2;
        let populate_batch = || {
            for i in 0..COUNT {
                fs_err::write(wal_dir.join(format!("tmp-open-{i}")), b"wal").unwrap();
                let atomic_dir = wal_dir.join(format!(".atomicwrite-{i}"));
                fs_err::create_dir(&atomic_dir).unwrap();
                fs_err::write(atomic_dir.join("tmpfile.tmp"), b"meta").unwrap();
            }
        };
        populate_batch();

        let barrier = Barrier::new(2);
        let mutated = AtomicBool::new(false);
        let stop = AtomicBool::new(false);

        let sync_result = std::thread::scope(|scope| {
            let mutator = scope.spawn(|| {
                barrier.wait();
                loop {
                    for i in (0..COUNT).rev() {
                        let tmp_file = wal_dir.join(format!("tmp-open-{i}"));
                        let final_file = wal_dir.join(format!("open-{}", i + 2));
                        fs_err::rename(&tmp_file, &final_file).unwrap();

                        let atomic_dir = wal_dir.join(format!(".atomicwrite-{i}"));
                        fs_err::remove_dir_all(&atomic_dir).unwrap();
                    }
                    mutated.store(true, Ordering::Release);
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    populate_batch();
                }
            });

            barrier.wait();
            let mut sync_result = Ok(());
            let mut sync_passes = 0usize;
            while sync_passes < MIN_SYNC_PASSES
                || (!mutated.load(Ordering::Acquire) && !mutator.is_finished())
            {
                if let Err(err) = sync_dir_with_fsync(dir.path()) {
                    sync_result = Err(err);
                    break;
                }
                sync_passes += 1;
            }
            stop.store(true, Ordering::Release);
            sync_result
        });
        sync_result.unwrap();

        // Final sync after mutations settle must also succeed.
        sync_dir_with_fsync(dir.path()).unwrap();

        assert!(wal_dir.join("open-1").exists());
        assert!(wal_dir.join("open-2").exists());
    }
}
