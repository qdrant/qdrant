use std::io;
use std::path::Path;

use fs_err as fs;

/// Move directory from one location to another
///
/// If destination directory exists, the contents of the source directory are moved
/// into the destination directory, preserving existing files in the destination.
/// If a file exists in both, the one from the source replaces it.
///
/// Files are renamed, and only copied if the source and destination are on different filesystems.
///
/// If it fails, some of the files may be moved already.
pub fn move_dir(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let from = from.as_ref();
    let to = to.as_ref();

    // Moves the whole directory at once, if the destination doesn't exist or is empty
    if let Ok(()) = fs::rename(from, to) {
        return Ok(());
    }

    // Fails if the source doesn't exist, before the destination is created
    let entries = fs::read_dir(from)?;

    if !to.exists() {
        fs::create_dir(to)?;
    }

    for entry in entries {
        let entry = entry?;
        let entry_to = to.join(entry.file_name());

        if entry.file_type()?.is_dir() {
            move_dir(entry.path(), entry_to)?;
        } else {
            move_file(entry.path(), entry_to)?;
        }
    }

    fs::remove_dir(from)
}

/// Move file from one location to another.
/// Handles the case when the source and destination are on different filesystems.
pub fn move_file(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let from = from.as_ref();
    let to = to.as_ref();

    // Try to rename first and fallback to copy to prevent TOCTOU.
    if let Ok(()) = fs::rename(from, to) {
        return Ok(());
    }

    // If rename failed, try to copy.
    // It is possible that the source and destination are on different filesystems.
    if let Err(err) = fs::copy(from, to) {
        let _res = cleanup_file(to);
        return Err(err);
    }

    if let Err(err) = fs::remove_file(from) {
        let _res = cleanup_file(to);
        return Err(err);
    }

    Ok(())
}

/// Remove the file if it exists. Print a warning if the file can't be removed.
fn cleanup_file(path: &Path) -> io::Result<()> {
    if let Err(err) = fs::remove_file(path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn test_move_dir_preserves_existing_destination_files() {
        let temp = tempdir().unwrap();

        // Create source directory with a file
        let source_dir = temp.path().join("source");
        fs::create_dir(&source_dir).unwrap();
        fs::write(source_dir.join("source_file.txt"), "source content").unwrap();

        // Create destination directory with a different file
        let dest_dir = temp.path().join("dest");
        fs::create_dir(&dest_dir).unwrap();
        fs::write(dest_dir.join("existing_file.txt"), "existing content").unwrap();

        // Move source to destination
        move_dir(&source_dir, &dest_dir).unwrap();

        // Verify source file was moved
        assert!(dest_dir.join("source_file.txt").exists());
        assert_eq!(
            fs::read_to_string(dest_dir.join("source_file.txt")).unwrap(),
            "source content"
        );

        // Verify existing destination file is preserved
        assert!(dest_dir.join("existing_file.txt").exists());
        assert_eq!(
            fs::read_to_string(dest_dir.join("existing_file.txt")).unwrap(),
            "existing content"
        );

        // Verify source directory is removed
        assert!(!source_dir.exists());
    }

    /// Moving a partial snapshot into a shard merges directories that exist in both
    #[test]
    fn test_move_dir_merges_nested_directories() {
        let temp = tempdir().unwrap();
        let from = temp.path().join("from");
        let to = temp.path().join("to");

        write(&from.join("both/replaced"), "new");
        write(&from.join("both/nested/added"), "new");
        write(&from.join("only_from/added"), "new");
        fs::create_dir(from.join("empty")).unwrap();

        write(&to.join("both/replaced"), "old, and longer");
        write(&to.join("both/nested/kept"), "old");
        write(&to.join("only_to/kept"), "old");

        move_dir(&from, &to).unwrap();

        for (path, content) in [
            ("both/replaced", "new"),
            ("both/nested/added", "new"),
            ("only_from/added", "new"),
            ("both/nested/kept", "old"),
            ("only_to/kept", "old"),
        ] {
            assert_eq!(
                fs::read_to_string(to.join(path)).unwrap(),
                content,
                "{path}"
            );
        }

        assert!(to.join("empty").is_dir());
        assert!(!from.exists());
    }

    /// Copying would write all data to disk once more
    #[cfg(unix)]
    #[test]
    fn test_move_dir_renames_files() {
        use std::os::unix::fs::MetadataExt as _;

        let temp = tempdir().unwrap();
        let from = temp.path().join("from");
        let to = temp.path().join("to");

        write(&from.join("dir/file"), "new");
        write(&to.join("dir/file"), "old");

        let inode = fs::metadata(from.join("dir/file")).unwrap().ino();
        move_dir(&from, &to).unwrap();
        assert_eq!(fs::metadata(to.join("dir/file")).unwrap().ino(), inode);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_move_dir_to_another_filesystem() {
        use std::os::unix::fs::MetadataExt as _;

        let temp = tempdir().unwrap();
        let Ok(other_temp) = tempfile::tempdir_in("/dev/shm") else {
            return;
        };

        let device = |path: &Path| fs::metadata(path).unwrap().dev();
        if device(temp.path()) == device(other_temp.path()) {
            return;
        }

        let from = temp.path().join("from");
        let to = other_temp.path().join("to");

        write(&from.join("both/replaced"), "new");
        write(&from.join("only_from/added"), "new");
        write(&to.join("both/replaced"), "old");
        write(&to.join("both/kept"), "old");

        move_dir(&from, &to).unwrap();

        for (path, content) in [
            ("both/replaced", "new"),
            ("only_from/added", "new"),
            ("both/kept", "old"),
        ] {
            assert_eq!(
                fs::read_to_string(to.join(path)).unwrap(),
                content,
                "{path}"
            );
        }

        assert!(!from.exists());
    }

    #[test]
    fn test_move_missing_dir() {
        let temp = tempdir().unwrap();
        let to = temp.path().join("to");

        move_dir(temp.path().join("missing"), &to).unwrap_err();
        assert!(!to.exists());
    }

    fn write(path: &Path, content: &str) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
}
