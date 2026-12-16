//! Wrappers around [`tar::Archive::unpack()`] with extra safety checks.

use std::io;
use std::path::{Component, Path, PathBuf};

use fs_err as fs;
use tar::{Archive, EntryType};

pub fn tar_unpack_file(path: &Path, dst: &Path) -> Result<(), io::Error> {
    let reader = io::BufReader::new(fs::File::open(path)?);
    tar_unpack_reader(reader, dst)?;
    Ok(())
}

/// Same as [`Archive::new()`] followed by [`Archive::unpack()`], but checks
/// that we don't unpack something beyond regular files and directories.
///
/// Permission bits from the archive are restricted, see [`normalize_permissions`].
///
/// Accepts a reader and returns the same reader.
pub fn tar_unpack_reader<R: io::Read>(reader: R, dst: &Path) -> Result<R, io::Error> {
    fs::create_dir_all(dst)?;
    let dst = &fs::canonicalize(dst).unwrap_or(dst.to_path_buf());

    let mut archive = Archive::new(reader);
    archive.set_overwrite(false);

    let entries = archive
        .entries()
        .map_err(|err| tar_error("unable to read entries", err))?;

    for entry in entries {
        let mut entry = entry.map_err(|err| tar_error("unable to read next entry", err))?;

        #[expect(clippy::wildcard_enum_match_arm, reason = "#[non_exhaustive] enum")]
        match entry.header().entry_type() {
            EntryType::Directory | EntryType::Regular | EntryType::GNUSparse => (),
            entry_type => {
                return Err(io::Error::other(format!(
                    "Forbidden entry type in tar archive: {entry_type:?}"
                )));
            }
        }

        entry
            .unpack_in(dst)
            .map_err(|err| tar_error("unable to unpack entry", err))?;
        if let Some(path) = unpacked_path(dst, &entry.path()?) {
            normalize_permissions(&path)?;
        }
    }

    Ok(archive.into_inner())
}

/// Path that [`tar::Entry::unpack_in()`] unpacks an entry to, mirroring its sanitization.
///
/// `None` if it unpacks nothing: it skips entries with a `..` component, and paths like `.`
/// point at the destination itself.
fn unpacked_path(dst: &Path, entry_path: &Path) -> Option<PathBuf> {
    let mut path = dst.to_path_buf();
    for component in entry_path.components() {
        match component {
            Component::Normal(part) => path.push(part),
            Component::Prefix(_) | Component::RootDir | Component::CurDir => {}
            Component::ParentDir => return None,
        }
    }
    (path != dst).then_some(path)
}

/// Fix up the permission bits the tar crate took from the archive.
///
/// The tar crate always applies the mode from the archive, even with
/// [`Archive::set_preserve_permissions(false)`](Archive::set_preserve_permissions). A directory
/// without owner write or execute bits can't be emptied, so its data could never be deleted.
///
/// Always grants the owner full access, and never grants group or others more than `0o755` for
/// directories or `0o644` for files. Stricter modes, such as from a node with a strict umask,
/// are kept.
///
/// Must run right after unpacking each entry, so that the next entries can be unpacked into a
/// directory, and so that a failed unpack can still be cleaned up.
#[cfg(unix)]
fn normalize_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    let metadata = fs::symlink_metadata(path)?;
    let current = metadata.permissions().mode();
    // Check the file system rather than the entry type, tar unpacks some file entries as directory
    // Owner must be able to delete it, others must not write it, and stricter modes are kept
    let mode = if metadata.is_dir() {
        (current | 0o700) & 0o755
    } else {
        (current | 0o600) & 0o644
    };
    if current & 0o7777 == mode {
        return Ok(());
    }
    fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

/// Replace the permission bits the tar crate took from the archive with our own.
///
/// Here the tar crate only sets the read-only attribute, which prevents deleting the file.
#[cfg(not(unix))]
fn normalize_permissions(path: &Path) -> io::Result<()> {
    let mut permissions = fs::symlink_metadata(path)?.permissions();
    if permissions.readonly() {
        #[expect(
            clippy::permissions_set_readonly_false,
            reason = "not Unix, clears the read-only attribute only"
        )]
        permissions.set_readonly(false);
        fs::set_permissions(path, permissions)?;
    }
    Ok(())
}

fn tar_error(message: &str, source: io::Error) -> io::Error {
    // Hide error in release builds to not leak contents of potentially sensitive files.
    // Keep the error kind, it tells a malformed archive apart from a failed read, such as a
    // stalled snapshot download.
    let kind = source.kind();
    let message = if cfg!(debug_assertions) {
        format!("Failed to read tar archive, {message}: {source}")
    } else {
        format!("Failed to read tar archive, {message}: {kind}")
    };

    io::Error::new(kind, message)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use tar::{Builder, Header};

    use super::*;

    #[test]
    fn test_unpack_normalizes_archive_permissions() {
        let mut builder = Builder::new(Vec::new());
        for (mut header, path, kind, mode) in [
            // Modes we couldn't delete, or that anyone could write
            (Header::new_gnu(), ".", EntryType::Directory, 0o000),
            (Header::new_gnu(), "dir", EntryType::Directory, 0o000),
            (Header::new_gnu(), "dir/file", EntryType::Regular, 0o000),
            (Header::new_old(), "old/", EntryType::Regular, 0o555),
            (Header::new_gnu(), "old/file", EntryType::Regular, 0o444),
            (Header::new_gnu(), "open", EntryType::Directory, 0o777),
            (Header::new_gnu(), "open/file", EntryType::Regular, 0o666),
            // Stricter modes, such as from a node with a strict umask, are kept
            (Header::new_gnu(), "private", EntryType::Directory, 0o700),
            (Header::new_gnu(), "private/file", EntryType::Regular, 0o600),
            (Header::new_gnu(), "group", EntryType::Directory, 0o750),
            (Header::new_gnu(), "group/file", EntryType::Regular, 0o640),
        ] {
            let data: &[u8] = if path.ends_with("file") { b"data" } else { b"" };
            header.set_entry_type(kind);
            header.set_mode(mode);
            header.set_size(data.len() as u64);
            if path.ends_with('/') {
                // Trailing slash in an old header: tar unpacks this file entry as directory
                header.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
                header.set_cksum();
                builder.append(&header, data).unwrap();
            } else {
                builder.append_data(&mut header, path, data).unwrap();
            }
        }
        let archive = builder.into_inner().unwrap();

        let dst = tempfile::tempdir().unwrap();
        let dst_mode = fs::metadata(dst.path()).unwrap().permissions().mode();
        tar_unpack_reader(archive.as_slice(), dst.path()).unwrap();

        let mode = |path: &str| {
            fs::metadata(dst.path().join(path))
                .unwrap()
                .permissions()
                .mode()
        };
        assert_eq!(mode(""), dst_mode);
        assert_eq!(mode("dir") & 0o7777, 0o700);
        assert_eq!(mode("dir/file") & 0o7777, 0o600);
        assert_eq!(mode("old") & 0o7777, 0o755);
        assert_eq!(mode("old/file") & 0o7777, 0o644);
        assert_eq!(mode("open") & 0o7777, 0o755);
        assert_eq!(mode("open/file") & 0o7777, 0o644);
        assert_eq!(mode("private") & 0o7777, 0o700);
        assert_eq!(mode("private/file") & 0o7777, 0o600);
        assert_eq!(mode("group") & 0o7777, 0o750);
        assert_eq!(mode("group/file") & 0o7777, 0o640);
        assert_eq!(fs::read(dst.path().join("dir/file")).unwrap(), b"data");

        // We can delete everything we unpacked
        fs::remove_dir_all(dst.path().join("dir")).unwrap();
        fs::remove_dir_all(dst.path().join("old")).unwrap();
        fs::remove_dir_all(dst.path().join("open")).unwrap();
        fs::remove_dir_all(dst.path().join("private")).unwrap();
        fs::remove_dir_all(dst.path().join("group")).unwrap();
    }
}
