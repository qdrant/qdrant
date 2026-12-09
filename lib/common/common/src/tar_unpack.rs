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
/// Permission bits from the archive are not kept, see [`normalize_permissions`].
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

        entry.unpack_in(dst)?;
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

/// Replace the permission bits the tar crate took from the archive with our own.
///
/// The tar crate always applies the mode from the archive, even with
/// [`Archive::set_preserve_permissions(false)`](Archive::set_preserve_permissions). A directory
/// without owner write or execute bits can't be emptied, so its data could never be deleted.
///
/// Must run right after unpacking each entry, so that the next entries can be unpacked into a
/// directory, and so that a failed unpack can still be cleaned up.
#[cfg(unix)]
fn normalize_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt as _;

    // Check the file system rather than the entry type, tar unpacks some file entries as directory
    let mode = if fs::symlink_metadata(path)?.is_dir() {
        0o755
    } else {
        0o644
    };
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
