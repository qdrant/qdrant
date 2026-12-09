//! Wrappers around [`tar::Archive::unpack()`] with extra safety checks.

use std::io;
use std::path::Path;

use fs_err as fs;
use tar::{Archive, EntryType};

/// Maximum size of the metadata of one tar entry: its GNU long name, GNU long link and PAX
/// extensions combined.
///
/// The tar crate reads this metadata fully into memory, as many bytes as the header claims.
/// Same limit as Go's `archive/tar`. Paths in our own snapshots are far below it.
const MAX_METADATA_SIZE: u64 = 1024 * 1024;

pub fn tar_unpack_file(path: &Path, dst: &Path) -> Result<(), io::Error> {
    let reader = io::BufReader::new(fs::File::open(path)?);
    tar_unpack_reader(reader, dst)?;
    Ok(())
}

/// Same as [`Archive::new()`] followed by [`Archive::unpack()`], but checks
/// that we don't unpack something beyond regular files and directories, and
/// limits the size of entry metadata to `MAX_METADATA_SIZE`.
///
/// Accepts a reader and returns the same reader.
pub fn tar_unpack_reader<R: io::Read>(reader: R, dst: &Path) -> Result<R, io::Error> {
    fs::create_dir_all(dst)?;
    let dst = &fs::canonicalize(dst).unwrap_or(dst.to_path_buf());

    let mut archive = Archive::new(reader);
    archive.set_overwrite(false);
    archive.set_max_metadata_size(MAX_METADATA_SIZE);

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
    }

    Ok(archive.into_inner())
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

#[cfg(test)]
mod tests {
    use tar::{Builder, Header};

    use super::*;

    #[test]
    fn test_unpack_metadata_at_limit() {
        let dir = tempfile::tempdir().unwrap();
        let archive = archive_with_pax_extension(MAX_METADATA_SIZE as usize);

        tar_unpack_reader(archive.as_slice(), dir.path()).unwrap();

        assert_eq!(fs::read(dir.path().join("file")).unwrap(), b"data");
    }

    #[test]
    fn test_unpack_rejects_metadata_over_limit() {
        let dir = tempfile::tempdir().unwrap();
        let archive = archive_with_pax_extension(MAX_METADATA_SIZE as usize + 1);

        tar_unpack_reader(archive.as_slice(), dir.path()).unwrap_err();

        assert!(!dir.path().join("file").exists());
    }

    /// Archive with one regular file, described by a PAX extensions entry of `pax_size` bytes.
    fn archive_with_pax_extension(pax_size: usize) -> Vec<u8> {
        let mut builder = Builder::new(Vec::new());

        let mut header = Header::new_ustar();
        header.set_entry_type(EntryType::XHeader);
        header.set_path("PaxHeaders/file").unwrap();
        header.set_size(pax_size as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append(&header, pax_comment_record(pax_size).as_slice())
            .unwrap();

        let mut header = Header::new_ustar();
        header.set_size(4);
        header.set_mode(0o644);
        builder
            .append_data(&mut header, "file", b"data".as_slice())
            .unwrap();

        builder.into_inner().unwrap()
    }

    /// One PAX `comment` record of exactly `size` bytes: `<size> comment=<value>\n`.
    fn pax_comment_record(size: usize) -> Vec<u8> {
        let value_len = size - size.to_string().len() - " comment=\n".len();
        let record = format!("{size} comment={}\n", "a".repeat(value_len));
        assert_eq!(record.len(), size);
        record.into_bytes()
    }
}
