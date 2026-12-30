//! Read API keys from a directory, one key per file, the way Kubernetes and Vault mount
//! secrets.

use std::io;
use std::path::Path;

use super::key_set::NamedKey;

/// Files larger than this are not a key.
const MAX_KEY_FILE_BYTES: u64 = 64 * 1024;

/// The keys read from a directory, and the files that were skipped.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DirKeys {
    /// Keys, sorted by name.
    pub keys: Vec<NamedKey>,

    /// File names that are not a key, with the reason, sorted by name.
    pub skipped: Vec<(String, &'static str)>,
}

impl DirKeys {
    pub fn get(&self, name: &str) -> Option<&NamedKey> {
        self.keys.iter().find(|key| key.name == name)
    }

    pub fn names(&self) -> Vec<&str> {
        self.keys.iter().map(|key| key.name.as_str()).collect()
    }
}

/// Kubernetes and the Secrets Store CSI driver mount a secret as links to a versioned
/// directory, through this link. An update writes a new versioned directory and swaps this link
/// to it atomically.
const DATA_LINK: &str = "..data";

/// How often to read a versioned directory that is removed while reading it.
const SNAPSHOT_READ_ATTEMPTS: usize = 3;

/// Read every key in `dir`.
///
/// Every file is a key named after the file, with surrounding whitespace trimmed. Hidden files
/// are ignored. Symlinks are followed.
///
/// If `dir` has a `..data` entry, as a mounted Kubernetes secret does, only the directory it
/// points to is read. The keys then all come from one version of the secret, even if it is
/// updated while reading: the files in `dir` itself are links through `..data`, and reading
/// them one by one could mix versions, or miss a key whose link is not created yet.
///
/// # Errors
///
/// If the directory or a file in it can't be read. A file that is gone by the time it is read
/// is not an error: it was removed while reading.
pub fn read_key_dir(dir: &Path) -> io::Result<DirKeys> {
    let data_link = dir.join(DATA_LINK);
    match fs_err::symlink_metadata(&data_link) {
        Ok(_) => read_snapshot(&data_link),
        Err(err) if err.kind() == io::ErrorKind::NotFound => read_files(dir, MissingFile::Skip),
        Err(err) => Err(err),
    }
}

/// Read the versioned directory `data_link` points to.
///
/// Kubernetes removes the previous version right after swapping the link, so the version
/// being read may disappear. Then the link points to a newer version, which is read instead.
fn read_snapshot(data_link: &Path) -> io::Result<DirKeys> {
    let mut attempt = 1;
    loop {
        // Resolve the link once, so every file is read from the same version
        let result = fs_err::canonicalize(data_link)
            .and_then(|version| read_files(&version, MissingFile::Error));
        match result {
            Err(err)
                if err.kind() == io::ErrorKind::NotFound && attempt < SNAPSHOT_READ_ATTEMPTS =>
            {
                attempt += 1;
            }
            result => return result,
        }
    }
}

/// What a file that is listed, but gone by the time it is read, means.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MissingFile {
    /// The file was removed while reading, or is a link to a removed key.
    Skip,
    /// The directory itself is being removed, the read must be retried.
    Error,
}

/// Read every file in `dir` as a key.
fn read_files(dir: &Path, missing_file: MissingFile) -> io::Result<DirKeys> {
    let mut keys = Vec::new();
    let mut skipped = Vec::new();

    for entry in fs_err::read_dir(dir)? {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            skipped.push((
                file_name.to_string_lossy().into_owned(),
                "file name is not valid UTF-8",
            ));
            continue;
        };

        if name.starts_with('.') {
            continue;
        }

        match read_key_file(&entry.path()) {
            Ok(Ok(value)) => keys.push(NamedKey {
                name: name.to_string(),
                value,
            }),
            Ok(Err(reason)) => skipped.push((name.to_string(), reason)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => match missing_file {
                MissingFile::Skip => {}
                MissingFile::Error => return Err(err),
            },
            Err(err) => return Err(err),
        }
    }

    keys.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    skipped.sort_unstable();

    Ok(DirKeys { keys, skipped })
}

/// The key in a file, or why the file is not a key.
fn read_key_file(path: &Path) -> io::Result<Result<String, &'static str>> {
    // Follows symlinks, a key may be a link to the file holding it
    let metadata = fs_err::metadata(path)?;
    if !metadata.is_file() {
        return Ok(Err("not a file"));
    }
    if metadata.len() > MAX_KEY_FILE_BYTES {
        return Ok(Err("larger than 64 KiB"));
    }

    let bytes = fs_err::read(path)?;
    // The file may have grown since reading its size
    if bytes.len() as u64 > MAX_KEY_FILE_BYTES {
        return Ok(Err("larger than 64 KiB"));
    }

    // Must be sent as an HTTP header and gRPC metadata value
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return Ok(Err("not printable ASCII"));
    };
    let value = text.trim();
    if value.is_empty() {
        return Ok(Err("empty"));
    }
    if !value.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
        return Ok(Err("not printable ASCII"));
    }

    Ok(Ok(value.to_string()))
}

#[cfg(test)]
mod tests {
    use fs_err as fs;

    use super::*;

    fn names(keys: &DirKeys) -> Vec<(&str, &str)> {
        keys.keys
            .iter()
            .map(|key| (key.name.as_str(), key.value.as_str()))
            .collect()
    }

    #[test]
    fn reads_one_key_per_file() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("primary"), "secret-1\n").unwrap();
        fs::write(dir.path().join("next"), "  secret-2  ").unwrap();
        fs::write(dir.path().join("with space"), "a b").unwrap();

        let keys = read_key_dir(dir.path()).unwrap();
        assert_eq!(
            names(&keys),
            [
                ("next", "secret-2"),
                ("primary", "secret-1"),
                ("with space", "a b"),
            ],
        );
        assert!(keys.skipped.is_empty());
        assert_eq!(keys.get("primary").unwrap().value, "secret-1");
        assert!(keys.get("missing").is_none());
    }

    #[test]
    fn skips_files_that_are_not_a_key() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".hidden"), "secret").unwrap();
        fs::write(dir.path().join("empty"), " \n").unwrap();
        fs::write(dir.path().join("newline"), "a\nb").unwrap();
        fs::write(dir.path().join("unicode"), "sécret").unwrap();
        fs::write(dir.path().join("binary"), [0xff, 0xfe]).unwrap();
        fs::write(
            dir.path().join("large"),
            vec![b'a'; MAX_KEY_FILE_BYTES as usize + 1],
        )
        .unwrap();
        fs::create_dir(dir.path().join("subdir")).unwrap();
        fs::write(dir.path().join("key"), "secret").unwrap();

        let keys = read_key_dir(dir.path()).unwrap();
        assert_eq!(names(&keys), [("key", "secret")]);
        assert_eq!(
            keys.skipped,
            [
                ("binary".to_string(), "not printable ASCII"),
                ("empty".to_string(), "empty"),
                ("large".to_string(), "larger than 64 KiB"),
                ("newline".to_string(), "not printable ASCII"),
                ("subdir".to_string(), "not a file"),
                ("unicode".to_string(), "not printable ASCII"),
            ],
        );
    }

    #[test]
    fn empty_dir_has_no_keys() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read_key_dir(dir.path()).unwrap(), DirKeys::default());
    }

    #[test]
    fn missing_dir_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read_key_dir(&dir.path().join("missing")).is_err());
    }

    /// Kubernetes mounts a secret as links to a versioned directory, through `..data`.
    #[cfg(unix)]
    #[test]
    fn reads_kubernetes_secret_layout() {
        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let version = dir.path().join("..2026_12_10_12_00_00.000000000");
        fs::create_dir(&version).unwrap();
        fs::write(version.join("primary"), "secret-1").unwrap();
        fs::write(version.join("previous"), "secret-0").unwrap();
        symlink("..2026_12_10_12_00_00.000000000", dir.path().join("..data")).unwrap();
        symlink("..data/primary", dir.path().join("primary")).unwrap();
        symlink("..data/previous", dir.path().join("previous")).unwrap();
        // A key removed from the secret, whose link is not cleaned up yet
        symlink("..data/removed", dir.path().join("removed")).unwrap();

        let keys = read_key_dir(dir.path()).unwrap();
        assert_eq!(
            names(&keys),
            [("previous", "secret-0"), ("primary", "secret-1")],
        );
        assert!(keys.skipped.is_empty());
    }

    /// Kubernetes swaps `..data` to the new version first, and only then creates links for new
    /// keys and removes links for removed keys. A read in between sees the new version as a
    /// whole, not the links of the old one.
    #[cfg(unix)]
    #[test]
    fn reads_kubernetes_secret_mid_update() {
        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let v1 = dir.path().join("..v1");
        let v2 = dir.path().join("..v2");
        fs::create_dir(&v1).unwrap();
        fs::create_dir(&v2).unwrap();
        fs::write(v1.join("primary"), "key-1").unwrap();
        fs::write(v1.join("next"), "key-2").unwrap();
        fs::write(v2.join("primary"), "key-2").unwrap();
        fs::write(v2.join("previous"), "key-1").unwrap();
        // Links of the first version, `previous` is not linked yet
        symlink("..data/primary", dir.path().join("primary")).unwrap();
        symlink("..data/next", dir.path().join("next")).unwrap();
        symlink("..v2", dir.path().join("..data")).unwrap();

        let keys = read_key_dir(dir.path()).unwrap();
        assert_eq!(names(&keys), [("previous", "key-1"), ("primary", "key-2")]);
        assert!(keys.skipped.is_empty());
    }

    /// A `..data` link to a version that is gone is an error, not an empty key set that
    /// rejects every request.
    #[cfg(unix)]
    #[test]
    fn dangling_kubernetes_data_link_is_an_error() {
        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("primary"), "key-1").unwrap();
        symlink("..gone", dir.path().join("..data")).unwrap();

        let err = read_key_dir(dir.path()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    /// In a versioned directory, a file that disappears means the version is being removed,
    /// so the read must be retried instead of missing the key.
    #[cfg(unix)]
    #[test]
    fn missing_file_in_snapshot_is_an_error() {
        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("primary"), "key-1").unwrap();
        // Stands in for a file removed between listing and reading it
        symlink("gone", dir.path().join("removed")).unwrap();

        let keys = read_files(dir.path(), MissingFile::Skip).unwrap();
        assert_eq!(names(&keys), [("primary", "key-1")]);
        let err = read_files(dir.path(), MissingFile::Error).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    /// The key directory itself may be a symlink, for example one swapped atomically to a new
    /// versioned directory. Its target is read, and a swap is picked up on the next read.
    #[cfg(unix)]
    #[test]
    fn reads_key_dir_that_is_a_symlink() {
        use fs_err::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let v1 = dir.path().join("v1");
        let v2 = dir.path().join("v2");
        fs::create_dir(&v1).unwrap();
        fs::create_dir(&v2).unwrap();
        fs::write(v1.join("primary"), "secret-1").unwrap();
        fs::write(v2.join("primary"), "secret-2").unwrap();
        fs::write(v2.join("previous"), "secret-1").unwrap();

        let link = dir.path().join("keys");
        symlink("v1", &link).unwrap();
        let keys = read_key_dir(&link).unwrap();
        assert_eq!(names(&keys), [("primary", "secret-1")]);
        assert!(keys.skipped.is_empty());

        // Swap the link atomically, the way `ln -sfn` or a secrets agent would
        let tmp_link = dir.path().join("keys.tmp");
        symlink("v2", &tmp_link).unwrap();
        fs::rename(&tmp_link, &link).unwrap();
        let keys = read_key_dir(&link).unwrap();
        assert_eq!(
            names(&keys),
            [("previous", "secret-1"), ("primary", "secret-2")],
        );

        // A link to a directory that is gone is an error, like a missing directory
        fs::remove_dir_all(&v2).unwrap();
        assert!(read_key_dir(&link).is_err());

        // A link to a file is an error, not an empty key set
        fs::write(dir.path().join("file"), "secret").unwrap();
        let file_link = dir.path().join("file-link");
        symlink("file", &file_link).unwrap();
        assert!(read_key_dir(&file_link).is_err());
    }
}
