use std::io;

use tempfile::TempDir;

/// Environment variable naming the directory that model-testing temp dirs are created in.
///
/// Unset or empty falls back to the system temp dir (`TMPDIR` on Unix). CI points this at a
/// dedicated tmpfs, so only the model-testing harnesses run on tmpfs, while every other test
/// keeps using the regular, disk-backed temp dir.
pub(super) const TEMP_DIR_ENV: &str = "MODEL_TESTING_TMPDIR";

/// Creates a fresh temp dir for model-testing storage, inside [`TEMP_DIR_ENV`] if set.
pub(super) fn model_testing_temp_dir() -> io::Result<TempDir> {
    match std::env::var_os(TEMP_DIR_ENV) {
        Some(dir) if !dir.is_empty() => tempfile::tempdir_in(dir),
        Some(_) | None => tempfile::tempdir(),
    }
}
