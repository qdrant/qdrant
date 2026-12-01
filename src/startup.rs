//! Contains a collection of functions that are called at the start of the program.

use std::backtrace::Backtrace;
use std::panic;
use std::path::PathBuf;

use fs_err as fs;

use crate::common::error_reporting::ErrorReporter;

const DEFAULT_INITIALIZED_FILE: &str = ".qdrant-initialized";

fn get_init_file_path() -> PathBuf {
    std::env::var("QDRANT_INIT_FILE_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| DEFAULT_INITIALIZED_FILE.into())
}

pub fn setup_panic_hook(reporting_enabled: bool, reporting_id: String) {
    panic::set_hook(Box::new(move |panic_info| {
        let backtrace = Backtrace::force_capture().to_string();
        let loc = if let Some(loc) = panic_info.location() {
            format!(" in file {} at line {}", loc.file(), loc.line())
        } else {
            String::new()
        };
        let message = if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
            s
        } else if let Some(s) = panic_info.payload().downcast_ref::<String>() {
            s
        } else {
            "Payload not captured as it is not a string."
        };

        log::error!("Panic backtrace: \n{backtrace}");
        log::error!("Panic occurred{loc}: {message}");

        if reporting_enabled {
            ErrorReporter::report(message, &reporting_id, Some(&loc));
        }
    }));
}

/// Creates a file that indicates that the server has been started.
/// This file is used to check if the server has been successfully started before potential kill.
pub fn touch_started_file_indicator() {
    if let Err(err) = fs::write(get_init_file_path(), "") {
        log::warn!("Failed to create init file indicator: {err}");
    }
}

/// Removes a file that indicates that the server has been started.
/// Use before server initialization to avoid false positives.
pub fn remove_started_file_indicator() {
    let path = get_init_file_path();
    if path.exists()
        && let Err(err) = fs::remove_file(path)
    {
        log::warn!("Failed to remove init file indicator: {err}");
    }
}

/// Raise the soft limit on open files (`RLIMIT_NOFILE`) to the hard limit.
///
/// Does the same as `ulimit -n $(ulimit -Hn)` in a startup script, so images without a shell
/// can still run with the full limit. Failures are logged and Qdrant starts with the current limit.
#[cfg(unix)]
pub fn raise_open_files_limit() {
    use nix::sys::resource::{Resource, getrlimit, setrlimit};

    let (soft, hard) = match getrlimit(Resource::RLIMIT_NOFILE) {
        Ok(limits) => limits,
        Err(err) => {
            log::warn!("Failed to read open files limit: {err}");
            return;
        }
    };

    if soft >= hard {
        log::debug!("Open files limit is already at the hard limit ({hard})");
        return;
    }

    match setrlimit(Resource::RLIMIT_NOFILE, hard, hard) {
        Ok(()) => log::info!("Raised open files limit from {soft} to {hard}"),
        Err(err) => log::warn!("Failed to raise open files limit from {soft} to {hard}: {err}"),
    }
}

#[cfg(not(unix))]
pub fn raise_open_files_limit() {
    log::warn!("Raising the open files limit is only supported on Unix, ignoring");
}

#[cfg(all(test, unix))]
mod tests {
    use nix::sys::resource::{RLIM_INFINITY, Resource, getrlimit, setrlimit};

    use super::*;

    #[test]
    fn test_raise_open_files_limit() {
        let (soft, hard) = getrlimit(Resource::RLIMIT_NOFILE).unwrap();
        // Setting the soft limit to infinity is rejected on Linux, nothing to check then
        if hard == RLIM_INFINITY || hard < 2 {
            return;
        }

        // Lower the soft limit, so there is something to raise
        let lowered = soft.min(hard / 2);
        setrlimit(Resource::RLIMIT_NOFILE, lowered, hard).unwrap();

        raise_open_files_limit();

        assert_eq!(getrlimit(Resource::RLIMIT_NOFILE).unwrap(), (hard, hard));
    }
}
