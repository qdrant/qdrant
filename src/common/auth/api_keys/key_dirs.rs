//! The API keys in the key directories: one for read-write keys, one for read-only keys.

use std::io;
use std::path::{Path, PathBuf};

use super::dir_loader::{DirKeys, read_key_dir};
use super::key_set::{ApiKeySet, JwtRbac, NamedKey};
use crate::settings::ServiceConfig;

/// Name of the read-write key this node sends to its peers.
pub const PRIMARY_KEY_NAME: &str = "primary";

/// HMAC-SHA256 is used for JWTs, its recommended secret size is 32 bytes.
const JWT_RECOMMENDED_SECRET_LENGTH: usize = 256 / 8;

/// The configured key directories.
#[derive(Clone, Debug)]
pub struct KeyDirs {
    read_write: Option<PathBuf>,
    read_only: Option<PathBuf>,
}

impl KeyDirs {
    /// `service.api_key_dir` and `service.read_only_api_key_dir`. Returns `None` if neither is
    /// configured.
    pub fn from_config(service_config: &ServiceConfig) -> Option<Self> {
        Self::new(
            service_config.api_key_dir.clone(),
            service_config.read_only_api_key_dir.clone(),
        )
    }

    /// Returns `None` if neither directory is given.
    pub fn new(read_write: Option<PathBuf>, read_only: Option<PathBuf>) -> Option<Self> {
        if read_write.is_none() && read_only.is_none() {
            return None;
        }
        Some(Self {
            read_write,
            read_only,
        })
    }

    pub fn read_write(&self) -> Option<&Path> {
        self.read_write.as_deref()
    }

    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        [self.read_write.as_deref(), self.read_only.as_deref()]
            .into_iter()
            .flatten()
    }

    /// Read the keys in every configured directory.
    pub fn read(&self) -> io::Result<LoadedKeys> {
        let read = |dir: Option<&Path>| -> io::Result<DirKeys> {
            Ok(dir.map(read_key_dir).transpose()?.unwrap_or_default())
        };
        Ok(LoadedKeys {
            read_write: read(self.read_write.as_deref())?,
            read_only: read(self.read_only.as_deref())?,
        })
    }
}

/// The keys in the key directories.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoadedKeys {
    pub read_write: DirKeys,
    pub read_only: DirKeys,
}

impl LoadedKeys {
    pub fn key_set(&self, jwt_rbac: &JwtRbac) -> Result<ApiKeySet, String> {
        ApiKeySet::new(
            self.read_write.keys.clone(),
            self.read_only.keys.clone(),
            jwt_rbac,
        )
    }

    /// The key to send to peers.
    pub fn primary(&self) -> Option<&NamedKey> {
        self.read_write.get(PRIMARY_KEY_NAME)
    }

    /// A key peers may use to call back into this node: `primary`, or else any read-write key.
    pub fn callback(&self) -> Option<&NamedKey> {
        self.primary().or_else(|| self.read_write.keys.first())
    }

    /// Log the loaded keys, and every problem with them.
    pub fn log(&self, dirs: &KeyDirs, jwt_rbac: &JwtRbac) {
        log::info!(
            "Loaded API keys, read-write: {:?}, read-only: {:?}",
            self.read_write.names(),
            self.read_only.names(),
        );

        for (dir, keys) in [
            (dirs.read_write.as_deref(), &self.read_write),
            (dirs.read_only.as_deref(), &self.read_only),
        ] {
            let Some(dir) = dir else { continue };
            for (name, reason) in &keys.skipped {
                log::warn!(
                    "Ignoring {}, it is not an API key: {reason}",
                    dir.join(name).display()
                );
            }
        }

        if self.read_write.keys.is_empty() && self.read_only.keys.is_empty() {
            log::warn!("No API key loaded, every request is rejected until a key is added");
        }

        // Matches as read-write first, like `api_key` and `read_only_api_key` set to the same key
        for key in &self.read_only.keys {
            if self.read_write.keys.iter().any(|rw| rw.value == key.value) {
                log::warn!(
                    "Read-only API key `{}` is also a read-write key, it grants read-write access",
                    key.name,
                );
            }
        }

        match jwt_rbac {
            JwtRbac::ReadWriteKeys => {
                for key in &self.read_write.keys {
                    if key.value.len() < JWT_RECOMMENDED_SECRET_LENGTH {
                        log::warn!(
                            "API key `{}` is shorter than {JWT_RECOMMENDED_SECRET_LENGTH} bytes, \
                             it is highly recommended to use longer keys when JWT RBAC is enabled",
                            key.name,
                        );
                    }
                }
            }
            // Separate JWT secrets are checked at startup, in `Settings::validate_and_warn`
            JwtRbac::Disabled | JwtRbac::SeparateSecrets(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use fs_err as fs;

    use super::*;

    #[test]
    fn primary_and_callback_keys() {
        let rw_dir = tempfile::tempdir().unwrap();
        let ro_dir = tempfile::tempdir().unwrap();
        let dirs = KeyDirs {
            read_write: Some(rw_dir.path().to_path_buf()),
            read_only: Some(ro_dir.path().to_path_buf()),
        };

        fs::write(ro_dir.path().join("primary"), "read-only").unwrap();
        let loaded = dirs.read().unwrap();
        assert!(loaded.primary().is_none());
        assert!(loaded.callback().is_none());

        fs::write(rw_dir.path().join("b"), "secret-b").unwrap();
        fs::write(rw_dir.path().join("c"), "secret-c").unwrap();
        let loaded = dirs.read().unwrap();
        assert!(loaded.primary().is_none());
        assert_eq!(loaded.callback().unwrap().name, "b");

        fs::write(rw_dir.path().join("primary"), "secret-p").unwrap();
        let loaded = dirs.read().unwrap();
        assert_eq!(loaded.primary().unwrap().value, "secret-p");
        assert_eq!(loaded.callback().unwrap().name, "primary");

        let keys = loaded.key_set(&JwtRbac::Disabled).unwrap();
        assert_eq!(keys.match_read_write("secret-p"), Some("primary"));
        assert_eq!(keys.match_read_only("read-only"), Some("primary"));
        assert_eq!(keys.match_read_write("read-only"), None);
    }

    #[test]
    fn unconfigured_dir_has_no_keys() {
        let rw_dir = tempfile::tempdir().unwrap();
        fs::write(rw_dir.path().join("primary"), "secret").unwrap();
        let dirs = KeyDirs {
            read_write: Some(rw_dir.path().to_path_buf()),
            read_only: None,
        };
        let loaded = dirs.read().unwrap();
        assert_eq!(loaded.read_write.names(), ["primary"]);
        assert_eq!(loaded.read_only, DirKeys::default());
        assert_eq!(dirs.paths().count(), 1);
    }
}
