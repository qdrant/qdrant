//! Cluster-wide switch for shared (remote) indexing.
//!
//! The indexing service itself is configured in the settings (`indexing_service`), and so
//! are all its parameters. This switch only lets new index builds go to it, or keeps them
//! local, without a restart. It is replicated through consensus, like the quota config, and
//! persisted in the storage directory, so it survives a restart.
//!
//! Builds that already went remote are not affected by a switch: they finish, or retry, with
//! the indexer they started with.

use std::path::Path;
use std::sync::LazyLock;

use common::save_on_disk::SaveOnDisk;
use schemars::JsonSchema;
use segment::index::hnsw_index::remote::{
    remote_indexing_enabled_by_default, set_remote_indexing_enabled,
};
use serde::{Deserialize, Serialize};
use validator::Validate;

use crate::content_manager::errors::{StorageError, StorageResult};

/// Shared indexing switch file, at the root of the storage directory.
pub const SHARED_INDEXING_CONFIG_FILE: &str = "shared_indexing.json";

/// The first version that knows the `SetSharedIndexing` consensus operation. Older peers
/// would fail to decode it.
pub static SHARED_INDEXING_SWITCH_VERSION: LazyLock<semver::Version> =
    LazyLock::new(|| semver::Version::parse("1.20.3-dev").expect("valid version"));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct SharedIndexingConfig {
    /// Whether new index builds may go to the shared indexing service.
    pub enabled: bool,
}

impl Default for SharedIndexingConfig {
    /// Enabled: a configured indexing service is used, as before the switch existed.
    fn default() -> Self {
        Self { enabled: true }
    }
}

/// Body of `PUT /cluster/settings/shared_indexing`. Only the switch: the indexing service and
/// its parameters are configured in the settings, and unknown fields are rejected rather than
/// silently ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Validate)]
#[serde(deny_unknown_fields)]
pub struct SetSharedIndexing {
    /// Let new index builds go to the shared indexing service, or keep them local.
    /// Builds already running on the service are not affected.
    pub enabled: bool,
}

impl From<SetSharedIndexing> for SharedIndexingConfig {
    fn from(request: SetSharedIndexing) -> Self {
        let SetSharedIndexing { enabled } = request;
        Self { enabled }
    }
}

/// Response of `GET /cluster/settings/shared_indexing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SharedIndexingStatus {
    /// Whether a shared indexing service is configured and usable on the peer serving the
    /// request. If not, the switch has no effect there.
    pub configured: bool,
    /// The cluster-wide switch: whether new index builds may go to the shared indexing
    /// service.
    pub enabled: bool,
}

/// The persisted switch, applied to the process-wide remote indexer.
pub struct SharedIndexingSwitch {
    config: SaveOnDisk<SharedIndexingConfig>,
}

impl SharedIndexingSwitch {
    /// Read [`SHARED_INDEXING_CONFIG_FILE`] under `storage_path`, and apply it. If it does not
    /// exist, the switch was never set: it is `indexing_service.enabled_by_default` from the
    /// settings, see [`remote_indexing_enabled_by_default`]. Must run before any optimization
    /// starts, so that a disabled switch holds from the first build on.
    pub fn load(storage_path: &Path) -> StorageResult<Self> {
        let config =
            SaveOnDisk::load_or_init(storage_path.join(SHARED_INDEXING_CONFIG_FILE), || {
                SharedIndexingConfig {
                    enabled: remote_indexing_enabled_by_default(),
                }
            })
            .map_err(|err| {
                StorageError::service_error(format!("Failed to read shared indexing config: {err}"))
            })?;
        let switch = Self { config };
        switch.apply();
        Ok(switch)
    }

    pub fn config(&self) -> SharedIndexingConfig {
        *self.config.read()
    }

    /// Persisted before it applies, so a crash can only lose the switch, never apply an
    /// unpersisted one.
    pub fn set_config(&self, new: SharedIndexingConfig) -> StorageResult<()> {
        let old = self
            .config
            .write(|current| std::mem::replace(current, new))
            .map_err(|err| {
                StorageError::service_error(format!(
                    "Failed to persist shared indexing config: {err}"
                ))
            })?;
        if old != new {
            log::info!(
                "Shared indexing {} for new index builds",
                if new.enabled { "enabled" } else { "disabled" },
            );
        }
        self.apply();
        Ok(())
    }

    fn apply(&self) {
        let SharedIndexingConfig { enabled } = self.config();
        set_remote_indexing_enabled(enabled);
    }
}

#[cfg(test)]
mod tests {
    use segment::index::hnsw_index::remote::{
        remote_indexing_enabled, set_remote_indexing_enabled_by_default,
    };

    use super::*;

    #[test]
    fn switch_is_persisted_and_applied() {
        let dir = tempfile::Builder::new().tempdir().unwrap();

        // No file: enabled, and nothing is written until the switch is set
        let switch = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(switch.config(), SharedIndexingConfig { enabled: true });
        assert!(remote_indexing_enabled());
        assert!(!dir.path().join(SHARED_INDEXING_CONFIG_FILE).exists());

        let disabled = SharedIndexingConfig { enabled: false };
        switch.set_config(disabled).unwrap();
        assert!(!remote_indexing_enabled());

        // A restart keeps it disabled
        set_remote_indexing_enabled(true);
        let reloaded = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(reloaded.config(), disabled);
        assert!(!remote_indexing_enabled());

        reloaded
            .set_config(SharedIndexingConfig { enabled: true })
            .unwrap();
        assert!(remote_indexing_enabled());

        // Default disabled: in the same test, as it changes the process-wide default
        let dir = tempfile::Builder::new().tempdir().unwrap();

        // Never set: disabled by default, and nothing is written
        set_remote_indexing_enabled_by_default(false);
        let switch = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(switch.config(), SharedIndexingConfig { enabled: false });
        assert!(!remote_indexing_enabled());
        assert!(!dir.path().join(SHARED_INDEXING_CONFIG_FILE).exists());

        // Once set, the persisted switch wins over the default
        let enabled = SharedIndexingConfig { enabled: true };
        switch.set_config(enabled).unwrap();
        let reloaded = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(reloaded.config(), enabled);
        assert!(remote_indexing_enabled());

        set_remote_indexing_enabled_by_default(true);
    }
}
