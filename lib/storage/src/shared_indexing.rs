//! Cluster-wide switch for shared (remote) indexing.
//!
//! The indexing service itself is configured in the settings (`indexing_service`), and so
//! are all its parameters. This switch only lets new index builds go to it, or keeps them
//! local, without a restart. It is replicated through consensus, like the quota config, and
//! persisted in the storage directory, so it survives a restart.
//!
//! Until the switch is set through the API for the first time, every peer follows its own
//! `indexing_service.enabled_by_default`: nothing is persisted or replicated for it, not even
//! in Raft snapshots.
//!
//! Builds that already went remote are not affected by a switch: they finish, or retry, with
//! the indexer they started with.

use std::path::Path;
use std::sync::LazyLock;

use common::save_on_disk::SaveOnDisk;
use schemars::JsonSchema;
use segment::index::hnsw_index::remote::{remote_indexing_enabled, set_remote_indexing_enabled};
use serde::{Deserialize, Serialize};
use validator::Validate;

use crate::content_manager::errors::{StorageError, StorageResult};

/// Shared indexing switch file, at the root of the storage directory.
pub const SHARED_INDEXING_CONFIG_FILE: &str = "shared_indexing.json";

/// The first version that knows the `SetSharedIndexing` consensus operation. Older peers
/// would fail to decode it.
pub static SHARED_INDEXING_SWITCH_VERSION: LazyLock<semver::Version> =
    LazyLock::new(|| semver::Version::parse("1.20.4-dev").expect("valid version"));

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct SharedIndexingConfig {
    /// Whether new index builds may go to the shared indexing service.
    pub enabled: bool,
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
    /// Whether new index builds on the peer serving the request go to the shared indexing
    /// service: the switch set through the API, or `indexing_service.enabled_by_default` until
    /// it is set. Always `false` if the service is not configured on this peer.
    pub enabled: bool,
}

/// The persisted switch, applied to the process-wide remote indexer.
pub struct SharedIndexingSwitch {
    /// `None` until the switch is set through the API: until then, `default` holds.
    config: SaveOnDisk<Option<SharedIndexingConfig>>,
    /// From `indexing_service.enabled_by_default` in the settings.
    default: SharedIndexingConfig,
}

impl SharedIndexingSwitch {
    /// Read [`SHARED_INDEXING_CONFIG_FILE`] under `storage_path`, and apply it. If it does not
    /// exist, the switch was never set: it stays as the settings initialised it, from
    /// `indexing_service.enabled_by_default`. Must run before any optimization starts, so
    /// that a disabled switch holds from the first build on.
    pub fn load(storage_path: &Path) -> StorageResult<Self> {
        let default = SharedIndexingConfig {
            enabled: remote_indexing_enabled(),
        };
        let config =
            SaveOnDisk::load_or_init(storage_path.join(SHARED_INDEXING_CONFIG_FILE), || None)
                .map_err(|err| {
                    StorageError::service_error(format!(
                        "Failed to read shared indexing config: {err}"
                    ))
                })?;
        let switch = Self { config, default };
        switch.apply();
        Ok(switch)
    }

    /// The switch set through the API, `None` if it was never set. Only a set switch is
    /// replicated: until then, every peer follows its own `enabled_by_default`.
    pub fn config(&self) -> Option<SharedIndexingConfig> {
        *self.config.read()
    }

    /// The switch in effect on this peer: the one set through the API, or the default.
    pub fn effective_config(&self) -> SharedIndexingConfig {
        self.config().unwrap_or(self.default)
    }

    /// Persisted before it applies, so a crash can only lose the switch, never apply an
    /// unpersisted one.
    pub fn set_config(&self, new: SharedIndexingConfig) -> StorageResult<()> {
        let old = self
            .config
            .write(|current| current.replace(new))
            .map_err(|err| {
                StorageError::service_error(format!(
                    "Failed to persist shared indexing config: {err}"
                ))
            })?;
        if old != Some(new) {
            log::info!(
                "Shared indexing {} for new index builds",
                if new.enabled { "enabled" } else { "disabled" },
            );
        }
        self.apply();
        Ok(())
    }

    fn apply(&self) {
        let SharedIndexingConfig { enabled } = self.effective_config();
        set_remote_indexing_enabled(enabled);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn switch_is_persisted_and_applied() {
        let dir = tempfile::Builder::new().tempdir().unwrap();

        // Never set: the default from the settings holds, and nothing is written
        set_remote_indexing_enabled(true);
        let switch = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(switch.config(), None);
        assert_eq!(
            switch.effective_config(),
            SharedIndexingConfig { enabled: true }
        );
        assert!(remote_indexing_enabled());
        assert!(!dir.path().join(SHARED_INDEXING_CONFIG_FILE).exists());

        let disabled = SharedIndexingConfig { enabled: false };
        switch.set_config(disabled).unwrap();
        assert_eq!(switch.config(), Some(disabled));
        assert!(!remote_indexing_enabled());

        // A restart keeps it disabled, whatever the default
        set_remote_indexing_enabled(true);
        let reloaded = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(reloaded.config(), Some(disabled));
        assert!(!remote_indexing_enabled());

        reloaded
            .set_config(SharedIndexingConfig { enabled: true })
            .unwrap();
        assert!(remote_indexing_enabled());

        // Disabled by default: in the same test, as the switch is process-wide
        let dir = tempfile::Builder::new().tempdir().unwrap();

        // Never set: disabled by default in the settings, and nothing is written
        set_remote_indexing_enabled(false);
        let switch = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(switch.config(), None);
        assert_eq!(
            switch.effective_config(),
            SharedIndexingConfig { enabled: false }
        );
        assert!(!remote_indexing_enabled());
        assert!(!dir.path().join(SHARED_INDEXING_CONFIG_FILE).exists());

        // Once set, the persisted switch wins over the default
        let enabled = SharedIndexingConfig { enabled: true };
        switch.set_config(enabled).unwrap();
        set_remote_indexing_enabled(false);
        let reloaded = SharedIndexingSwitch::load(dir.path()).unwrap();
        assert_eq!(reloaded.config(), Some(enabled));
        assert!(remote_indexing_enabled());
    }
}
