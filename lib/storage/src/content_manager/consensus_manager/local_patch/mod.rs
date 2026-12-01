pub mod diff;

use self::diff::{ConsensusStateDiff, PatchReport};
use super::state_machine::Invalidation;
use super::{ConsensusManager, SnapshotData};
use crate::content_manager::CollectionContainer;
use crate::content_manager::errors::{StorageError, StorageResult};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PatchMode {
    /// Validate the diff and report changes, without applying them
    DryRun,
    Apply,
}

impl<C: CollectionContainer> ConsensusManager<C> {
    /// Change consensus state on this peer only, without going through consensus.
    ///
    /// Applies the diff to the current state, then applies the result the same way
    /// Raft snapshot application does, without touching Raft state and WAL.
    pub fn patch_consensus_state(
        &self,
        diff: ConsensusStateDiff,
        mode: PatchMode,
    ) -> StorageResult<PatchReport> {
        let _apply_guard = self.apply_lock.lock();

        let mut state = self.consensus_state_data();
        let mut report = PatchReport::default();
        diff.apply(&mut state, self.this_peer_id(), &mut report)?;

        if mode == PatchMode::DryRun {
            return Ok(report);
        }

        if report.changes.is_empty() {
            // A previous patch may have changed peer state in memory, but failed to save it.
            // Retrying it finds no changes, so save here, or the retry reports success while
            // the change is still not on disk.
            self.persistent.write().save_if_dirty()?;
            return Ok(report);
        }

        log::warn!(
            "Applying local consensus state patch: {}",
            serde_json::to_string(&report).unwrap_or_else(|err| err.to_string()),
        );

        let SnapshotData {
            collections_data,
            address_by_id,
            metadata_by_id,
            cluster_metadata,
            quota_config,
            shared_indexing,
        } = state;

        // Patch replaces applied state without updating consensus state machine.
        // Invalidate it so it rebuilds from patched state on next entry.
        self.invalidate_state_machine(Invalidation::LocalPatch);

        // From here on, a failure may leave the patch partially applied
        self.toc
            .apply_collections_snapshot(collections_data)
            .map_err(partially_applied)?;

        // Setting quota config resets exceeded quota state, so skip it if config didn't change
        if let Some(quota_config) = quota_config
            && quota_config != self.toc.quota_config()
        {
            self.toc
                .set_quota_config(quota_config)
                .map_err(partially_applied)?;
        }

        // Setting the switch persists it, which ends `enabled_by_default`, so skip it if the
        // switch didn't change
        if let Some(shared_indexing) = shared_indexing
            && Some(shared_indexing) != self.toc.shared_indexing_config()
        {
            self.toc
                .set_shared_indexing_config(shared_indexing)
                .map_err(partially_applied)?;
        }

        self.persistent
            .write()
            .update_cluster_state(address_by_id, metadata_by_id, cluster_metadata)
            .map_err(partially_applied)?;

        Ok(report)
    }
}

fn partially_applied(err: StorageError) -> StorageError {
    StorageError::service_error(format!("Patch may be partially applied: {err}"))
}

#[cfg(test)]
mod tests;
