use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::fs::safe_delete_with_suffix;
use common::save_on_disk::{self, SaveOnDisk};
use common::tar_ext;
use fs_err::tokio as tokio_fs;
use segment::types::SnapshotFormat;
use shard::snapshots::snapshot_manifest::{RecoveryType, SnapshotManifest};
use shard::snapshots::snapshot_utils::{SnapshotMergePlan, SnapshotUtils};

use super::{REPLICA_STATE_FILE, ShardReplicaSet};
use crate::common::file_utils::{move_dir, move_file};
use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::dummy_shard::DummyShard;
use crate::shards::local_shard::LocalShard;
use crate::shards::replica_set::replica_set_state::ReplicaSetState;
use crate::shards::shard::{PeerId, Shard};
use crate::shards::shard_config::ShardConfig;
use crate::shards::shard_holder::cleanup_marker::{read_marker, snapshot_marker};
use crate::shards::shard_trait::ShardOperation as _;
use crate::shards::{remove_shard_initializing_flag, shard_initializing_flag_path};

#[cfg(test)]
type RestoreLocalReplicaBeforeFlagHook = (
    std::path::PathBuf,
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(test)]
static RESTORE_LOCAL_REPLICA_BEFORE_FLAG_HOOK: std::sync::Mutex<
    Option<RestoreLocalReplicaBeforeFlagHook>,
> = std::sync::Mutex::new(None);

impl ShardReplicaSet {
    pub async fn create_snapshot(
        &self,
        temp_path: &Path,
        tar: tar_ext::BuilderExt,
        format: SnapshotFormat,
        manifest: Option<SnapshotManifest>,
        save_wal: bool,
        require_local: bool,
    ) -> CollectionResult<impl Future<Output = CollectionResult<()>> + use<>> {
        // Track concurrent `create_partial_snapshot` requests, so that cluster manager can load-balance them
        let partial_snapshot_create_request_guard = if manifest.is_some() {
            Some(self.partial_snapshot_meta.track_create_snapshot_request())
        } else {
            None
        };

        let temp_path = temp_path.to_path_buf();

        let local_read = self.local.read().await;

        // Capture replica state under the same read guard used to create the snapshot.
        // `remove_local` clears `is_local` before it takes the local write lock, so the
        // captured state always matches the local shard snapshotted below.
        let replica_state = self.replica_state.read().clone();

        // Check under the same read guard, so the local shard can't be removed between
        // the check and snapshot setup
        let has_local = replica_state.is_local
            && match &*local_read {
                Some(Shard::Local(_) | Shard::Dummy(_) | Shard::QueueProxy(_)) => true,
                Some(Shard::ForwardProxy(_)) | None => false,
            };

        if require_local && !has_local {
            return Err(CollectionError::bad_input(format!(
                "Shard {} is not a local or queue proxy shard",
                self.shard_id,
            )));
        }

        let replica_state_bytes = serde_json::to_vec(&replica_state).map_err(|err| {
            CollectionError::service_error(format!(
                "Failed to serialize replica state of shard {}: {err}",
                self.shard_id,
            ))
        })?;

        // Carry the cleanup marker, the archived data holds the stray points it stands for. Check
        // before the data is archived: a cleanup may remove the marker before its deletes reach
        // the archive. Once archived, check whether the shard was marked meanwhile: the data may
        // hold copies whose marker a cleanup already removed again.
        //
        // A stray point check in progress counts as a marker too: its write may put points outside
        // the hash ring into the archive before the check deletes them. A check that starts while
        // the data is archived counts a mark. It raises `stray_checks` before it counts the mark,
        // so if `marks_before` already includes that mark, the load below sees the check.
        let marks_before = self.cleanup_marks.load(Ordering::Acquire);
        let (cleanup_marker, recheck_marks) = match &*local_read {
            Some(Shard::Local(_) | Shard::ForwardProxy(_) | Shard::QueueProxy(_))
                if replica_state.is_local =>
            {
                let stray_checks = self.stray_checks.load(Ordering::Acquire);
                if read_marker(&self.shard_path).is_some() || stray_checks > 0 {
                    (Some(snapshot_marker()?), None)
                } else {
                    (None, Some(self.cleanup_marks.clone()))
                }
            }
            Some(_) | None => (None, None),
        };

        // Don't archive local data the captured replica state doesn't claim,
        // restore would skip it anyway
        let maybe_local_snapshot_future = match &*local_read {
            Some(local) if replica_state.is_local => Some(
                local
                    .get_snapshot_creator(&temp_path, &tar, format, manifest, save_wal)
                    .await?,
            ),
            Some(_) | None => None,
        };

        drop(local_read);

        let future = async move {
            let _partial_snapshot_create_request_guard = partial_snapshot_create_request_guard;

            if let Some(local_snapshot_future) = maybe_local_snapshot_future {
                local_snapshot_future.await?;
            }

            let marked_meanwhile =
                recheck_marks.is_some_and(|marks| marks.load(Ordering::Acquire) != marks_before);
            let cleanup_marker = match cleanup_marker {
                Some(marker) => Some(marker),
                None if marked_meanwhile => Some(snapshot_marker()?),
                None => None,
            };
            if let Some((marker, marker_path)) = cleanup_marker {
                tar.append_data(marker, marker_path).await?;
            }

            tar.append_data(replica_state_bytes, Path::new(REPLICA_STATE_FILE))
                .await?;

            let shard_config = ShardConfig::new_replica_set();
            shard_config.save_to_tar(&tar).await?;
            Ok(())
        };

        Ok(future)
    }

    pub fn try_take_partial_snapshot_recovery_lock(
        &self,
    ) -> CollectionResult<tokio::sync::OwnedRwLockWriteGuard<()>> {
        self.partial_snapshot_meta.try_take_recovery_lock()
    }

    /// Exclusive access to full snapshot recovery of this shard, waiting for one in
    /// progress to finish. Waiters are served in arrival order.
    ///
    /// Must be held across the whole recovery - clear, download and restore - each of
    /// which is destructive on its own. While held, no other recovery of this shard can
    /// make progress, so the recovery that reports success is the last one to touch the
    /// shard and cannot be rolled back by one that is still in flight.
    ///
    /// Callers go through [`Collection::start_shard_recovery`], which folds this into the
    /// [`ShardRecoveryGuard`] rather than leaving it to be held separately.
    ///
    /// [`Collection::start_shard_recovery`]: crate::collection::Collection::start_shard_recovery
    /// [`ShardRecoveryGuard`]: crate::shards::shard_holder::recovery_guard::ShardRecoveryGuard
    pub(crate) async fn take_snapshot_recovery_lock(&self) -> tokio::sync::OwnedMutexGuard<()> {
        if let Ok(recovery_lock) = Arc::clone(&self.snapshot_recovery_lock).try_lock_owned() {
            return recovery_lock;
        }

        log::warn!(
            "Snapshot recovery of shard {}:{} is waiting for a recovery of the same shard \
             that is already in progress",
            self.collection_id,
            self.shard_id,
        );

        let waiting_since = std::time::Instant::now();
        let recovery_lock = Arc::clone(&self.snapshot_recovery_lock).lock_owned().await;

        log::info!(
            "Snapshot recovery of shard {}:{} waited {:.1}s for the previous recovery to finish",
            self.collection_id,
            self.shard_id,
            waiting_since.elapsed().as_secs_f32(),
        );

        recovery_lock
    }

    pub fn restore_snapshot(
        snapshot_path: &Path,
        this_peer_id: PeerId,
        is_distributed: bool,
    ) -> CollectionResult<()> {
        // A snapshot is untrusted, a malformed replica state is bad input
        let replica_state: SaveOnDisk<ReplicaSetState> = SaveOnDisk::load_or_init_default(
            snapshot_path.join(REPLICA_STATE_FILE),
        )
        .map_err(|err| match err {
            save_on_disk::Error::JsonError(err) => {
                CollectionError::bad_input(format!("Snapshot replica state is invalid: {err}"))
            }
            save_on_disk::Error::AtomicWrite(_)
            | save_on_disk::Error::IoError(_)
            | save_on_disk::Error::FromClosure(_) => CollectionError::from(err),
        })?;

        // If this shard have local data
        let is_snapshot_local = replica_state.read().is_local;

        if !is_distributed && !is_snapshot_local {
            return Err(CollectionError::service_error(format!(
                "Can't restore snapshot in local mode with missing data at shard: {}",
                snapshot_path.display()
            )));
        }

        replica_state.write(|state| {
            state.switch_peer_id(this_peer_id);
            if !is_distributed {
                state.force_local_active()
            }
        })?;

        if replica_state.read().is_local {
            LocalShard::restore_snapshot(snapshot_path)?;
        }
        Ok(())
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    pub async fn restore_local_replica_from(
        &self,
        replica_path: &Path,
        recovery_type: RecoveryType,
        collection_path: &Path,
        cancel: cancel::CancellationToken,
    ) -> CollectionResult<bool> {
        // Replacing the local shard and `restore` task have to be executed as a single transaction

        if !LocalShard::check_data(replica_path) {
            return Ok(false);
        }

        let snapshot_manifest =
            SnapshotManifest::load_from_snapshot(replica_path, Some(recovery_type))?;

        // TODO:
        //   Check that shard snapshot is compatible with the collection
        //   (see `VectorsConfig::check_compatible_with_segment_config`)

        let _partial_snapshot_search_lock = match recovery_type {
            RecoveryType::Full => None,
            RecoveryType::Partial => {
                let search_lock = self.partial_snapshot_meta.take_search_write_lock().await;

                // Staging delay: hold the search lock longer, so tests can observe searches being
                // rejected during partial snapshot recovery
                #[cfg(feature = "staging")]
                {
                    let delay_secs: f64 =
                        std::env::var("QDRANT__STAGING__PARTIAL_SNAPSHOT_RECOVERY_DELAY")
                            .ok()
                            .and_then(|str| str.parse().ok())
                            .unwrap_or(0.0);

                    if delay_secs > 0.0 {
                        log::debug!(
                            "Staging: Delaying partial snapshot recovery for {delay_secs}s"
                        );
                        tokio::time::sleep(std::time::Duration::from_secs_f64(delay_secs)).await;
                        log::debug!("Staging: Delay complete, recovering partial snapshot");
                    }
                }

                Some(search_lock)
            }
        };

        let mut local = cancel::future::cancel_on_token(cancel.clone(), self.local.write()).await?;

        // Collect the local manifest before replacing the local shard with a dummy,
        // so that if it fails, the local shard is left as is
        let local_manifest = match local.as_ref() {
            Some(_) if snapshot_manifest.is_empty() => None,

            Some(shard) => {
                let local_manifest = shard.snapshot_manifest().await.map_err(|err| {
                    CollectionError::service_error(format!(
                        "failed to restore partial shard snapshot for shard {}:{}: \
                         failed to collect snapshot manifest: \
                         {err}",
                        self.collection_id, self.shard_id,
                    ))
                })?;

                local_manifest.validate().map_err(|err| {
                    CollectionError::service_error(format!(
                        "failed to restore partial shard snapshot for shard {}:{}: \
                         local shard produces invalid snapshot manifest: \
                         {err}",
                        self.collection_id, self.shard_id,
                    ))
                })?;

                Some(local_manifest)
            }

            None => None,
        };

        let shard_flag = shard_initializing_flag_path(collection_path, self.shard_id);

        #[cfg(test)]
        wait_restore_local_replica_before_flag_hook_for_test(&shard_flag).await;

        if cancel.is_cancelled() {
            return Err(CollectionError::from(cancel::Error::Cancelled));
        }

        // Replace the local shard with a dummy placeholder while the snapshot is recovered,
        // and create the shard initializing flag.
        //
        // If recovery fails, is cancelled or the node crashes, `local` is never left as `None`,
        // and a crash is detected on restart, so the shard can be recovered.
        //
        // The flag is removed and the dummy is replaced after the snapshot is restored.
        self.replace_local_with_dummy(&mut local, collection_path, "Local shard is being restored")
            .await?;

        // Try to restore local replica from specified shard snapshot directory
        let restore = async {
            if let Some(local_manifest) = local_manifest {
                let merge_plan = SnapshotUtils::partial_snapshot_merge_plan(
                    &self.shard_path,
                    &local_manifest,
                    replica_path,
                    &snapshot_manifest,
                );

                let SnapshotMergePlan {
                    move_files,
                    replace_directories,
                    merge_directories,
                    delete_files,
                    delete_directories,
                } = merge_plan;

                // Clean up files and directories according to merge plan
                for path in delete_files {
                    if !path.exists() {
                        continue;
                    }
                    log::debug!("Deleting file {}", path.display());
                    tokio_fs::remove_file(&path).await?;
                }

                for path in delete_directories {
                    if !path.exists() {
                        continue;
                    }
                    log::debug!("Deleting directory {}", path.display());
                    tokio::task::spawn_blocking({
                        let path = path.clone();
                        move || safe_delete_with_suffix(&path)
                    })
                    .await??;
                }

                // Execute merge plan
                for (from, to) in move_files {
                    log::debug!("Moving file from {} to {}", from.display(), to.display());
                    move_file(&from, &to).await?;
                }

                for (from, to) in replace_directories {
                    log::debug!(
                        "Replacing directory {} with {}",
                        to.display(),
                        from.display()
                    );
                    if to.exists() {
                        tokio::task::spawn_blocking({
                            let to = to.clone();
                            move || safe_delete_with_suffix(&to)
                        })
                        .await??;
                    }
                    move_dir(from, to).await?;
                }

                for (from, to) in merge_directories {
                    log::debug!(
                        "Merging directory from {} to {}",
                        from.display(),
                        to.display()
                    );
                    move_dir(from, to).await?;
                }
            } else {
                // Remove shard data but not configuration files
                LocalShard::clear(&self.shard_path).await?;
                LocalShard::move_data(replica_path, &self.shard_path).await?;
            }

            let new_local = LocalShard::load(
                self.shard_id,
                self.collection_id.clone(),
                &self.shard_path,
                self.collection_config.clone(),
                self.optimizers_config.clone(),
                self.shared_storage_config.clone(),
                self.payload_index_schema.clone(),
                recovery_type.is_full(),
                recovery_type.persisted_proxy_changes(),
                self.update_runtime.clone(),
                self.search_runtime.clone(),
                self.optimizer_resource_budget.clone(),
            )
            .await?;

            // Local shard was loaded successfully, sync shard data to disk and remove
            // the shard initializing flag.
            //
            // We should remove the flag before replacing the dummy with the new local shard,
            // so we do not leave the flag next to a valid local shard and load a dummy on restart.
            let res = remove_shard_initializing_flag(&shard_flag, Some(&self.shard_path)).await;

            if let Err(err) = res {
                new_local.stop_gracefully().await;
                return Err(err);
            }

            Ok(new_local)
        };

        match restore.await {
            Ok(new_local) => {
                match recovery_type {
                    // The snapshot may hold unoptimized or deferred points. Loading does not
                    // trigger the optimizers, so without this the shard stays grey until the
                    // next write.
                    RecoveryType::Full => new_local.trigger_optimizers(),
                    // Partial snapshots are recovered by read replicas, which must not mutate
                    // their segments, so don't start optimizations on them.
                    RecoveryType::Partial => {}
                }
                local.replace(Shard::Local(new_local));

                if recovery_type.is_partial() {
                    self.partial_snapshot_meta.snapshot_recovered();
                }

                Ok(true)
            }

            Err(restore_err) => {
                // Initialize "dummy" replica
                local.replace(Shard::Dummy(DummyShard::new(
                    "Failed to restore local replica",
                )));

                // Mark local replica as Dead since it's dummy and dirty
                self.add_locally_disabled(None, self.this_peer_id(), None);

                // Remove inner shard data but keep the shard folder with its configuration files.
                // This way the shard can be read on startup and the user can decide what to do next.
                match LocalShard::clear(&self.shard_path).await {
                    Ok(()) => Err(restore_err),

                    Err(cleanup_err) => {
                        log::error!(
                            "Failed to cleanup shard {} directory ({}) after restore failed: \
                             {cleanup_err}",
                            self.shard_id,
                            self.shard_path.display(),
                        );

                        // TODO: Contextualize `restore_err` with `cleanup_err` details!?
                        Err(restore_err)
                    }
                }
            }
        }
    }

    /// Replace the in-memory local shard (if any) with a dummy and remove its on-disk
    /// data files.
    ///
    /// Used by shard snapshot transfers to free disk space before the receiving node
    /// downloads the new snapshot, avoiding having both the old data and the incoming
    /// snapshot on disk at the same time. The configuration files and replica state
    /// are preserved, so the shard directory remains a valid (empty) shard.
    ///
    /// A dummy shard is left in place of the real one so that APIs still report a local
    /// shard while the data is being cleared and recovered, rather than reporting none.
    /// The subsequent `restore_local_replica_from` call drops this dummy and installs
    /// the recovered shard.
    ///
    /// Only safe to call while the shard is in a state that prevents user requests
    /// (`PartialSnapshot` during a shard transfer). Do NOT call this from a
    /// user-triggered URL recovery path, where the shard may still be serving queries.
    ///
    /// Writes the shard initializing flag before clearing, so that a crash between
    /// here and the end of the subsequent `restore_local_replica_from` call causes
    /// the shard to be loaded as a dummy on startup and re-recovered.
    pub async fn clear_local_for_snapshot_recovery(
        &self,
        collection_path: &Path,
    ) -> CollectionResult<()> {
        // Callers must only invoke this while the shard is in a state that cannot
        // be a source of truth (e.g. `PartialSnapshot` during a shard transfer).
        // Clearing a source-of-truth replica would silently drop data that may
        // still be serving queries.
        if self
            .peer_state(self.this_peer_id())
            .is_some_and(|s| s.can_be_source_of_truth())
        {
            return Err(CollectionError::service_error(format!(
                "clear_local_for_snapshot_recovery called on a peer that can be source-of-truth {}:{}",
                self.collection_id, self.shard_id,
            )));
        }

        let mut local = self.local.write().await;

        // Replace the local shard with a dummy placeholder while the shard data is cleared
        // and the replacement snapshot is recovered, and create the shard initializing flag.
        //
        // APIs keep reporting a local shard while the dummy is installed, and a crash during
        // or after clearing is detected on restart, so the shard can be recovered.
        //
        // The flag is removed and the dummy is replaced after the snapshot is restored
        // by `restore_local_replica_from`.
        self.replace_local_with_dummy(
            &mut local,
            collection_path,
            "Local shard is being cleared for snapshot recovery",
        )
        .await?;

        LocalShard::clear(&self.shard_path).await?;
        Ok(())
    }

    pub async fn get_partial_snapshot_manifest(&self) -> CollectionResult<SnapshotManifest> {
        self.local
            .read()
            .await
            .as_ref()
            .ok_or_else(|| {
                CollectionError::not_found(format!(
                    "local shard {}:{} does not exist on peer {}",
                    self.collection_id,
                    self.shard_id,
                    self.this_peer_id(),
                ))
            })?
            .snapshot_manifest()
            .await
    }
}

#[cfg(test)]
async fn wait_restore_local_replica_before_flag_hook_for_test(shard_flag: &Path) {
    let hook = {
        let mut hook = RESTORE_LOCAL_REPLICA_BEFORE_FLAG_HOOK.lock().unwrap();
        if hook
            .as_ref()
            .is_some_and(|(expected_shard_flag, _, _)| expected_shard_flag.as_path() == shard_flag)
        {
            hook.take()
        } else {
            None
        }
    };

    if let Some((_expected_shard_flag, reached, release)) = hook {
        let _ = reached.send(());
        let _ = release.await;
    }
}

#[cfg(test)]
mod tests;
