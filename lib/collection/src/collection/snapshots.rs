use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use common::ambient::AmbientFutureExt;
use common::fs::{bulk_sync_dir, read_json, sync_parent_dir};
use common::storage_version::StorageVersion as _;
use common::tar_ext::BuilderExt;
use common::tar_unpack::tar_unpack_file;
use fs_err::File;
use segment::types::SnapshotFormat;
use segment::utils::fs::move_all;
use shard::files::PAYLOAD_INDEX_CONFIG_FILE;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::{RecoveryType, SnapshotManifest};

use super::Collection;
use crate::collection::CollectionVersion;
use crate::common::snapshot_stream::SnapshotStream;
use crate::common::snapshots_manager::SnapshotStorageManager;
use crate::config::{COLLECTION_CONFIG_FILE, CollectionConfigInternal, ShardingMethod};
use crate::operations::snapshot_ops::{SnapshotDescription, unique_snapshot_timestamp};
use crate::operations::types::{CollectionError, CollectionResult, NodeType};
use crate::shards::local_shard::LocalShard;
use crate::shards::remote_shard::RemoteShard;
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_config::{self, ShardConfig};
use crate::shards::shard_holder::recovery_guard::{RecoveryProgressHandle, ShardRecoveryGuard};
use crate::shards::shard_holder::shard_mapping::ShardKeyMapping;
use crate::shards::shard_holder::{SHARD_KEY_MAPPING_FILE, ShardHolder, shard_not_found_error};
use crate::shards::{shard_initializing_flag_path, shard_path};

impl Collection {
    pub fn get_snapshots_storage_manager(&self) -> CollectionResult<SnapshotStorageManager> {
        SnapshotStorageManager::new(&self.shared_storage_config.snapshots_config)
    }

    pub async fn list_snapshots(&self) -> CollectionResult<Vec<SnapshotDescription>> {
        let snapshot_manager = self.get_snapshots_storage_manager()?;
        snapshot_manager.list_snapshots(&self.snapshots_path).await
    }

    /// Creates a snapshot of the collection.
    ///
    /// The snapshot is created in three steps:
    /// 1. Create a temporary directory and create a snapshot of each shard in it.
    /// 2. Archive the temporary directory into a single file.
    /// 3. Move the archive to the final location.
    ///
    /// # Arguments
    ///
    /// * `global_temp_dir`: directory used to host snapshots while they are being created
    /// * `this_peer_id`: current peer id
    ///
    /// returns: Result<SnapshotDescription, CollectionError>
    pub async fn create_snapshot(
        &self,
        global_temp_dir: &Path,
        this_peer_id: PeerId,
    ) -> CollectionResult<SnapshotDescription> {
        let snapshot_name = format!(
            "{}-{this_peer_id}-{}.snapshot",
            self.name(),
            unique_snapshot_timestamp(),
        );

        // Final location of snapshot
        let snapshot_path = self.snapshots_path.join(&snapshot_name);
        log::info!("Creating collection snapshot {snapshot_name} into {snapshot_path:?}");

        // Dedicated temporary file for archiving this snapshot (deleted on drop)
        let snapshot_temp_arc_file = tempfile::Builder::new()
            .prefix(&format!("{snapshot_name}-arc-"))
            .tempfile_in(global_temp_dir)
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "failed to create temporary snapshot directory {}/{snapshot_name}-arc-XXXX: \
                     {err}",
                    global_temp_dir.display(),
                ))
            })?;

        let tar = BuilderExt::new_seekable_owned(File::create(snapshot_temp_arc_file.path())?);

        // Create snapshot of each shard
        let (shard_number, shard_key_mapping) = {
            let snapshot_temp_temp_dir = tempfile::Builder::new()
                .prefix(&format!("{snapshot_name}-temp-"))
                .tempdir_in(global_temp_dir)
                .map_err(|err| {
                    CollectionError::service_error(format!(
                        "failed to create temporary snapshot directory {}/{snapshot_name}-temp-XXXX: \
                         {err}",
                        global_temp_dir.display(),
                    ))
                })?;

            let mut futures = Vec::new();
            let metadata = {
                let shards_holder = self.shards_holder.read().await;

                // Create snapshot of each shard
                for (shard_id, replica_set) in shards_holder.get_shards() {
                    let shard_snapshot_path = shard_path(Path::new(""), shard_id);

                    // If node is listener, we can save whatever currently is in the storage
                    let save_wal = self.shared_storage_config.node_type != NodeType::Listener;
                    let future = replica_set
                        .create_snapshot(
                            snapshot_temp_temp_dir.path(),
                            tar.descend(&shard_snapshot_path)?,
                            SnapshotFormat::Regular,
                            None,
                            save_wal,
                            false,
                        )
                        .await?;
                    futures.push(future);
                }

                // Capture the shard number and shard key mapping under the same lock as the
                // shards above. Creating a shard key or resharding changes them together with the
                // shards. Reading them later could reference shards this snapshot doesn't
                // contain, which makes it impossible to restore.
                let shard_number = self.collection_config.read().await.params.shard_number;
                let shard_key_mapping = shards_holder.get_shard_key_to_ids_mapping();
                (shard_number, shard_key_mapping)
            };

            for future in futures {
                future.await.map_err(|err| {
                    CollectionError::service_error(format!("failed to create snapshot: {err}"))
                })?;
            }

            metadata
        };

        // Save collection config and version
        tar.append_data(
            CollectionVersion::current_raw().as_bytes().to_vec(),
            Path::new(common::storage_version::VERSION_FILE),
        )
        .await?;

        // Read the rest of the config after the shard data. Schema changes, such as creating a
        // named vector, update the config before they go through the WAL. The archived WAL replays
        // them on restore, so the config must not be older than it.
        let collection_config = {
            let mut collection_config = self.collection_config.read().await.clone();
            collection_config.params.shard_number = shard_number;
            collection_config.to_bytes()?
        };
        tar.append_data(collection_config, Path::new(COLLECTION_CONFIG_FILE))
            .await?;

        let shard_key_mapping = serde_json::to_vec(&shard_key_mapping).map_err(|err| {
            CollectionError::service_error(format!("failed to serialize shard key mapping: {err}"))
        })?;
        tar.append_data(shard_key_mapping, Path::new(SHARD_KEY_MAPPING_FILE))
            .await?;

        self.payload_index_schema
            .save_to_tar(&tar, Path::new(PAYLOAD_INDEX_CONFIG_FILE))
            .await?;

        tar.finish().await.map_err(|err| {
            CollectionError::service_error(format!("failed to create snapshot archive: {err}"))
        })?;

        let snapshot_manager = self.get_snapshots_storage_manager()?;
        snapshot_manager
            .store_file(snapshot_temp_arc_file.path(), snapshot_path.as_path())
            .await
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "failed to store snapshot archive to {}: {err}",
                    snapshot_temp_arc_file.path().display()
                ))
            })
    }

    /// Restore collection from snapshot
    ///
    /// This method performs blocking IO.
    pub fn restore_snapshot(
        snapshot_data: SnapshotData,
        target_dir: &Path,
        this_peer_id: PeerId,
        is_distributed: bool,
    ) -> CollectionResult<()> {
        match snapshot_data {
            SnapshotData::Packed(snapshot_path) => {
                // tar_unpack_file returns std::io::Error on a malformed or empty
                // archive. The blanket `From<std::io::Error> for CollectionError`
                // wraps that as `File IO error: ...` and maps to service_error
                // (HTTP 500). The upload endpoint is a client input surface:
                // a malformed archive is a 4xx, not a server fault. Map the
                // decode failure to `bad_input` so the API returns a controlled
                // 400. Part of issue #10553 (the malformed-archive half; the
                // empty-archive path leak is closed by the missing-config check
                // below).
                tar_unpack_file(&snapshot_path, target_dir).map_err(map_tar_unpack_error)?;
                snapshot_path.close()?;
            }
            SnapshotData::Unpacked(snapshot_dir) => {
                // already unpacked snapshot, validate files and move to target dir
                let snapshot_dir_path = snapshot_dir.path();
                move_all(snapshot_dir_path, target_dir)?;
            }
        }

        // A snapshot without a collection config is a malformed archive. Reject it
        // explicitly: the raw IO error from `load` would embed the server-side
        // temporary path in the API response.
        if !CollectionConfigInternal::check(target_dir) {
            return Err(CollectionError::bad_input(
                "Snapshot archive does not contain a collection config",
            ));
        }

        let config = CollectionConfigInternal::load(target_dir)?;
        config.validate_and_warn();
        let configured_shards = config.params.shard_number.get();

        let shard_ids_list: Vec<_> = match config.params.sharding_method.unwrap_or_default() {
            ShardingMethod::Auto => (0..configured_shards).collect(),
            ShardingMethod::Custom => {
                // Load shard mapping from disk
                let mapping_path = target_dir.join(SHARD_KEY_MAPPING_FILE);
                debug_assert!(
                    mapping_path.exists(),
                    "Shard mapping file must exist once custom sharding is used"
                );
                if !mapping_path.exists() {
                    Vec::new()
                } else {
                    let shard_key_mapping: ShardKeyMapping = read_json(&mapping_path)?;
                    shard_key_mapping.shard_ids()
                }
            }
        };

        // Check that all shard ids are unique
        debug_assert_eq!(
            shard_ids_list.len(),
            shard_ids_list.iter().collect::<HashSet<_>>().len(),
            "Shard mapping must contain all shards",
        );

        // Restoring validates untrusted snapshot data. Mark shards as initializing until they are
        // restored, validated and synced to disk, so they load as dirty if we are interrupted. The
        // target may be in the collections directory, e.g. when recovering a snapshot on startup.
        let shard_flags = shard_ids_list
            .iter()
            .map(|&shard_id| shard_initializing_flag_path(target_dir, shard_id))
            .collect::<Vec<_>>();
        for shard_flag in &shard_flags {
            File::create(shard_flag)?.sync_all()?;
            sync_parent_dir(shard_flag)?;
        }

        for shard_id in shard_ids_list {
            let shard_path = shard_path(target_dir, shard_id);
            let shard_config_opt = ShardConfig::load(&shard_path)?;
            if let Some(shard_config) = shard_config_opt {
                match shard_config.r#type {
                    shard_config::ShardType::Local => LocalShard::restore_snapshot(&shard_path)?,
                    shard_config::ShardType::Remote { .. } => {
                        RemoteShard::restore_snapshot(&shard_path)
                    }
                    shard_config::ShardType::Temporary => {}
                    shard_config::ShardType::ReplicaSet => ShardReplicaSet::restore_snapshot(
                        &shard_path,
                        this_peer_id,
                        is_distributed,
                    )?,
                }
            } else {
                return Err(CollectionError::service_error(format!(
                    "Can't read shard config at {}",
                    shard_path.display()
                )));
            }
        }

        bulk_sync_dir(target_dir)?;
        for shard_flag in &shard_flags {
            fs_err::remove_file(shard_flag)?;
            sync_parent_dir(shard_flag)?;
        }

        Ok(())
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    pub async fn recover_local_shard_from(
        &self,
        snapshot_shard_path: &Path,
        recovery_type: RecoveryType,
        shard_id: ShardId,
        cancel: cancel::CancellationToken,
    ) -> CollectionResult<bool> {
        // TODO:
        //   Check that shard snapshot is compatible with the collection
        //   (see `VectorsConfig::check_compatible_with_segment_config`)

        // `ShardHolder::recover_local_shard_from` is *not* cancel safe
        // (see `ShardReplicaSet::restore_local_replica_from`)
        let res = self
            .shards_holder
            .read()
            .await
            .recover_local_shard_from(
                snapshot_shard_path,
                recovery_type,
                &self.path,
                shard_id,
                cancel,
            )
            .await?;

        Ok(res)
    }

    pub async fn list_shard_snapshots(
        &self,
        shard_id: ShardId,
    ) -> CollectionResult<Vec<SnapshotDescription>> {
        self.shards_holder
            .read()
            .await
            .list_shard_snapshots(&self.snapshots_path, shard_id)
            .await
    }

    pub async fn create_shard_snapshot(
        &self,
        shard_id: ShardId,
        temp_dir: &Path,
    ) -> CollectionResult<SnapshotDescription> {
        // Snapshot setup can wait for update-queue capacity. Clone the shard so that
        // this wait does not hold the shard holder read lock and block holder writers.
        let shard = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        let snapshot_creator = ShardHolder::create_shard_snapshot(
            &shard,
            &self.snapshots_path,
            self.name(),
            shard_id,
            temp_dir,
        )
        .await?;
        snapshot_creator.await
    }

    pub async fn stream_shard_snapshot(
        &self,
        shard_id: ShardId,
        manifest: Option<SnapshotManifest>,
        temp_dir: &Path,
    ) -> CollectionResult<SnapshotStream> {
        // Streaming uses the same snapshot setup and must not hold the holder lock
        // while waiting for update-queue capacity.
        let shard = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        ShardHolder::stream_shard_snapshot(shard, self.name(), shard_id, manifest, temp_dir).await
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    #[expect(clippy::too_many_arguments)]
    pub async fn restore_shard_snapshot(
        &self,
        shard_id: ShardId,
        snapshot_data: SnapshotData,
        recovery_type: RecoveryType,
        this_peer_id: PeerId,
        is_distributed: bool,
        temp_dir: &Path,
        recovery_progress: Option<RecoveryProgressHandle>,
        cancel: cancel::CancellationToken,
    ) -> CollectionResult<impl Future<Output = CollectionResult<()>> + 'static> {
        let replica_set = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        let snapshot_temp_dir = ShardHolder::prepare_shard_snapshot(
            snapshot_data,
            self.name(),
            shard_id,
            this_peer_id,
            is_distributed,
            temp_dir,
            recovery_progress.as_ref(),
            cancel.clone(),
        )
        .await?;

        // Acquire the shard holder lock, check that the replica set was not removed or
        // replaced during snapshot preparation, and hold the lock until the snapshot is
        // recovered so the shard cannot be replaced or removed
        let shard_holder = self.shards_holder.clone().read_owned().await;

        // Check that the replica set is unchanged
        let current_replica_set = shard_holder
            .get_shard(shard_id)
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        if !Arc::ptr_eq(&replica_set, current_replica_set) {
            return Err(CollectionError::bad_request(format!(
                "Shard {shard_id} was replaced during snapshot preparation"
            )));
        }

        // `ShardHolder::restore_shard_snapshot` is *not* cancel-safe,
        // it must be spawned onto runtime
        let collection_path = self.path.clone();
        let restore = self.update_runtime.spawn(
            async move {
                shard_holder
                    .restore_shard_snapshot(
                        snapshot_temp_dir.path(),
                        recovery_type,
                        &collection_path,
                        shard_id,
                        recovery_progress,
                        cancel,
                    )
                    .await
            }
            .in_current_ambient(),
        );

        // Flatten nested `Result<Result<()>>` into `Result<()>`
        let restore = async move {
            restore.await.map_err(CollectionError::from)??;
            Ok(())
        };

        Ok(restore)
    }

    pub async fn assert_shard_exists(&self, shard_id: ShardId) -> CollectionResult<()> {
        self.shards_holder
            .read()
            .await
            .assert_shard_exists(shard_id)
    }

    /// Start a snapshot recovery of `shard_id`, waiting for one already in progress to
    /// finish.
    ///
    /// The returned guard holds the shard's recovery lock and must be held for the whole
    /// recovery - clear, download and restore. See [`ShardRecoveryGuard`].
    pub async fn start_shard_recovery(
        &self,
        shard_id: ShardId,
    ) -> CollectionResult<ShardRecoveryGuard> {
        // Release the shard holder before awaiting: the lock is held for the length of a
        // snapshot download, which would stall the whole collection.
        let replica_set = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        let recovery_lock = replica_set.take_snapshot_recovery_lock().await;

        Ok(self
            .shards_holder
            .read()
            .await
            .start_shard_recovery(shard_id, recovery_lock))
    }

    /// Drop the local shard and clear its on-disk data, before a shard snapshot
    /// transfer downloads a replacement snapshot. See
    /// [`ShardReplicaSet::clear_local_for_snapshot_recovery`] for details and safety
    /// constraints.
    ///
    /// A shard transfer into this shard must be registered, from `from_peer_id` if that is given.
    /// This is destructive, so a sender that drives a transfer consensus has since aborted must
    /// not get to wipe a replica that another transfer is populating. Senders running an older
    /// version don't identify themselves, they are only held to *some* transfer being registered.
    pub async fn clear_local_shard_for_snapshot_recovery(
        &self,
        shard_id: ShardId,
        from_peer_id: Option<PeerId>,
    ) -> CollectionResult<()> {
        let shard_holder = self.shards_holder.read().await;

        let transfers =
            shard_holder.get_transfers(|transfer| transfer.is_target(self.this_peer_id, shard_id));

        let is_registered = if let Some(from_peer_id) = from_peer_id {
            transfers
                .iter()
                .any(|transfer| transfer.from == from_peer_id)
        } else {
            !transfers.is_empty()
        };

        if !is_registered {
            let from = match from_peer_id {
                Some(from_peer_id) => format!("from peer {from_peer_id}"),
                None => "from any peer".into(),
            };

            return Err(CollectionError::bad_request(format!(
                "Refusing to clear shard {shard_id} for snapshot recovery: \
                 there is no registered transfer {from}",
            )));
        }

        shard_holder
            .get_shard(shard_id)
            .ok_or_else(|| shard_not_found_error(shard_id))?
            .clear_local_for_snapshot_recovery(&self.path)
            .await
    }

    pub async fn try_take_partial_snapshot_recovery_lock(
        &self,
        shard_id: ShardId,
        recovery_type: RecoveryType,
    ) -> CollectionResult<Option<tokio::sync::OwnedRwLockWriteGuard<()>>> {
        self.shards_holder
            .read()
            .await
            .try_take_partial_snapshot_recovery_lock(shard_id, recovery_type)
    }

    pub async fn get_partial_snapshot_manifest(
        &self,
        shard_id: ShardId,
    ) -> CollectionResult<SnapshotManifest> {
        self.shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .ok_or_else(|| shard_not_found_error(shard_id))?
            .get_partial_snapshot_manifest()
            .await
    }
}

/// Map a `tar_unpack_file` `std::io::Error` to `CollectionError::bad_input`.
/// Used at the upload/recover boundary so a malformed or empty uploaded archive
/// produces a controlled 400 instead of an HTTP 500 with a "File IO error: ..."
/// prefix that would otherwise carry the server-side path through the blanket
/// `From<std::io::Error> for CollectionError` impl. See issue #10553.
fn map_tar_unpack_error(err: std::io::Error) -> CollectionError {
    CollectionError::bad_input(format!(
        "Snapshot archive is not a valid tar archive: {err}"
    ))
}

#[cfg(test)]
mod map_tar_unpack_error_tests {
    use std::io;

    use crate::operations::types::CollectionError;

    use super::map_tar_unpack_error;

    /// Regression for issue #10553 (malformed-archive half): a malformed
    /// uploaded snapshot must produce a controlled 400 via `bad_input`,
    /// not the HTTP 500 with a "File IO error: ..." prefix that the blanket
    /// `From<std::io::Error> for CollectionError` impl would otherwise
    /// produce. The error message must NOT contain "File IO error: " (the
    /// blanket impl's prefix) because that carries server-side paths
    /// through to the client.
    #[test]
    fn test_map_tar_unpack_error_returns_bad_input() {
        let err = io::Error::new(io::ErrorKind::InvalidData, "garbage archive header");
        let mapped = map_tar_unpack_error(err);
        let message = match &mapped {
            CollectionError::BadInput { description } => description.clone(),
            other => panic!("expected BadInput, got {other:?}"),
        };
        assert!(message.starts_with("Snapshot archive is not a valid tar archive"));
        assert!(!message.contains("File IO error: "));
    }
}
