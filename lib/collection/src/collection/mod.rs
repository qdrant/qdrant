mod clean;
mod collection_ops;
pub mod distance_matrix;
mod exact_facet;
mod facet;
pub mod mmr;
pub mod payload_index_schema;
mod point_ops;
pub mod query;
mod resharding;
mod scale_down_cleaner;
mod search;
mod shard_transfer;
mod sharding_keys;
mod snapshots;
mod state_management;
mod telemetry;
mod transfer_source;
pub mod vector_name_schema;

use std::collections::HashMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use clean::ShardCleanTasks;
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::storage_version::StorageVersion;
use common::universal_io::MmapFs;
use scale_down_cleaner::MarkerCleanupOwner;
use segment::types::{SeqNumberType, ShardKey};
use semver::Version;
use shard::operations::optimization::{OptimizationsRequestOptions, OptimizationsResponse};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, RwLock};

pub use self::resharding::AbortReshardingScope;
pub use crate::collection::collection_ops::ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION;
use crate::collection::payload_index_schema::PayloadIndexSchema;
use crate::collection::transfer_source::TransferSource;
use crate::collection_state::{ShardInfo, State};
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::common::collection_size_stats::{
    CollectionSizeAtomicStats, CollectionSizeStats, CollectionSizeStatsCache,
};
use crate::common::is_ready::IsReady;
use crate::config::{CollectionConfigInternal, ShardingMethod};
use crate::operations::OperationWithClockTag;
use crate::operations::config_diff::{DiffConfig, OptimizersConfigDiff};
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{CollectionError, CollectionResult, NodeType, OptimizersStatus};
use crate::optimizers_builder::OptimizersConfig;
use crate::orphan_points::OrphanPoints;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::local_shard::clock_map::RecoveryPoint;
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::replica_set::replica_set_state::ReplicaState::{
    Active, Dead, Initializing, Listener,
};
use crate::shards::replica_set::{ChangePeerFromState, ChangePeerState, ShardReplicaSet};
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_holder::shard_mapping::ShardKeyMapping;
use crate::shards::shard_holder::{ShardHolder, SharedShardHolder, shard_not_found_error};
use crate::shards::transfer::helpers::check_transfer_conflicts_strict;
use crate::shards::transfer::transfer_tasks_pool::{TaskResult, TransferTasksPool};
use crate::shards::transfer::{ShardTransfer, ShardTransferMethod};
use crate::shards::{CollectionId, replica_set};
use crate::telemetry::CollectionsAggregatedTelemetry;

/// Collection's data is split into several shards.
pub struct Collection {
    pub(crate) id: CollectionId,
    pub(crate) shards_holder: SharedShardHolder,
    pub(crate) collection_config: Arc<RwLock<CollectionConfigInternal>>,
    pub(crate) shared_storage_config: Arc<SharedStorageConfig>,
    payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    optimizers_overwrite: Option<OptimizersConfigDiff>,
    this_peer_id: PeerId,
    path: PathBuf,
    snapshots_path: PathBuf,
    channel_service: ChannelService,
    transfer_tasks: Mutex<TransferTasksPool>,
    request_shard_transfer_cb: RequestShardTransfer,
    notify_peer_failure_cb: ChangePeerFromState,
    abort_shard_transfer_cb: replica_set::AbortShardTransfer,
    init_time: Duration,
    // One-way boolean flag that is set to true when the collection is fully initialized
    // i.e. all shards are activated for the first time.
    is_initialized: Arc<IsReady>,
    // Update runtime handle.
    update_runtime: Handle,
    // Search runtime handle, wrapped to adapt its effective blocking concurrency.
    search_runtime: AdaptiveSearchHandle,
    optimizer_resource_budget: ResourceBudget,
    // Cached statistics of collection size, may be outdated.
    collection_stats_cache: CollectionSizeStatsCache,
    // Background tasks to clean shards
    shard_clean_tasks: ShardCleanTasks,
    // Cleans shards marked by an aborted scale-down when triggered, see `scale_down_cleaner`
    marker_cleanup: MarkerCleanupOwner,
    // Coordinates background optimizer recreation: at most one runs at a time, and requests that
    // arrive while one is running are coalesced into a single re-run.
    recreate_optimizers_state: Arc<RecreateOptimizersState>,
}

pub type RequestShardTransfer = Arc<dyn Fn(ShardTransfer) + Send + Sync>;

pub type OnTransferFailure = Arc<dyn Fn(ShardTransfer, CollectionId, &str) + Send + Sync>;
pub type OnTransferSuccess = Arc<dyn Fn(ShardTransfer, CollectionId) + Send + Sync>;

impl Collection {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        name: CollectionId,
        this_peer_id: PeerId,
        path: &Path,
        snapshots_path: &Path,
        collection_config: &CollectionConfigInternal,
        shared_storage_config: Arc<SharedStorageConfig>,
        shard_distribution: CollectionShardDistribution,
        shard_key_mapping: Option<ShardKeyMapping>,
        channel_service: ChannelService,
        on_replica_failure: ChangePeerFromState,
        request_shard_transfer: RequestShardTransfer,
        abort_shard_transfer: replica_set::AbortShardTransfer,
        search_runtime: Option<AdaptiveSearchHandle>,
        update_runtime: Option<Handle>,
        optimizer_resource_budget: ResourceBudget,
        optimizers_overwrite: Option<OptimizersConfigDiff>,
    ) -> CollectionResult<Self> {
        let start_time = std::time::Instant::now();

        let sharding_method = collection_config.params.sharding_method.unwrap_or_default();
        let mut shard_holder = ShardHolder::new(path, sharding_method)?;
        shard_holder.set_shard_key_mappings(shard_key_mapping.clone().unwrap_or_default())?;

        let payload_index_schema = Arc::new(Self::load_payload_index_schema(path)?);

        let shared_collection_config = Arc::new(RwLock::new(collection_config.clone()));
        for (shard_id, mut peers) in shard_distribution.shards {
            let is_local = peers.remove(&this_peer_id);

            let mut effective_optimizers_config = collection_config.optimizer_config.clone();
            if let Some(optimizers_overwrite) = optimizers_overwrite.clone() {
                effective_optimizers_config =
                    effective_optimizers_config.update(&optimizers_overwrite);
            }

            let shard_key = shard_key_mapping
                .as_ref()
                .and_then(|mapping| mapping.shard_key(shard_id));
            let replica_set = ShardReplicaSet::build(
                shard_id,
                shard_key.clone(),
                name.clone(),
                this_peer_id,
                is_local,
                peers,
                on_replica_failure.clone(),
                abort_shard_transfer.clone(),
                path,
                shared_collection_config.clone(),
                effective_optimizers_config,
                shared_storage_config.clone(),
                payload_index_schema.clone(),
                channel_service.clone(),
                update_runtime.clone().unwrap_or_else(Handle::current),
                search_runtime
                    .clone()
                    .unwrap_or_else(AdaptiveSearchHandle::current),
                optimizer_resource_budget.clone(),
                None,
            )
            .await?;

            shard_holder
                .add_shard(shard_id, replica_set, shard_key)
                .await?;
        }

        let shared_shard_holder = SharedShardHolder::new(shard_holder);

        let collection_stats_cache = CollectionSizeStatsCache::new_with_values(
            Self::estimate_collection_size_stats(&shared_shard_holder).await?,
        );

        // Once the config is persisted - the collection is considered to be successfully created.
        CollectionVersion::save(path)?;
        collection_config.save(path)?;

        Ok(Self {
            id: name.clone(),
            shards_holder: shared_shard_holder,
            collection_config: shared_collection_config,
            optimizers_overwrite,
            payload_index_schema,
            shared_storage_config,
            this_peer_id,
            path: path.to_owned(),
            snapshots_path: snapshots_path.to_owned(),
            channel_service,
            transfer_tasks: Mutex::new(TransferTasksPool::new(name.clone())),
            request_shard_transfer_cb: request_shard_transfer.clone(),
            notify_peer_failure_cb: on_replica_failure.clone(),
            abort_shard_transfer_cb: abort_shard_transfer,
            init_time: start_time.elapsed(),
            is_initialized: Default::default(),
            update_runtime: update_runtime.unwrap_or_else(Handle::current),
            search_runtime: search_runtime.unwrap_or_else(AdaptiveSearchHandle::current),
            optimizer_resource_budget,
            collection_stats_cache,
            shard_clean_tasks: Default::default(),
            marker_cleanup: Default::default(),
            recreate_optimizers_state: Default::default(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn load(
        collection_id: CollectionId,
        this_peer_id: PeerId,
        path: &Path,
        snapshots_path: &Path,
        shared_storage_config: Arc<SharedStorageConfig>,
        channel_service: ChannelService,
        on_replica_failure: replica_set::ChangePeerFromState,
        request_shard_transfer: RequestShardTransfer,
        abort_shard_transfer: replica_set::AbortShardTransfer,
        search_runtime: Option<AdaptiveSearchHandle>,
        update_runtime: Option<Handle>,
        optimizer_resource_budget: ResourceBudget,
        optimizers_overwrite: Option<OptimizersConfigDiff>,
    ) -> Self {
        let start_time = std::time::Instant::now();
        let stored_version = CollectionVersion::load_universal(&MmapFs, path)
            .expect("Can't read collection version")
            .expect("Collection version is not found");

        let app_version = CollectionVersion::current();

        if stored_version > app_version {
            panic!("Collection version is greater than application version");
        }

        if stored_version != app_version {
            if Self::can_upgrade_storage(&stored_version, &app_version) {
                log::info!("Migrating collection {stored_version} -> {app_version}");
                CollectionVersion::save(path)
                    .unwrap_or_else(|err| panic!("Can't save collection version {err}"));
            } else {
                log::error!("Cannot upgrade version {stored_version} to {app_version}.");
                panic!(
                    "Cannot upgrade version {stored_version} to {app_version}. Try to use older version of Qdrant first.",
                );
            }
        }

        let collection_config = CollectionConfigInternal::load(path).unwrap_or_else(|err| {
            panic!(
                "Can't read collection config due to {}\nat {}",
                err,
                path.to_str().unwrap(),
            )
        });
        collection_config.validate_and_warn();

        let sharding_method = collection_config.params.sharding_method.unwrap_or_default();
        let mut shard_holder =
            ShardHolder::new(path, sharding_method).expect("Can not create shard holder");

        let mut effective_optimizers_config = collection_config.optimizer_config.clone();

        if let Some(optimizers_overwrite) = optimizers_overwrite.clone() {
            effective_optimizers_config = effective_optimizers_config.update(&optimizers_overwrite);
        }

        let shared_collection_config = Arc::new(RwLock::new(collection_config.clone()));

        let payload_index_schema = Arc::new(
            Self::load_payload_index_schema(path)
                .expect("Can't load or initialize payload index schema"),
        );

        shard_holder
            .load_shards(
                path,
                &collection_id,
                shared_collection_config.clone(),
                effective_optimizers_config,
                shared_storage_config.clone(),
                payload_index_schema.clone(),
                channel_service.clone(),
                on_replica_failure.clone(),
                abort_shard_transfer.clone(),
                this_peer_id,
                update_runtime.clone().unwrap_or_else(Handle::current),
                search_runtime
                    .clone()
                    .unwrap_or_else(AdaptiveSearchHandle::current),
                optimizer_resource_budget.clone(),
            )
            .await;

        let shared_shard_holder = SharedShardHolder::new(shard_holder);

        let collection_stats_cache = CollectionSizeStatsCache::new_with_values(
            Self::estimate_collection_size_stats(&shared_shard_holder)
                .await
                .expect("Failed to load collection size stats"),
        );

        Self {
            id: collection_id.clone(),
            shards_holder: shared_shard_holder,
            collection_config: shared_collection_config,
            optimizers_overwrite,
            payload_index_schema,
            shared_storage_config,
            this_peer_id,
            path: path.to_owned(),
            snapshots_path: snapshots_path.to_owned(),
            channel_service,
            transfer_tasks: Mutex::new(TransferTasksPool::new(collection_id.clone())),
            request_shard_transfer_cb: request_shard_transfer.clone(),
            notify_peer_failure_cb: on_replica_failure,
            abort_shard_transfer_cb: abort_shard_transfer,
            init_time: start_time.elapsed(),
            is_initialized: Default::default(),
            update_runtime: update_runtime.unwrap_or_else(Handle::current),
            search_runtime: search_runtime.unwrap_or_else(AdaptiveSearchHandle::current),
            optimizer_resource_budget,
            collection_stats_cache,
            shard_clean_tasks: Default::default(),
            marker_cleanup: Default::default(),
            recreate_optimizers_state: Default::default(),
        }
    }

    pub async fn stop_gracefully(&self) {
        self.marker_cleanup.stop();
        let mut owned_holder = self.shards_holder.write().await;
        owned_holder.stop_gracefully().await;
    }

    /// Check if stored version have consequent version.
    /// If major version is different, then it is not compatible.
    /// If the difference in consecutive versions is greater than 1 in patch,
    /// then the collection is not compatible with the current version.
    ///
    /// Example:
    ///   0.4.0 -> 0.4.1 = true
    ///   0.4.0 -> 0.4.2 = false
    ///   0.4.0 -> 0.5.0 = false
    ///   0.4.0 -> 0.5.1 = false
    pub fn can_upgrade_storage(stored: &Version, app: &Version) -> bool {
        if stored.major != app.major {
            return false;
        }
        if stored.minor != app.minor {
            return false;
        }
        if stored.patch + 1 < app.patch {
            return false;
        }
        true
    }

    pub fn name(&self) -> &str {
        &self.id
    }

    pub async fn uuid(&self) -> Option<uuid::Uuid> {
        self.collection_config.read().await.uuid
    }

    /// Copy of the config, for a caller that has to reason about it without holding the lock
    pub async fn config(&self) -> CollectionConfigInternal {
        self.collection_config.read().await.clone()
    }

    pub async fn get_sharding_method_and_keys(&self) -> (ShardingMethod, Vec<ShardKey>) {
        let shards_holder = self.shards_holder.read().await;

        let sharding_method = shards_holder.get_sharding_method();
        let shard_keys = shards_holder.shard_keys();

        (sharding_method, shard_keys)
    }

    /// Return a list of local shards, present on this peer
    pub async fn get_local_shards(&self) -> Vec<ShardId> {
        self.shards_holder.read().await.get_local_shards().await
    }

    pub async fn contains_shard(&self, shard_id: ShardId) -> bool {
        self.shards_holder.read().await.contains_shard(shard_id)
    }

    pub async fn wait_local_shard_replica_state(
        &self,
        shard_id: ShardId,
        state: ReplicaState,
        timeout: Duration,
    ) -> CollectionResult<()> {
        let shard_holder_read = self.shards_holder.read().await;

        let shard = shard_holder_read.get_shard(shard_id);
        let replica_set =
            shard.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.wait_for_local_state(state, timeout).await
    }

    pub async fn set_shard_replica_state(
        &self,
        shard_id: ShardId,
        peer_id: PeerId,
        new_state: ReplicaState,
        from_state: Option<ReplicaState>,
    ) -> CollectionResult<()> {
        let replica_set = self.shards_holder.read().await.get_shard(shard_id).cloned();

        let Some(mut replica_set) = replica_set else {
            // The shard may not exist.
            //
            // If we set replica `Dead`, and resharding targeting this shard is in progress,
            // then scale-up resharding abort might have dropped the shard (and this replica)
            // but crashed before clearing resharding state. This is the only code path that
            // might lead to this state.
            //
            // Finish the abort to clear the state, then return: the replica is already gone,
            // same as the early return below once the abort drops the shard.

            if new_state == ReplicaState::Dead {
                let reshard_key = self
                    .shards_holder
                    .read()
                    .await
                    .resharding_state
                    .read()
                    .as_ref()
                    .filter(|state| state.shard_id == shard_id)
                    .map(|state| state.key());

                if let Some(reshard_key) = reshard_key {
                    self.abort_resharding(reshard_key, false, AbortReshardingScope::default())
                        .await?;

                    return Ok(());
                }
            }

            return Err(shard_not_found_error(shard_id));
        };

        log::debug!(
            "Changing shard {}:{shard_id} replica state from {:?} to {new_state:?}",
            self.id,
            replica_set.peer_state(peer_id),
        );

        let current_state = replica_set.peer_state(peer_id);

        // Validation:
        //
        // 1. Check that peer exists in the cluster (peer might *not* exist, if it was removed from
        //    the cluster right before `SetShardReplicaSet` was proposed)
        let peer_exists = self
            .channel_service
            .id_to_address
            .read()
            .contains_key(&peer_id);

        let replica_exists = replica_set.peer_state(peer_id).is_some();

        if !peer_exists && !replica_exists {
            return Err(CollectionError::bad_input(format!(
                "Can't set replica {peer_id}:{shard_id} state to {new_state:?}, \
                 because replica {peer_id}:{shard_id} does not exist \
                 and peer {peer_id} is not part of the cluster"
            )));
        }

        // 2. Check that `from_state` matches current state
        if from_state.is_some() && current_state != from_state {
            return Err(CollectionError::bad_input(format!(
                "Replica {peer_id} of shard {shard_id} has state {current_state:?}, but expected {from_state:?}"
            )));
        }

        // 3. Do not deactivate the last active replica
        //
        // `is_last_active_replica` counts both `Active` and `ReshardingScaleDown` replicas!
        if replica_set.is_last_source_of_truth_replica(peer_id) && !new_state.is_active() {
            return Err(CollectionError::bad_input(format!(
                "Cannot deactivate the last active replica {peer_id} of shard {shard_id}"
            )));
        }

        // Setting a resharding replica `Dead` aborts the resharding first, then
        // writes `Dead` last (see `AbortReshardingScope::skip_replica` for why the
        // abort must leave this replica untouched, and why this ordering converges
        // on replay).
        //
        // The trigger is the replica's own state (`is_resharding()`), not
        // `resharding_state` alone, on purpose:
        // - It stays true across replays: the abort skips this replica, so a crash
        //   mid-abort re-runs the whole handler and converges.
        // - A stale duplicate `Dead`, arriving after a new resharding started, reads
        //   this replica as `Dead` already, so it aborts no unrelated resharding.
        //
        // Scale-up aborts drop the shard entirely (early return below); scale-down
        // aborts keep the shard and leave this replica untouched, so `Dead` is
        // written below.
        if new_state == ReplicaState::Dead && current_state.is_some_and(|s| s.is_resharding()) {
            let reshard_key = self
                .shards_holder
                .read()
                .await
                .resharding_state
                .read()
                .as_ref()
                .map(|state| state.key());

            if let Some(reshard_key) = reshard_key {
                // Drop replica set `Arc`, so that `abort_resharding` can drop shard cleanly
                drop(replica_set);

                self.abort_resharding(
                    reshard_key,
                    false,
                    AbortReshardingScope {
                        // The abort must leave this replica untouched (see field doc).
                        skip_replica: Some((shard_id, peer_id)),
                        ..Default::default()
                    },
                )
                .await?;

                // Check if shard was dropped (when resharding up), and return early if so
                let Some(rs) = self.shards_holder.read().await.get_shard(shard_id).cloned() else {
                    return Ok(());
                };

                replica_set = rs;
            }
        }

        if new_state == ReplicaState::Dead {
            let all_nodes_fixed_cancellation = self
                .channel_service
                .all_peers_at_version(&ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION);

            let related_transfers = if all_nodes_fixed_cancellation {
                self.shards_holder
                    .read()
                    .await
                    .get_related_transfers(peer_id, shard_id)
            } else {
                // This is the old buggy logic, but we have to keep it
                // for maintaining consistency in a cluster with mixed versions.
                self.shards_holder.read().await.get_transfers(|transfer| {
                    transfer.shard_id == shard_id
                        && (transfer.from == peer_id || transfer.to == peer_id)
                })
            };

            // Terminate transfer if source or target replicas are now dead
            for transfer in related_transfers {
                self.abort_shard_transfer_and_resharding(transfer.key())
                    .await?;
            }
        }

        if new_state != ReplicaState::Dead && !new_state.is_partial_or_recovery() {
            let mut related_transfers: Vec<_> = self
                .shards_holder
                .read()
                .await
                .get_transfers(|transfer| transfer.is_target(peer_id, shard_id));
            related_transfers.sort_by_key(|transfer| {
                let key = transfer.key();
                (key.shard_id, key.to_shard_id, key.from, key.to)
            });

            if !related_transfers.is_empty() {
                // A transfer abort may drop the shard when aborting resharding, so let go of
                // the replica set before aborting and look it up again afterwards.
                drop(replica_set);

                for transfer in related_transfers {
                    self.abort_shard_transfer_and_resharding_scoped(
                        transfer.key(),
                        shard_transfer::AbortShardTransferScope {
                            skip_replica: Some((shard_id, peer_id)),
                        },
                    )
                    .await?;
                }

                let Some(rs) = self.shards_holder.read().await.get_shard(shard_id).cloned() else {
                    return Ok(());
                };

                replica_set = rs;
            }
        }

        // Update replica status
        replica_set
            .ensure_replica_with_state(peer_id, new_state)
            .await?;

        // If not initialized yet, we need to check if it was initialized by this call
        if !self.is_initialized.check_ready() {
            let is_ready = self
                .shards_holder
                .read()
                .await
                .all_shards()
                .all(|replica_set| replica_set.check_peers_state_all(ReplicaState::is_active));

            if is_ready {
                self.is_initialized.make_ready();
            }
        }

        Ok(())
    }

    /// Apply a replica state already checked by the consensus state machine
    pub async fn apply_replica_state(
        &self,
        shard_id: ShardId,
        peer_id: PeerId,
        state: ReplicaState,
    ) -> CollectionResult<()> {
        let replica_set = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| shard_not_found_error(shard_id))?;

        replica_set
            .ensure_replica_with_state(peer_id, state)
            .await?;

        if !self.is_initialized.check_ready() {
            let is_ready = self
                .shards_holder
                .read()
                .await
                .all_shards()
                .all(|replica_set| replica_set.check_peers_state_all(ReplicaState::is_active));

            if is_ready {
                self.is_initialized.make_ready();
            }
        }

        Ok(())
    }

    pub async fn shard_recovery_point(&self, shard_id: ShardId) -> CollectionResult<RecoveryPoint> {
        let shard_holder_read = self.shards_holder.read().await;

        let shard = shard_holder_read.get_shard(shard_id);
        let replica_set =
            shard.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.shard_recovery_point().await
    }

    /// How many records a WAL delta scan can read backwards from the end of a local shard's WAL
    pub async fn shard_tagged_records(&self, shard_id: ShardId) -> CollectionResult<u64> {
        let shard_holder_read = self.shards_holder.read().await;

        let shard = shard_holder_read.get_shard(shard_id);
        let replica_set =
            shard.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.tagged_records().await
    }

    /// Find the points changed by orphan operations in the WAL of a local shard
    ///
    /// See [`crate::orphan_points::find_orphan_points`] for `source_clocks`.
    pub async fn find_orphan_points(
        &self,
        shard_id: ShardId,
        source_clocks: &RecoveryPoint,
    ) -> CollectionResult<OrphanPoints> {
        // Don't hold the shard holder lock while reading the whole WAL
        let replica_set = self.shards_holder.read().await.get_shard(shard_id).cloned();
        let replica_set =
            replica_set.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.find_orphan_points(source_clocks).await
    }

    pub async fn update_shard_cutoff_point(
        &self,
        shard_id: ShardId,
        cutoff: &RecoveryPoint,
    ) -> CollectionResult<()> {
        let shard_holder_read = self.shards_holder.read().await;

        let shard = shard_holder_read.get_shard(shard_id);
        let replica_set =
            shard.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.update_shard_cutoff_point(cutoff).await
    }

    pub async fn get_shard_wal_entries(
        &self,
        shard_id: ShardId,
        count: u64,
    ) -> CollectionResult<Vec<(SeqNumberType, OperationWithClockTag)>> {
        let shard_holder = self.shards_holder.read().await;

        let Some(replica_set) = shard_holder.get_shard(shard_id) else {
            return Err(CollectionError::not_found(format!("Shard {shard_id}")));
        };

        replica_set.get_wal_entries(count).await
    }

    /// Get optimizations info from the local shard only.
    ///
    /// Used by the internal gRPC handler to serve requests from remote peers.
    pub async fn local_shard_optimizations(
        &self,
        shard_id: ShardId,
        options: OptimizationsRequestOptions,
    ) -> CollectionResult<OptimizationsResponse> {
        let shard_holder_read = self.shards_holder.read().await;

        let shard = shard_holder_read.get_shard(shard_id);
        let replica_set =
            shard.ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.local_optimizations(options).await
    }

    /// Select shards and map each selected shard to an owned value.
    ///
    /// The `shards_holder` read lock is only held while selecting. It is released before
    /// returning, so callers don't hold it while awaiting shard requests, which would block
    /// writers such as `apply_state`. `map` can't return borrows of the shards holder.
    pub(crate) async fn select_shards<T>(
        &self,
        shard_selection: &ShardSelectorInternal,
        mut map: impl FnMut(&Arc<ShardReplicaSet>, Option<&ShardKey>) -> T,
    ) -> CollectionResult<Vec<T>> {
        let shards_holder = self.shards_holder.read().await;
        let shards = shards_holder
            .select_shards(shard_selection)?
            .into_iter()
            .map(|(shard, shard_key)| map(shard, shard_key))
            .collect();
        Ok(shards)
    }

    /// Collect memory report across all shards (local + remote).
    pub async fn memory_report(
        &self,
    ) -> CollectionResult<crate::common::memory_reporter::CollectionMemoryReport> {
        use crate::common::memory_reporter::CollectionMemoryReport;

        let shards = self
            .select_shards(&ShardSelectorInternal::All, |shard, _| Arc::clone(shard))
            .await?;

        let mut futures: futures::stream::FuturesUnordered<_> =
            shards.iter().map(|shard| shard.memory_report()).collect();

        let mut reports = Vec::new();
        while let Some(result) = futures::StreamExt::next(&mut futures).await {
            reports.push(result?);
        }

        Ok(CollectionMemoryReport::merge_all(reports))
    }

    pub async fn local_shard_memory_report(
        &self,
        shard_id: ShardId,
    ) -> CollectionResult<crate::common::memory_reporter::CollectionMemoryReport> {
        // Don't hold the shards holder lock while awaiting the shard
        let replica_set = self
            .shards_holder
            .read()
            .await
            .get_shard(shard_id)
            .cloned()
            .ok_or_else(|| CollectionError::not_found(format!("Shard {shard_id}")))?;

        replica_set.local_memory_report().await
    }

    pub async fn state(&self) -> State {
        let shards_holder = self.shards_holder.read().await;
        let transfers = shards_holder.shard_transfers.read().clone();
        let resharding = shards_holder.resharding_state.read().clone();
        State {
            config: self.collection_config.read().await.clone(),
            shards: shards_holder
                .get_shards()
                .map(|(shard_id, replicas)| {
                    let shard_info = ShardInfo {
                        replicas: replicas.peers(),
                    };
                    (shard_id, shard_info)
                })
                .collect(),
            resharding,
            transfers,
            shards_key_mapping: shards_holder.get_shard_key_to_ids_mapping(),
            payload_index_schema: self.payload_index_schema.read().clone(),
        }
    }

    /// Check whether removing this peer requires a resharding abort that would reject
    pub async fn check_remove_shards_at_peer(&self, peer_id: PeerId) -> CollectionResult<()> {
        let shard_holder = self.shards_holder.read().await;
        let Some(resharding) = shard_holder.resharding_state() else {
            return Ok(());
        };

        // Removing the driver force-aborts resharding before cleaning up transfers
        if resharding.peer_id == peer_id {
            return Ok(());
        }

        let transfers = shard_holder.get_transfers(|transfer| {
            transfer.is_resharding() && (transfer.from == peer_id || transfer.to == peer_id)
        });

        if !transfers.is_empty() {
            shard_holder.check_abort_resharding(&resharding.key())?;
        }

        Ok(())
    }

    pub async fn remove_shards_at_peer(&self, peer_id: PeerId) -> CollectionResult<()> {
        // Reject before aborting any ordinary transfers or removing replicas
        self.check_remove_shards_at_peer(peer_id).await?;

        // Abort resharding, if shards are removed from peer driving resharding
        // (which *usually* means the *peer* is being removed from consensus)
        let resharding_state = self
            .resharding_state()
            .await
            .filter(|state| state.peer_id == peer_id);

        if let Some(state) = resharding_state
            && let Err(err) = self
                .abort_resharding(state.key(), true, AbortReshardingScope::default())
                .await
        {
            log::error!(
                "Failed to abort resharding {} while removing peer {peer_id}: {err}",
                state.key(),
            );
        }

        for transfer in self.get_related_transfers(peer_id).await {
            self.abort_shard_transfer_and_resharding(transfer.key())
                .await?;
        }

        self.shards_holder
            .read()
            .await
            .remove_shards_at_peer(peer_id)
            .await
    }

    pub async fn sync_local_state(
        &self,
        on_transfer_failure: OnTransferFailure,
        on_transfer_success: OnTransferSuccess,
        on_finish_init: ChangePeerState,
        on_convert_to_listener: ChangePeerState,
        on_convert_from_listener: ChangePeerState,
    ) -> CollectionResult<()> {
        // Check for disabled replicas
        let shard_holder = self.shards_holder.read().await;

        let get_shard_transfers = |shard_id, from| {
            shard_holder.get_transfers(|transfer| transfer.is_source(from, shard_id))
        };

        for replica_set in shard_holder.all_shards() {
            replica_set.sync_local_state(get_shard_transfers)?;
        }

        // Check for un-reported finished transfers
        let outgoing_transfers = shard_holder.get_outgoing_transfers(self.this_peer_id);
        let tasks_lock = self.transfer_tasks.lock().await;
        for transfer in outgoing_transfers {
            match tasks_lock
                .get_task_status(&transfer.key())
                .map(|s| s.result)
            {
                None => {
                    log::debug!(
                        "Transfer {:?} does not exist, but not reported as cancelled. Reporting now.",
                        transfer.key(),
                    );
                    on_transfer_failure(
                        transfer,
                        self.name().to_string(),
                        "transfer task does not exist",
                    );
                }
                Some(TaskResult::Running) => (),
                Some(TaskResult::Finished) => {
                    log::debug!(
                        "Transfer {:?} is finished successfully, but not reported. Reporting now.",
                        transfer.key(),
                    );
                    on_transfer_success(transfer, self.name().to_string());
                }
                Some(TaskResult::Failed) => {
                    log::debug!(
                        "Transfer {:?} is failed, but not reported as failed. Reporting now.",
                        transfer.key(),
                    );
                    on_transfer_failure(transfer, self.name().to_string(), "transfer failed");
                }
            }
        }

        // Count how many transfers we are now proposing
        // We must track this here so we can reference it when checking for tranfser limits,
        // because transfers we propose now will not be in the consensus state within the lifetime
        // of this function
        let mut proposed = HashMap::<PeerId, usize>::new();

        // Hoisted out of the loop: a node over its limit re-measures on every
        // call, so checking per dead shard would cost a `statvfs` each.
        let node_at_capacity = shard::quota::global().check_capacity().err();

        // Check for proper replica states
        for replica_set in shard_holder.all_shards() {
            let this_peer_id = replica_set.this_peer_id();
            let shard_id = replica_set.shard_id;

            let peers = replica_set.peers();
            let this_peer_state = peers.get(&this_peer_id).copied();

            if this_peer_state == Some(Initializing) {
                // It is possible, that collection creation didn't report
                // Try to activate shard, as the collection clearly exists
                on_finish_init(this_peer_id, shard_id);
                continue;
            }

            if self.shared_storage_config.node_type == NodeType::Listener {
                // We probably should not switch node type during resharding, so we only check for `Active`,
                // but not `ReshardingScaleDown` replica state here...
                let is_last_active = peers.values().filter(|&&state| state == Active).count() == 1;

                if this_peer_state == Some(Active) && !is_last_active {
                    // Convert active node from active to listener
                    on_convert_to_listener(this_peer_id, shard_id);
                    continue;
                }
            } else if this_peer_state == Some(Listener) {
                // Convert listener node to active
                on_convert_from_listener(this_peer_id, shard_id);
                continue;
            }

            // Don't automatically recover replicas if started in recovery mode
            if self.shared_storage_config.recovery_mode.is_some() {
                continue;
            }

            // Don't recover replicas if not dead
            let is_dead = this_peer_state == Some(Dead);
            if !is_dead {
                continue;
            }

            // Don't recover replicas onto a node that is out of memory or disk
            if let Some(err) = &node_at_capacity {
                log::debug!(
                    "Postponing recovery of shard {}:{shard_id} on this peer, \
                     it is at a resource limit: {err}",
                    self.name(),
                );
                continue;
            }

            // Try to find dead replicas with no active transfers
            let transfers = shard_holder.get_transfers(|_| true);

            // Respect shard transfer limit, consider already proposed transfers in our counts
            let (mut incoming, outgoing) = shard_holder.count_shard_transfer_io(this_peer_id);
            incoming += proposed.get(&this_peer_id).copied().unwrap_or(0);
            if self.check_auto_shard_transfer_limit(incoming, outgoing) {
                log::trace!(
                    "Postponing automatic shard {shard_id} transfer to stay below limit on this node (incoming: {incoming}, outgoing: {outgoing})",
                );
                continue;
            }

            // Select shard transfer method, prefer user configured method or choose one now
            // If all peers are 1.8+, we try WAL delta transfer, otherwise we use the default method
            let default_method = self.default_shard_transfer_method();
            let shard_transfer_method = self
                .shared_storage_config
                .default_shard_transfer_method
                .unwrap_or_else(|| {
                    let all_support_wal_delta = self
                        .channel_service
                        .all_peers_at_version(&Version::new(1, 8, 0));
                    if all_support_wal_delta {
                        ShardTransferMethod::WalDelta
                    } else {
                        default_method
                    }
                });

            // Find replicas to transfer from
            //
            // `active_shards` includes `Active` and `ReshardingScaleDown` replicas!
            let candidates: Vec<_> = replica_set
                .active_shards(true)
                .into_iter()
                .filter(|&replica_id| {
                    // Conflicts depend on the peers of a transfer, not on its method
                    let transfer = ShardTransfer {
                        from: replica_id,
                        to: this_peer_id,
                        shard_id,
                        to_shard_id: None,
                        sync: true,
                        method: None,
                        filter: None,
                    };

                    check_transfer_conflicts_strict(&transfer, transfers.iter()).is_none()
                })
                .filter(|&replica_id| {
                    // Respect shard transfer limit, consider already proposed transfers in our counts
                    let (incoming, mut outgoing) = shard_holder.count_shard_transfer_io(replica_id);
                    outgoing += proposed.get(&replica_id).copied().unwrap_or(0);

                    let over_limit = self.check_auto_shard_transfer_limit(incoming, outgoing);
                    if over_limit {
                        log::trace!(
                            "Postponing automatic shard {shard_id} transfer to stay below limit on peer {replica_id} (incoming: {incoming}, outgoing: {outgoing})",
                        );
                    }

                    !over_limit
                })
                .collect();

            // Nothing to propose, e.g. while a transfer to this replica runs. Skip it before asking
            // the candidates for their recovery points on every iteration.
            if candidates.is_empty() {
                continue;
            }

            let sources = transfer_source::order_transfer_sources(
                self.name(),
                replica_set,
                shard_transfer_method,
                candidates,
            )
            .await;

            // Try to find a replica to transfer from
            for source in sources {
                let TransferSource {
                    peer_id: replica_id,
                    rank,
                } = source;

                // TODO: Should we, maybe, throttle/backoff this requests a bit?
                let health_check = match &rank {
                    // A ranked source answered our recovery point request, so it's available
                    Some(_) => Ok(()),
                    None => replica_set.health_check(replica_id).await,
                };

                if let Err(err) = health_check {
                    // TODO: This is rather verbose, not sure if we want to log this at all... :/
                    log::trace!(
                        "Replica {replica_id}/{}:{} is not available \
                         to request shard transfer from: \
                         {err}",
                        self.id,
                        replica_set.shard_id,
                    );
                    continue;
                }

                match &rank {
                    Some(rank) => log::debug!(
                        "Recovering shard {}:{shard_id} on peer {this_peer_id} by requesting it from {replica_id}, ranked {rank:?}",
                        self.name(),
                    ),
                    None => log::debug!(
                        "Recovering shard {}:{shard_id} on peer {this_peer_id} by requesting it from {replica_id}",
                        self.name(),
                    ),
                }

                let transfer = ShardTransfer {
                    from: replica_id,
                    to: this_peer_id,
                    shard_id,
                    to_shard_id: None,
                    sync: true,
                    // For automatic shard transfers, always select some default method from this point on
                    method: Some(shard_transfer_method),
                    filter: None,
                };

                // Update our counters for proposed transfers, then request (propose) shard transfer
                *proposed.entry(transfer.from).or_default() += 1;
                *proposed.entry(transfer.to).or_default() += 1;
                self.request_shard_transfer(transfer);
                break;
            }
        }

        Ok(())
    }

    pub async fn get_aggregated_telemetry_data(
        &self,
        timeout: Duration,
    ) -> CollectionResult<CollectionsAggregatedTelemetry> {
        let start = std::time::Instant::now();
        let shards_holder = self.shards_holder.read().await;

        let mut shard_optimization_statuses = Vec::new();
        let mut vectors = 0;

        for shard in shards_holder.all_shards() {
            let shard_optimization_status = match shard
                .get_optimization_status(timeout.saturating_sub(start.elapsed()))
                .await
            {
                None => OptimizersStatus::Ok,
                Some(status) => status?,
            };

            shard_optimization_statuses.push(shard_optimization_status);
            let size_stats = shard
                .get_size_stats(timeout.saturating_sub(start.elapsed()))
                .await?;
            vectors += size_stats.num_vectors;
        }

        let optimizers_status = shard_optimization_statuses
            .into_iter()
            .max()
            .unwrap_or(OptimizersStatus::Ok);

        Ok(CollectionsAggregatedTelemetry {
            vectors,
            optimizers_status,
            params: self.collection_config.read().await.params.clone(),
        })
    }

    pub async fn effective_optimizers_config(&self) -> CollectionResult<OptimizersConfig> {
        let config = self.collection_config.read().await;

        if let Some(optimizers_overwrite) = self.optimizers_overwrite.clone() {
            Ok(config.optimizer_config.update(&optimizers_overwrite))
        } else {
            Ok(config.optimizer_config.clone())
        }
    }

    pub fn request_shard_transfer(&self, shard_transfer: ShardTransfer) {
        self.request_shard_transfer_cb.deref()(shard_transfer)
    }

    pub fn snapshots_path(&self) -> &Path {
        &self.snapshots_path
    }

    pub fn shards_holder(&self) -> SharedShardHolder {
        self.shards_holder.clone()
    }

    pub async fn trigger_optimizers(&self) {
        self.shards_holder.read().await.trigger_optimizers().await;
    }

    async fn estimate_collection_size_stats(
        shards_holder: &SharedShardHolder,
    ) -> CollectionResult<Option<CollectionSizeStats>> {
        let shard_lock = shards_holder.read().await;
        shard_lock.estimate_collection_size_stats().await
    }

    /// Returns estimations of collection sizes. This values are cached and might be not 100% up to date.
    /// The cache gets updated every 32 calls.
    pub(crate) async fn estimated_collection_stats(
        &self,
    ) -> CollectionResult<Option<&CollectionSizeAtomicStats>> {
        self.collection_stats_cache
            .get_or_update_cache(|| Self::estimate_collection_size_stats(&self.shards_holder))
            .await
    }
}

struct CollectionVersion;

impl StorageVersion for CollectionVersion {
    fn current_raw() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }
}

/// Coordinates background optimizer recreation so at most one recreation runs at a time.
///
/// This tracks two things - "a task is running" and "another run is queued" - packed into a single
/// atomic. They cannot be two independent atomics: deciding to stop (in [`Self::finish_run`]) and
/// deciding to coalesce (in [`Self::request`]) each read *and* write a combination of the two, so
/// the transition must be one atomic compare-and-swap. With separate atomics a request could be
/// lost - a task stops while a concurrent request believes it coalesced into it.
///
/// See [`Collection::recreate_optimizers_background`].
#[derive(Default)]
struct RecreateOptimizersState {
    state: AtomicU8,
}

/// No recreation task is running.
const RECREATE_IDLE: u8 = 0;
/// A recreation task is running; no further run is queued.
const RECREATE_RUNNING: u8 = 1;
/// A recreation task is running and another run is queued for when it finishes.
const RECREATE_RUNNING_PENDING: u8 = 2;

impl RecreateOptimizersState {
    /// Register a recreation request.
    ///
    /// Returns `true` if the caller must spawn a new recreation task, or `false` if a task is
    /// already running - in which case the request is coalesced into a single queued re-run.
    fn request(&self) -> bool {
        let prev =
            self.state
                .try_update(Ordering::AcqRel, Ordering::Acquire, |state| match state {
                    RECREATE_IDLE => Some(RECREATE_RUNNING),
                    RECREATE_RUNNING => Some(RECREATE_RUNNING_PENDING),
                    // Already queued, nothing to change.
                    _ => None,
                });
        // We must spawn exactly when we moved the state out of idle.
        prev == Ok(RECREATE_IDLE)
    }

    /// Record that the running task finished one recreation.
    ///
    /// Returns `true` if it must run again (a request arrived while it was running), or `false` if
    /// it should stop. When it stops, the state returns to idle so the next request spawns anew.
    fn finish_run(&self) -> bool {
        let prev =
            self.state
                .try_update(Ordering::AcqRel, Ordering::Acquire, |state| match state {
                    RECREATE_RUNNING_PENDING => Some(RECREATE_RUNNING),
                    RECREATE_RUNNING => Some(RECREATE_IDLE),
                    // Idle would mean finish_run was called without a running task.
                    _ => None,
                });
        // We run again exactly when we consumed a queued re-run.
        prev == Ok(RECREATE_RUNNING_PENDING)
    }
}

#[cfg(test)]
mod recreate_optimizers_state_tests {
    use super::RecreateOptimizersState;

    #[test]
    fn first_request_spawns() {
        let state = RecreateOptimizersState::default();
        assert!(state.request(), "first request must spawn a task");
    }

    #[test]
    fn requests_while_running_are_coalesced() {
        let state = RecreateOptimizersState::default();
        assert!(state.request());

        // Several requests arrive while the task runs: none spawns, all collapse into one re-run.
        assert!(!state.request());
        assert!(!state.request());
    }

    #[test]
    fn finish_without_pending_stops_then_next_request_spawns() {
        let state = RecreateOptimizersState::default();
        state.request();

        assert!(!state.finish_run(), "no queued request, so it must stop");
        // Back to idle: a fresh request spawns a new task again.
        assert!(
            state.request(),
            "a request after stopping must spawn a new task"
        );
    }

    #[test]
    fn finish_with_pending_runs_once_more_then_stops() {
        let state = RecreateOptimizersState::default();
        state.request();
        state.request(); // coalesced -> queued re-run

        assert!(state.finish_run(), "queued request, so it must run again");
        assert!(!state.finish_run(), "no further requests, so it stops");
    }
}

// Speeds up compilation of the `qdrant` binary, see the macro's docs.
common::impl_send_sync_checked!(Collection {
    id,
    shards_holder,
    collection_config,
    shared_storage_config,
    payload_index_schema,
    optimizers_overwrite,
    this_peer_id,
    path,
    snapshots_path,
    channel_service,
    transfer_tasks,
    request_shard_transfer_cb,
    notify_peer_failure_cb,
    abort_shard_transfer_cb,
    init_time,
    is_initialized,
    update_runtime,
    search_runtime,
    optimizer_resource_budget,
    collection_stats_cache,
    shard_clean_tasks,
    marker_cleanup,
    recreate_optimizers_state,
});
