pub mod clock_set;
mod execute_read_operation;
mod locally_disabled_peers;
mod partial_snapshot_meta;
mod read_errors;
mod read_ops;
pub mod replica_set_state;
mod shard_transfer;
pub mod snapshots;
#[cfg(feature = "staging")]
mod staging;
mod telemetry;
mod update;

use std::collections::{HashMap, HashSet};
use std::ops::Deref as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use common::budget::ResourceBudget;
use common::fs::sync_parent_dir_async;
use common::save_on_disk::SaveOnDisk;
use replica_set_state::{PendingDeactivation, ReplicaSetState, ReplicaState};
use segment::pending_changes::PersistedProxyChanges;
use segment::types::{SeqNumberType, ShardKey, StrictModeConfig};
use serde::{Deserialize, Serialize};
use shard::generations::ShardHistory;
use shard::operations::optimization::{
    OptimizationsRequestOptions, OptimizationsResponse, OptimizationsSummary,
};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, RwLock};
use tokio::task::spawn_blocking;
use tokio_util::task::AbortOnDropHandle;

use self::partial_snapshot_meta::PartialSnapshotMeta;
use super::CollectionId;
use super::local_shard::clock_map::RecoveryPoint;
use super::local_shard::{LocalShard, LocalShardOptimizations};
use super::remote_shard::{RemoteRecoveryPoint, RemoteShard};
use super::transfer::ShardTransfer;
use crate::collection::payload_index_schema::PayloadIndexSchema;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::common::collection_size_stats::CollectionSizeStats;
use crate::common::snapshots_manager::SnapshotStorageManager;
use crate::config::CollectionConfigInternal;
use crate::operations::OperationWithClockTag;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{CollectionError, CollectionResult};
use crate::optimizers_builder::OptimizersConfig;
use crate::shards::channel_service::ChannelService;
use crate::shards::dummy_shard::DummyShard;
use crate::shards::replica_set::clock_set::ClockSet;
use crate::shards::shard::{PeerId, Shard, ShardId};
use crate::shards::shard_config::ShardConfig;
use crate::shards::shard_trait::ShardOperation as _;
use crate::shards::{remove_shard_initializing_flag, shard_initializing_flag_path};
#[cfg(feature = "testing")]
use crate::update_handler::Optimizer;

//    │    Collection Created
//    │
//    ▼
//  ┌──────────────┐
//  │              │
//  │ Initializing │
//  │              │
//  └──────┬───────┘
//         │  Report created    ┌───────────┐
//         └────────────────────►           │
//             Activate         │ Consensus │
//        ┌─────────────────────┤           │
//        │                     └───────────┘
//  ┌─────▼───────┐   User Promote           ┌──────────┐
//  │             ◄──────────────────────────►          │
//  │ Active      │                          │ Listener │
//  │             ◄───────────┐              │          │
//  └──┬──────────┘           │Transfer      └──┬───────┘
//     │                      │Finished         │
//     │               ┌──────┴────────┐        │Update
//     │Update         │               │        │Failure
//     │Failure        │ Partial       ├───┐    │
//     │               │               │   │    │
//     │               └───────▲───────┘   │    │
//     │                       │           │    │
//  ┌──▼──────────┐ Transfer   │           │    │
//  │             │ Started    │           │    │
//  │ Dead        ├────────────┘           │    │
//  │             │                        │    │
//  └─▲───────▲───┘        Transfer        │    │
//    │       │            Failed/Cancelled│    │
//    │       └────────────────────────────┘    │
//    │                                         │
//    └─────────────────────────────────────────┘
//

/// A set of shard replicas.
///
/// Handles operations so that the state is consistent across all the replicas of the shard.
/// Prefers local shard for read-only operations.
/// Perform updates on all replicas and report error if there is at least one failure.
///
pub struct ShardReplicaSet {
    local: RwLock<Option<Shard>>, // Abstract Shard to be able to use a Proxy during replication
    remotes: RwLock<Vec<RemoteShard>>,
    replica_state: Arc<SaveOnDisk<ReplicaSetState>>,
    /// List of peers that are marked as dead locally, but are not yet submitted to the consensus.
    /// List is checked on each consensus round and submitted to the consensus.
    /// If the state of the peer is changed in the consensus, it is removed from the list.
    /// Update and read operations are not performed on the peers marked as dead.
    locally_disabled_peers: parking_lot::RwLock<locally_disabled_peers::Registry>,
    pub(crate) shard_path: PathBuf,
    pub(crate) shard_id: ShardId,
    /// Optional shard key. Wrapped in `parking_lot::RwLock` so it can be
    /// reassigned via `&self` (e.g. when applying snapshot state on a shard
    /// that was already mounted).
    shard_key: parking_lot::RwLock<Option<ShardKey>>,
    notify_peer_failure_cb: ChangePeerFromState,
    abort_shard_transfer_cb: AbortShardTransfer,
    channel_service: ChannelService,
    collection_id: CollectionId,
    collection_config: Arc<RwLock<CollectionConfigInternal>>,
    optimizers_config: OptimizersConfig,
    pub(crate) shared_storage_config: Arc<SharedStorageConfig>,
    payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    update_runtime: Handle,
    search_runtime: AdaptiveSearchHandle,
    optimizer_resource_budget: ResourceBudget,
    /// Lock to serialized write operations on the replicaset when a write ordering is used.
    write_ordering_lock: Mutex<()>,
    /// Local clock set, used to tag new operations on this shard.
    clock_set: Mutex<ClockSet>,
    pub partial_snapshot_meta: PartialSnapshotMeta,
    /// Serializes full snapshot recoveries of this shard.
    ///
    /// See [`ShardReplicaSet::take_snapshot_recovery_lock`].
    snapshot_recovery_lock: Arc<tokio::sync::Mutex<()>>,
    /// Counts cleanup markers written for this shard, so a snapshot notices a mark while it runs
    pub(crate) cleanup_marks: Arc<AtomicU64>,
}

pub type AbortShardTransfer = Arc<dyn Fn(ShardTransfer, &str) + Send + Sync>;
pub type ChangePeerState = Arc<dyn Fn(PeerId, ShardId) + Send + Sync>;
pub type ChangePeerFromState = Arc<dyn Fn(PeerId, ShardId, Option<ReplicaState>) + Send + Sync>;

const REPLICA_STATE_FILE: &str = "replica_state.json";

impl ShardReplicaSet {
    /// Create a new fresh replica set, no previous state is expected.
    #[allow(clippy::too_many_arguments)]
    pub async fn build(
        shard_id: ShardId,
        shard_key: Option<ShardKey>,
        collection_id: CollectionId,
        this_peer_id: PeerId,
        local: bool,
        remotes: HashSet<PeerId>,
        on_peer_failure: ChangePeerFromState,
        abort_shard_transfer: AbortShardTransfer,
        collection_path: &Path,
        collection_config: Arc<RwLock<CollectionConfigInternal>>,
        effective_optimizers_config: OptimizersConfig,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        channel_service: ChannelService,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
        optimizer_resource_budget: ResourceBudget,
        init_state: Option<ReplicaState>,
    ) -> CollectionResult<Self> {
        let shard_path = super::create_shard_dir(collection_path, shard_id).await?;
        let local = if local {
            let shard = LocalShard::build(
                shard_id,
                collection_id.clone(),
                &shard_path,
                collection_config.clone(),
                shared_storage_config.clone(),
                payload_index_schema.clone(),
                update_runtime.clone(),
                search_runtime.clone(),
                optimizer_resource_budget.clone(),
                effective_optimizers_config.clone(),
            )
            .await?;
            Some(Shard::Local(shard))
        } else {
            None
        };
        let replica_state: SaveOnDisk<ReplicaSetState> =
            SaveOnDisk::load_or_init_default(shard_path.join(REPLICA_STATE_FILE))?;

        let init_replica_state = init_state.unwrap_or(ReplicaState::Initializing);
        replica_state.write(|rs| {
            rs.this_peer_id = this_peer_id;
            if local.is_some() {
                rs.is_local = true;
                rs.set_peer_state(this_peer_id, init_replica_state);
            }
            for peer in remotes {
                rs.set_peer_state(peer, init_replica_state);
            }
        })?;

        let remote_shards = Self::init_remote_shards(
            shard_id,
            collection_id.clone(),
            &replica_state.read(),
            &channel_service,
        );

        // Save shard config as the last step, to ensure that the file state is consistent
        // Presence of shard config indicates that the shard is ready to be used
        let replica_set_shard_config = ShardConfig::new_replica_set();
        replica_set_shard_config.save(&shard_path)?;

        Ok(Self {
            shard_id,
            shard_key: parking_lot::RwLock::new(shard_key),
            local: RwLock::new(local),
            remotes: RwLock::new(remote_shards),
            replica_state: replica_state.into(),
            locally_disabled_peers: Default::default(),
            shard_path,
            abort_shard_transfer_cb: abort_shard_transfer,
            notify_peer_failure_cb: on_peer_failure,
            channel_service,
            collection_id,
            collection_config,
            optimizers_config: effective_optimizers_config,
            shared_storage_config,
            payload_index_schema,
            update_runtime,
            search_runtime,
            optimizer_resource_budget,
            write_ordering_lock: Mutex::new(()),
            clock_set: Default::default(),
            partial_snapshot_meta: PartialSnapshotMeta::default(),
            snapshot_recovery_lock: Default::default(),
            cleanup_marks: Default::default(),
        })
    }

    /// Recovers shard from disk.
    ///
    /// WARN: This method intended to be used only on the initial start of the node.
    /// It does not implement any logic to recover from a failure.
    /// Will panic or load partial state if there is a failure.
    #[allow(clippy::too_many_arguments)]
    pub async fn load(
        shard_id: ShardId,
        shard_key: Option<ShardKey>,
        collection_id: CollectionId,
        shard_path: &Path,
        is_dirty_shard: bool,
        collection_config: Arc<RwLock<CollectionConfigInternal>>,
        effective_optimizers_config: OptimizersConfig,
        shared_storage_config: Arc<SharedStorageConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        channel_service: ChannelService,
        on_peer_failure: ChangePeerFromState,
        abort_shard_transfer: AbortShardTransfer,
        this_peer_id: PeerId,
        update_runtime: Handle,
        search_runtime: AdaptiveSearchHandle,
        optimizer_resource_budget: ResourceBudget,
    ) -> Self {
        let replica_state: SaveOnDisk<ReplicaSetState> =
            SaveOnDisk::load_or_init_default(shard_path.join(REPLICA_STATE_FILE)).unwrap();

        if replica_state.read().this_peer_id != this_peer_id {
            replica_state
                .write(|rs| {
                    let old_peer_id = rs.this_peer_id;
                    let local_state = rs.remove_peer_state(old_peer_id);
                    if let Some(state) = local_state {
                        rs.set_peer_state(this_peer_id, state);
                    }
                    rs.this_peer_id = this_peer_id;
                })
                .map_err(|e| {
                    panic!("Failed to update replica state in {shard_path:?}: {e}");
                })
                .unwrap();
        }

        let remote_shards: Vec<_> = Self::init_remote_shards(
            shard_id,
            collection_id.clone(),
            &replica_state.read(),
            &channel_service,
        );

        let mut local_load_failure = false;
        let local = if replica_state.read().is_local {
            let shard = if let Some(recovery_reason) = &shared_storage_config.recovery_mode {
                Shard::Dummy(DummyShard::new(recovery_reason))
            } else if is_dirty_shard {
                log::error!(
                    "Shard {collection_id}:{shard_id} is not fully initialized - loading as dummy shard"
                );
                // This dummy shard will be replaced only when it rejects an update (marked as dead so recovery process kicks in)
                Shard::Dummy(DummyShard::new(
                    "Dirty shard - shard is not fully initialized",
                ))
            } else {
                let res = LocalShard::load(
                    shard_id,
                    collection_id.clone(),
                    shard_path,
                    collection_config.clone(),
                    effective_optimizers_config.clone(),
                    shared_storage_config.clone(),
                    payload_index_schema.clone(),
                    true,
                    PersistedProxyChanges::Replay,
                    update_runtime.clone(),
                    search_runtime.clone(),
                    optimizer_resource_budget.clone(),
                )
                .await;

                match res {
                    Ok(shard) => Shard::Local(shard),
                    Err(err) => {
                        if !shared_storage_config.handle_collection_load_errors {
                            panic!("Failed to load local shard {shard_path:?}: {err}")
                        }

                        local_load_failure = true;

                        log::error!(
                            "Failed to load local shard {shard_path:?}, \
                             initializing \"dummy\" shard instead: \
                             {err}"
                        );

                        Shard::Dummy(DummyShard::new(format!(
                            "Failed to load local shard {shard_path:?}: {err}"
                        )))
                    }
                }
            };

            Some(shard)
        } else {
            None
        };

        let replica_set = Self {
            shard_id,
            shard_key: parking_lot::RwLock::new(shard_key),
            local: RwLock::new(local),
            remotes: RwLock::new(remote_shards),
            replica_state: replica_state.into(),
            // TODO: move to collection config
            locally_disabled_peers: Default::default(),
            shard_path: shard_path.to_path_buf(),
            notify_peer_failure_cb: on_peer_failure,
            abort_shard_transfer_cb: abort_shard_transfer,
            channel_service,
            collection_id,
            collection_config,
            optimizers_config: effective_optimizers_config,
            shared_storage_config,
            payload_index_schema,
            update_runtime,
            search_runtime,
            optimizer_resource_budget,
            write_ordering_lock: Mutex::new(()),
            clock_set: Default::default(),
            partial_snapshot_meta: PartialSnapshotMeta::default(),
            snapshot_recovery_lock: Default::default(),
            cleanup_marks: Default::default(),
        };

        // `active_remote_shards` includes `Active` and `ReshardingScaleDown` replicas!
        if local_load_failure && replica_set.active_shards(true).is_empty() {
            replica_set
                .locally_disabled_peers
                .write()
                .disable_peer(this_peer_id);
        }

        // Peers disabled before a restart may not be deactivated in consensus yet,
        // `sync_local_state` reports them to consensus again
        {
            let state = replica_set.replica_state.read();
            let mut locally_disabled_peers = replica_set.locally_disabled_peers.write();
            for (&peer_id, pending) in state.pending_deactivations() {
                if state.get_peer_state(peer_id) != Some(pending.state) {
                    continue;
                }
                let other_peers = state
                    .active_or_resharding_peers()
                    .filter(|id| id != &peer_id);
                if !locally_disabled_peers.is_disabled(peer_id)
                    && locally_disabled_peers.is_all_disabled(other_peers)
                {
                    continue;
                }
                locally_disabled_peers.disable_peer_with_from_state(peer_id, pending.from_state);
            }
        }

        replica_set
    }

    pub async fn stop_gracefully(&self) {
        if let Some(local) = self.local.write().await.take() {
            local.stop_gracefully().await;
        }
    }

    /// Block all access to the local shard until the returned guard is dropped. Test-only.
    #[cfg(any(test, feature = "testing"))]
    pub async fn lock_local_for_test(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, Option<crate::shards::shard::Shard>> {
        self.local.write().await
    }

    /// Synchronously flush every segment in the local shard. Test-only — `stop_gracefully`
    /// signals the periodic flush worker to stop but never triggers a final flush, so
    /// tests that need on-disk consistency without waiting for the periodic tick use this.
    #[cfg(test)]
    pub(crate) async fn force_flush_local_for_test(&self) {
        use crate::shards::shard::Shard;
        if let Some(Shard::Local(local)) = &*self.local.read().await {
            local.full_flush();
        }
    }

    /// The local shard's segments, for tests to inspect their layout and schema
    #[cfg(feature = "testing")]
    pub async fn local_segments_for_test(
        &self,
    ) -> Option<shard::segment_holder::locked::LockedSegmentHolder> {
        use crate::shards::shard::Shard;
        match &*self.local.read().await {
            Some(Shard::Local(local)) => Some(local.segments()),
            _ => None,
        }
    }

    /// Config cached by each optimizer on the local shard
    #[cfg(feature = "testing")]
    pub async fn local_optimizer_configs_for_test(
        &self,
    ) -> Option<Vec<shard::optimizers::config::SegmentOptimizerConfig>> {
        let local = self.local.read().await;
        let Some(Shard::Local(local)) = local.as_ref() else {
            return None;
        };

        let configs = local
            .optimizers
            .load()
            .iter()
            .map(|optimizer| optimizer.segment_optimizer_config().clone())
            .collect();
        Some(configs)
    }

    /// Optimizers currently installed on the local shard, for recreation tests
    #[cfg(feature = "testing")]
    pub async fn local_optimizers_for_test(&self) -> Option<Arc<Vec<Arc<Optimizer>>>> {
        let local = self.local.read().await;
        let local_shard = local.as_ref()?.local_shard()?;
        Some(local_shard.optimizers.load_full())
    }

    pub fn shard_key(&self) -> Option<ShardKey> {
        self.shard_key.read().clone()
    }

    pub fn this_peer_id(&self) -> PeerId {
        self.replica_state.read().this_peer_id
    }

    pub async fn has_remote_shard(&self) -> bool {
        !self.remotes.read().await.is_empty()
    }

    pub async fn has_local_shard(&self) -> bool {
        self.local.read().await.is_some()
    }

    /// History of the local shard, if this peer has one with local data.
    ///
    /// `None` without a local shard, for a dummy shard, or if it can't be read.
    pub async fn local_history(&self, timeout: Duration) -> Option<ShardHistory> {
        // Don't hold `local` while waiting on segment locks: a pending writer of `local` would
        // block every other reader of it for that long
        let reader = {
            let local = self.local.read().await;
            local.as_ref()?.local_shard()?.history_reader()
        };

        match reader.read(timeout).await {
            Ok(info) => Some(info),
            // Optional, and cluster info is polled often: don't flood the log on lock timeouts
            Err(err) => {
                log::debug!(
                    "Failed to read generations of local shard {}: {err}",
                    self.shard_id,
                );
                None
            }
        }
    }

    /// Checks if the shard exists locally and not a proxy.
    pub async fn is_local(&self) -> bool {
        let local_read = self.local.read().await;
        matches!(*local_read, Some(Shard::Local(_) | Shard::Dummy(_)))
    }

    pub async fn is_proxy(&self) -> bool {
        let local_read = self.local.read().await;
        match *local_read {
            None => false,
            Some(Shard::Local(_)) => false,
            Some(Shard::ForwardProxy(_)) => true,
            Some(Shard::QueueProxy(_)) => true,
            Some(Shard::Dummy(_)) => false,
        }
    }

    /// Whether this peer holds real points of the shard, also while proxied for a transfer
    pub async fn holds_local_data(&self) -> bool {
        let local_read = self.local.read().await;
        match *local_read {
            None => false,
            Some(Shard::Local(_) | Shard::ForwardProxy(_) | Shard::QueueProxy(_)) => true,
            Some(Shard::Dummy(_)) => false,
        }
    }

    pub async fn is_queue_proxy(&self) -> bool {
        let local_read = self.local.read().await;
        matches!(*local_read, Some(Shard::QueueProxy(_)))
    }

    pub async fn is_dummy(&self) -> bool {
        let local_read = self.local.read().await;
        matches!(*local_read, Some(Shard::Dummy(_)))
    }

    pub fn peers(&self) -> HashMap<PeerId, ReplicaState> {
        self.replica_state.read().peers().clone()
    }

    /// Checks if the current replica contains a unique source of truth and should never
    /// be deactivated or removed.
    /// If current replica is the only "alive" replica, it is considered the last source of truth.
    ///
    /// If our replica is `Initializing`, we consider it to be the last source of truth if there is
    /// no other active replicas. If we would deactivate it, it will be impossible to recover the
    /// replica later. This may happen if we got killed or crashed during collection creation.
    ///
    /// Same logic applies to `Listener` replicas, as they are not recoverable if there are no
    /// other active replicas.
    ///
    /// Examples:
    /// Active(this), Initializing(other), Initializing(other) -> true
    /// Active(this), Active(other) -> false
    /// Initializing(this) -> true
    /// Initializing(this), Initializing(other) -> true
    /// Initializing(this), Dead(other) -> true
    /// Initializing(this), Active(other) -> false
    /// Active(this), Initializing(other) -> true
    ///
    pub fn is_last_source_of_truth_replica(&self, peer_id: PeerId) -> bool {
        // This includes `Active` and `ReshardingScaleDown` replicas!
        let active_peers = self.replica_state.read().active_peers();
        if active_peers.is_empty()
            && let Some(peer_state) = self.peer_state(peer_id)
        {
            // If there are no other active peers, deactivating those replicas
            // is not recoverable, so it is considered the last source of truth,
            // even though it is not technically active.
            return matches!(
                peer_state,
                ReplicaState::Initializing | ReplicaState::Listener
            );
        }
        active_peers.len() == 1 && active_peers.contains(&peer_id)
    }

    pub fn peer_state(&self, peer_id: PeerId) -> Option<ReplicaState> {
        self.replica_state.read().get_peer_state(peer_id)
    }

    pub fn check_peers_state_all(&self, check: impl Fn(ReplicaState) -> bool) -> bool {
        self.replica_state.read().check_peers_state_all(check)
    }

    /// Whether at least one replica is active and not locally disabled
    ///
    /// Same as checking `active_shards(false)` is not empty, without collecting the peers.
    pub fn has_active_shard(&self) -> bool {
        let replica_state = self.replica_state.read();
        replica_state
            .peers()
            .iter()
            .any(|(&peer_id, state)| state.is_active() && !self.is_locally_disabled(peer_id))
    }

    /// List the peer IDs on which this shard is active
    /// - `remote_only`: if true, excludes the local peer ID from the result
    pub fn active_shards(&self, remote_only: bool) -> Vec<PeerId> {
        let replica_state = self.replica_state.read();
        replica_state
            .active_peers() // This includes `Active` and `ReshardingScaleDown` replicas!
            .into_iter()
            .filter(|&peer_id| {
                !self.is_locally_disabled(peer_id)
                    && (!remote_only || peer_id != replica_state.this_peer_id)
            })
            .collect()
    }

    pub fn readable_shards(&self) -> Vec<PeerId> {
        let replica_state = self.replica_state.read();
        replica_state
            .readable_peers() // This includes `ActiveRead`, `Active`, and `ReshardingScaleDown` replicas!
            .into_iter()
            .filter(|&peer_id| !self.is_locally_disabled(peer_id))
            .collect()
    }

    /// Wait for a local shard to be initialized.
    ///
    /// Uses a blocking thread internally.
    pub async fn wait_for_local(&self, timeout: Duration) -> CollectionResult<()> {
        self.wait_for(|replica_set_state| replica_set_state.is_local, timeout)
            .await
    }

    pub fn wait_for_state_condition_sync<F>(&self, check: F, timeout: Duration) -> bool
    where
        F: Fn(&ReplicaSetState) -> bool,
    {
        let replica_state = self.replica_state.clone();
        replica_state.wait_for(check, timeout)
    }

    /// Wait for a local shard to get into `state`
    ///
    /// Uses a blocking thread internally.
    pub async fn wait_for_local_state(
        &self,
        state: ReplicaState,
        timeout: Duration,
    ) -> CollectionResult<()> {
        self.wait_for(
            move |replica_set_state| {
                replica_set_state.get_peer_state(replica_set_state.this_peer_id) == Some(state)
            },
            timeout,
        )
        .await
    }

    /// Wait for a peer shard to get into `state`
    ///
    /// Uses a blocking thread internally.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn wait_for_state(
        &self,
        peer_id: PeerId,
        state: ReplicaState,
        timeout: Duration,
    ) -> impl Future<Output = CollectionResult<()>> + 'static {
        self.wait_for(
            move |replica_set_state| replica_set_state.get_peer_state(peer_id) == Some(state),
            timeout,
        )
    }

    /// Wait for a replica set state condition to be true.
    ///
    /// Uses a blocking thread internally.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub fn wait_for<F>(
        &self,
        check: F,
        timeout: Duration,
    ) -> impl Future<Output = CollectionResult<()>> + 'static
    where
        F: Fn(&ReplicaSetState) -> bool + Send + 'static,
    {
        // TODO: Propagate cancellation into `spawn_blocking` task!?

        let replica_state = self.replica_state.clone();
        let task = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            replica_state.wait_for(check, timeout)
        }));

        async move {
            let status = task.await.map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to wait for replica set state: {err}"
                ))
            })?;

            if status {
                Ok(())
            } else {
                Err(CollectionError::timeout(
                    timeout,
                    "wait for replica set state",
                ))
            }
        }
    }

    /// Replace the local shard with a dummy and create the shard initializing flag.
    ///
    /// The dummy is installed before the flag is created, so we do not leave the flag next to
    /// a valid local shard and load a dummy on restart.
    ///
    /// If the flag file can't be created, the operation is aborted and the previous shard is put back.
    /// If the flag file is created, but can't be synced to disk, the dummy stays installed.
    ///
    /// Returns the path to the flag.
    async fn replace_local_with_dummy(
        &self,
        local: &mut Option<Shard>,
        collection_path: &Path,
        message: &str,
    ) -> CollectionResult<PathBuf> {
        // Replace local shard with a dummy
        let shard = local.replace(Shard::Dummy(DummyShard::new(message)));

        // Create shard initializing flag.
        //
        // If we fail to create the flag, we can abort and put the shard back.
        let flag_path = shard_initializing_flag_path(collection_path, self.shard_id);
        let flag_file = match fs_err::tokio::File::create(&flag_path).await {
            Ok(flag_file) => flag_file,

            Err(err) => {
                *local = shard;
                return Err(CollectionError::from(err));
            }
        };

        // If we created the flag, we have to stop and drop the local shard and sync the flag to disk.
        //
        // Even if we fail to sync the flag, it might be persisted to disk,
        // so we can't put the shard back anymore.
        if let Some(shard) = shard {
            shard.stop_gracefully().await;
        }

        flag_file.sync_all().await?;
        sync_parent_dir_async(&flag_path).await?;

        // Return path to the flag
        Ok(flag_path)
    }

    /// Clears the local shard data and loads an empty local shard.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If the future is dropped, initialization is cancelled and the local shard is replaced with
    /// a dummy.
    pub async fn init_empty_local_shard(&self, collection_path: &Path) -> CollectionResult<()> {
        let mut local = self.local.write().await;

        // Replace the local shard with a dummy placeholder while the shard is (re)initialized,
        // and create the shard initializing flag.
        //
        // If initialization fails, is cancelled or the node crashes, `local` is never left as `None`,
        // and a crash is detected on restart, so the shard can be recovered.
        //
        // The flag is removed and the dummy is replaced after the shard is initialized.
        let shard_flag = self
            .replace_local_with_dummy(
                &mut local,
                collection_path,
                "Local shard is being initialized",
            )
            .await?;

        if let Err(err) = LocalShard::clear(&self.shard_path).await {
            let error = format!(
                "Failed to clear local shard at {:?}: {err}",
                self.shard_path,
            );

            log::error!("{error}");

            local.replace(Shard::Dummy(DummyShard::new(error)));
            return Err(err);
        }

        let local_shard_res = LocalShard::build(
            self.shard_id,
            self.collection_id.clone(),
            &self.shard_path,
            self.collection_config.clone(),
            self.shared_storage_config.clone(),
            self.payload_index_schema.clone(),
            self.update_runtime.clone(),
            self.search_runtime.clone(),
            self.optimizer_resource_budget.clone(),
            self.optimizers_config.clone(),
        )
        .await;

        match local_shard_res {
            Ok(local_shard) => {
                let res = remove_shard_initializing_flag(&shard_flag, Some(&self.shard_path)).await;

                if let Err(err) = res {
                    local_shard.stop_gracefully().await;
                    return Err(err);
                }

                local.replace(Shard::Local(local_shard));
                Ok(())
            }

            Err(err) => {
                let error = format!(
                    "Failed to initialize local shard at {:?}: {err}",
                    self.shard_path,
                );

                log::error!("{error}");

                local.replace(Shard::Dummy(DummyShard::new(error)));
                Err(err)
            }
        }
    }

    /// Replaces the local shard with the given one.
    pub async fn set_local(
        &self,
        local: LocalShard,
        state: Option<ReplicaState>,
    ) -> CollectionResult<Option<Shard>> {
        let old_shard = self.local.write().await.replace(Shard::Local(local));

        if !self.replica_state.read().is_local || state.is_some() {
            self.replica_state.write(|rs| {
                rs.is_local = true;
                if let Some(state) = state {
                    rs.set_peer_state(self.this_peer_id(), state);
                }
            })?;

            self.on_local_state_updated(state.unwrap_or(ReplicaState::Dead))
                .await?;
        }
        self.update_locally_disabled(self.this_peer_id());
        Ok(old_shard)
    }

    pub async fn remove_local(&self) -> CollectionResult<()> {
        // TODO: Ensure cancel safety!

        self.replica_state.write(|rs| {
            rs.is_local = false;
            let this_peer_id = rs.this_peer_id;
            rs.remove_peer_state(this_peer_id);
        })?;

        self.update_locally_disabled(self.this_peer_id());

        let removing_local = {
            let mut local = self.local.write().await;
            local.take()
        };

        if let Some(removing_local) = removing_local {
            // stop ongoing tasks and delete data
            removing_local.stop_gracefully().await;
            LocalShard::clear(&self.shard_path).await?;
        }
        Ok(())
    }

    pub async fn add_remote(&self, peer_id: PeerId, state: ReplicaState) -> CollectionResult<()> {
        debug_assert_ne!(peer_id, self.this_peer_id());

        self.replica_state
            .write(|rs| rs.set_peer_state(peer_id, state))?;

        if self.this_peer_id() == peer_id {
            self.on_local_state_updated(state).await?;
        } else {
            self.on_remote_state_updated(peer_id, state).await;
        }

        self.update_locally_disabled(peer_id);

        let mut remotes = self.remotes.write().await;

        // check remote already exists
        if remotes.iter().any(|remote| remote.peer_id == peer_id) {
            return Ok(());
        }

        remotes.push(RemoteShard::new(
            self.shard_id,
            self.collection_id.clone(),
            peer_id,
            self.channel_service.clone(),
        ));

        Ok(())
    }

    pub async fn remove_remote(&self, peer_id: PeerId) -> CollectionResult<()> {
        self.replica_state.write(|rs| {
            rs.remove_peer_state(peer_id);
        })?;

        self.update_locally_disabled(peer_id);

        let mut remotes = self.remotes.write().await;
        remotes.retain(|remote| remote.peer_id != peer_id);
        Ok(())
    }

    /// Change state of the replica to the given.
    /// Ensure that remote shard is initialized.
    pub async fn ensure_replica_with_state(
        &self,
        peer_id: PeerId,
        state: ReplicaState,
    ) -> CollectionResult<()> {
        if peer_id == self.this_peer_id() {
            self.set_replica_state(peer_id, state).await?;
        } else {
            // Create remote shard if necessary
            self.add_remote(peer_id, state).await?;
        }
        Ok(())
    }

    pub async fn set_replica_state(
        &self,
        peer_id: PeerId,
        state: ReplicaState,
    ) -> CollectionResult<()> {
        log::debug!(
            "Changing local shard {}:{} state from {:?} to {state:?}",
            self.collection_id,
            self.shard_id,
            self.replica_state.read().get_peer_state(peer_id),
        );

        self.replica_state.write(|rs| {
            if rs.this_peer_id == peer_id {
                rs.is_local = true;
            }
            rs.set_peer_state(peer_id, state);
        })?;

        if self.this_peer_id() == peer_id {
            self.on_local_state_updated(state).await?;
        } else {
            self.on_remote_state_updated(peer_id, state).await;
        }

        self.update_locally_disabled(peer_id);
        Ok(())
    }

    /// Called when the local replica state is updated
    ///
    /// Not called if:
    /// - there is no local shard
    /// - the local shard is removed
    async fn on_local_state_updated(&self, new_state: ReplicaState) -> CollectionResult<()> {
        // Update newest clocks snapshot on each state change
        if let Some(local_shard) = self.local.read().await.as_ref() {
            if new_state.is_active() {
                local_shard.clear_newest_clocks_snapshot().await?;
            } else {
                local_shard.take_newest_clocks_snapshot().await?;
            }
            // Reset WAL retention to normal whenever local shard changes state
            local_shard.set_normal_wal_retention().await;
        }

        Ok(())
    }

    /// Called when a peer state is changed (except local peer).
    ///
    async fn on_remote_state_updated(&self, _peer_id: PeerId, _new_state: ReplicaState) {
        let mut is_any_remote_dead = false;
        let mut is_local_active = false;
        let this_peer_id = self.this_peer_id();

        for (peer_id, peer_state) in self.replica_state.read().peers().iter() {
            if *peer_id == this_peer_id {
                if peer_state.is_active() {
                    is_local_active = true;
                }
            } else if peer_state.requires_recovery() {
                is_any_remote_dead = true;
            }
        }

        {
            let local_opt = self.local.read().await;
            if let Some(local_shard) = local_opt.as_ref() {
                if is_local_active && is_any_remote_dead {
                    local_shard.set_extended_wal_retention().await;
                } else {
                    local_shard.set_normal_wal_retention().await;
                }
            }
        }
    }

    pub async fn remove_peer(&self, peer_id: PeerId) -> CollectionResult<()> {
        if self.this_peer_id() == peer_id {
            self.remove_local().await?;
        } else {
            self.remove_remote(peer_id).await?;
        }
        Ok(())
    }

    pub async fn apply_state(
        &self,
        replicas: HashMap<PeerId, ReplicaState>,
        shard_key: Option<ShardKey>,
    ) -> CollectionResult<()> {
        let old_peers = self.replica_state.read().peers().clone();

        self.replica_state.write(|state| {
            state.set_peers(replicas.clone());
        })?;

        if let Some(&state) = replicas.get(&self.this_peer_id()) {
            self.on_local_state_updated(state).await?;
        }

        self.locally_disabled_peers.write().clear();

        let removed_peers = old_peers
            .keys()
            .filter(|peer_id| !replicas.contains_key(peer_id))
            .copied()
            .collect::<Vec<_>>();
        for peer_id in removed_peers {
            self.remove_peer(peer_id).await?;
        }

        for (peer_id, state) in replicas {
            let peer_already_exists = old_peers.contains_key(&peer_id);

            if peer_already_exists {
                // do nothing
                // We only need to change state and it is already saved
                continue;
            }

            if peer_id == self.this_peer_id() {
                // Consensus wants a local replica on this peer
                let local_shard = LocalShard::build(
                    self.shard_id,
                    self.collection_id.clone(),
                    &self.shard_path,
                    self.collection_config.clone(),
                    self.shared_storage_config.clone(),
                    self.payload_index_schema.clone(),
                    self.update_runtime.clone(),
                    self.search_runtime.clone(),
                    self.optimizer_resource_budget.clone(),
                    self.optimizers_config.clone(),
                )
                .await?;

                match state {
                    ReplicaState::Active
                    | ReplicaState::Listener
                    | ReplicaState::ReshardingScaleDown => {
                        // No way we can provide up-to-date replica right away at this point,
                        // so we report a failure to consensus
                        let existing = self.set_local(local_shard, Some(state)).await?;
                        if let Some(existing) = existing {
                            existing.stop_gracefully().await;
                        }
                        self.notify_peer_failure(peer_id, Some(state));
                    }

                    ReplicaState::Dead
                    | ReplicaState::Partial
                    | ReplicaState::ManualRecovery
                    | ReplicaState::Initializing
                    | ReplicaState::PartialSnapshot
                    | ReplicaState::Recovery
                    | ReplicaState::Resharding
                    | ReplicaState::ActiveRead => {
                        let existing = self.set_local(local_shard, Some(state)).await?;
                        if let Some(existing) = existing {
                            existing.stop_gracefully().await;
                        }
                    }
                }

                continue;
            }

            // Otherwise it is a missing remote replica, we simply create it

            let new_remote = RemoteShard::new(
                self.shard_id,
                self.collection_id.clone(),
                peer_id,
                self.channel_service.clone(),
            );
            self.remotes.write().await.push(new_remote);
        }

        // Apply shard key
        *self.shard_key.write() = shard_key;

        Ok(())
    }

    /// ## Cancel safety
    ///
    /// This function is **not** cancel safe.
    pub(crate) async fn on_optimizer_config_update(&self) -> CollectionResult<()> {
        let read_local = self.local.read().await;
        if let Some(shard) = &*read_local {
            shard.on_optimizer_config_update().await
        } else {
            Ok(())
        }
    }

    /// Whether the local shard, if any, has an optimizer error recorded.
    pub(crate) async fn has_local_optimizer_errors(&self) -> bool {
        match self
            .local
            .read()
            .await
            .as_ref()
            .and_then(|shard| shard.local_shard())
        {
            Some(local_shard) => local_shard.has_optimizer_errors().await,
            None => false,
        }
    }

    /// Apply shard's strict mode configuration update
    ///
    /// The actual rate limiters live on `LocalShard`, so this just delegates
    /// while we hold the local-shard write lock.
    pub(crate) async fn on_strict_mode_config_update(
        &self,
        new_strict_mode: &StrictModeConfig,
    ) -> CollectionResult<()> {
        if let Some(shard) = self.local.write().await.as_mut() {
            shard.on_strict_mode_config_update(new_strict_mode);
        }
        Ok(())
    }

    /// Check if there are any locally disabled peers
    /// And if so, report them to the consensus
    pub fn sync_local_state<F>(&self, get_shard_transfers: F) -> CollectionResult<()>
    where
        F: Fn(ShardId, PeerId) -> Vec<ShardTransfer>,
    {
        let peers_to_notify: Vec<_> = self
            .locally_disabled_peers
            .write()
            .notify_elapsed()
            .collect();

        for (failed_peer_id, from_state) in peers_to_notify {
            self.notify_peer_failure(failed_peer_id, from_state);

            for transfer in get_shard_transfers(self.shard_id, failed_peer_id) {
                self.abort_shard_transfer(
                    transfer,
                    &format!(
                        "{failed_peer_id}/{}:{} replica failed",
                        self.collection_id, self.shard_id,
                    ),
                );
            }
        }

        if let Err(err) = self.save_locally_disabled() {
            log::error!(
                "Failed to save locally disabled peers of shard {}:{}: {err}",
                self.collection_id,
                self.shard_id,
            );
        }

        Ok(())
    }

    pub(crate) async fn health_check(&self, peer_id: PeerId) -> CollectionResult<()> {
        let remotes = self.remotes.read().await;

        let Some(remote) = remotes.iter().find(|remote| remote.peer_id == peer_id) else {
            return Err(CollectionError::not_found(format!(
                "{}/{}:{} shard",
                peer_id, self.collection_id, self.shard_id
            )));
        };

        remote.health_check().await?;

        Ok(())
    }

    /// Request the recovery point of a remote replica, with how many records its WAL delta scan can
    /// read
    pub(crate) async fn remote_shard_recovery_point(
        &self,
        peer_id: PeerId,
    ) -> CollectionResult<RemoteRecoveryPoint> {
        let remotes = self.remotes.read().await;

        let Some(remote) = remotes.iter().find(|remote| remote.peer_id == peer_id) else {
            return Err(CollectionError::not_found(format!(
                "{}/{}:{} shard",
                peer_id, self.collection_id, self.shard_id
            )));
        };

        remote
            .shard_recovery_point_with_tagged_records(&self.collection_id, self.shard_id)
            .await
    }

    fn init_remote_shards(
        shard_id: ShardId,
        collection_id: CollectionId,
        state: &ReplicaSetState,
        channel_service: &ChannelService,
    ) -> Vec<RemoteShard> {
        state
            .peers()
            .iter()
            .filter(|(peer, _)| **peer != state.this_peer_id)
            .map(|(peer_id, _is_active)| {
                RemoteShard::new(
                    shard_id,
                    collection_id.clone(),
                    *peer_id,
                    channel_service.clone(),
                )
            })
            .collect()
    }

    /// Check if peer is suitable for rate limiting
    fn peer_is_write_rate_limitable(&self, peer_id: PeerId) -> bool {
        self.peer_state(peer_id)
            .is_some_and(ReplicaState::is_write_rate_limitable)
    }

    fn peer_is_readable(&self, peer_id: PeerId) -> bool {
        let peer_state = self.peer_state(peer_id);
        let is_readable = match peer_state {
            Some(state) => state.is_readable(),
            None => false,
        };

        is_readable && !self.is_locally_disabled(peer_id)
    }

    fn peer_is_updatable(&self, peer_id: PeerId) -> bool {
        let peer_state = self.peer_state(peer_id);
        let is_updatable = match peer_state {
            Some(state) => state.is_updatable(),
            None => false,
        };

        is_updatable && !self.is_locally_disabled(peer_id)
    }

    /// Check if this shard is a resharding target still receiving points.
    /// True only while no replica is readable.
    pub fn shard_is_resharding_target(&self) -> bool {
        let replica_state = self.replica_state.read();
        let peers = replica_state.peers();
        peers
            .values()
            .any(|&state| state == ReplicaState::Resharding)
            && !peers.values().any(|state| state.is_readable())
    }

    /// Check if this shard is active.
    /// By active, we mean, that at least one replica have `is_active` state.
    /// It is possible, that some replicas are not active, if they are created in a `Partial` state.
    /// For example, during tenant promotion.
    pub fn shard_is_active(&self) -> bool {
        let replica_state = self.replica_state.read();
        replica_state
            .peers()
            .values()
            .any(|state| state.is_active())
    }

    /// Check if this peer can be used as a source of truth within a shard_id.
    /// For instance:
    /// - It can be the only receiver of updates
    /// - It can be a primary replica for ordered writes
    fn peer_can_be_source_of_truth(&self, peer_id: PeerId) -> bool {
        let can_be_source_of_truth = match self.peer_state(peer_id) {
            Some(state) => state.can_be_source_of_truth(),
            None => false,
        };

        can_be_source_of_truth && !self.is_locally_disabled(peer_id)
    }

    fn peer_is_initializing(&self, peer_id: PeerId) -> bool {
        let is_initializing = matches!(self.peer_state(peer_id), Some(ReplicaState::Initializing));
        is_initializing && !self.is_locally_disabled(peer_id)
    }

    fn is_locally_disabled(&self, peer_id: PeerId) -> bool {
        self.locally_disabled_peers.read().is_disabled(peer_id)
    }

    /// Locally disable given peer
    ///
    /// Disables the peer and notifies consensus periodically.
    ///
    /// Prevents disabling the last peer (according to consensus).
    ///
    /// If `from_state` is given, the peer will only be disabled if the given state matches
    /// consensus.
    pub fn add_locally_disabled(
        &self,
        state: Option<&ReplicaSetState>,
        peer_id: PeerId,
        from_state: Option<ReplicaState>,
    ) {
        let mut state_guard = None;

        let state = match state {
            Some(state) => state,
            None => state_guard.insert(self.replica_state.read()),
        };

        let other_peers = state
            .active_or_resharding_peers()
            .filter(|id| id != &peer_id);

        let mut locally_disabled_peers_guard = self.locally_disabled_peers.upgradable_read();

        // Prevent disabling last peer in consensus
        {
            if !locally_disabled_peers_guard.is_disabled(peer_id)
                && locally_disabled_peers_guard.is_all_disabled(other_peers)
            {
                log::warn!("Cannot locally disable last active peer {peer_id} for replica");
                return;
            }
        }

        locally_disabled_peers_guard.with_upgraded(|locally_disabled_peers| {
            if locally_disabled_peers.disable_peer_and_notify_if_elapsed(peer_id, from_state) {
                self.notify_peer_failure(peer_id, from_state);
            }
        });
    }

    /// Make sure that locally disabled peers do not contradict the consensus
    fn update_locally_disabled(&self, peer_id_to_remove: PeerId) {
        // Take the state lock before the registry lock, same order as the other users of both
        let state = self.replica_state.read();
        let mut locally_disabled_peers = self.locally_disabled_peers.write();

        // Check that we are not trying to disable the last active peer
        if locally_disabled_peers.is_all_disabled(state.active_or_resharding_peers()) {
            log::warn!("Resolving consensus/local state inconsistency");
            locally_disabled_peers.clear();
        } else {
            locally_disabled_peers.enable_peer(peer_id_to_remove);
        }
    }

    /// Persist locally disabled peers, so they are reported to consensus again after a restart
    fn save_locally_disabled(&self) -> CollectionResult<()> {
        if self.locally_disabled_peers.read().is_empty()
            && self.replica_state.read().pending_deactivations().is_empty()
        {
            return Ok(());
        }

        self.replica_state.write_optional(|rs| {
            // Read the registry while holding the state write lock, so concurrent saves
            // are serialized and a stale copy can't overwrite a newer one
            let disabled_peers: HashMap<_, _> = self
                .locally_disabled_peers
                .read()
                .disabled_peers()
                .into_iter()
                .filter_map(|(peer_id, from_state)| {
                    // Keep the observed state apart from the proposal precondition, which is
                    // `None` for some states, so every disabled peer is restored after a restart
                    let state = rs.get_peer_state(peer_id)?;
                    if state == ReplicaState::Dead || from_state.is_some_and(|from| from != state) {
                        return None;
                    }
                    Some((peer_id, PendingDeactivation { state, from_state }))
                })
                .collect();

            if rs.pending_deactivations() == &disabled_peers {
                return None;
            }

            let mut rs = rs.clone();
            rs.set_pending_deactivations(disabled_peers);
            Some(rs)
        })?;
        Ok(())
    }

    fn notify_peer_failure(&self, peer_id: PeerId, from_state: Option<ReplicaState>) {
        log::debug!("Notify peer failure: {peer_id}");
        self.notify_peer_failure_cb.deref()(peer_id, self.shard_id, from_state)
    }

    fn abort_shard_transfer(&self, transfer: ShardTransfer, reason: &str) {
        log::debug!(
            "Abort {}:{} / {} -> {} shard transfer",
            self.collection_id,
            transfer.shard_id,
            transfer.from,
            transfer.to,
        );

        self.abort_shard_transfer_cb.deref()(transfer, reason)
    }

    /// Get shard recovery point for WAL.
    pub(crate) async fn shard_recovery_point(&self) -> CollectionResult<RecoveryPoint> {
        let local_shard = self.local.read().await;
        let Some(local_shard) = local_shard.as_ref() else {
            return Err(CollectionError::not_found("Peer does not have local shard"));
        };

        local_shard.shard_recovery_point().await
    }

    /// How many records a WAL delta scan can read backwards from the end of the local shard's WAL
    pub(crate) async fn tagged_records(&self) -> CollectionResult<u64> {
        let local_shard = self.local.read().await;
        let Some(local_shard) = local_shard.as_ref() else {
            return Err(CollectionError::not_found("Peer does not have local shard"));
        };

        local_shard.tagged_records().await
    }

    /// Update the cutoff point for the local shard.
    pub(crate) async fn update_shard_cutoff_point(
        &self,
        cutoff: &RecoveryPoint,
    ) -> CollectionResult<()> {
        let local_shard = self.local.read().await;
        let Some(local_shard) = local_shard.as_ref() else {
            return Err(CollectionError::not_found("Peer does not have local shard"));
        };

        local_shard.update_cutoff(cutoff).await
    }

    /// Get the last N entries from the WAL.
    pub(crate) async fn get_wal_entries(
        &self,
        count: u64,
    ) -> CollectionResult<Vec<(SeqNumberType, OperationWithClockTag)>> {
        let local = self.local.read().await;

        let Some(local) = local.as_ref() else {
            return Err(CollectionError::not_found("Peer does not have local shard"));
        };

        local.get_wal_entries(count).await
    }

    pub(crate) fn get_snapshots_storage_manager(&self) -> CollectionResult<SnapshotStorageManager> {
        SnapshotStorageManager::new(&self.shared_storage_config.snapshots_config)
    }

    pub(crate) async fn trigger_optimizers(&self) -> bool {
        let shard = self.local.read().await;
        let Some(shard) = shard.as_ref() else {
            return false;
        };
        shard.trigger_optimizers();
        true
    }

    /// Returns the estimated size of all local segments.
    /// Since this locks all segments you should cache this value in performance critical scenarios!
    pub(crate) async fn calculate_local_shard_stats(
        &self,
    ) -> CollectionResult<Option<CollectionSizeStats>> {
        let Some(segments) = self.local.read().await.as_ref().and_then(|i| match i {
            Shard::Local(local) => Some(
                // Collect the segments first so we don't have the segment holder locked for the entire duration of the loop.
                local
                    .segments
                    .read()
                    .iter()
                    .map(|i| i.1.clone())
                    .collect::<Vec<_>>(),
            ),
            Shard::ForwardProxy(_) | Shard::QueueProxy(_) | Shard::Dummy(_) => None,
        }) else {
            return Ok(None);
        };

        let handle = spawn_blocking(move || {
            let mut total_vector_size = 0;
            let mut total_payload_size = 0;
            let mut total_points = 0;

            for segment in segments {
                let size_info = segment.get().read().size_info();
                total_vector_size += size_info.vectors_size_bytes;
                total_payload_size += size_info.payloads_size_bytes;
                total_points += size_info.num_points;
            }

            (total_vector_size, total_payload_size, total_points)
        });
        let (total_vector_size, total_payload_size, total_points) =
            AbortOnDropHandle::new(handle).await?;

        Ok(Some(CollectionSizeStats {
            vector_storage_size: total_vector_size,
            payload_storage_size: total_payload_size,
            points_count: total_points,
        }))
    }

    pub(crate) fn payload_index_schema(&self) -> Arc<SaveOnDisk<PayloadIndexSchema>> {
        self.payload_index_schema.clone()
    }

    /// Get optimizations info for this shard replica set.
    ///
    /// Collects data from local shard (optimizers log + planned optimizations)
    /// and from remote shards via gRPC, then merges the results.
    pub async fn optimizations(
        &self,
        options: OptimizationsRequestOptions,
    ) -> CollectionResult<OptimizationsResponse> {
        let OptimizationsRequestOptions {
            queued: _,
            completed_limit,
            idle_segments: _,
        } = options;

        // Collect from local and remote shards concurrently
        let local_future = self.local_optimizations(options);
        let remote_futures = async {
            let remotes = self.remotes.read().await;
            let futures: Vec<_> = remotes
                .iter()
                .filter(|remote| self.peer_is_updatable(remote.peer_id))
                .map(|remote| remote.optimizations(options))
                .collect();
            futures::future::try_join_all(futures).await
        };

        let (mut response, remote_responses) =
            futures::future::try_join(local_future, remote_futures).await?;

        for remote_response in remote_responses {
            response.merge(remote_response);
        }

        // Sort from newest to oldest
        response
            .running
            .sort_by_key(|v| std::cmp::Reverse(v.progress.started_at));

        if let Some(completed) = &mut response.completed {
            completed.sort_by_key(|v| std::cmp::Reverse(v.progress.started_at));
            if let Some(limit) = completed_limit {
                completed.truncate(limit);
            }
        }

        Ok(response)
    }

    /// Get memory report from only the local shard.
    ///
    /// Used by the internal gRPC handler to return local data
    /// without querying remote shards (which would cause recursion).
    pub async fn local_memory_report(
        &self,
    ) -> CollectionResult<crate::common::memory_reporter::CollectionMemoryReport> {
        let local = self.local.read().await;
        match local.as_ref() {
            Some(Shard::Local(local_shard)) => local_shard.memory_report().await,
            Some(Shard::ForwardProxy(forward_shard)) => forward_shard.memory_report().await,
            Some(Shard::QueueProxy(queue_shard)) => queue_shard.memory_report().await,
            Some(Shard::Dummy(_)) | None => {
                Ok(crate::common::memory_reporter::CollectionMemoryReport::default())
            }
        }
    }

    /// Collect memory reports from both local and remote shards.
    pub async fn memory_report(
        &self,
    ) -> CollectionResult<crate::common::memory_reporter::CollectionMemoryReport> {
        use crate::common::memory_reporter::CollectionMemoryReport;

        let local_future = self.local_memory_report();
        let remote_futures = async {
            let remotes = self.remotes.read().await;
            let futures: Vec<_> = remotes
                .iter()
                .map(|remote| remote.memory_report())
                .collect();
            futures::future::try_join_all(futures).await
        };

        let (local_report, remote_reports) =
            futures::future::try_join(local_future, remote_futures).await?;

        let mut all_reports = vec![local_report];
        all_reports.extend(remote_reports);
        Ok(CollectionMemoryReport::merge_all(all_reports))
    }

    /// Get optimizations info from only the local shard.
    ///
    /// This is used by the internal gRPC handler to return local data
    /// without querying remote shards (which would cause recursion).
    pub async fn local_optimizations(
        &self,
        options: OptimizationsRequestOptions,
    ) -> CollectionResult<OptimizationsResponse> {
        let OptimizationsRequestOptions {
            queued: with_queued,
            completed_limit,
            idle_segments: with_idle_segments,
        } = options;

        let mut running = Vec::new();
        let mut completed = Vec::new();
        let mut idle_segments = with_idle_segments.then_some(Vec::new());
        let mut queued = with_queued.then_some(Vec::new());

        let mut queued_optimizations = 0;
        let mut queued_segments = 0;
        let mut queued_points = 0;
        let mut idle_segments_count = 0;

        let local = self.local.read().await;

        let is_updatable = self.peer_is_updatable(self.this_peer_id());

        if let Some(shard) = local.as_ref()
            && is_updatable
        {
            if let Some(log) = shard.optimizers_log() {
                for tracker in log.lock().iter() {
                    if tracker.state.lock().status.is_running() {
                        running.push(tracker.to_optimization());
                    } else if completed_limit.is_some() {
                        completed.push(tracker.to_optimization());
                    }
                }
            }
            if let Some(shard_optimizations) = shard.optimizations() {
                let LocalShardOptimizations {
                    queued: local_queued,
                    idle_segments: local_idle_segments,
                } = shard_optimizations;

                queued_optimizations += local_queued.len();
                for queued_optimization in &local_queued {
                    queued_segments += queued_optimization.segments.len();
                    for segment in &queued_optimization.segments {
                        queued_points += segment.points_count;
                    }
                }
                idle_segments_count += local_idle_segments.len();
                if let Some(queued) = &mut queued {
                    queued.extend(local_queued);
                }
                if let Some(idle_segments) = &mut idle_segments {
                    idle_segments.extend(local_idle_segments);
                }
            }
        }

        // Sort from newest to oldest
        running.sort_by_key(|v| std::cmp::Reverse(v.progress.started_at));

        Ok(OptimizationsResponse {
            summary: OptimizationsSummary {
                queued_optimizations,
                queued_segments,
                queued_points,
                idle_segments: idle_segments_count,
            },
            running,
            queued,
            completed: completed_limit.map(|completed_limit| {
                completed.sort_by_key(|v| std::cmp::Reverse(v.progress.started_at));
                completed.truncate(completed_limit);
                completed
            }),
            idle_segments,
        })
    }

    /// Truncate unapplied WAL records for the local shard (if present).
    /// Returns amount of removed records.
    pub async fn truncate_unapplied_wal(&self) -> CollectionResult<usize> {
        let local = self.local.read().await;
        let Some(local) = local.as_ref() else {
            // No local shard to drop WAL from.
            return Ok(0);
        };

        let removed_records_count = local.truncate_unapplied_wal().await?;
        if removed_records_count > 0 {
            log::debug!(
                "Dropped {} WAL records from shard {}:{}",
                removed_records_count,
                self.collection_id,
                self.shard_id,
            );
        }
        Ok(removed_records_count)
    }
}

/// Represents a change in replica set, due to scaling of `replication_factor`
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Hash, Clone)]
pub enum Change {
    Remove(ShardId, PeerId),
}

// Speeds up compilation of the `qdrant` binary, see `common::impl_send_sync_checked`.
common::impl_send_sync_checked!(ShardReplicaSet {
    local,
    remotes,
    replica_state,
    locally_disabled_peers,
    shard_path,
    shard_id,
    shard_key,
    notify_peer_failure_cb,
    abort_shard_transfer_cb,
    channel_service,
    collection_id,
    collection_config,
    optimizers_config,
    shared_storage_config,
    payload_index_schema,
    update_runtime,
    search_runtime,
    optimizer_resource_budget,
    write_ordering_lock,
    clock_set,
    partial_snapshot_meta,
    snapshot_recovery_lock,
    cleanup_marks,
});
