mod action_applier;
mod collection_container;
mod collection_meta_ops;
mod create_collection;
pub mod dispatcher;
mod limits;
mod point_ops;
mod point_ops_internal;
pub mod request_hw_counter;
mod runtimes;
mod snapshots;
mod telemetry;
mod temp_directories;
pub mod transfer;

use std::cmp::max;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use api::rest::models::HardwareUsage;
use collection::collection::{Collection, RequestShardTransfer};
use collection::common::adaptive_handle::{AdaptiveSearchHandle, SearchMode};
use collection::config::{CollectionConfigInternal, default_replication_factor};
use collection::operations::types::*;
use collection::shards::channel_service::ChannelService;
use collection::shards::replica_set::AbortShardTransferCallback;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::shard::{PeerId, ShardId};
use collection::shards::shard_holder::cleanup_marker::TransferCleanup;
use collection::shards::{CollectionId, replica_set};
use common::ambient::hw::{HwMetric, HwSharedDrain};
use common::budget::ResourceBudget;
use common::cpu::get_num_cpus;
use common::fs::safe_delete_in_tmp;
use dashmap::DashMap;
use fs_err as fs;
use fs_err::tokio as tokio_fs;
use futures::{StreamExt, stream};
use segment::data_types::collection_defaults::CollectionConfigDefaults;
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{Mutex, RwLock, Semaphore};

pub(crate) use self::collection_meta_ops::apply_alias_actions;
use self::dispatcher::TocDispatcher;
use self::temp_directories::DELETED_SUBDIR_NAME;
use crate::ConsensusOperations;
use crate::content_manager::alias_mapping::AliasPersistence;
use crate::content_manager::collection_meta_ops::CreateCollectionOperation;
use crate::content_manager::collections_ops::{Checker, Collections};
use crate::content_manager::consensus::operation_sender::OperationSender;
use crate::content_manager::errors::{StorageError, StorageResult};
use crate::content_manager::shard_distribution::ShardDistributionProposal;
use crate::content_manager::toc::telemetry::TocTelemetryCollector;
use crate::quota::{self, QuotaConfig, QuotaManager};
use crate::rbac::{Access, AccessRequirements, CollectionMultipass, CollectionPass};
use crate::shared_indexing::{
    SHARED_INDEXING_SWITCH_VERSION, SharedIndexingConfig, SharedIndexingSwitch,
};
use crate::types::StorageConfig;

pub const ALIASES_PATH: &str = "aliases";
pub const COLLECTIONS_DIR: &str = "collections";
pub const FULL_SNAPSHOT_FILE_NAME: &str = "full-snapshot";

/// How long to wait till deleted collection is released from previous operations
pub const COLLECTION_DELETE_WAIT_TIMEOUT: Duration = Duration::from_secs(60 * 10); // 10 mins
pub const COLLECTION_DELETE_SPIN_INTERVAL: Duration = Duration::from_millis(200);

/// The main object of the service. It holds all objects, required for proper functioning.
///
/// In most cases only one `TableOfContent` is enough for service. It is created only once during
/// the launch of the service.
pub struct TableOfContent {
    collections: Arc<RwLock<Collections>>,
    pub(crate) storage_config: Arc<StorageConfig>,
    /// Adaptive wrapper that routes search `spawn_blocking` calls between
    /// the high-CPU and high-IO search runtimes based on process CPU usage.
    adaptive_search_handle: AdaptiveSearchHandle,
    /// Search runtime sized for CPU-bound load (`high_cpu_blocking_threads` in
    /// TOC runtime setup — typically one blocking thread per CPU when
    /// `max_search_threads` is unset). Owned here so the runtime outlives all
    /// Handles routed through `adaptive_search_handle`.
    _high_cpu_search_runtime: Runtime,
    /// Search runtime sized for IO-bound load (`high_io_blocking_threads`,
    /// which delegates to `common::defaults::search_thread_count`). Owned here
    /// for the same reason as `_high_cpu_search_runtime`.
    _high_io_search_runtime: Runtime,
    update_runtime: Runtime,
    general_runtime: Runtime,
    /// Global CPU budget in number of cores for all optimization tasks.
    /// Assigns CPU permits to tasks to limit overall resource utilization.
    optimizer_resource_budget: ResourceBudget,
    alias_persistence: RwLock<AliasPersistence>,
    pub this_peer_id: PeerId,
    channel_service: ChannelService,
    /// Backlink to the consensus, if none - single node mode
    consensus_proposal_sender: Option<OperationSender>,
    /// Dispatcher for access to table of contents and consensus, if none - single node mode
    toc_dispatcher: parking_lot::Mutex<Option<TocDispatcher>>,
    /// Prevent DDoS of too many concurrent updates in distributed mode.
    /// One external update usually triggers multiple internal updates, which breaks internal
    /// timings. For example, the health check timing and consensus timing.
    ///
    /// If not defined - no rate limiting is applied.
    update_rate_limiter: Option<Semaphore>,
    /// A lock to prevent concurrent collection creation.
    /// Effectively, this lock ensures that `create_collection` is called sequentially.
    collection_create_lock: Mutex<()>,
    /// Aggregation of all hardware measurements for each alias or collection config.
    collection_hw_metrics: DashMap<CollectionId, Arc<HwSharedDrain>>,
    /// Collector for various telemetry/metrics.
    telemetry: TocTelemetryCollector,
    /// Cluster-wide resource quotas, applied to updates on top of strict mode.
    quota_manager: Arc<QuotaManager>,
    /// Cluster-wide switch of shared indexing for new index builds.
    shared_indexing: SharedIndexingSwitch,
    /// Collections changed outside consensus since the last state machine resync
    dirty_collections: parking_lot::Mutex<BTreeSet<CollectionId>>,
    /// Set once this peer caught up with consensus, then every collection cleans shards marked by
    /// an aborted scale-down when triggered
    marker_cleanup_enabled: AtomicBool,
}

impl TableOfContent {
    /// Allow cleaning shards marked by an aborted scale-down, in every collection now and added
    /// later, and clean the ones marked now
    ///
    /// Call once this peer caught up with consensus, or at once in single node mode.
    pub async fn enable_marker_cleanup(&self) {
        self.marker_cleanup_enabled
            .store(true, std::sync::atomic::Ordering::Release);
        for collection in self.collections.read().await.values() {
            collection.enable_marker_cleanup();
        }
    }

    /// Enable marker cleanup of a newly added collection, if it is enabled already
    pub(crate) fn enable_marker_cleanup_if_enabled(&self, collection: &Collection) {
        if self
            .marker_cleanup_enabled
            .load(std::sync::atomic::Ordering::Acquire)
        {
            collection.enable_marker_cleanup();
        }
    }

    /// PeerId does not change during execution so it is ok to copy it here.
    pub fn new(
        storage_config: &StorageConfig,
        optimizer_resource_budget: ResourceBudget,
        channel_service: ChannelService,
        this_peer_id: PeerId,
        consensus_proposal_sender: Option<OperationSender>,
    ) -> StorageResult<Self> {
        let collections_path = storage_config.storage_path.join(COLLECTIONS_DIR);
        fs::create_dir_all(&collections_path)?;
        if let Some(path) = storage_config.temp_path.as_deref() {
            fs::create_dir_all(path)?;
        }

        // Clean up stale temporary directories before loading collections.
        // Must happen before WAL application to avoid interference from leftover
        // temp files (e.g. interrupted snapshot transfers from a previous run).
        temp_directories::clear_tmp_directories(storage_config)?;

        // Build the runtimes. They must be constructed outside any async
        // context so they can be dropped from a sync context without panic.
        let max_search_threads = storage_config.performance.max_search_threads;
        let high_cpu_search_runtime = runtimes::create_high_cpu_search_runtime(max_search_threads)
            .map_err(|err| {
                StorageError::service_error(format!("Can't create high-CPU search runtime: {err}"))
            })?;
        let high_io_search_runtime = runtimes::create_high_io_search_runtime(max_search_threads)
            .map_err(|err| {
                StorageError::service_error(format!("Can't create high-IO search runtime: {err}"))
            })?;
        let update_runtime = runtimes::create_update_runtime(
            storage_config.performance.max_optimization_runtime_threads,
        )
        .map_err(|err| {
            StorageError::service_error(format!("Can't create update runtime: {err}"))
        })?;
        let general_runtime = runtimes::create_general_purpose_runtime().map_err(|err| {
            StorageError::service_error(format!("Can't create general purpose runtime: {err}"))
        })?;

        let adaptive_search_handle = AdaptiveSearchHandle::new(
            high_cpu_search_runtime.handle().clone(),
            high_io_search_runtime.handle().clone(),
        );

        let collection_paths = fs::read_dir(&collections_path)?;
        let is_distributed = consensus_proposal_sender.is_some();

        // Installed before the collections that use it: it is the node's only
        // reader of memory and disk usage, and the shards loaded below already go
        // through it to size up their optimizations and WAL writes.
        let quota_manager = Arc::new(QuotaManager::load_or_init(
            &storage_config.storage_path,
            storage_config.quotas.unwrap_or_default(),
        )?);
        quota::set_global(quota_manager.clone());

        // Also before the collections: their optimizations may start building right away,
        // and a disabled switch must hold from the first build on.
        let shared_indexing = SharedIndexingSwitch::load(&storage_config.storage_path)?;

        // Collect valid collection paths for loading
        let mut collection_load_tasks = Vec::new();
        for entry in collection_paths {
            let collection_path = entry?.path();

            if !CollectionConfigInternal::check(&collection_path) {
                log::warn!(
                    "Collection config is not found in the collection directory: {}, skipping",
                    collection_path.display(),
                );
                continue;
            }

            let collection_name = collection_path
                .file_name()
                .and_then(|os_str| os_str.to_str())
                .ok_or_else(|| {
                    StorageError::service_error(format!(
                        "Can't resolve a filename of one of the collection files: {collection_path:?}",
                    ))
                })?
                .to_string();

            let collection_snapshots_path =
                Self::collection_snapshots_path(&storage_config.snapshots_path, &collection_name);

            let consensus_proposal_sender = consensus_proposal_sender.clone();
            let channel_service = channel_service.clone();
            let storage_config = storage_config.clone();
            let search_runtime_handle = adaptive_search_handle.clone();
            let update_runtime_handle = update_runtime.handle().clone();
            let optimizer_resource_budget = optimizer_resource_budget.clone();

            collection_load_tasks.push(async move {
                log::info!("Loading collection: {collection_name}");
                let collection = Collection::load(
                    collection_name.clone(),
                    this_peer_id,
                    &collection_path,
                    &collection_snapshots_path,
                    storage_config
                        .to_shared_storage_config(is_distributed)
                        .into(),
                    channel_service,
                    Self::change_peer_from_state_callback(
                        consensus_proposal_sender.clone(),
                        collection_name.clone(),
                        ReplicaState::Dead,
                    ),
                    Self::request_shard_transfer_callback(
                        consensus_proposal_sender.clone(),
                        collection_name.clone(),
                    ),
                    Self::abort_shard_transfer_callback(
                        consensus_proposal_sender.clone(),
                        collection_name.clone(),
                    ),
                    Some(search_runtime_handle),
                    Some(update_runtime_handle),
                    optimizer_resource_budget,
                    storage_config.optimizers_overwrite.clone(),
                )
                .await;
                (collection_name.clone(), collection)
            });
        }

        // Load collections with specified concurrency
        let mut collection_stream = stream::iter(collection_load_tasks).buffer_unordered(
            storage_config
                .performance
                .load_concurrency
                .get_concurrent_collections()
                .get(),
        );

        let mut collections: Collections = Default::default();
        general_runtime.block_on(async {
            while let Some((collection_name, collection)) = collection_stream.next().await {
                collections.insert(collection_name, Arc::new(collection));
            }
        });

        // Initialize snapshot telemetry for all loaded collections.
        let telemetry = TocTelemetryCollector::default();
        for collection_name in collections.keys() {
            telemetry.init_snapshot_telemetry(collection_name);
        }

        let alias_path = storage_config.storage_path.join(ALIASES_PATH);
        let alias_persistence = AliasPersistence::open(&alias_path)?;

        let rate_limiter = match storage_config.performance.update_rate_limit {
            Some(limit) => Some(Semaphore::new(limit)),
            None => {
                if consensus_proposal_sender.is_some() {
                    // Auto adjust the rate limit in distributed mode.
                    // Select number of working threads as a guess.
                    let limit = max(get_num_cpus(), 2);
                    log::debug!(
                        "Auto adjusting update rate limit to {limit} parallel update requests"
                    );
                    Some(Semaphore::new(limit))
                } else {
                    None
                }
            }
        };

        Ok(TableOfContent {
            collections: Arc::new(RwLock::new(collections)),
            storage_config: Arc::new(storage_config.clone()),
            adaptive_search_handle,
            _high_cpu_search_runtime: high_cpu_search_runtime,
            _high_io_search_runtime: high_io_search_runtime,
            update_runtime,
            general_runtime,
            optimizer_resource_budget,
            alias_persistence: RwLock::new(alias_persistence),
            this_peer_id,
            channel_service,
            consensus_proposal_sender,
            toc_dispatcher: Default::default(),
            update_rate_limiter: rate_limiter,
            collection_create_lock: Default::default(),
            collection_hw_metrics: DashMap::new(),
            telemetry,
            quota_manager,
            shared_indexing,
            dirty_collections: Default::default(),
            marker_cleanup_enabled: AtomicBool::new(false),
        })
    }

    /// Mark a collection for consensus state machine resync
    pub fn mark_collection_dirty(&self, collection: &str) {
        self.dirty_collections.lock().insert(collection.to_string());
    }

    /// Cluster-wide resource quotas.
    pub fn quota_manager(&self) -> &Arc<QuotaManager> {
        &self.quota_manager
    }

    /// Set the quota config for the whole cluster.
    ///
    /// In distributed mode the new config is proposed through consensus, so every
    /// peer persists and starts enforcing it; `wait` blocks until the operation is
    /// confirmed by this peer. In single node mode it is applied directly.
    pub async fn update_quota_config(
        &self,
        config: QuotaConfig,
        wait: bool,
    ) -> Result<(), StorageError> {
        if !self.is_distributed() {
            return Ok(self.quota_manager.set_config(config)?);
        }

        let operation = ConsensusOperations::SetQuotaConfig(config);

        if wait {
            let dispatcher = self
                .toc_dispatcher
                .lock()
                .clone()
                .ok_or_else(StorageError::standalone_mode)?;
            dispatcher
                .consensus_state()
                .propose_consensus_op_with_await(operation, None)
                .await
                .map_err(|err| {
                    StorageError::service_error(format!(
                        "Failed to propose and confirm quota update operation through consensus: {err}",
                    ))
                })?;
        } else {
            self.get_consensus_proposal_sender()?.send(operation)?;
        }

        Ok(())
    }

    /// Cluster-wide switch of shared indexing for new index builds.
    pub fn shared_indexing(&self) -> &SharedIndexingSwitch {
        &self.shared_indexing
    }

    /// Enable or disable shared indexing for new index builds in the whole cluster.
    ///
    /// Like [`Self::update_quota_config`]: proposed through consensus in distributed mode, so
    /// every peer persists and applies it; `wait` blocks until this peer applied it.
    pub async fn update_shared_indexing_config(
        &self,
        config: SharedIndexingConfig,
        wait: bool,
    ) -> Result<(), StorageError> {
        if !self.is_distributed() {
            return self.shared_indexing.set_config(config);
        }

        // A peer that does not know the operation would fail to apply the entry
        if !self
            .channel_service
            .all_peers_at_version(&SHARED_INDEXING_SWITCH_VERSION)
        {
            return Err(StorageError::bad_request(format!(
                "Shared indexing can be switched once all peers run version {} or newer",
                *SHARED_INDEXING_SWITCH_VERSION,
            )));
        }

        let operation = ConsensusOperations::SetSharedIndexing(config);

        if wait {
            let dispatcher = self
                .toc_dispatcher
                .lock()
                .clone()
                .ok_or_else(StorageError::standalone_mode)?;
            dispatcher
                .consensus_state()
                .propose_consensus_op_with_await(operation, None)
                .await
                .map_err(|err| {
                    StorageError::service_error(format!(
                        "Failed to propose and confirm shared indexing operation through consensus: {err}",
                    ))
                })?;
        } else {
            self.get_consensus_proposal_sender()?.send(operation)?;
        }

        Ok(())
    }

    /// Return `true` if service is working in distributed mode.
    pub fn is_distributed(&self) -> bool {
        self.consensus_proposal_sender.is_some()
    }

    /// Currently active search mode (high_cpu / high_io).
    pub fn search_pool_mode(&self) -> SearchMode {
        self.adaptive_search_handle.current_mode()
    }

    /// Blocking-thread counts for the two search runtimes
    /// (high_cpu, high_io).
    pub fn search_pool_thread_counts(&self) -> (usize, usize) {
        let max_search_threads = self.storage_config.performance.max_search_threads;
        (
            runtimes::high_cpu_blocking_threads(max_search_threads),
            runtimes::high_io_blocking_threads(max_search_threads),
        )
    }

    pub fn storage_path(&self) -> &Path {
        &self.storage_config.storage_path
    }

    /// List of all collections to which the user has access
    pub async fn all_collections(&self, access: &Access) -> Vec<CollectionPass<'static>> {
        self.all_collections_with_access_requirements(access, AccessRequirements::new())
            .await
    }

    pub async fn all_collections_access(&self, access: &Access) -> Vec<CollectionPass<'static>> {
        self.all_collections_with_access_requirements(access, AccessRequirements::new())
            .await
    }

    pub async fn multipass_into_collections(
        &self,
        multipass: &CollectionMultipass,
    ) -> Vec<CollectionPass<'static>> {
        self.collections
            .read()
            .await
            .keys()
            .map(|name| multipass.issue_pass(name).into_static())
            .collect()
    }

    /// Number of collections the given access has access to
    pub async fn collections_count(&self, access: &Access) -> usize {
        self.collections
            .read()
            .await
            .keys()
            .filter(|name| {
                access
                    .check_collection_access(name, AccessRequirements::new())
                    .is_ok()
            })
            .count()
    }

    async fn all_collections_with_access_requirements(
        &self,
        access: &Access,
        access_requirements: AccessRequirements,
    ) -> Vec<CollectionPass<'static>> {
        self.collections
            .read()
            .await
            .keys()
            .filter_map(|name| {
                access
                    .check_collection_access(name, access_requirements)
                    .ok()
                    .map(|pass| pass.into_static())
            })
            .collect()
    }

    /// List of all collections
    pub fn all_collections_sync(&self) -> Vec<String> {
        self.general_runtime
            .block_on(self.collections.read())
            .keys()
            .cloned()
            .collect()
    }

    /// Same as `get_collection`, but does not check access rights.
    /// Intended for internal use only.
    ///
    /// **Do no make public**
    async fn get_collection_unchecked(
        &self,
        collection_name: &str,
    ) -> Result<Arc<Collection>, StorageError> {
        let read_collection = self.collections.read().await;

        let real_collection_name = {
            let alias_persistence = self.alias_persistence.read().await;
            Self::resolve_name(collection_name, &read_collection, &alias_persistence)?
        };

        Ok(read_collection.get(&real_collection_name).unwrap().clone())
    }

    pub async fn get_collection(
        &self,
        collection: &CollectionPass<'_>,
    ) -> Result<Arc<Collection>, StorageError> {
        self.get_collection_unchecked(collection.name()).await
    }

    async fn get_collection_opt(&self, collection_name: String) -> Option<Arc<Collection>> {
        self.get_collection_unchecked(&collection_name).await.ok()
    }

    /// Finds the original name of the collection
    ///
    /// # Arguments
    ///
    /// * `collection_name` - Name of the collection or alias to resolve
    /// * `collections` - A reference to the collections map
    /// * `aliases` - A reference to the aliases storage
    ///
    /// # Result
    ///
    /// If the collection exists - return its name
    /// If alias exists - returns the original collection name
    /// If neither exists - returns [`StorageError`]
    fn resolve_name(
        collection_name: &str,
        collections: &Collections,
        aliases: &AliasPersistence,
    ) -> Result<String, StorageError> {
        let alias_collection_name = aliases.get(collection_name);

        let resolved_name = match alias_collection_name {
            None => collection_name.to_string(),
            Some(resolved_alias) => resolved_alias,
        };
        collections.validate_collection_exists(&resolved_name)?;
        Ok(resolved_name)
    }

    pub async fn all_collection_aliases(
        &self,
        collection_name: &str,
        _multipass: &CollectionMultipass,
    ) -> Vec<String> {
        self.alias_persistence
            .read()
            .await
            .collection_aliases(collection_name)
    }

    /// List of all aliases for a given collection
    pub async fn collection_aliases(
        &self,
        collection_pass: &CollectionPass<'_>,
        access: &Access,
    ) -> Result<Vec<String>, StorageError> {
        let mut result = self
            .alias_persistence
            .read()
            .await
            .collection_aliases(collection_pass.name());
        result.retain(|alias| {
            access
                .check_collection_access(alias, AccessRequirements::new())
                .is_ok()
        });
        Ok(result)
    }

    /// List of all aliases across all collections
    pub async fn list_aliases(
        &self,
        access: &Access,
    ) -> Result<Vec<AliasDescription>, StorageError> {
        let all_collections = self.all_collections(access).await;
        let mut aliases: Vec<AliasDescription> = Default::default();
        for collection_pass in &all_collections {
            for alias in self.collection_aliases(collection_pass, access).await? {
                aliases.push(AliasDescription {
                    alias_name: alias.clone(),
                    collection_name: collection_pass.to_string(),
                });
            }
        }

        Ok(aliases)
    }

    pub async fn suggest_shard_distribution(
        &self,
        op: &CreateCollectionOperation,
        collection_defaults: Option<&CollectionConfigDefaults>,
        number_of_peers: usize,
    ) -> ShardDistributionProposal {
        let non_zero_number_of_peers =
            NonZeroU32::new(number_of_peers as u32).expect("NUmber of peers must be at least 1");

        let number_of_collections = self.collections.read().await.len();
        let shard_number_per_node =
            default_shard_number_per_node(number_of_peers, number_of_collections);

        let suggested_shard_number = collection_defaults
            .map(|cd| cd.get_shard_number(number_of_peers as u32, shard_number_per_node.get()))
            .map(|x| NonZeroU32::new(x).expect("Shard number must be at least 1"))
            .unwrap_or_else(|| shard_number_per_node.saturating_mul(non_zero_number_of_peers));

        let shard_number = op
            .create_collection
            .shard_number
            .and_then(NonZeroU32::new)
            .unwrap_or(suggested_shard_number);

        let mut known_peers_set: HashSet<_> = self
            .channel_service
            .id_to_address
            .read()
            .keys()
            .copied()
            .collect();
        known_peers_set.insert(self.this_peer_id());
        let known_peers: Vec<_> = known_peers_set.into_iter().collect();

        let suggested_replication_factor = collection_defaults
            .and_then(|cd| cd.replication_factor)
            .and_then(NonZeroU32::new)
            .unwrap_or_else(default_replication_factor);

        let replication_factor = op
            .create_collection
            .replication_factor
            .and_then(NonZeroU32::new)
            .unwrap_or(suggested_replication_factor);

        let shard_distribution =
            ShardDistributionProposal::new(shard_number, replication_factor, &known_peers);

        log::debug!(
            "Suggesting distribution for {} shards for collection '{}' among {} peers {:?}",
            shard_number,
            op.collection_name,
            known_peers.len(),
            shard_distribution.distribution
        );
        shard_distribution
    }

    /// Initiate receiving shard.
    ///
    /// Fails if the collection does not exist.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If the future is dropped, initialization is cancelled. If the local shard was a dummy,
    /// it stays a dummy, which should be recovered on transfer retry.
    ///
    /// See [`Collection::initiate_shard_transfer`].
    pub async fn initiate_receiving_shard(
        &self,
        collection_name: String,
        shard_id: ShardId,
        from_peer_id: Option<PeerId>,
        cleanup: TransferCleanup,
    ) -> Result<(), StorageError> {
        log::info!("Initiating receiving shard {collection_name}:{shard_id}");

        self.get_collection_unchecked(&collection_name)
            .await?
            .initiate_shard_transfer(shard_id, from_peer_id, cleanup)
            .await?;

        Ok(())
    }

    pub fn request_snapshot(&self) -> Result<(), StorageError> {
        self.get_consensus_proposal_sender()?
            .send(ConsensusOperations::request_snapshot())?;

        Ok(())
    }

    pub async fn update_cluster_metadata(
        &self,
        key: String,
        value: serde_json::Value,
        wait: bool,
    ) -> Result<(), StorageError> {
        let operation = ConsensusOperations::UpdateClusterMetadata { key, value };

        if wait {
            let dispatcher = self
                .toc_dispatcher
                .lock()
                .clone()
                .ok_or_else(StorageError::standalone_mode)?;
            dispatcher
                .consensus_state()
                .propose_consensus_op_with_await(operation, None)
                .await
                .map_err(|err| {
                    StorageError::service_error(format!("Failed to propose and confirm metadata update operation through consensus: {err}"))
                })?;
        } else {
            self.get_consensus_proposal_sender()?.send(operation)?;
        }

        Ok(())
    }

    pub async fn peer_has_shards(&self, peer_id: PeerId) -> bool {
        for collection in self.collections.read().await.values() {
            let shards_holder = collection.shards_holder();
            let has_shards = shards_holder
                .read()
                .await
                .all_shards()
                .any(|replica_set| replica_set.peer_state(peer_id).is_some());
            if has_shards {
                return true;
            }
        }
        false
    }

    /// Cancels all transfers related to the current peer.
    ///
    /// Transfers whehre this peer is the source or the target will be cancelled.
    pub async fn cancel_related_transfers(&self, reason: &str) -> Result<(), StorageError> {
        let collections = self.collections.read().await;
        if let Some(proposal_sender) = &self.consensus_proposal_sender {
            for collection in collections.values() {
                for transfer in collection.get_related_transfers(self.this_peer_id).await {
                    let cancel_transfer = ConsensusOperations::abort_transfer(
                        collection.name().to_string(),
                        transfer,
                        reason,
                    );
                    proposal_sender.send(cancel_transfer)?;
                }
            }
        } else {
            log::error!(
                "Can't cancel transfers related to this node, this is a single node deployment"
            );
        }
        Ok(())
    }

    fn change_peer_state_callback(
        proposal_sender: Option<OperationSender>,
        collection_name: String,
        state: ReplicaState,
        from_state: Option<ReplicaState>,
    ) -> replica_set::ChangePeerState {
        let callback =
            Self::change_peer_from_state_callback(proposal_sender, collection_name, state);
        replica_set::ChangePeerState::new(move |peer_id, shard_id| {
            callback.call(peer_id, shard_id, from_state)
        })
    }

    fn change_peer_from_state_callback(
        proposal_sender: Option<OperationSender>,
        collection_name: String,
        state: ReplicaState,
    ) -> replica_set::ChangePeerFromState {
        replica_set::ChangePeerFromState::new(move |peer_id, shard_id, from_state| {
            if let Some(proposal_sender) = &proposal_sender {
                if let Err(send_error) = Self::send_set_replica_state_proposal_op(
                    proposal_sender,
                    collection_name.clone(),
                    peer_id,
                    shard_id,
                    state,
                    from_state,
                ) {
                    log::error!(
                        "Can't send proposal to deactivate replica on peer {peer_id} of shard {shard_id} of collection {collection_name}. Error: {send_error}",
                    );
                }
            } else {
                log::error!(
                    "Can't send proposal to deactivate replica. Error: this is a single node deployment",
                );
            }
        })
    }

    fn send_set_replica_state_proposal_op(
        proposal_sender: &OperationSender,
        collection_name: String,
        peer_id: PeerId,
        shard_id: ShardId,
        state: ReplicaState,
        from_state: Option<ReplicaState>,
    ) -> Result<(), StorageError> {
        let operation = ConsensusOperations::set_replica_state(
            collection_name,
            shard_id,
            peer_id,
            state,
            from_state,
        );
        proposal_sender.send(operation)
    }

    fn request_shard_transfer_callback(
        proposal_sender: Option<OperationSender>,
        collection_name: String,
    ) -> RequestShardTransfer {
        RequestShardTransfer::new(move |shard_transfer| {
            if let Some(proposal_sender) = &proposal_sender {
                let collection_name = collection_name.clone();
                let to_peer = shard_transfer.to;
                let operation =
                    ConsensusOperations::start_transfer(collection_name.clone(), shard_transfer);
                if let Err(send_error) = proposal_sender.send(operation) {
                    log::error!(
                        "Can't send proposal to request shard transfer to peer {to_peer} of collection {collection_name}. Error: {send_error}"
                    );
                }
            } else {
                log::error!(
                    "Can't send proposal to request shard transfer. Error: this is a single node deployment",
                );
            }
        })
    }

    fn abort_shard_transfer_callback(
        proposal_sender: Option<OperationSender>,
        collection_name: String,
    ) -> AbortShardTransferCallback {
        AbortShardTransferCallback::new(move |shard_transfer, reason| {
            if let Some(proposal_sender) = &proposal_sender {
                let shard_id = shard_transfer.shard_id;
                let from = shard_transfer.from;
                let to = shard_transfer.to;

                let operation = ConsensusOperations::abort_transfer(
                    collection_name.clone(),
                    shard_transfer,
                    reason,
                );

                if let Err(send_error) = proposal_sender.send(operation) {
                    log::error!(
                        "Can't send proposal to abort \
                         {collection_name}:{shard_id} / {from} -> {to} shard transfer: \
                         {send_error}",
                    );
                }
            } else {
                log::error!(
                    "Can't send proposal to abort shard transfer: \
                     this is a single node deployment",
                );
            }
        })
    }

    fn this_peer_id(&self) -> PeerId {
        self.this_peer_id
    }

    async fn create_collection_path(&self, collection_name: &str) -> Result<PathBuf, StorageError> {
        let path = self.get_collection_path(collection_name);

        if path.exists() {
            if CollectionConfigInternal::check(&path) {
                return Err(StorageError::bad_input(format!(
                    "Can't create collection with name {collection_name}. Collection data already exists at {path}",
                    collection_name = collection_name,
                    path = path.display(),
                )));
            } else {
                // Collection doesn't have a valid config, remove it
                log::debug!(
                    "Removing invalid collection path {path} from storage",
                    path = path.display(),
                );

                let path = path.clone();
                let deleted_dir = self.storage_config.storage_path.join(DELETED_SUBDIR_NAME);
                tokio::task::spawn_blocking(move || {
                    safe_delete_in_tmp(&path, &deleted_dir)?.close()
                })
                .await??;
            }
        }

        tokio_fs::create_dir_all(&path).await.map_err(|err| {
            StorageError::service_error(format!(
                "Can't create directory for collection {collection_name}. Error: {err}"
            ))
        })?;

        Ok(path)
    }

    fn get_collection_path(&self, collection_name: &str) -> PathBuf {
        self.storage_config
            .storage_path
            .join(COLLECTIONS_DIR)
            .join(collection_name)
    }

    fn get_consensus_proposal_sender(&self) -> Result<&OperationSender, StorageError> {
        self.consensus_proposal_sender
            .as_ref()
            .ok_or_else(StorageError::standalone_mode)
    }

    /// Insert dispatcher for access to table of contents and consensus.
    pub fn with_toc_dispatcher(&self, dispatcher: TocDispatcher) {
        self.toc_dispatcher.lock().replace(dispatcher);
    }

    pub fn get_channel_service(&self) -> &ChannelService {
        &self.channel_service
    }

    /// Gets a copy of hardware metrics for all collections that have been collected from operations on this node.
    /// This copy is intentional to prevent 'uncontrolled' modifications of the DashMap, which doesn't need to be mutable for modifications.
    pub fn all_hw_metrics(&self) -> HashMap<String, HardwareUsage> {
        self.collection_hw_metrics
            .iter()
            .map(|i| {
                let key = i.key().clone();
                let data = i.load();
                let m = |metric: HwMetric| Some(data[metric]);
                let hw_usage = HardwareUsage {
                    cpu: m(HwMetric::Cpu),
                    payload_io_read: m(HwMetric::PayloadIoRead),
                    payload_io_write: m(HwMetric::PayloadIoWrite),
                    payload_index_io_read: m(HwMetric::PayloadIndexIoRead),
                    payload_index_io_write: m(HwMetric::PayloadIndexIoWrite),
                    vector_io_read: m(HwMetric::VectorIoRead),
                    vector_io_write: m(HwMetric::VectorIoWrite),
                    remote_io_cached_read: m(HwMetric::RemoteIoCachedRead),
                    remote_io_non_cached_read: m(HwMetric::RemoteIoNonCachedRead),
                    updated_bytes: None,
                    updated_indexed_bytes: None,
                };
                (key, hw_usage)
            })
            .collect()
    }

    pub fn general_runtime_handle(&self) -> &Handle {
        self.general_runtime.handle()
    }
}

/// Shards per peer for an auto-sharded collection when neither the request nor the config sets
/// a shard number.
///
/// A cluster of 3 or more peers with fewer collections than peers likely holds collections that
/// grow with it. They get spare shards, so new peers can take whole shards instead of resharding,
/// which re-indexes the data. Smaller clusters and clusters with many collections keep one shard
/// per peer.
fn default_shard_number_per_node(
    number_of_peers: usize,
    number_of_collections: usize,
) -> NonZeroU32 {
    let shards = if number_of_peers >= 3 && number_of_collections < number_of_peers {
        2
    } else {
        1
    };
    NonZeroU32::new(shards).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_shard_number_per_node() {
        assert_eq!(default_shard_number_per_node(1, 0).get(), 1);
        assert_eq!(default_shard_number_per_node(2, 0).get(), 1);
        assert_eq!(default_shard_number_per_node(3, 0).get(), 2);
        assert_eq!(default_shard_number_per_node(3, 2).get(), 2);
        assert_eq!(default_shard_number_per_node(3, 3).get(), 1);
        assert_eq!(default_shard_number_per_node(3, 1000).get(), 1);
    }
}

// Speeds up compilation of the `qdrant` binary, see the macro's docs.
common::impl_send_sync_checked!(TableOfContent {
    collections,
    storage_config,
    adaptive_search_handle,
    _high_cpu_search_runtime,
    _high_io_search_runtime,
    update_runtime,
    general_runtime,
    optimizer_resource_budget,
    alias_persistence,
    this_peer_id,
    channel_service,
    consensus_proposal_sender,
    toc_dispatcher,
    update_rate_limiter,
    collection_create_lock,
    collection_hw_metrics,
    telemetry,
    quota_manager,
    shared_indexing,
    dirty_collections,
    marker_cleanup_enabled,
});
