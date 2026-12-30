// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use collection::common::snapshots_manager::SnapshotsConfig;
use collection::config::{PayloadStorageParams, WalConfig, default_on_disk_payload};
use collection::operations::config_diff::OptimizersConfigDiff;
use collection::operations::shared_storage_config::{
    DEFAULT_IO_SHARD_TRANSFER_LIMIT, DEFAULT_SNAPSHOTS_PATH, SharedStorageConfig,
};
use collection::operations::types::{NodeType, PeerMetadata};
use collection::optimizers_builder::OptimizersConfig;
use collection::shards::shard::PeerId;
use collection::shards::transfer::ShardTransferMethod;
use common::load_concurrency::LoadConcurrencyConfig;
use common::low_memory::LowMemoryMode;
use common::mmap;
use schemars::JsonSchema;
use segment::common::anonymize::{Anonymize, anonymize_collection_values};
use segment::common::io_uring::IoUringMode;
use segment::data_types::collection_defaults::CollectionConfigDefaults;
use segment::types::{HnswConfig, HnswGlobalConfig};
use serde::{Deserialize, Serialize};
use tonic::transport::Uri;
use validator::{Validate, ValidationError};

use crate::quota::QuotaConfig;

pub type PeerAddressById = HashMap<PeerId, Uri>;
pub type PeerMetadataById = HashMap<PeerId, PeerMetadata>;

#[derive(Debug, Deserialize, Serialize, Clone, Validate)]
pub struct PerformanceConfig {
    pub max_search_threads: usize,
    #[serde(default)]
    pub max_optimization_runtime_threads: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_rate_limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_timeout_sec: Option<usize>,
    /// CPU budget, how many CPUs (threads) to allocate for an optimization job.
    /// If 0 - auto selection, keep 1 or more CPUs unallocated depending on CPU size
    /// If negative - subtract this relative number of CPUs from the available CPUs.
    /// If positive - use this absolute number of CPUs.
    #[serde(default)]
    pub optimizer_cpu_budget: isize,
    /// IO budget, how many parallel IO operations to allow for an optimization job.
    /// IO usage per optimization job is equivalent to number of indexing threads.
    /// If 0 - auto selection, one IO operation per each CPU.
    /// Otherwise - use this exact number of IO operations.
    #[serde(default)]
    pub optimizer_io_budget: usize,
    #[serde(default = "default_io_shard_transfers_limit")]
    pub incoming_shard_transfers_limit: Option<usize>,
    #[serde(default = "default_io_shard_transfers_limit")]
    pub outgoing_shard_transfers_limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub async_scorer: Option<bool>,
    /// Whether components that can be opened on either mmap or io_uring should use io_uring.
    /// Unset leaves the vector storages following [`Self::async_scorer`] and nothing else on
    /// io_uring. Kernel io_uring support is required whatever this is set to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io_uring: Option<IoUringMode>,
    #[serde(default, flatten)]
    pub load_concurrency: LoadConcurrencyConfig,
    /// Points written while a shard snapshot is taken, or while segments are optimized, go into a
    /// temporary segment. If it holds at most this many points when that is done, they are moved
    /// into another appendable segment and the temporary segment is removed, unless that would
    /// take the appendable segment to the indexing threshold. Otherwise it is kept as a regular
    /// segment. `0` always keeps it. Unset uses the default of 512.
    ///
    /// The shard blocks reads and writes while the points are moved, so keep this small.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_segment_absorb_max_points: Option<usize>,
}

const fn default_io_shard_transfers_limit() -> Option<usize> {
    DEFAULT_IO_SHARD_TRANSFER_LIMIT
}

const DEFAULT_MAX_SHARD_NUMBER: Option<u32> = Some(1000);

const fn default_max_shard_number() -> Option<u32> {
    DEFAULT_MAX_SHARD_NUMBER
}

const DEFAULT_MAX_NAMED_VECTORS: Option<usize> = Some(1000);

const fn default_max_named_vectors() -> Option<usize> {
    DEFAULT_MAX_NAMED_VECTORS
}

/// Limits on what a single request may create.
///
/// Checked before an operation is proposed to consensus, never when applying it, so peers with
/// different limits still agree on every committed operation.
#[derive(Debug, Deserialize, Clone, Validate)]
pub struct LimitsConfig {
    /// Maximum number of shards a single request may create: the `shard_number` of a new
    /// collection, or the number of shards of a new shard key. `None` means no limit.
    ///
    /// Shards are created while the operation is applied through consensus, which holds up all
    /// other collection operations, and after a restart the API only opens once it is done.
    #[serde(default = "default_max_shard_number")]
    #[validate(range(min = 1))]
    pub max_shard_number: Option<u32>,
    /// Maximum number of vectors in a collection, dense and sparse together. `None` means no
    /// limit.
    ///
    /// Every vector has its own storage in each segment of each shard, which a new collection
    /// creates while it is applied through consensus.
    #[serde(default = "default_max_named_vectors")]
    #[validate(range(min = 1))]
    pub max_named_vectors: Option<usize>,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_shard_number: DEFAULT_MAX_SHARD_NUMBER,
            max_named_vectors: DEFAULT_MAX_NAMED_VECTORS,
        }
    }
}

/// Global configuration of the storage, loaded on the service launch, default stored in ./config
#[derive(Clone, Debug, Deserialize, Validate)]
pub struct StorageConfig {
    #[validate(custom(function = validate_path))]
    pub storage_path: PathBuf,
    #[serde(default = "default_snapshots_path")]
    #[validate(custom(function = validate_path))]
    pub snapshots_path: PathBuf,
    #[serde(default)]
    pub snapshots_config: SnapshotsConfig,
    #[validate(custom(function = validate_path))]
    #[serde(default)]
    pub temp_path: Option<PathBuf>,
    /// Deprecated: use `payload.memory` instead.
    #[serde(default = "default_on_disk_payload")]
    #[deprecated(since = "1.19.0", note = "Use `payload.memory` instead")]
    pub on_disk_payload: bool,
    /// Default configuration of the payload storage for newly created collections.
    /// Overrides the deprecated `on_disk_payload` flag if both are set.
    #[serde(default)]
    #[validate(nested)]
    pub payload: Option<PayloadStorageParams>,
    #[validate(nested)]
    pub optimizers: OptimizersConfig,
    #[validate(nested)]
    #[serde(default)]
    pub optimizers_overwrite: Option<OptimizersConfigDiff>,
    #[validate(nested)]
    pub wal: WalConfig,
    pub performance: PerformanceConfig,
    #[validate(nested)]
    pub hnsw_index: HnswConfig,
    #[validate(nested)]
    #[serde(default)]
    pub hnsw_global_config: HnswGlobalConfig,
    #[serde(default = "default_mmap_advice")]
    pub mmap_advice: mmap::Advice,
    #[serde(default)]
    pub low_memory_mode: LowMemoryMode,
    #[serde(default)]
    pub node_type: NodeType,
    #[serde(default)]
    pub update_queue_size: Option<usize>,
    #[serde(default)]
    pub handle_collection_load_errors: bool,
    /// If provided - qdrant will start in recovery mode, which means that it will not accept any new data.
    /// Only collection metadata will be available, and it will only process collection delete requests.
    /// Provided value will be used error message for unavailable requests.
    #[serde(default)]
    pub recovery_mode: Option<String>,
    #[serde(default)]
    pub update_concurrency: Option<NonZeroUsize>,
    /// Default method used for transferring shards.
    #[serde(default)]
    pub shard_transfer_method: Option<ShardTransferMethod>,
    /// Default values for collections.
    #[validate(nested)]
    #[serde(default)]
    pub collection: Option<CollectionConfigDefaults>,
    /// Maximum number of collections to allow in the cluster.
    #[serde(default)]
    pub max_collections: Option<usize>,
    /// Limits on what a single request may create.
    #[validate(nested)]
    #[serde(default)]
    pub limits: LimitsConfig,
    /// Cluster-wide resource quotas. Absent means no quota is enforced.
    ///
    /// Only used to seed the quota manager the first time a node starts: once a
    /// quota config file exists in the storage directory, it takes over.
    #[validate(nested)]
    #[serde(default)]
    pub quotas: Option<QuotaConfig>,
}

impl StorageConfig {
    pub fn to_shared_storage_config(&self, is_distributed: bool) -> SharedStorageConfig {
        SharedStorageConfig::new(
            self.update_queue_size,
            self.node_type,
            self.handle_collection_load_errors,
            self.recovery_mode.clone(),
            self.performance
                .search_timeout_sec
                .map(|x| Duration::from_secs(x as u64)),
            self.update_concurrency,
            is_distributed,
            self.shard_transfer_method,
            self.performance.incoming_shard_transfers_limit,
            self.performance.outgoing_shard_transfers_limit,
            self.snapshots_path.clone(),
            self.snapshots_config.clone(),
            self.hnsw_global_config.clone(),
            self.performance.load_concurrency.clone(),
            common::defaults::search_thread_count(self.performance.max_search_threads),
            self.performance.temp_segment_absorb_max_points,
            self.optimizers_overwrite.clone(),
        )
    }
}

fn default_snapshots_path() -> PathBuf {
    PathBuf::from(DEFAULT_SNAPSHOTS_PATH)
}

const fn default_mmap_advice() -> mmap::Advice {
    mmap::Advice::Random
}

fn validate_path(path: &Path) -> Result<(), ValidationError> {
    if path.as_os_str().is_empty() {
        return Err(ValidationError::new("Path cannot be empty"));
    }
    Ok(())
}

/// Information of a peer in the cluster
#[derive(Anonymize, Debug, Serialize, JsonSchema, Clone)]
pub struct PeerInfo {
    pub uri: String,
    // ToDo: How long ago was the last communication? In milliseconds
    // pub last_responded_millis: usize
}

/// Summary information about the current raft state
#[derive(Debug, Serialize, JsonSchema, Anonymize, Clone)]
#[anonymize(false)]
pub struct RaftInfo {
    /// Raft divides time into terms of arbitrary length, each beginning with an election.
    /// If a candidate wins the election, it remains the leader for the rest of the term.
    /// The term number increases monotonically.
    /// Each server stores the current term number which is also exchanged in every communication.
    pub term: u64,
    /// The index of the latest committed (finalized) operation that this peer is aware of.
    pub commit: u64,
    /// Number of consensus operations pending to be applied on this peer
    pub pending_operations: usize,
    /// Leader of the current term
    pub leader: Option<u64>,
    /// Role of this peer in the current term
    pub role: Option<StateRole>,
    /// Is this peer a voter or a learner
    pub is_voter: bool,
}

/// Role of the peer in the consensus
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, JsonSchema, Anonymize)]
pub enum StateRole {
    // The node is a follower of the leader.
    Follower,
    // The node could become a leader.
    Candidate,
    // The node is a leader.
    Leader,
    // The node could become a candidate, if `prevote` is enabled.
    PreCandidate,
}

impl From<raft::StateRole> for StateRole {
    fn from(role: raft::StateRole) -> Self {
        match role {
            raft::StateRole::Follower => Self::Follower,
            raft::StateRole::Candidate => Self::Candidate,
            raft::StateRole::Leader => Self::Leader,
            raft::StateRole::PreCandidate => Self::PreCandidate,
        }
    }
}

/// Message send failures for a particular peer
#[derive(Debug, Serialize, JsonSchema, Clone, Default)]
pub struct MessageSendErrors {
    pub count: usize,
    pub latest_error: Option<String>,
    /// Timestamp of the latest error
    pub latest_error_timestamp: Option<chrono::DateTime<chrono::Utc>>,
}

/// Description of enabled cluster
#[derive(Debug, Serialize, JsonSchema, Clone, Anonymize)]
pub struct ClusterInfo {
    /// ID of this peer
    #[anonymize(false)]
    pub peer_id: PeerId,
    /// Peers composition of the cluster with main information
    #[anonymize(with = anonymize_collection_values)]
    pub peers: HashMap<PeerId, PeerInfo>,
    /// Status of the Raft consensus
    pub raft_info: RaftInfo,
    /// Status of the thread that executes raft consensus
    pub consensus_thread_status: ConsensusThreadStatus,
    /// Consequent failures of message send operations in consensus by peer address.
    /// On the first success to send to that peer - entry is removed from this hashmap.
    #[anonymize(false)]
    pub message_send_failures: HashMap<String, MessageSendErrors>,
}

/// Information about current cluster status and structure
#[derive(Debug, Serialize, JsonSchema, Anonymize, Clone)]
#[serde(tag = "status")]
#[serde(rename_all = "snake_case")]
pub enum ClusterStatus {
    Disabled,
    Enabled(ClusterInfo),
}

/// Information about current consensus thread status
#[derive(Debug, Serialize, JsonSchema, Anonymize, Clone)]
#[serde(tag = "consensus_thread_status")]
#[serde(rename_all = "snake_case")]
#[anonymize(false)]
pub enum ConsensusThreadStatus {
    Working { last_update: DateTime<Utc> },
    Stopped,
    StoppedWithErr { err: String },
}
