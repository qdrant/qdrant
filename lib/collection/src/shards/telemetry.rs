use std::collections::HashMap;

use schemars::JsonSchema;
use segment::common::anonymize::{Anonymize, anonymize_collection_values};
use segment::common::operation_time_statistics::OperationDurationStatistics;
use segment::telemetry::SegmentTelemetry;
use segment::types::ShardKey;
use serde::Serialize;
use shard::generations::ShardHistory;

use crate::collection_manager::optimizers::TrackerTelemetry;
use crate::operations::types::{OptimizersStatus, ShardStatus, ShardUpdateQueueInfo};
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard::{PeerId, ShardId};

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct ReplicaSetTelemetry {
    #[anonymize(false)]
    pub id: ShardId,
    pub key: Option<ShardKey>,
    pub local: Option<LocalShardTelemetry>,
    pub remote: Vec<RemoteShardTelemetry>,
    #[anonymize(with = anonymize_collection_values)]
    pub replicate_states: HashMap<PeerId, ReplicaState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial_snapshot: Option<PartialSnapshotTelemetry>,
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct RemoteShardTelemetry {
    #[anonymize(false)]
    pub shard_id: ShardId,
    #[anonymize(false)]
    pub peer_id: PeerId,
    pub searches: Option<OperationDurationStatistics>,
    pub updates: Option<OperationDurationStatistics>,
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize, Default)]
pub struct LocalShardTelemetry {
    #[anonymize(false)]
    pub variant_name: Option<String>,
    pub status: Option<ShardStatus>,
    /// Total number of optimized points since the last start.
    pub total_optimized_points: usize,
    /// An ESTIMATION of effective amount of bytes used for vectors
    /// Do NOT rely on this number unless you know what you are doing
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vectors_size_bytes: Option<usize>,
    /// An estimation of the effective amount of bytes used for payloads
    /// Do NOT rely on this number unless you know what you are doing
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payloads_size_bytes: Option<usize>,
    /// Sum of segment points
    /// This is an approximate number
    /// Do NOT rely on this number unless you know what you are doing
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_points: Option<usize>,
    /// Sum of number of vectors in all segments
    /// This is an approximate number
    /// Do NOT rely on this number unless you know what you are doing
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_vectors: Option<usize>,
    /// Sum of number of vectors across all segments, grouped by their name.
    /// This is an approximate number.
    /// Do NOT rely on this number unless you know what you are doing
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_vectors_by_name: Option<HashMap<String, usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments: Option<Vec<SegmentTelemetry>>,
    pub optimizations: Option<OptimizerTelemetry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub async_scorer: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed_only_excluded_vectors: Option<HashMap<String, usize>>,
    /// Update queue status
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_queue: Option<ShardUpdateQueueInfo>,
    /// History of the shard's data, as generations of updates. Replicas that share a generation
    /// have the same data up to where it ends on either of them, so they can be synced with
    /// partial snapshots.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[anonymize(false)]
    pub history: Option<ShardHistory>,
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize, Default)]
pub struct OptimizerTelemetry {
    pub status: OptimizersStatus,
    pub optimizations: OperationDurationStatistics,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log: Option<Vec<TrackerTelemetry>>,
}

#[derive(Copy, Clone, PartialEq, Debug, Serialize, JsonSchema, Anonymize)]
pub struct PartialSnapshotTelemetry {
    #[anonymize(false)]
    pub ongoing_create_snapshot_requests: usize,
    #[anonymize(false)]
    pub is_recovering: bool,
    #[anonymize(false)]
    pub recovery_timestamp: u64,
    /// Partial snapshots received and applied to this replica since the node started
    #[anonymize(false)]
    pub recoveries_count: u64,
    /// Bytes of the partial snapshots counted in `recoveries_count`
    #[anonymize(false)]
    pub recoveries_received_bytes: u64,
    /// Timestamp of when the last partial snapshot recovery of this replica started,
    /// whether it succeeded or not. 0 if there was none since the node started.
    ///
    /// Only reported with the `cross_region_read_write_segregation` feature flag, and only in
    /// the node's own `/telemetry`: it is not sent between peers, so `/cluster/telemetry`
    /// leaves it out. Hidden from the API schema. A missing value means unknown, not "never
    /// attempted": don't prefer such a replica when choosing which one to sync.
    #[serde(skip_serializing_if = "without_recovery_attempts")]
    #[schemars(skip)]
    #[anonymize(false)]
    pub last_recovery_attempt: u64,
    /// Partial snapshot recoveries of this replica that failed in a row: since the last
    /// successful one, or since the node started.
    ///
    /// Reported like `last_recovery_attempt`. A missing value means unknown, not "no failures".
    #[serde(skip_serializing_if = "without_recovery_attempts")]
    #[schemars(skip)]
    #[anonymize(false)]
    pub consecutive_failed_recoveries: u64,
}

/// Recovery attempts are not part of the public API unless the flag is set.
pub(crate) fn with_recovery_attempts() -> bool {
    common::flags::feature_flags().cross_region_read_write_segregation
}

fn without_recovery_attempts(_: &u64) -> bool {
    !with_recovery_attempts()
}

impl PartialSnapshotTelemetry {
    pub fn is_empty(&self) -> bool {
        self == &Self {
            ongoing_create_snapshot_requests: 0,
            is_recovering: false,
            recovery_timestamp: 0,
            recoveries_count: 0,
            recoveries_received_bytes: 0,
            last_recovery_attempt: 0,
            consecutive_failed_recoveries: 0,
        }
    }
}
