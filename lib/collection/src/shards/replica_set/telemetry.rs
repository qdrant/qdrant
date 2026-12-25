use std::ops::Deref as _;
use std::time::Duration;

use common::types::TelemetryDetail;
use segment::types::SizeStats;
use shard::segment_holder::locked::LockedSegmentHolder;

use crate::operations::types::{CollectionError, CollectionResult, OptimizersStatus};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::telemetry::{PartialSnapshotTelemetry, ReplicaSetTelemetry};

impl ShardReplicaSet {
    pub(crate) async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        timeout: Duration,
    ) -> CollectionResult<ReplicaSetTelemetry> {
        let local_shard = self.local.read().await;
        let local = local_shard.as_ref();

        let local_telemetry = match local {
            Some(local_shard) => Some(local_shard.get_telemetry_data(detail, timeout).await?),
            None => None,
        };

        Ok(ReplicaSetTelemetry {
            id: self.shard_id,
            key: self.shard_key(),
            local: local_telemetry,
            remote: self
                .remotes
                .read()
                .await
                .iter()
                .map(|remote| remote.get_telemetry_data(detail))
                .collect(),
            replicate_states: self.replica_state.read().peers().clone(),
            partial_snapshot: Some(PartialSnapshotTelemetry {
                ongoing_create_snapshot_requests: self
                    .partial_snapshot_meta
                    .ongoing_create_snapshot_requests(),
                is_recovering: self.partial_snapshot_meta.is_recovery_lock_taken(),
                recovery_timestamp: self.partial_snapshot_meta.recovery_timestamp(),
                recoveries_count: self.partial_snapshot_meta.recoveries_count(),
                recoveries_received_bytes: self.partial_snapshot_meta.recoveries_received_bytes(),
            }),
        })
    }

    pub(crate) async fn get_optimization_status(
        &self,
        timeout: Duration,
    ) -> Option<CollectionResult<OptimizersStatus>> {
        let local_shard = self.local.read().await;

        let Some(local) = local_shard.deref() else {
            return None;
        };

        Some(local.get_optimization_status(timeout).await)
    }

    /// Segments of the local shard, `None` if there is no local shard.
    ///
    /// Never waits: fails if the local shard is being replaced, or if it didn't load.
    pub(crate) fn try_local_segments(&self) -> CollectionResult<Option<LockedSegmentHolder>> {
        let Ok(local) = self.local.try_read() else {
            return Err(CollectionError::service_error("local shard is locked"));
        };
        let Some(shard) = local.as_ref() else {
            return Ok(None);
        };
        match shard.local_shard() {
            Some(local_shard) => Ok(Some(local_shard.segments.clone())),
            None => Err(CollectionError::service_error("local shard is not loaded")),
        }
    }

    pub(crate) async fn get_size_stats(&self, timeout: Duration) -> CollectionResult<SizeStats> {
        let local_shard = self.local.read().await;

        let Some(local) = local_shard.deref() else {
            return Ok(SizeStats::default());
        };

        local.get_size_stats(timeout).await
    }
}
