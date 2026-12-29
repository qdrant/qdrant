use std::ops::Deref as _;
use std::time::Duration;

use common::types::TelemetryDetail;
use segment::types::SizeStats;

use crate::operations::types::{CollectionResult, OptimizersStatus};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::telemetry::{
    PartialSnapshotTelemetry, ReplicaSetTelemetry, with_recovery_attempts,
};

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
            partial_snapshot: Some(self.partial_snapshot_telemetry()),
        })
    }

    fn partial_snapshot_telemetry(&self) -> PartialSnapshotTelemetry {
        let recovery_attempts = with_recovery_attempts();

        PartialSnapshotTelemetry {
            ongoing_create_snapshot_requests: self
                .partial_snapshot_meta
                .ongoing_create_snapshot_requests(),
            is_recovering: self.partial_snapshot_meta.is_recovery_lock_taken(),
            recovery_timestamp: self.partial_snapshot_meta.recovery_timestamp(),
            recoveries_count: self.partial_snapshot_meta.recoveries_count(),
            recoveries_received_bytes: self.partial_snapshot_meta.recoveries_received_bytes(),
            last_recovery_attempt: if recovery_attempts {
                self.partial_snapshot_meta.last_recovery_attempt()
            } else {
                0
            },
            consecutive_failed_recoveries: if recovery_attempts {
                self.partial_snapshot_meta.consecutive_failed_recoveries()
            } else {
                0
            },
        }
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

    pub(crate) async fn get_size_stats(&self, timeout: Duration) -> CollectionResult<SizeStats> {
        let local_shard = self.local.read().await;

        let Some(local) = local_shard.deref() else {
            return Ok(SizeStats::default());
        };

        local.get_size_stats(timeout).await
    }
}
