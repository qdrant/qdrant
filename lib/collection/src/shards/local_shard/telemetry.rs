use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::types::{DetailsLevel, TelemetryDetail};
use segment::common::operation_time_statistics::OperationDurationStatistics;
use segment::types::{SeqNumberType, SizeStats};
use segment::vector_storage::common::get_async_scorer;
use shard::common::stopping_guard::StoppingGuard;
use shard::generations::ShardHistory;
use tokio_util::task::AbortOnDropHandle;

use crate::operations::types::{CollectionError, CollectionResult, OptimizersStatus};
use crate::shards::local_shard::{LocalShard, indexed_only};
use crate::shards::telemetry::{LocalShardTelemetry, OptimizerTelemetry};

impl LocalShard {
    pub async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        timeout: Duration,
    ) -> CollectionResult<LocalShardTelemetry> {
        let start = Instant::now();
        let segments = self.segments.clone();
        let segments_data = if detail.level < DetailsLevel::Level4 {
            Ok((vec![], HashMap::default()))
        } else {
            let locked_collection_config = self.collection_config.clone();
            let is_stopped_guard = StoppingGuard::new();
            let is_stopped = is_stopped_guard.get_is_stopped();
            let handle = tokio::task::spawn_blocking(move || {
                // blocking sync lock
                let segments: Vec<_> = {
                    let Some(holder_guard) = segments.try_read_for(timeout) else {
                        return Err(CollectionError::timeout(timeout, "shard telemetry"));
                    };
                    holder_guard
                        .iter()
                        .map(|(_id, segment)| segment.clone())
                        .collect()
                };

                let mut segments_telemetry = Vec::with_capacity(segments.len());
                for segment in segments.iter() {
                    if is_stopped.load(Ordering::Relaxed) {
                        return Ok((vec![], HashMap::default()));
                    }

                    // blocking sync lock
                    let Some(segment_guard) = segment.get().try_read_for(timeout) else {
                        return Err(CollectionError::timeout(timeout, "shard telemetry"));
                    };

                    segments_telemetry.push(segment_guard.get_telemetry_data(detail)?)
                }

                if is_stopped.load(Ordering::Relaxed) {
                    return Ok((vec![], HashMap::default()));
                }

                let collection_config = locked_collection_config.blocking_read();
                let indexed_only_excluded_vectors = indexed_only::get_index_only_excluded_vectors(
                    &segments,
                    &collection_config,
                    timeout.saturating_sub(start.elapsed()),
                )?;

                Ok((segments_telemetry, indexed_only_excluded_vectors))
            });
            AbortOnDropHandle::new(handle).await?
        };

        let (segments, index_only_excluded_vectors) = segments_data?;
        let total_optimized_points = self.total_optimized_points.load(Ordering::Relaxed);

        let optimizations: OperationDurationStatistics = self
            .optimizers
            .load()
            .iter()
            .map(|optimizer| {
                optimizer
                    .get_telemetry_counter()
                    .lock()
                    .get_statistics(detail)
            })
            .fold(Default::default(), |total, stats| total + stats);

        let status = self
            .get_optimization_status(timeout.saturating_sub(start.elapsed()))
            .await?;
        let (size_stats, version) = self
            .size_stats_and_version(timeout.saturating_sub(start.elapsed()))
            .await?;
        let SizeStats {
            num_vectors,
            num_vectors_by_name,
            vectors_size_bytes,
            payloads_size_bytes,
            num_points,
        } = size_stats;
        // Judged against the version read together with the size stats, so the segments are only
        // locked once
        let history = ShardHistory::new(version, &self.generations);

        Ok(LocalShardTelemetry {
            variant_name: None,
            status: None,
            total_optimized_points,
            vectors_size_bytes: Some(vectors_size_bytes),
            payloads_size_bytes: Some(payloads_size_bytes),
            num_points: Some(num_points),
            num_vectors: Some(num_vectors),
            num_vectors_by_name: Some(HashMap::from(num_vectors_by_name)),
            segments: if segments.is_empty() {
                None
            } else {
                Some(segments)
            },
            optimizations: Some(OptimizerTelemetry {
                status,
                optimizations,
                log: (detail.level >= DetailsLevel::Level4)
                    .then(|| self.optimizers_log.lock().to_telemetry()),
            }),
            async_scorer: Some(get_async_scorer()),
            indexed_only_excluded_vectors: (!index_only_excluded_vectors.is_empty())
                .then_some(index_only_excluded_vectors),
            update_queue: Some(self.local_update_queue_info().await),
            history: Some(history),
        })
    }

    pub async fn get_optimization_status(
        &self,
        timeout: Duration,
    ) -> CollectionResult<OptimizersStatus> {
        let segments = self.segments.clone();

        let status = tokio::task::spawn_blocking(move || {
            // blocking sync lock
            let Some(segments) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "optimization status"));
            };

            match &segments.optimizer_errors {
                None => Ok(OptimizersStatus::Ok),
                Some(err) => Ok(OptimizersStatus::Error(err.clone())),
            }
        });
        AbortOnDropHandle::new(status).await?
    }

    pub async fn get_size_stats(&self, timeout: Duration) -> CollectionResult<SizeStats> {
        let (size_stats, _version) = self.size_stats_and_version(timeout).await?;
        Ok(size_stats)
    }

    /// Size stats of the shard, and its highest segment version, read under the same segment locks.
    async fn size_stats_and_version(
        &self,
        timeout: Duration,
    ) -> CollectionResult<(SizeStats, SeqNumberType)> {
        let segments = self.segments.clone();

        let stats = tokio::task::spawn_blocking(move || {
            let start = Instant::now();
            let timeout_error = || CollectionError::timeout(timeout, "get size stats");

            // Don't hold the segment holder while waiting for its segments: a pending writer on the
            // holder would block all new searches.
            let segments: Vec<_> = segments
                .try_read_for(timeout)
                .ok_or_else(timeout_error)?
                .iter()
                .map(|(_id, segment)| segment.clone())
                .collect();

            let SizeStats {
                mut num_points,
                mut num_vectors,
                mut num_vectors_by_name,
                mut vectors_size_bytes,
                mut payloads_size_bytes,
            } = SizeStats::default();
            let mut version = 0;

            for segment in &segments {
                // blocking sync lock
                let segment = segment
                    .get()
                    .try_read_for(timeout.saturating_sub(start.elapsed()))
                    .ok_or_else(timeout_error)?;
                version = version.max(segment.version());
                // `size_info`, not `info`: only size fields are read here, and it
                // does not materialize the lazily-built payload index bitmaps.
                let info = segment.size_info();
                num_points += info.num_points;
                num_vectors += info.num_vectors;
                vectors_size_bytes += info.vectors_size_bytes;
                payloads_size_bytes += info.payloads_size_bytes;

                for (vector_name, vector_data) in info.vector_data.iter() {
                    *num_vectors_by_name.get_or_insert_default(vector_name) +=
                        vector_data.num_vectors;
                }
            }

            let size_stats = SizeStats {
                num_vectors,
                num_vectors_by_name,
                vectors_size_bytes,
                payloads_size_bytes,
                num_points,
            };

            Ok((size_stats, version))
        });
        AbortOnDropHandle::new(stats).await?
    }
}
