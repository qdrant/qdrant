use std::sync::Arc;
use std::time::Duration;

use common::ambient;
use common::ambient::hw;
use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use segment::common::operation_error::OperationError;
use segment::data_types::query_context::FormulaContext;
use segment::types::ScoredPoint;
use shard::search_result_aggregator::BatchResultAggregator;
use shard::segment_holder::locked::LockedSegmentHolder;
use tokio_util::task::AbortOnDropHandle;

use super::SegmentsSearcher;
use crate::collection_manager::segment_read_order::SegmentReads;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::{CollectionError, CollectionResult};

impl SegmentsSearcher {
    /// Rescore results with a formula that can reference payload values.
    ///
    /// Aggregates rescores from the segments.
    pub async fn rescore_with_formula(
        segments: LockedSegmentHolder,
        arc_ctx: Arc<FormulaContext>,
        runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        let limit = arc_ctx.limit;

        let mut futures = {
            let segment_reads = {
                let Some(segments_guard) = segments.try_read_for(timeout) else {
                    return Err(CollectionError::timeout(timeout, "rescore_with_formula"));
                };
                // Collect the segments first so we don't lock the segment holder during the operations.
                SegmentReads::new(&segments_guard)
            };

            segment_reads
                .spawn(|segment, lock_pending| {
                    let handle = runtime_handle.spawn_blocking({
                        let arc_ctx = arc_ctx.clone();
                        let handoff = ambient::current();
                        let cpu_utilization = hw::cpu_utilization();
                        move || {
                            let _scope = handoff.enter_guard();
                            cpu_utilization.measure(|| {
                                let segment = segment.get();
                                let read_segment = segment.read();
                                drop(lock_pending);
                                read_segment.rescore_with_formula(arc_ctx)
                            })
                        }
                    });
                    AbortOnDropHandle::new(handle)
                })
                .await
                .into_iter()
                .collect::<FuturesUnordered<_>>()
        };

        let mut segments_results = Vec::with_capacity(futures.len());
        while let Some(result) = futures.try_next().await? {
            segments_results.push(result?)
        }

        // use aggregator with only one "batch"
        let mut aggregator = BatchResultAggregator::new(std::iter::once(limit));
        aggregator.update_point_versions(segments_results.iter().flatten());
        aggregator.update_batch_results(0, segments_results.into_iter().flatten());
        let top =
            aggregator.into_topk().into_iter().next().ok_or_else(|| {
                OperationError::service_error("expected first result of aggregator")
            })?;

        Ok(top)
    }
}
