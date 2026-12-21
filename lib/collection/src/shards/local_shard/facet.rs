use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use common::ambient;
use common::ambient::hw;
use common::types::DeferredBehavior;
use futures::future;
use futures::future::try_join_all;
use itertools::{Itertools, process_results};
use segment::data_types::facets::{FacetParams, FacetValue, FacetValueHit};
use segment::types::{Condition, FieldCondition, Filter, Match};
use shard::common::stopping_guard::StoppingGuard;
use tokio::time::error::Elapsed;
use tokio_util::task::AbortOnDropHandle;

use super::LocalShard;
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::{CollectionError, CollectionResult};

impl LocalShard {
    /// Returns values with approximate counts for the given facet request.
    pub async fn approx_facet(
        &self,
        request: Arc<FacetParams>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<FacetValueHit>> {
        let stopping_guard = StoppingGuard::new();

        let spawn_read = |segment: LockedSegment| {
            let request = Arc::clone(&request);
            let is_stopped = stopping_guard.get_is_stopped();

            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = search_runtime_handle.spawn_blocking(move || {
                let _scope = handoff.enter_guard();
                let work = || {
                    let get_segment = segment.get();
                    let read_segment = get_segment.read();

                    read_segment.facet(&request, &is_stopped)
                };
                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = {
            let segments_lock = self.segments.read();

            tokio::time::timeout(
                timeout,
                try_join_all(
                    segments_lock
                        .non_appendable_then_appendable_segments()
                        .map(spawn_read),
                ),
            )
        }
        .await
        .map_err(|_: Elapsed| CollectionError::timeout(timeout, "facet"))??;

        let merged_hits = process_results(all_reads, |reads| {
            reads.reduce(|mut acc, map| {
                map.into_iter()
                    .for_each(|(value, count)| *acc.entry(value).or_insert(0) += count);
                acc
            })
        })?;

        // Per-segment top-k selection is unsafe (same value can rank
        // differently across segments), so we must merge the full per-segment
        // maps. Once merged, we can safely keep only `limit` hits — the
        // coordinator oversamples enough to keep cross-shard aggregation
        // accurate.
        let top_hits = merged_hits
            .map(|map| {
                map.into_iter()
                    .map(|(value, count)| FacetValueHit { value, count })
                    .k_largest(request.limit)
                    .collect_vec()
            })
            .unwrap_or_default();

        Ok(top_hits)
    }

    /// Returns values with exact counts for a given facet request.
    pub async fn exact_facet(
        &self,
        request: Arc<FacetParams>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<FacetValueHit>> {
        // To return exact counts we need to consider that the same point can be in different segments if it has different versions.
        // So, we need to consider all point ids for a given filter in all segments to do an accurate count.
        //
        // To do this we will perform exact counts for each of the values in the field.
        let instant = std::time::Instant::now();

        // Get unique values for the field
        let unique_values = self
            .unique_values(Arc::clone(&request), search_runtime_handle, timeout)
            .await?;

        // Make an exact count for each value
        let hits_futures = unique_values.into_iter().map(|value| {
            let match_value = Filter::new_must(Condition::Field(FieldCondition::new_match(
                request.key.clone(),
                Match::new_value(From::from(value.clone())),
            )));

            let filter = Filter::merge_opts(request.filter.clone(), Some(match_value));

            async move {
                let count = self
                    .read_filtered(
                        filter.as_ref(),
                        search_runtime_handle,
                        Some(timeout.saturating_sub(instant.elapsed())),
                        DeferredBehavior::VisibleOnly,
                    )
                    .await?
                    .len();
                CollectionResult::Ok(FacetValueHit { value, count })
            }
        });

        let mut hits = tokio::time::timeout(
            timeout.saturating_sub(instant.elapsed()),
            future::try_join_all(hits_futures),
        )
        .await
        .map_err(|_: Elapsed| CollectionError::timeout(timeout, "facet"))??;

        // Unique values can come from a value the index kept after its last point
        // was removed, or from a point's outdated copy in another segment: such a
        // value counts 0 here. Only values with a visible match belong in the results.
        hits.retain(|hit| hit.count > 0);
        Ok(hits)
    }

    async fn unique_values(
        &self,
        request: Arc<FacetParams>,
        handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<BTreeSet<FacetValue>> {
        let stopping_guard = StoppingGuard::new();

        let spawn_read = |segment: LockedSegment| {
            let request = Arc::clone(&request);

            let is_stopped = stopping_guard.get_is_stopped();

            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = handle.spawn_blocking(move || {
                let _scope = handoff.enter_guard();
                let work = || {
                    let get_segment = segment.get();
                    let read_segment = get_segment.read();

                    read_segment.unique_values(&request.key, request.filter.as_ref(), &is_stopped)
                };

                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = {
            let segments_lock = self.segments.read();

            tokio::time::timeout(
                timeout,
                try_join_all(
                    segments_lock
                        .non_appendable_then_appendable_segments()
                        .map(spawn_read),
                ),
            )
        }
        .await
        .map_err(|_: Elapsed| CollectionError::timeout(timeout, "facet"))??;

        let all_values =
            process_results(all_reads, |reads| reads.flatten().collect::<BTreeSet<_>>())?;

        Ok(all_values)
    }
}
