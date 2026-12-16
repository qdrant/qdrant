use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use common::types::ScoreType;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, TryStreamExt};
use ordered_float::Float;
use segment::common::operation_error::OperationError;
use segment::data_types::query_context::QueryContext;
use segment::types::{PointAtOffset, ScoredPoint};
use shard::search::CoreSearchRequestBatch;
use shard::search_result_aggregator::BatchResultAggregator;
use shard::segment_holder::locked::LockedSegmentHolder;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use super::segment_search::{Sampling, SegmentBatchResult, SegmentResultKind, search_in_segment};
use super::shard_rescore::{RescoreJob, candidate_limit, rescore_in_segment};
use super::{
    BatchOffset, BatchSearchResult, SegmentOffset, SegmentSearchExecutedResult, SegmentsSearcher,
};
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::EffectiveRescoringStrategy;
use crate::operations::types::{CollectionError, CollectionResult};

/// Lowest score and number of points of each segment's results, per request:
/// `[segment_size x batch_size]`
struct SegmentResultBounds {
    lowest_scores: Vec<Vec<ScoreType>>,
    retrieved_points: Vec<Vec<usize>>,
}

/// Results of all segments for one [`SegmentResultKind`]: `[segment_size x batch_size]`.
/// A segment whose results for a request are of another kind has no points there, and no
/// further ones.
struct ResultsOfKind {
    points: BatchSearchResult,
    further: Vec<Vec<bool>>,
}

/// A search repeated without sampling in one segment.
struct Rerun {
    segment_id: SegmentOffset,
    /// Requests of the batch searched again
    batch_ids: Vec<BatchOffset>,
    /// Results, one entry per request of `batch_ids`
    result: SegmentBatchResult,
}

/// Everything a search of segments needs, shared by every stage of [`SegmentsSearcher::search`].
struct SearchContext<'a> {
    segments: &'a [LockedSegment],
    batch_request: &'a Arc<CoreSearchRequestBatch>,
    runtime_handle: &'a AdaptiveSearchHandle,
    rescoring: EffectiveRescoringStrategy,
    query_context: &'a Arc<QueryContext>,
    start: Instant,
    timeout: Duration,
}

impl SearchContext<'_> {
    fn remaining_timeout(&self) -> Duration {
        self.timeout.saturating_sub(self.start.elapsed())
    }

    /// Searches `searches` of the batch in segment `segment_id`, on the search runtime.
    fn spawn_search(
        &self,
        segment_id: SegmentOffset,
        searches: Arc<CoreSearchRequestBatch>,
        sampling: Sampling,
    ) -> AbortOnDropHandle<SegmentSearchExecutedResult> {
        let segment = self.segments[segment_id].clone();
        let query_context = self.query_context.clone();
        let rescoring = self.rescoring;
        let timeout = self.remaining_timeout();
        let cpu_utilization = self.query_context.handoff().cpu_utilization();
        let handle = self.runtime_handle.spawn_blocking(move || {
            cpu_utilization.measure(|| {
                let segment_query_context = query_context.get_segment_query_context();
                search_in_segment(
                    segment,
                    searches,
                    sampling,
                    rescoring,
                    &segment_query_context,
                    timeout,
                )
            })
        });

        // We MUST wrap the search handle in AbortOnDropHandle to ensure that we skip
        // all searches for futures that are already dropped. Not using this allows
        // users to create a humongous queue of search tasks, even though the searches
        // are already invalidated.
        // See: <https://github.com/qdrant/qdrant/pull/7530>
        AbortOnDropHandle::new(handle)
    }

    /// Searches again, without sampling, the requests of the segments whose sampled results
    /// may have missed points.
    ///
    /// Returns the segment and the requests of each search, with its results.
    async fn rerun_without_sampling(
        &self,
        searches_to_rerun: AHashMap<SegmentOffset, Vec<BatchOffset>>,
    ) -> CollectionResult<Vec<Rerun>> {
        // TODO notify telemetry of failing sampling
        // Ensure consistent order of segment ids
        let searches_to_rerun: Vec<(SegmentOffset, Vec<BatchOffset>)> =
            searches_to_rerun.into_iter().collect();

        let secondary_searches: Vec<_> = searches_to_rerun
            .iter()
            .map(|(segment_id, batch_ids)| {
                let partial_batch_request = Arc::new(CoreSearchRequestBatch {
                    searches: batch_ids
                        .iter()
                        .map(|batch_id| self.batch_request.searches[*batch_id].clone())
                        .collect(),
                });
                self.spawn_search(*segment_id, partial_batch_request, Sampling::Disabled)
            })
            .collect();

        let results = SegmentsSearcher::execute_searches(secondary_searches).await?;

        Ok(searches_to_rerun
            .into_iter()
            .zip(results)
            .map(|((segment_id, batch_ids), result)| Rerun {
                segment_id,
                batch_ids,
                result,
            })
            .collect())
    }
}

impl SegmentsSearcher {
    /// Execute searches in parallel and return results in the same order as the searches were provided
    async fn execute_searches(
        searches: Vec<AbortOnDropHandle<SegmentSearchExecutedResult>>,
    ) -> CollectionResult<Vec<SegmentBatchResult>> {
        let results_len = searches.len();

        let mut search_results_per_segment_res = FuturesUnordered::new();
        for (idx, search) in searches.into_iter().enumerate() {
            // map the result to include the request index for later reordering
            let result_with_request_index = search.map(move |res| res.map(|s| (idx, s)));
            search_results_per_segment_res.push(result_with_request_index);
        }

        let mut search_results_per_segment: Vec<SegmentBatchResult> = (0..results_len)
            .map(|_| SegmentBatchResult::default())
            .collect();
        // process results as they come in and store them in the correct order
        while let Some((idx, search_result)) = search_results_per_segment_res.try_next().await? {
            let search_result = search_result?;
            debug_assert!(search_result.points.len() == search_result.further.len());
            debug_assert!(search_result.points.len() == search_result.kinds.len());
            search_results_per_segment[idx] = search_result;
        }
        Ok(search_results_per_segment)
    }

    /// Processes search result of `[segment_size x batch_size]`.
    ///
    /// # Arguments
    /// * `search_result` - `[segment_size x batch_size]`
    /// * `limits` - `[batch_size]` - how many results to return for each batched request
    /// * `further_results` - `[segment_size x batch_size]` - whether we can search further in the segment
    ///
    /// Returns batch results aggregated by `[batch_size]` and list of queries, grouped by segment to re-run
    pub(crate) fn process_search_result_step1(
        search_result: BatchSearchResult,
        limits: Vec<usize>,
        further_results: &[Vec<bool>],
    ) -> (
        BatchResultAggregator,
        AHashMap<SegmentOffset, Vec<BatchOffset>>,
    ) {
        // Initialize result aggregators for each batched request
        let mut result_aggregator = BatchResultAggregator::new(limits.iter().copied());
        result_aggregator.update_point_versions(search_result.iter().flatten().flatten());
        let bounds = Self::merge_segment_results(&mut result_aggregator, search_result);
        let searches_to_rerun =
            Self::find_searches_to_rerun(&result_aggregator, &bounds, &limits, further_results);
        (result_aggregator, searches_to_rerun)
    }

    /// Merges the results of every segment into `result_aggregator`, which must already know
    /// the versions of their points.
    fn merge_segment_results(
        result_aggregator: &mut BatchResultAggregator,
        search_result: BatchSearchResult,
    ) -> SegmentResultBounds {
        let mut bounds = SegmentResultBounds {
            lowest_scores: Vec::with_capacity(search_result.len()),
            retrieved_points: Vec::with_capacity(search_result.len()),
        };

        // Batch results merged from all segments
        for segment_result in search_result {
            let mut lowest_scores = Vec::with_capacity(segment_result.len());
            let mut retrieved_points = Vec::with_capacity(segment_result.len());
            // merge results for each batch search request across segments
            for (batch_req_idx, query_res) in segment_result.into_iter().enumerate() {
                retrieved_points.push(query_res.len());
                lowest_scores.push(
                    query_res
                        .last()
                        .map(|x| x.score)
                        .unwrap_or_else(f32::min_value),
                );
                result_aggregator.update_batch_results(batch_req_idx, query_res);
            }
            bounds.lowest_scores.push(lowest_scores);
            bounds.retrieved_points.push(retrieved_points);
        }

        bounds
    }

    /// Finds the segments whose sampled results may have missed points of the merged top,
    /// to search again without sampling.
    ///
    /// Returns, for each such segment, the requests to search again.
    fn find_searches_to_rerun(
        result_aggregator: &BatchResultAggregator,
        bounds: &SegmentResultBounds,
        limits: &[usize],
        further_results: &[Vec<bool>],
    ) -> AHashMap<SegmentOffset, Vec<BatchOffset>> {
        // The lowest scored element must be larger or equal to the worst scored element in each segment.
        // Otherwise, the sampling is invalid and some points might be missing.
        // e.g. with 3 segments with the following sampled ranges:
        // s1 - [0.91 -> 0.87]
        // s2 - [0.92 -> 0.86]
        // s3 - [0.93 -> 0.85]
        // If the top merged scores result range is [0.93 -> 0.86] then we do not know if s1 could have contributed more points at the lower part between [0.87 -> 0.86]
        // In that case, we need to re-run the search without sampling on that segment.

        let number_segments = bounds.lowest_scores.len();

        // segment id -> list of batch ids
        let mut searches_to_rerun: AHashMap<SegmentOffset, Vec<BatchOffset>> = AHashMap::new();

        // Check if we want to re-run the search without sampling on some segments
        for (batch_id, &required_limit) in limits.iter().enumerate() {
            let lowest_batch_score_opt = result_aggregator.batch_lowest_scores(batch_id);

            // If there are no results, we do not need to re-run the search
            if let Some(lowest_batch_score) = lowest_batch_score_opt {
                for segment_id in 0..number_segments {
                    let segment_lowest_score = bounds.lowest_scores[segment_id][batch_id];
                    let retrieved_points = bounds.retrieved_points[segment_id][batch_id];
                    let have_further_results = further_results[segment_id][batch_id];

                    if have_further_results
                        && retrieved_points < required_limit
                        && segment_lowest_score >= lowest_batch_score
                    {
                        log::debug!(
                            "Search to re-run without sampling on segment_id: {segment_id} segment_lowest_score: {segment_lowest_score}, lowest_batch_score: {lowest_batch_score}, retrieved_points: {retrieved_points}, required_limit: {required_limit}",
                        );
                        // It is possible, that current segment can have better results than
                        // the lowest score in the batch. In that case, we need to re-run the search
                        // without sampling on that segment.
                        searches_to_rerun
                            .entry(segment_id)
                            .or_default()
                            .push(batch_id);
                    }
                }
            }
        }

        searches_to_rerun
    }

    pub async fn search(
        segments: LockedSegmentHolder,
        batch_request: Arc<CoreSearchRequestBatch>,
        runtime_handle: &AdaptiveSearchHandle,
        sampling_enabled: bool,
        rescoring_strategy: EffectiveRescoringStrategy,
        query_context: QueryContext,
        timeout: Duration,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let start = Instant::now();
        let query_context_arc = Arc::new(query_context);

        let locked_segments: Vec<LockedSegment> = {
            // Unfortunately, we have to do `segments.read()` twice, once in blocking task
            // and once here, due to `Send` bounds :/
            let Some(segments_lock) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "search"));
            };

            // Collect the segments first so we don't lock the segment holder during the operations.
            segments_lock
                .non_appendable_then_appendable_segments()
                .collect()
        };

        let context = SearchContext {
            segments: &locked_segments,
            batch_request: &batch_request,
            runtime_handle,
            rescoring: rescoring_strategy,
            query_context: &query_context_arc,
            start,
            timeout,
        };

        // Probabilistic sampling for the `limit` parameter avoids over-fetching points from segments.
        // e.g. 10 segments with limit 1000 would fetch 10000 points in total and discard 9000 points.
        // With probabilistic sampling we determine a smaller sampling limit for each segment.
        // Use probabilistic sampling if:
        // - sampling is enabled
        // - more than 1 segment
        // - segments are not empty
        let use_sampling = sampling_enabled
            && locked_segments.len() > 1
            && query_context_arc.available_point_count() > 0;
        let sampling = if use_sampling {
            Sampling::Enabled
        } else {
            Sampling::Disabled
        };

        let searches = (0..locked_segments.len())
            .map(|segment_id| context.spawn_search(segment_id, batch_request.clone(), sampling))
            .collect();

        // perform search on all segments concurrently
        // the resulting Vec is in the same order as the segment searches were provided.
        let results_per_segment = Self::execute_searches(searches).await?;
        debug_assert!(results_per_segment.len() == locked_segments.len());

        let limits: Vec<usize> = batch_request
            .searches
            .iter()
            .map(|request| request.limit + request.offset)
            .collect();

        let has_candidates = results_per_segment
            .iter()
            .flat_map(|result| &result.kinds)
            .any(|kind| *kind == SegmentResultKind::Candidates);
        if has_candidates {
            return Self::rescore_by_shard(&context, results_per_segment, limits).await;
        }

        let (all_search_results_per_segment, further_results): (Vec<_>, Vec<_>) =
            results_per_segment
                .into_iter()
                .map(|result| {
                    let SegmentBatchResult {
                        points,
                        further,
                        kinds: _, // all `Scored`, checked above
                    } = result;
                    (points, further)
                })
                .unzip();

        let (mut result_aggregator, searches_to_rerun) = Self::process_search_result_step1(
            all_search_results_per_segment,
            limits,
            &further_results,
        );
        // The second step of the search is to re-run the search without sampling on some segments
        // Expected that this stage will be executed rarely
        if !searches_to_rerun.is_empty() {
            let reruns = context.rerun_without_sampling(searches_to_rerun).await?;

            result_aggregator.update_point_versions(
                reruns
                    .iter()
                    .flat_map(|rerun| &rerun.result.points)
                    .flatten(),
            );

            for Rerun {
                segment_id: _,
                batch_ids,
                result,
            } in reruns
            {
                for (batch_id, secondary_batch_result) in batch_ids.into_iter().zip(result.points) {
                    result_aggregator.update_batch_results(batch_id, secondary_batch_result);
                }
            }
        }

        let top_scores: Vec<_> = result_aggregator.into_topk();
        Ok(top_scores)
    }

    /// Second part of a search where some segments returned rescoring candidates
    /// (`by_shard`, see `shard_rescore`): picks the best candidates of the shard, rescores
    /// them, and merges them with the final results of the other segments.
    async fn rescore_by_shard(
        context: &SearchContext<'_>,
        results_per_segment: Vec<SegmentBatchResult>,
        limits: Vec<usize>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let candidate_limits: Vec<usize> = context
            .batch_request
            .searches
            .iter()
            .zip(&limits)
            .map(|(request, &limit)| candidate_limit(limit, request.params.as_ref()))
            .collect();

        let mut final_aggregator = BatchResultAggregator::new(limits.iter().copied());
        let mut candidate_aggregator = BatchResultAggregator::new(candidate_limits.iter().copied());

        // Both pools must drop points that another segment holds in a newer version
        let all_points = || results_per_segment.iter().flat_map(|r| &r.points).flatten();
        final_aggregator.update_point_versions(all_points());
        candidate_aggregator.update_point_versions(all_points());

        let mut segment_by_uuid = SegmentByUuid::default();
        for (segment_id, result) in results_per_segment.iter().enumerate() {
            segment_by_uuid.add(segment_id, result)?;
        }

        let (scored, candidates) = split_by_kind(results_per_segment);

        // Final results of the segments that don't return candidates
        let scored_bounds = Self::merge_segment_results(&mut final_aggregator, scored.points);

        // Best candidates of the shard
        let candidate_bounds =
            Self::merge_segment_results(&mut candidate_aggregator, candidates.points);
        let candidate_reruns = Self::find_searches_to_rerun(
            &candidate_aggregator,
            &candidate_bounds,
            &candidate_limits,
            &candidates.further,
        );
        if !candidate_reruns.is_empty() {
            let reruns = context.rerun_without_sampling(candidate_reruns).await?;
            let rerun_points = || reruns.iter().flat_map(|r| &r.result.points).flatten();
            final_aggregator.update_point_versions(rerun_points());
            candidate_aggregator.update_point_versions(rerun_points());
            for Rerun {
                segment_id,
                batch_ids,
                result,
            } in reruns
            {
                segment_by_uuid.add(segment_id, &result)?;
                let SegmentBatchResult {
                    points,
                    further: _,
                    kinds,
                } = result;
                for ((batch_id, points), kind) in batch_ids.into_iter().zip(points).zip(kinds) {
                    match kind {
                        SegmentResultKind::Candidates => {
                            candidate_aggregator.update_batch_results(batch_id, points);
                        }
                        // A segment returns the same kind for the same request
                        SegmentResultKind::Scored => {
                            debug_assert!(false, "segment returned final results on rerun");
                            final_aggregator.update_batch_results(batch_id, points);
                        }
                    }
                }
            }
        }

        // Rescore the best candidates in the segments that found them
        let rescored =
            Self::rescore_candidates(context, candidate_aggregator.into_topk(), &segment_by_uuid)
                .await?;
        final_aggregator.update_point_versions(rescored.iter().flat_map(|(_, points)| points));
        for (batch_id, points) in rescored {
            final_aggregator.update_batch_results(batch_id, points);
        }

        // Only now is the final top known, to tell which sampled segments may have missed points
        let scored_reruns = Self::find_searches_to_rerun(
            &final_aggregator,
            &scored_bounds,
            &limits,
            &scored.further,
        );
        if !scored_reruns.is_empty() {
            let reruns = context.rerun_without_sampling(scored_reruns).await?;
            final_aggregator
                .update_point_versions(reruns.iter().flat_map(|r| &r.result.points).flatten());
            for Rerun {
                segment_id: _,
                batch_ids,
                result,
            } in reruns
            {
                let SegmentBatchResult {
                    points,
                    further: _,
                    kinds,
                } = result;
                for ((batch_id, points), kind) in batch_ids.into_iter().zip(points).zip(kinds) {
                    match kind {
                        SegmentResultKind::Scored => {
                            final_aggregator.update_batch_results(batch_id, points);
                        }
                        // A segment returns the same kind for the same request; candidates
                        // have quantized scores and must not reach the final results
                        SegmentResultKind::Candidates => {
                            debug_assert!(false, "segment returned candidates on rerun");
                        }
                    }
                }
            }
        }

        Ok(final_aggregator.into_topk())
    }

    /// Rescores the selected candidates of each request in the segments that found them.
    ///
    /// Returns the rescored points of each request, in no particular order.
    async fn rescore_candidates(
        context: &SearchContext<'_>,
        selected: Vec<Vec<ScoredPoint>>,
        segment_by_uuid: &SegmentByUuid,
    ) -> CollectionResult<Vec<(BatchOffset, Vec<ScoredPoint>)>> {
        // segment -> candidates of each request
        let mut jobs: AHashMap<SegmentOffset, Vec<RescoreJob>> = AHashMap::new();
        for (batch_id, candidates) in selected.into_iter().enumerate() {
            let mut per_segment: AHashMap<SegmentOffset, Vec<PointAtOffset>> = AHashMap::new();
            for candidate in candidates {
                let location = candidate.location.ok_or_else(|| {
                    OperationError::service_error(format!(
                        "rescoring candidate {} has no location",
                        candidate.id,
                    ))
                })?;
                let segment_id = segment_by_uuid.get(location.segment)?;
                per_segment
                    .entry(segment_id)
                    .or_default()
                    .push(PointAtOffset {
                        id: candidate.id,
                        offset: location.offset,
                        version: candidate.version,
                    });
            }
            for (segment_id, points) in per_segment {
                jobs.entry(segment_id)
                    .or_default()
                    .push(RescoreJob { batch_id, points });
            }
        }

        let rescorings: Vec<_> = jobs
            .into_iter()
            .map(|(segment_id, jobs)| {
                let segment = context.segments[segment_id].clone();
                let batch_request = context.batch_request.clone();
                let query_context = context.query_context.clone();
                let timeout = context.remaining_timeout();
                let cpu_utilization = context.query_context.handoff().cpu_utilization();
                let handle = context.runtime_handle.spawn_blocking(move || {
                    cpu_utilization.measure(|| {
                        let segment_query_context = query_context.get_segment_query_context();
                        rescore_in_segment(
                            segment,
                            &batch_request,
                            jobs,
                            &segment_query_context,
                            timeout,
                        )
                    })
                });
                // Same as for searches: skip the rescoring if the request is dropped
                AbortOnDropHandle::new(handle)
            })
            .collect();

        let mut rescored = Vec::new();
        let mut rescorings: FuturesUnordered<_> = rescorings.into_iter().collect();
        while let Some(result) = rescorings.try_next().await? {
            rescored.extend(result?);
        }
        Ok(rescored)
    }
}

/// Splits the results of each segment by kind, into the final results and the candidates.
fn split_by_kind(results_per_segment: Vec<SegmentBatchResult>) -> (ResultsOfKind, ResultsOfKind) {
    let number_segments = results_per_segment.len();
    let mut scored = ResultsOfKind {
        points: Vec::with_capacity(number_segments),
        further: Vec::with_capacity(number_segments),
    };
    let mut candidates = ResultsOfKind {
        points: Vec::with_capacity(number_segments),
        further: Vec::with_capacity(number_segments),
    };

    for result in results_per_segment {
        let SegmentBatchResult {
            points,
            further,
            kinds,
        } = result;
        let batch_size = points.len();
        let mut segment_scored = (Vec::with_capacity(batch_size), vec![false; batch_size]);
        let mut segment_candidates = (Vec::with_capacity(batch_size), vec![false; batch_size]);
        for (batch_id, ((points, further), kind)) in
            points.into_iter().zip(further).zip(kinds).enumerate()
        {
            let (target, other) = match kind {
                SegmentResultKind::Scored => (&mut segment_scored, &mut segment_candidates),
                SegmentResultKind::Candidates => (&mut segment_candidates, &mut segment_scored),
            };
            target.0.push(points);
            target.1[batch_id] = further;
            other.0.push(Vec::new());
        }
        scored.points.push(segment_scored.0);
        scored.further.push(segment_scored.1);
        candidates.points.push(segment_candidates.0);
        candidates.further.push(segment_candidates.1);
    }

    (scored, candidates)
}

/// Segment of the shard that each located search result comes from.
///
/// A search result is located by the uuid of the segment that holds it, which, for a proxy
/// segment, is the uuid of the wrapped one.
#[derive(Default)]
struct SegmentByUuid(AHashMap<Uuid, SegmentOffset>);

impl SegmentByUuid {
    fn add(
        &mut self,
        segment_id: SegmentOffset,
        result: &SegmentBatchResult,
    ) -> CollectionResult<()> {
        for point in result.points.iter().flatten() {
            if let Some(location) = point.location {
                let known = *self.0.entry(location.segment).or_insert(segment_id);
                if known != segment_id {
                    return Err(CollectionError::service_error(format!(
                        "segment {} is located in two segments of the shard",
                        location.segment,
                    )));
                }
            }
        }
        Ok(())
    }

    fn get(&self, uuid: Uuid) -> CollectionResult<SegmentOffset> {
        self.0.get(&uuid).copied().ok_or_else(|| {
            CollectionError::service_error(format!(
                "search result located in unknown segment {uuid}"
            ))
        })
    }
}
