use std::borrow::Cow;
use std::cmp::max;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use common::types::ScoreType;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, TryStreamExt};
use segment::data_types::query_context::QueryContext;
use segment::types::{PointAtOffset, PointIdType, ScoredPoint, SeqNumberType};
use shard::search::CoreSearchRequestBatch;
use shard::search_result_aggregator::SearchResultAggregator;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::quantization::ShardQuantization;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use super::auto_oversampling::with_auto_oversampling;
use super::search_plan::{Sampling, candidate_limit};
use super::segment_search::{SegmentResult, SegmentResultKind, search_in_segment};
use super::shard_rescore::{RescoreJob, rescore_in_segment};
use super::{BatchOffset, SegmentOffset, SegmentSearchExecutedResult, SegmentsSearcher};
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::RescoringStrategy;
use crate::operations::types::{CollectionError, CollectionResult};

/// Results of one segment for one request of the batch.
type LocatedResult = (SegmentOffset, BatchOffset, SegmentResult);

/// Newest version of each point in the results of the segments.
type PointVersions = AHashMap<PointIdType, SeqNumberType>;

/// Results of the segments for each request of a batch, merged as they arrive: the best
/// `limits` of each request, without the outdated versions of a point.
pub(crate) struct ResultPool {
    limits: Vec<usize>,
    /// Best points of each request
    aggregators: Vec<SearchResultAggregator>,
    /// Sampled results that did not fill their limit, with their lowest score: the segment
    /// may hold more points of the merged top
    sampled: Vec<(SegmentOffset, BatchOffset, ScoreType)>,
}

impl ResultPool {
    fn new(limits: Vec<usize>) -> Self {
        Self {
            aggregators: limits
                .iter()
                .map(|&limit| SearchResultAggregator::new(limit))
                .collect(),
            limits,
            sampled: Vec::new(),
        }
    }

    /// Merges the results of a segment for a request, which may have been cut by sampling.
    fn merge(
        &mut self,
        point_versions: &PointVersions,
        segment_id: SegmentOffset,
        batch_id: BatchOffset,
        points: Vec<ScoredPoint>,
        further: bool,
    ) {
        if further && points.len() < self.limits[batch_id] {
            let lowest_score = points.last().map_or(ScoreType::MIN, |point| point.score);
            self.sampled.push((segment_id, batch_id, lowest_score));
        }
        self.add(point_versions, batch_id, points);
    }

    /// Adds points of a request, best first. A point is left out if it is seen before, or
    /// older than its version in `point_versions`, which must already know every point.
    fn add(
        &mut self,
        point_versions: &PointVersions,
        batch_id: BatchOffset,
        points: Vec<ScoredPoint>,
    ) {
        let aggregator = &mut self.aggregators[batch_id];
        for point in points {
            // The points are sorted: the aggregator keeps none of the following ones either
            if aggregator.rejects(&point) {
                break;
            }
            let newest_version = point_versions.get(&point.id);
            debug_assert!(newest_version.is_some());
            if newest_version.is_some_and(|&newest_version| point.version >= newest_version) {
                aggregator.push(point);
            }
        }
    }

    /// Finds the segments whose sampled results may have missed points of the merged top,
    /// to search again without sampling.
    ///
    /// Returns, for each such segment, the requests to search again.
    fn take_searches_to_rerun(&mut self) -> AHashMap<SegmentOffset, Vec<BatchOffset>> {
        // The lowest scored element must be larger or equal to the worst scored element in each segment.
        // Otherwise, the sampling is invalid and some points might be missing.
        // e.g. with 3 segments with the following sampled ranges:
        // s1 - [0.91 -> 0.87]
        // s2 - [0.92 -> 0.86]
        // s3 - [0.93 -> 0.85]
        // If the top merged scores result range is [0.93 -> 0.86] then we do not know if s1 could have contributed more points at the lower part between [0.87 -> 0.86]
        // In that case, we need to re-run the search without sampling on that segment.

        // segment id -> list of batch ids
        let mut searches_to_rerun: AHashMap<SegmentOffset, Vec<BatchOffset>> = AHashMap::new();

        for (segment_id, batch_id, segment_lowest_score) in self.sampled.drain(..) {
            // If there are no results, we do not need to re-run the search
            let Some(lowest) = self.aggregators[batch_id].lowest() else {
                continue;
            };
            let lowest_batch_score = lowest.score;
            if segment_lowest_score >= lowest_batch_score {
                log::debug!(
                    "Search to re-run without sampling on segment_id: {segment_id} segment_lowest_score: {segment_lowest_score}, lowest_batch_score: {lowest_batch_score}",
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

        searches_to_rerun
    }

    /// The best points of each request, best first.
    pub(crate) fn into_topk(self) -> Vec<Vec<ScoredPoint>> {
        let aggregators = self.aggregators.into_iter();
        aggregators
            .map(|aggregator| aggregator.into_vec())
            .collect()
    }

    /// The best points of each request, in no particular order: sorting them has a cost.
    fn into_unsorted(self) -> Vec<Vec<ScoredPoint>> {
        let aggregators = self.aggregators.into_iter();
        aggregators
            .map(|aggregator| aggregator.into_unsorted_vec())
            .collect()
    }
}

/// Results of all segments, merged for each request of the batch.
struct MergedResults {
    /// Newest version of every point merged, of either kind: both pools drop the points that
    /// another segment holds in a newer version
    point_versions: PointVersions,
    /// Final results: the best `limit` of each request
    scored: ResultPool,
    /// Rescoring candidates (see `search_plan` and `shard_rescore`): the best `oversampling * limit`
    /// of each request by quantized score. `None` if the search has none, and once they are
    /// taken for rescoring.
    candidates: Option<ResultPool>,
    /// Segment of the shard that holds the candidates located in the segment of a uuid: for a
    /// proxy segment, that is the uuid of the segment it wraps
    candidate_segments: AHashMap<Uuid, SegmentOffset>,
}

impl MergedResults {
    fn new(limits: Vec<usize>, candidate_limits: Option<Vec<usize>>) -> Self {
        Self {
            point_versions: PointVersions::new(),
            scored: ResultPool::new(limits),
            candidates: candidate_limits.map(ResultPool::new),
            candidate_segments: AHashMap::new(),
        }
    }

    /// Merges results of segments, each into the pool of its kind.
    fn merge(&mut self, results: Vec<LocatedResult>) -> CollectionResult<()> {
        let points = || results.iter().flat_map(|(_, _, result)| &result.points);
        self.point_versions.reserve(points().count());
        for point in points() {
            self.point_versions
                .entry(point.id)
                .and_modify(|version| *version = max(*version, point.version))
                .or_insert(point.version);
        }

        for (segment_id, batch_id, result) in results {
            let SegmentResult {
                points,
                further,
                kind,
            } = result;
            let pool = match kind {
                SegmentResultKind::Scored => &mut self.scored,
                SegmentResultKind::Candidates => {
                    if let Some(location) = points.first().and_then(|point| point.location) {
                        let uuid = location.segment;
                        let known = *self.candidate_segments.entry(uuid).or_insert(segment_id);
                        if known != segment_id {
                            return Err(CollectionError::service_error(format!(
                                "segment {uuid} is located in two segments of the shard",
                            )));
                        }
                    }
                    self.candidates.as_mut().ok_or_else(|| {
                        CollectionError::service_error(
                            "segment returned rescoring candidates the search does not expect",
                        )
                    })?
                }
            };
            pool.merge(&self.point_versions, segment_id, batch_id, points, further);
        }
        Ok(())
    }
}

/// Everything a search of segments needs, shared by every stage of [`SegmentsSearcher::search`].
struct SearchContext<'a> {
    segments: &'a [LockedSegment],
    batch_request: &'a Arc<CoreSearchRequestBatch>,
    runtime_handle: &'a AdaptiveSearchHandle,
    query_context: &'a Arc<QueryContext>,
    /// Quantization configs of the segments, see `shard_quantization`
    shard_quantization: &'a Arc<ShardQuantization>,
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
        rescoring: RescoringStrategy,
    ) -> AbortOnDropHandle<SegmentSearchExecutedResult> {
        let segment = self.segments[segment_id].clone();
        let query_context = self.query_context.clone();
        let shard_quantization = self.shard_quantization.clone();
        let timeout = self.remaining_timeout();
        let cpu_utilization = self.query_context.handoff().cpu_utilization();
        #[cfg(feature = "tracing")]
        let parent_span = tracing::Span::current();
        let handle = self.runtime_handle.spawn_blocking(move || {
            #[cfg(feature = "tracing")]
            let _entered = parent_span.enter();
            cpu_utilization.measure(|| {
                let segment_query_context = query_context.get_segment_query_context();
                search_in_segment(
                    segment,
                    searches,
                    sampling,
                    rescoring,
                    &shard_quantization,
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
    /// may have missed points. Expected to be rare.
    async fn rerun_without_sampling(
        &self,
        searches_to_rerun: AHashMap<SegmentOffset, Vec<BatchOffset>>,
        rescoring: RescoringStrategy,
    ) -> CollectionResult<Vec<LocatedResult>> {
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
                self.spawn_search(
                    *segment_id,
                    partial_batch_request,
                    Sampling::Disabled,
                    rescoring,
                )
            })
            .collect();

        let results = SegmentsSearcher::execute_searches(secondary_searches).await?;

        Ok(searches_to_rerun
            .into_iter()
            .zip(results)
            .flat_map(|((segment_id, batch_ids), results)| {
                batch_ids
                    .into_iter()
                    .zip(results)
                    .map(move |(batch_id, result)| (segment_id, batch_id, result))
            })
            .collect())
    }
}

impl SegmentsSearcher {
    /// Execute searches in parallel and return results in the same order as the searches were provided
    async fn execute_searches(
        searches: Vec<AbortOnDropHandle<SegmentSearchExecutedResult>>,
    ) -> CollectionResult<Vec<Vec<SegmentResult>>> {
        let results_len = searches.len();

        let mut search_results_per_segment_res = FuturesUnordered::new();
        for (idx, search) in searches.into_iter().enumerate() {
            // map the result to include the request index for later reordering
            let result_with_request_index = search.map(move |res| res.map(|s| (idx, s)));
            search_results_per_segment_res.push(result_with_request_index);
        }

        let mut search_results_per_segment: Vec<_> = (0..results_len).map(|_| Vec::new()).collect();
        // process results as they come in and store them in the correct order
        while let Some((idx, search_result)) = search_results_per_segment_res.try_next().await? {
            search_results_per_segment[idx] = search_result?;
        }
        Ok(search_results_per_segment)
    }

    /// Merges final results of `[segment_size x batch_size]`, as [`Self::search`] does.
    ///
    /// # Arguments
    /// * `search_result` - `[segment_size x batch_size]`
    /// * `limits` - `[batch_size]` - how many results to return for each batched request
    /// * `further_results` - `[segment_size x batch_size]` - whether we can search further in the segment
    ///
    /// Returns batch results aggregated by `[batch_size]` and list of queries, grouped by segment to re-run
    #[cfg(test)]
    pub(crate) fn process_search_result_step1(
        search_result: Vec<Vec<Vec<ScoredPoint>>>,
        limits: Vec<usize>,
        further_results: &[Vec<bool>],
    ) -> (ResultPool, AHashMap<SegmentOffset, Vec<BatchOffset>>) {
        let results = search_result
            .into_iter()
            .zip(further_results)
            .map(|(points, further)| {
                let results = points.into_iter().zip(further).map(|(points, &further)| {
                    let kind = SegmentResultKind::Scored;
                    SegmentResult {
                        points,
                        further,
                        kind,
                    }
                });
                results.collect()
            })
            .collect();
        let mut merged = MergedResults::new(limits, None);
        merged.merge(located(results)).unwrap();
        let searches_to_rerun = merged.scored.take_searches_to_rerun();
        (merged.scored, searches_to_rerun)
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(name = "segments.search", skip_all)
    )]
    pub async fn search(
        segments: LockedSegmentHolder,
        batch_request: Arc<CoreSearchRequestBatch>,
        runtime_handle: &AdaptiveSearchHandle,
        sampling_enabled: bool,
        rescoring_strategy: RescoringStrategy,
        query_context: QueryContext,
        timeout: Duration,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let start = Instant::now();
        let query_context_arc = Arc::new(query_context);

        let (locked_segments, shard_quantization): (Vec<LockedSegment>, _) = {
            // Unfortunately, we have to do `segments.read()` twice, once in blocking task
            // and once here, due to `Send` bounds :/
            let Some(segments_lock) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "search"));
            };

            // Collect the segments first so we don't lock the segment holder during the operations.
            let locked_segments = segments_lock
                .non_appendable_then_appendable_segments()
                .collect();
            // Quantization configs of these same segments, kept by the holder: candidates of
            // segments with different configs can't be compared (see `search_plan`)
            (locked_segments, segments_lock.quantization())
        };

        // The segment searches take the requests as they came: `search_plan` tells an `oversampling`
        // chosen by `auto` from an explicit one. Every later stage takes them with the one chosen.
        let requested_batch = batch_request.clone();
        let batch_request = match rescoring_strategy {
            RescoringStrategy::Auto => {
                match with_auto_oversampling(&batch_request, &shard_quantization) {
                    Cow::Borrowed(_) => batch_request,
                    Cow::Owned(batch) => Arc::new(batch),
                }
            }
            RescoringStrategy::BySegment | RescoringStrategy::ByShard => batch_request,
        };

        let context = SearchContext {
            segments: &locked_segments,
            batch_request: &batch_request,
            runtime_handle,
            query_context: &query_context_arc,
            shard_quantization: &shard_quantization,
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
            .map(|segment_id| {
                let searches = requested_batch.clone();
                context.spawn_search(segment_id, searches, sampling, rescoring_strategy)
            })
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
        // `by_shard`: segments that would rescore returned candidates for the shard to rescore
        let has_candidates = results_per_segment
            .iter()
            .flatten()
            .any(|result| result.kind == SegmentResultKind::Candidates);
        let candidate_limits = has_candidates.then(|| {
            let requests = batch_request.searches.iter().zip(&limits);
            requests
                .map(|(request, &limit)| candidate_limit(limit, request.params.as_ref()))
                .collect()
        });

        let mut merged = MergedResults::new(limits, candidate_limits);
        merged.merge(located(results_per_segment))?;

        if let Some(candidates) = &mut merged.candidates {
            // A segment whose sampled candidates may have missed some of the shard's best
            // ones is searched again
            let searches_to_rerun = candidates.take_searches_to_rerun();
            let reruns = context
                .rerun_without_sampling(searches_to_rerun, rescoring_strategy)
                .await?;
            merged.merge(reruns)?;
        }
        if let Some(candidates) = merged.candidates.take() {
            // The best candidates of the shard become final results, rescored in the segments
            // that found them
            let selected = candidates.into_unsorted();
            let rescored =
                Self::rescore_candidates(&context, selected, &merged.candidate_segments).await?;
            for (batch_id, points) in rescored {
                merged.scored.add(&merged.point_versions, batch_id, points);
            }
        }

        // The second step of the search is to re-run the search without sampling on some segments
        // Expected that this stage will be executed rarely.
        // Only now, with the rescored candidates merged, is the final top known. These segments
        // returned final results, as every segment does `by_segment`: searched so again, they
        // cannot return candidates.
        let searches_to_rerun = merged.scored.take_searches_to_rerun();
        let reruns = context
            .rerun_without_sampling(searches_to_rerun, RescoringStrategy::BySegment)
            .await?;
        merged.merge(reruns)?;

        Ok(merged.scored.into_topk())
    }

    /// Rescores the selected candidates of each request in the segments that found them.
    ///
    /// Returns the rescored points of each request and segment, best first, in the order of the
    /// segments: the final queue keeps the first of equally scored points, so the merge must not
    /// depend on which rescoring finishes first.
    async fn rescore_candidates(
        context: &SearchContext<'_>,
        selected: Vec<Vec<ScoredPoint>>,
        candidate_segments: &AHashMap<Uuid, SegmentOffset>,
    ) -> CollectionResult<Vec<(BatchOffset, Vec<ScoredPoint>)>> {
        // segment -> its candidates of each request
        let mut jobs: Vec<Vec<RescoreJob>> = context.segments.iter().map(|_| Vec::new()).collect();
        for (batch_id, candidates) in selected.into_iter().enumerate() {
            for candidate in candidates {
                let located = candidate.location.and_then(|location| {
                    let segment_id = *candidate_segments.get(&location.segment)?;
                    Some((segment_id, location.offset))
                });
                let Some((segment_id, offset)) = located else {
                    return Err(CollectionError::service_error(format!(
                        "rescoring candidate {} is not located in a segment of the shard",
                        candidate.id,
                    )));
                };
                let point = PointAtOffset {
                    id: candidate.id,
                    offset,
                    version: candidate.version,
                };
                match jobs[segment_id].last_mut() {
                    Some(job) if job.batch_id == batch_id => job.points.push(point),
                    Some(_) | None => jobs[segment_id].push(RescoreJob {
                        batch_id,
                        points: vec![point],
                    }),
                }
            }
        }

        let mut rescorings: FuturesUnordered<_> = jobs
            .into_iter()
            .enumerate()
            .filter(|(_, jobs)| !jobs.is_empty())
            .map(|(segment_id, jobs)| {
                let segment = context.segments[segment_id].clone();
                let batch_request = context.batch_request.clone();
                let query_context = context.query_context.clone();
                let timeout = context.remaining_timeout();
                let cpu_utilization = context.query_context.handoff().cpu_utilization();
                #[cfg(feature = "tracing")]
                let parent_span = tracing::Span::current();
                let handle = context.runtime_handle.spawn_blocking(move || {
                    #[cfg(feature = "tracing")]
                    let _entered = parent_span.enter();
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
                    .map(move |result| result.map(|rescored| (segment_id, rescored)))
            })
            .collect();

        let mut rescored_per_segment: Vec<_> = context.segments.iter().map(|_| None).collect();
        while let Some((segment_id, result)) = rescorings.try_next().await? {
            rescored_per_segment[segment_id] = Some(result?);
        }
        Ok(rescored_per_segment
            .into_iter()
            .flatten()
            .flatten()
            .collect())
    }
}

/// Results of every segment for every request, `[segment_size x batch_size]`, each with its
/// segment and request.
fn located(results_per_segment: Vec<Vec<SegmentResult>>) -> Vec<LocatedResult> {
    let results = results_per_segment.into_iter().enumerate();
    results
        .flat_map(|(segment_id, results)| {
            let results = results.into_iter().enumerate();
            results.map(move |(batch_id, result)| (segment_id, batch_id, result))
        })
        .collect()
}
