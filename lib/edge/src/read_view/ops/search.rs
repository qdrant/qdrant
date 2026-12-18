use std::cmp;

use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::modifier::Modifier;
use segment::data_types::query_context::QueryContext;
use segment::entry::ReadSegmentEntry;
use segment::types::{
    DEFAULT_FULL_SCAN_THRESHOLD, Distance, Filter, ScoredPoint, validate_search_params,
};
use shard::query::query_context::init_query_context_with_stopping_flag;
use shard::query::query_enum::QueryEnum;
use shard::search::{CoreSearchRequest, SearchBatchGroup, group_search_batches};
use shard::search_result_aggregator::BatchResultAggregator;
use shard::search_shared_filter::share_group_filters;

use crate::read_view::{EdgeReadView, ReadSegmentHandle};

impl<H: ReadSegmentHandle> EdgeReadView<H> {
    /// This method is DEPRECATED and should be replaced with query.
    pub fn search(&self, search: CoreSearchRequest) -> OperationResult<Vec<ScoredPoint>> {
        self.check_stopped()?;
        let [points] =
            self.search_batch(&[search])?
                .try_into()
                .map_err(|unconverted: Vec<_>| {
                    OperationError::service_error(format!(
                        "unexpected search batch size: expected 1, received {}",
                        unconverted.len(),
                    ))
                })?;

        Ok(points)
    }

    /// Run a whole batch of core searches in a single pass over the segments.
    ///
    /// Requests that agree on everything but their query vector are handed to each segment as one
    /// [`search_batch`](ReadSegmentEntry::search_batch) call, so the work that does not depend on
    /// the query vector — evaluating the filter into a candidate set, picking the index to use — is
    /// paid once per group instead of once per request. The segments are also visited (and the
    /// query context built) once for the whole batch rather than once per request.
    ///
    /// Returns one result list per request, in request order.
    pub(crate) fn search_batch(
        &self,
        searches: &[CoreSearchRequest],
    ) -> OperationResult<Vec<Vec<ScoredPoint>>> {
        self.check_stopped()?;
        if searches.is_empty() {
            return Ok(Vec::new());
        }

        // The server rejects this when it parses the request. Without the check, `0` would trip a
        // debug assertion in debug builds and silently empty the query in release builds.
        for search in searches {
            let max_sparse_dims = search
                .params
                .as_ref()
                .and_then(|params| params.max_sparse_dims);
            if max_sparse_dims == Some(0) {
                return Err(OperationError::validation_error(
                    "`max_sparse_dims` must be at least 1",
                ));
            }
            if let Some(params) = &search.params {
                validate_search_params(params)
                    .map_err(|error| OperationError::validation_error(error.to_string()))?;
            }
        }

        let query_context = init_query_context_with_stopping_flag(
            searches,
            DEFAULT_FULL_SCAN_THRESHOLD,
            self.is_stopped.clone(),
            |vector_name| {
                self.config
                    .sparse_vectors
                    .get(vector_name)
                    .is_some_and(|v| v.modifier == Some(Modifier::Idf))
            },
        )?;

        // Resolved up front so an unknown vector name fails the batch before any search runs.
        let distances = searches
            .iter()
            .map(|search| self.config.get_distance(search.query.get_vector_name()))
            .collect::<OperationResult<Vec<_>>>()?;

        let Some(context) = self.fill_query_context(query_context)? else {
            // No segments to search
            return Ok(vec![Vec::new(); searches.len()]);
        };

        // Grouping depends on the requests only, so it is computed once and shared by all segments.
        let groups = group_search_batches(searches);

        // Search every segment in parallel on the shard's search pool. Each task derives its own
        // per-segment query context from the shared `context`.
        let points_by_segment = self.par_map_segments(|segment| {
            // Held for the whole batch: shared filters are resolved to this segment's points
            let segment_guard = segment.read_segment();
            let shared_filters = share_group_filters(
                &groups,
                &*segment_guard,
                &context.get_segment_query_context(),
            )?;

            // The groups of a segment (e.g. the dense and the sparse leaf of a hybrid query) run
            // as parallel tasks where the segment can be shared across threads, so their reads
            // of cold storage overlap. They all read under `segment_guard`, so every group sees
            // the segment state its shared filter was resolved against.
            let group_tasks: Vec<_> = groups.iter().zip(&shared_filters).collect();
            let points_by_group = match H::shared(&segment_guard) {
                Some(segment) => self.par_map(&group_tasks, |&(group, shared_filter)| {
                    search_group(segment, group, shared_filter.as_ref(), &context)
                })?,
                None => group_tasks
                    .iter()
                    .map(|&(group, shared_filter)| {
                        self.check_stopped()?;
                        search_group(&*segment_guard, group, shared_filter.as_ref(), &context)
                    })
                    .collect::<OperationResult<Vec<_>>>()?,
            };
            drop(segment_guard);

            Ok(points_by_group.into_iter().flatten().collect::<Vec<_>>())
        })?;

        let mut aggregator =
            BatchResultAggregator::new(searches.iter().map(|search| search.offset + search.limit));
        aggregator.update_point_versions(points_by_segment.iter().flatten().flatten());

        for points_by_request in points_by_segment {
            self.check_stopped()?;
            for (request_idx, points) in points_by_request.into_iter().enumerate() {
                aggregator.update_batch_results(request_idx, points);
            }
        }

        // One aggregator was created per request, so the top-k lists line up with `searches`.
        let mut points_by_request = aggregator.into_topk();
        debug_assert_eq!(points_by_request.len(), searches.len());

        for ((points, search), distance) in
            points_by_request.iter_mut().zip(searches).zip(distances)
        {
            postprocess_scores(points, search, distance);
        }

        Ok(points_by_request)
    }

    /// Fill `query_context` from this view's segments, as
    /// `SegmentsSearcher::fill_query_context` does over a segment holder.
    /// Statistics beyond the point count are gathered from the segments in
    /// parallel, each into a clone of the unfilled context, and summed.
    /// Returns `None` when there are no segments to search.
    pub(super) fn fill_query_context(
        &self,
        mut query_context: QueryContext,
    ) -> OperationResult<Option<QueryContext>> {
        if self.segments.is_empty() {
            return Ok(None);
        }

        // Only the available point count is gathered, too little work per
        // segment to pay for a task each.
        if !query_context.has_statistics_to_collect() {
            for segment in &self.segments {
                self.check_stopped()?;
                segment
                    .read_segment()
                    .fill_query_context(&mut query_context)?;
            }
            self.check_stopped()?;
            return Ok(Some(query_context));
        }

        // Every count is still zero, so each clone carries only its own segment.
        debug_assert_eq!(query_context.available_point_count(), 0);
        let forks = self.par_map_segments(|segment| {
            let mut fork = query_context.clone();
            segment.read_segment().fill_query_context(&mut fork)?;
            Ok(fork)
        })?;
        for fork in forks {
            query_context.merge_statistics(fork);
        }
        Ok(Some(query_context))
    }
}

/// Search one group of a batch in `segment`, with the group's shared filter if it has one.
/// Returns one result list per query vector of the group.
fn search_group(
    segment: &(impl ReadSegmentEntry + ?Sized),
    group: &SearchBatchGroup<'_>,
    shared_filter: Option<&Filter>,
    context: &QueryContext,
) -> OperationResult<Vec<Vec<ScoredPoint>>> {
    let query_vectors: Vec<_> = group.query_vectors.iter().collect();
    let batched_points = segment.search_batch(
        group.params.vector_name,
        &query_vectors,
        &group.params.with_payload,
        &group.params.with_vector,
        shared_filter.or(group.params.filter),
        group.params.top,
        group.params.params,
        &context.get_segment_query_context(),
    )?;
    debug_assert_eq!(batched_points.len(), group.query_vectors.len());
    Ok(batched_points)
}

/// Turn the raw segment scores of a single request into the scores the caller expects: apply the
/// distance's score postprocessing, cut off at the score threshold and skip the requested offset.
fn postprocess_scores(
    points: &mut Vec<ScoredPoint>,
    search: &CoreSearchRequest,
    distance: Distance,
) {
    match &search.query {
        // Only plain nearest-neighbour scores are raw segment distances; every other query
        // already produces a comparable score of its own.
        QueryEnum::Nearest(_) => {
            for point in points.iter_mut() {
                point.score = distance.postprocess_score(point.score);
            }
        }
        QueryEnum::RecommendBestScore(_) => (),
        QueryEnum::RecommendSumScores(_) => (),
        QueryEnum::Discover(_) => (),
        QueryEnum::Context(_) => (),
        QueryEnum::FeedbackNaive(_) => (),
    }

    if let Some(score_threshold) = search.score_threshold {
        let order = search.query.score_order(distance);

        debug_assert!(points.is_sorted_by(|left, right| order.is_ordered(left.score, right.score)));

        let below_threshold = points
            .iter()
            .position(|point| !order.check_threshold(point.score, score_threshold));

        if let Some(below_threshold_idx) = below_threshold {
            points.truncate(below_threshold_idx);
        }
    }

    let _ = points.drain(..cmp::min(points.len(), search.offset));
}
