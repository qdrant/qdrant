use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
use segment::data_types::query_context::SegmentQueryContext;
use segment::data_types::vectors::QueryVector;
use segment::entry::entry_point::ReadSegmentEntry;
use segment::types::{ScoredPoint, WithPayload, WithVector};
use shard::search::{
    BatchSearchParams, CoreSearchRequestBatch, SearchBatchGroup, group_search_batches,
};
use shard::search_shared_filter::share_group_filters;
use shard::segment_holder::quantization::ShardQuantization;

use super::search_plan::{Sampling, SegmentSearch, SegmentSearchInput, plan_segment_search};
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::collection_manager::segment_read_order::LockPending;
use crate::config::RescoringStrategy;
use crate::operations::types::{CollectionError, CollectionResult};

/// What the results of a segment for one request are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SegmentResultKind {
    /// Final results: scored with the original vectors, or with quantized vectors that the
    /// request does not rescore. Payload and vectors are read as the request asks.
    Scored,
    /// Rescoring candidates, scored with quantized vectors only, without payload and vectors:
    /// the shard picks the best of all segments and rescores them (`by_shard`).
    Candidates,
}

/// Results of one request of a batch in one segment.
#[derive(Debug)]
pub(super) struct SegmentResult {
    pub points: Vec<ScoredPoint>,
    /// Whether the segment may have more points than it returned
    pub further: bool,
    pub kind: SegmentResultKind,
}

/// Process sequentially contiguous batches
///
/// # Arguments
///
/// * `segment` - Locked segment to search in
/// * `request` - Batch of search requests
/// * `sampling` - Whether to use probabilistic sampling
/// * `rescoring` - How a search that rescores is executed, see `search_plan`
/// * `shard_quantization` - Quantization configs of all segments of the shard
/// * `segment_query_context` - Additional context for the search
/// * `lock_pending` - Dropped once the segment is locked
///
/// Returns the results of each request of the batch.
#[allow(clippy::too_many_arguments)]
pub(super) fn search_in_segment(
    segment: LockedSegment,
    request: Arc<CoreSearchRequestBatch>,
    sampling: Sampling,
    rescoring: RescoringStrategy,
    shard_quantization: &ShardQuantization,
    segment_query_context: &SegmentQueryContext,
    timeout: Duration,
    lock_pending: LockPending,
) -> CollectionResult<Vec<SegmentResult>> {
    if segment_query_context.is_stopped() {
        return Err(CollectionError::cancelled(
            "Search in segment was cancelled",
        ));
    }

    let mut result = Vec::with_capacity(request.searches.len());

    let groups = group_search_batches(&request.searches);

    // One read lock for the whole batch: filters shared between groups are resolved to the
    // segment's points once, and those must stay valid for every group that uses them.
    let locked_segment = segment.get();
    let Some(read_segment) = locked_segment.try_read_for(timeout) else {
        return Err(CollectionError::timeout(timeout, "batch search"));
    };
    drop(lock_pending);

    let shared_filters = share_group_filters(&groups, &*read_segment, segment_query_context)?;

    for (group, shared_filter) in groups.into_iter().zip(&shared_filters) {
        let SearchBatchGroup {
            mut params,
            query_vectors,
        } = group;
        // In this segment, a shared filter stands for the group's own
        params.filter = shared_filter.as_ref().or(params.filter);

        result.extend(execute_batch_search(
            &*read_segment,
            &query_vectors,
            &params,
            sampling,
            rescoring,
            shard_quantization,
            segment_query_context,
        )?);
    }

    Ok(result)
}

fn execute_batch_search(
    read_segment: &dyn ReadSegmentEntry,
    vectors_batch: &[QueryVector],
    search_params: &BatchSearchParams,
    sampling: Sampling,
    rescoring: RescoringStrategy,
    shard_quantization: &ShardQuantization,
    segment_query_context: &SegmentQueryContext,
) -> CollectionResult<Vec<SegmentResult>> {
    let search = plan_segment_search(&SegmentSearchInput {
        strategy: rescoring,
        sampling,
        request: search_params,
        segment_config: read_segment.config(),
        shard_quantization,
        segment_points: read_segment.available_point_count_without_deferred(),
        total_points: segment_query_context.available_point_count(),
    });

    // Candidates are read back with payload and vectors once rescored
    let no_payload = WithPayload {
        enable: false,
        payload_selector: None,
    };
    let no_vector = WithVector::Bool(false);
    let top = search.top();
    let (params, with_payload, with_vector, kind) = match &search {
        SegmentSearch::AsRequested { top: _ } => (
            search_params.params,
            &search_params.with_payload,
            &search_params.with_vector,
            SegmentResultKind::Scored,
        ),
        SegmentSearch::RescoreShare { top: _, params } => (
            Some(params),
            &search_params.with_payload,
            &search_params.with_vector,
            SegmentResultKind::Scored,
        ),
        SegmentSearch::Candidates { top: _, params } => (
            Some(params),
            &no_payload,
            &no_vector,
            SegmentResultKind::Candidates,
        ),
    };

    let vectors_batch = &vectors_batch.iter().collect_vec();
    let points = read_segment.search_batch(
        search_params.vector_name,
        vectors_batch,
        with_payload,
        with_vector,
        search_params.filter,
        top,
        params,
        segment_query_context,
    )?;

    Ok(points
        .into_iter()
        .map(|points| SegmentResult {
            further: points.len() == top,
            points,
            kind,
        })
        .collect())
}
