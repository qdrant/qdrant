use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
use segment::data_types::query_context::SegmentQueryContext;
use segment::data_types::vectors::QueryVector;
use segment::entry::entry_point::ReadSegmentEntry;
use segment::types::{Indexes, ScoredPoint, SegmentConfig, VectorName, WithPayload, WithVector};
use shard::search::{
    BatchSearchParams, CoreSearchRequestBatch, SearchBatchGroup, group_search_batches,
};
use shard::search_shared_filter::share_group_filters;

use super::sampling::sampling_limit;
use super::shard_rescore::{CandidateSearch, candidate_search};
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::config::EffectiveRescoringStrategy;
use crate::operations::types::{CollectionError, CollectionResult};

/// Whether a segment search uses probabilistic sampling of the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sampling {
    /// The segment returns up to the full limit
    Disabled,
    /// The segment returns its probabilistic share of the limit
    Enabled,
}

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

/// Results of a batch search in one segment, one entry per request of the batch.
#[derive(Debug, Default)]
pub(super) struct SegmentBatchResult {
    pub points: Vec<Vec<ScoredPoint>>,
    /// Whether the segment may have more points than it returned
    pub further: Vec<bool>,
    pub kinds: Vec<SegmentResultKind>,
}

/// Process sequentially contiguous batches
///
/// # Arguments
///
/// * `segment` - Locked segment to search in
/// * `request` - Batch of search requests
/// * `sampling` - Whether to use probabilistic sampling
/// * `rescoring` - With `by_shard`, a search that rescores returns candidates instead
/// * `segment_query_context` - Additional context for the search
pub(super) fn search_in_segment(
    segment: LockedSegment,
    request: Arc<CoreSearchRequestBatch>,
    sampling: Sampling,
    rescoring: EffectiveRescoringStrategy,
    segment_query_context: &SegmentQueryContext,
    timeout: Duration,
) -> CollectionResult<SegmentBatchResult> {
    if segment_query_context.is_stopped() {
        return Err(CollectionError::cancelled(
            "Search in segment was cancelled",
        ));
    }

    let batch_size = request.searches.len();

    let mut result = SegmentBatchResult {
        points: Vec::with_capacity(batch_size),
        further: Vec::with_capacity(batch_size),
        kinds: Vec::with_capacity(batch_size),
    };

    let groups = group_search_batches(&request.searches);

    // One read lock for the whole batch: filters shared between groups are resolved to the
    // segment's points once, and those must stay valid for every group that uses them.
    let locked_segment = segment.get();
    let Some(read_segment) = locked_segment.try_read_for(timeout) else {
        return Err(CollectionError::timeout(timeout, "batch search"));
    };

    let shared_filters = share_group_filters(&groups, &*read_segment, segment_query_context)?;

    for (group, shared_filter) in groups.into_iter().zip(&shared_filters) {
        let SearchBatchGroup {
            mut params,
            query_vectors,
        } = group;
        // In this segment, a shared filter stands for the group's own
        params.filter = shared_filter.as_ref().or(params.filter);

        let SegmentBatchResult {
            mut points,
            mut further,
            mut kinds,
        } = execute_batch_search(
            &*read_segment,
            &query_vectors,
            &params,
            sampling,
            rescoring,
            segment_query_context,
        )?;
        result.points.append(&mut points);
        result.further.append(&mut further);
        result.kinds.append(&mut kinds);
    }

    Ok(result)
}

fn execute_batch_search(
    read_segment: &dyn ReadSegmentEntry,
    vectors_batch: &[QueryVector],
    search_params: &BatchSearchParams,
    sampling: Sampling,
    rescoring: EffectiveRescoringStrategy,
    segment_query_context: &SegmentQueryContext,
) -> CollectionResult<SegmentBatchResult> {
    let segment_config = read_segment.config();

    let candidates = match rescoring {
        EffectiveRescoringStrategy::ByShard => candidate_search(search_params, segment_config),
        EffectiveRescoringStrategy::BySegment => None,
    };

    let segment_points = read_segment.available_point_count_without_deferred();
    let total_points = segment_query_context.available_point_count();
    let ef_limit = search_params
        .params
        .and_then(|p| p.hnsw_ef)
        .or_else(|| get_hnsw_ef_construct(segment_config, search_params.vector_name));
    let sampled = |top: usize| match sampling {
        Sampling::Enabled => sampling_limit(top, ef_limit, segment_points, total_points),
        Sampling::Disabled => top,
    };

    // Candidates are read back with payload and vectors once rescored
    let no_payload = WithPayload {
        enable: false,
        payload_selector: None,
    };
    let no_vector = WithVector::Bool(false);
    let candidate_params;
    let (top, params, with_payload, with_vector, kind) = match candidates {
        Some(CandidateSearch {
            top,
            oversampling,
            mut params,
        }) => {
            // Same graph beam as when the segment rescores by itself, `max(hnsw_ef, oversampling
            // * top)` with that segment's top: scoring the beam reads no original vector. Without
            // sampling, the graph search widens the beam to the candidates itself.
            if let (Sampling::Enabled, Some(ef)) = (sampling, ef_limit) {
                let by_segment_top = sampled(search_params.top);
                let beam = ef.max((oversampling * by_segment_top as f64) as usize);
                params.hnsw_ef = Some(beam);
            }
            candidate_params = params;
            (
                sampled(top),
                Some(&candidate_params),
                &no_payload,
                &no_vector,
                SegmentResultKind::Candidates,
            )
        }
        None => (
            sampled(search_params.top),
            search_params.params,
            &search_params.with_payload,
            &search_params.with_vector,
            SegmentResultKind::Scored,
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

    let further = points
        .iter()
        .map(|batch_result| batch_result.len() == top)
        .collect();
    let kinds = vec![kind; points.len()];

    Ok(SegmentBatchResult {
        points,
        further,
        kinds,
    })
}

/// Find the HNSW ef_construct for a named vector
///
/// If the given named vector has no HNSW index, `None` is returned.
fn get_hnsw_ef_construct(config: &SegmentConfig, vector_name: &VectorName) -> Option<usize> {
    config
        .vector_data
        .get(vector_name)
        .and_then(|config| match &config.index {
            Indexes::Plain {} => None,
            Indexes::Hnsw(hnsw) => Some(hnsw),
        })
        .map(|hnsw| hnsw.ef_construct())
}
