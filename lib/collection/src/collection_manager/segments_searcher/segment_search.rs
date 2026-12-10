use std::sync::Arc;
use std::time::Duration;

use itertools::Itertools;
use segment::data_types::query_context::SegmentQueryContext;
use segment::data_types::vectors::QueryVector;
use segment::entry::entry_point::ReadSegmentEntry;
use segment::types::{Indexes, QuantizationSearchParams, ScoredPoint, SegmentConfig, VectorName};
use shard::search::{
    BatchSearchParams, CoreSearchRequestBatch, SearchBatchGroup, SearchType, group_search_batches,
};
use shard::search_shared_filter::share_group_filters;

use super::sampling::sampling_limit;
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::operations::types::{CollectionError, CollectionResult};

/// Process sequentially contiguous batches
///
/// # Arguments
///
/// * `segment` - Locked segment to search in
/// * `request` - Batch of search requests
/// * `use_sampling` - If true, try to use probabilistic sampling
/// * `segment_query_context` - Additional context for the search
///
/// # Returns
///
/// Collection Result of:
/// * Vector of ScoredPoints for each request in the batch
/// * Vector of boolean indicating if the segment have further points to search
pub(super) fn search_in_segment(
    segment: LockedSegment,
    request: Arc<CoreSearchRequestBatch>,
    use_sampling: bool,
    segment_query_context: &SegmentQueryContext,
    timeout: Duration,
) -> CollectionResult<(Vec<Vec<ScoredPoint>>, Vec<bool>)> {
    if segment_query_context.is_stopped() {
        return Err(CollectionError::cancelled(
            "Search in segment was cancelled",
        ));
    }

    let batch_size = request.searches.len();

    let mut result: Vec<Vec<ScoredPoint>> = Vec::with_capacity(batch_size);
    let mut further_results: Vec<bool> = Vec::with_capacity(batch_size); // if segment have more points to return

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

        let (mut res, mut further) = execute_batch_search(
            &*read_segment,
            &query_vectors,
            &params,
            use_sampling,
            segment_query_context,
        )?;
        further_results.append(&mut further);
        result.append(&mut res);
    }

    Ok((result, further_results))
}

fn execute_batch_search(
    read_segment: &dyn ReadSegmentEntry,
    vectors_batch: &[QueryVector],
    search_params: &BatchSearchParams,
    use_sampling: bool,
    segment_query_context: &SegmentQueryContext,
) -> CollectionResult<(Vec<Vec<ScoredPoint>>, Vec<bool>)> {
    let segment_points = read_segment.available_point_count_without_deferred();
    let segment_config = read_segment.config();

    let rescoring = use_sampling && rescores_quantized(search_params, segment_config);

    let top = if use_sampling {
        // With rescoring, every point a segment returns is read back from the original vectors,
        // so `hnsw_ef` widens the graph beam only and does not raise the number of points
        // returned: each segment returns its probabilistic share of the limit. Segments whose
        // share turns out too small are searched again without sampling (`search.rs`).
        let ef_limit = if rescoring {
            Some(0)
        } else {
            search_params
                .params
                .and_then(|p| p.hnsw_ef)
                .or_else(|| get_hnsw_ef_construct(segment_config, search_params.vector_name))
        };
        sampling_limit(
            search_params.top,
            ef_limit,
            segment_points,
            segment_query_context.available_point_count(),
        )
    } else {
        search_params.top
    };

    // Rescoring budget of a sampled segment: `max(oversampling, 2)` times its share, never more
    // than the unsampled `oversampling * limit`. The segment rescores adaptively within it.
    let budget_params;
    let params = if rescoring && top < search_params.top {
        let oversampling = search_params
            .params
            .and_then(|p| p.quantization)
            .and_then(|q| q.oversampling)
            .unwrap_or(1.0)
            .max(1.0);
        let budget = rescore_budget(top, search_params.top, oversampling);
        let mut params = search_params.params.cloned().unwrap_or_default();
        let quantization = params.quantization.unwrap_or_default();
        params.quantization = Some(QuantizationSearchParams {
            // `get_oversampled_top` floors `oversampling * top`
            oversampling: Some((budget as f64 + 0.5) / top as f64),
            ..quantization
        });
        budget_params = params;
        Some(&budget_params)
    } else {
        search_params.params
    };

    let vectors_batch = &vectors_batch.iter().collect_vec();
    let res = read_segment.search_batch(
        search_params.vector_name,
        vectors_batch,
        &search_params.with_payload,
        &search_params.with_vector,
        search_params.filter,
        top,
        params,
        segment_query_context,
    )?;

    let further_results = res
        .iter()
        .map(|batch_result| batch_result.len() == top)
        .collect();

    Ok((res, further_results))
}

/// Minimum rescoring budget of a sampled segment, in multiples of its share of the limit.
const MIN_SAMPLED_RESCORE_FACTOR: f64 = 2.0;

/// Rescoring budget of a segment that returns `share` of the `limit` points:
/// `max(oversampling, 2) * share`, at most the unsampled `oversampling * limit`.
fn rescore_budget(share: usize, limit: usize, oversampling: f64) -> usize {
    let sampled = (oversampling.max(MIN_SAMPLED_RESCORE_FACTOR) * share as f64).ceil() as usize;
    let unsampled = (oversampling * limit as f64) as usize;
    sampled.min(unsampled).max(share)
}

/// Whether a nearest-neighbour search over this segment rescores quantized results with the
/// original vectors, explicitly or by the quantization's default.
fn rescores_quantized(search_params: &BatchSearchParams, segment_config: &SegmentConfig) -> bool {
    if !matches!(search_params.search_type, SearchType::Nearest) {
        return false;
    }
    let params = search_params.params;
    if params.is_some_and(|p| p.exact) {
        return false;
    }
    let quantization = params.and_then(|p| p.quantization);
    if quantization.is_some_and(|q| q.ignore) {
        return false;
    }
    let Some(config) = segment_config
        .vector_data
        .get(search_params.vector_name)
        .and_then(|v| v.quantization_config.as_ref())
    else {
        return false;
    };
    quantization
        .and_then(|q| q.rescore)
        .unwrap_or_else(|| config.rescores_by_default())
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

#[cfg(test)]
mod rescore_budget_tests {
    use super::rescore_budget;

    #[test]
    fn budget_is_twice_the_share_but_never_more_than_unsampled() {
        // 9 segments, limit 1000, share 140: 2x share instead of 1000
        assert_eq!(rescore_budget(140, 1000, 1.0), 280);
        // user oversampling above 2 scales the share
        assert_eq!(rescore_budget(140, 1000, 4.0), 560);
        // limit 10, share 8: 2x share would exceed today's 10 reads
        assert_eq!(rescore_budget(8, 10, 1.0), 10);
        assert_eq!(rescore_budget(8, 10, 2.0), 16);
        // never below the share itself
        assert_eq!(rescore_budget(5, 5, 1.0), 5);
    }
}
