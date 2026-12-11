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

    // Per-segment limit as it has always been computed: the Poisson share of the limit, raised to
    // `hnsw_ef` (the graph search finds that many candidates anyway), at most the limit.
    let unsampled_top = if use_sampling {
        let ef_limit = search_params
            .params
            .and_then(|p| p.hnsw_ef)
            .or_else(|| get_hnsw_ef_construct(segment_config, search_params.vector_name));
        sampling_limit(
            search_params.top,
            ef_limit,
            segment_points,
            segment_query_context.available_point_count(),
        )
    } else {
        search_params.top
    };

    // With rescoring, every point a segment returns is read back from the original vectors, so
    // `hnsw_ef` must widen the graph beam only, not the number of points returned and read: each
    // segment returns its Poisson share of the limit. Segments whose share turns out too small are
    // searched again without sampling (`search.rs`).
    let oversampling = search_params
        .params
        .and_then(|p| p.quantization)
        .and_then(|q| q.oversampling)
        .unwrap_or(1.0)
        .max(1.0);
    // Rescoring budget of a sampled segment: `2 * oversampling` times its share, never more than
    // the `oversampling * unsampled_top` it would rescore without this. Applied only where it at
    // least halves that: otherwise the smaller share saves nothing and only risks re-runs.
    let sampled = rescoring
        .then(|| {
            let share = sampling_limit(
                search_params.top,
                Some(0),
                segment_points,
                segment_query_context.available_point_count(),
            )
            .min(unsampled_top);
            (share, rescore_budget(share, unsampled_top, oversampling))
        })
        .filter(|&(_, budget)| {
            budget as f64 * MIN_RESCORE_SAVING <= oversampling * unsampled_top as f64
        });
    let top = sampled.map_or(unsampled_top, |(share, _)| share);

    let budget_params;
    let params = if let Some((_, budget)) = sampled
        && top < unsampled_top
    {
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

/// Rescoring budget of a sampled segment, in multiples of `oversampling * share`.
const SAMPLED_RESCORE_FACTOR: f64 = 2.0;
/// The sampled budget is used only if it is at most this fraction of the unsampled one (1/2).
const MIN_RESCORE_SAVING: f64 = 2.0;

/// Rescoring budget of a segment that returns `share` points instead of `unsampled_top`:
/// `2 * oversampling * share`, at most the `oversampling * unsampled_top` it would rescore
/// without sampling.
fn rescore_budget(share: usize, unsampled_top: usize, oversampling: f64) -> usize {
    let sampled = (SAMPLED_RESCORE_FACTOR * oversampling * share as f64).ceil() as usize;
    let unsampled = (oversampling * unsampled_top as f64) as usize;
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
    fn budget_scales_with_oversampling_but_never_exceeds_unsampled() {
        // 9 segments, limit 1000, share 140: 2x share instead of 1000
        assert_eq!(rescore_budget(140, 1000, 1.0), 280);
        // oversampling keeps its effect
        assert_eq!(rescore_budget(140, 1000, 2.0), 560);
        assert_eq!(rescore_budget(140, 1000, 4.0), 1120);
        // capped by what the segment would rescore without sampling (hnsw_ef < limit, small k)
        assert_eq!(rescore_budget(40, 64, 1.0), 64);
        assert_eq!(rescore_budget(8, 10, 1.0), 10);
        assert_eq!(rescore_budget(8, 10, 2.0), 20);
        // never below the share itself
        assert_eq!(rescore_budget(5, 5, 1.0), 5);
    }
}
