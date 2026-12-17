//! Per-segment search size of a sampled search that rescores quantized results.
//!
//! `oversampling` applies to the whole request: `limit` 100 with `oversampling` 2.4 rescores
//! about 240 vectors in total, as documented on `QuantizationSearchParams::oversampling`. Each
//! segment takes its probabilistic share of both counts:
//!
//! - it returns `poisson(limit)` points, its share of the limit;
//! - it rescores `poisson(oversampling * limit)` candidates, its share of the rescoring budget;
//! - its graph search keeps the beam it had before sampling was applied to rescoring:
//!   `max(hnsw_ef, oversampling * max(poisson(limit), hnsw_ef).min(limit))`.
//!   The beam is scored with quantized vectors only, so a wide beam costs no reads of original
//!   vectors, and the rescored candidates are the best of the same beam.
//!
//! A segment whose share turns out too small is searched again without sampling
//! (`search.rs`), as for searches without rescoring.

use segment::types::{QuantizationSearchParams, SearchParams, SegmentConfig};
use shard::search::{BatchSearchParams, SearchType};

use super::sampling::sampling_limit;

/// Search size of one segment in a sampled search that rescores.
#[derive(Debug, PartialEq)]
pub(super) struct SampledRescore {
    /// Number of points the segment returns: its share of the limit.
    pub top: usize,
    /// Request parameters with the segment's rescoring candidates (as `oversampling` over `top`)
    /// and graph beam (as `hnsw_ef`).
    pub params: SearchParams,
}

/// Per-segment search size if this sampled search rescores quantized results over an HNSW
/// index; `None` keeps the search as it is.
///
/// `hnsw_ef_construct` is `None` if the segment has no HNSW index for the vector.
pub(super) fn sampled_rescore(
    search_params: &BatchSearchParams,
    segment_config: &SegmentConfig,
    hnsw_ef_construct: Option<usize>,
    segment_points: usize,
    total_points: usize,
) -> Option<SampledRescore> {
    let hnsw_ef_construct = hnsw_ef_construct?;
    if !rescores_quantized(search_params, segment_config) {
        return None;
    }
    let params = search_params.params.cloned().unwrap_or_default();
    let quantization = params.quantization.unwrap_or_default();
    let oversampling = quantization.oversampling.unwrap_or(1.0).max(1.0);
    let hnsw_ef = params.hnsw_ef.unwrap_or(hnsw_ef_construct);

    let SampledSizes {
        share,
        candidates,
        beam,
    } = sampled_sizes(
        search_params.top,
        oversampling,
        hnsw_ef,
        segment_points,
        total_points,
    );
    if share == 0 {
        return None;
    }

    Some(SampledRescore {
        top: share,
        params: SearchParams {
            hnsw_ef: Some(beam),
            quantization: Some(QuantizationSearchParams {
                // `get_oversampled_top(share)` = floor(oversampling * share) = candidates
                oversampling: Some((candidates as f64 + 0.5) / share as f64),
                ..quantization
            }),
            ..params
        },
    })
}

#[derive(Debug, PartialEq)]
struct SampledSizes {
    /// Points the segment returns: its share of `limit`
    share: usize,
    /// Candidates the segment rescores: its share of `oversampling * limit`, at least `share`
    candidates: usize,
    /// Graph beam, as without sampling: `max(hnsw_ef, oversampling * unsampled top)`
    beam: usize,
}

fn sampled_sizes(
    limit: usize,
    oversampling: f64,
    hnsw_ef: usize,
    segment_points: usize,
    total_points: usize,
) -> SampledSizes {
    let share = sampling_limit(limit, Some(0), segment_points, total_points);
    // `get_oversampled_top` floors `oversampling * top`, as here
    let oversampled_limit = (oversampling * limit as f64) as usize;
    let candidates =
        sampling_limit(oversampled_limit, Some(0), segment_points, total_points).max(share);
    let unsampled_top = sampling_limit(limit, Some(hnsw_ef), segment_points, total_points);
    let beam = hnsw_ef.max((oversampling * unsampled_top as f64) as usize);
    SampledSizes {
        share,
        candidates,
        beam,
    }
}

/// Whether a nearest-neighbour search over this segment rescores quantized results with the
/// original vectors, explicitly or by the quantization's default.
fn rescores_quantized(search_params: &BatchSearchParams, segment_config: &SegmentConfig) -> bool {
    match search_params.search_type {
        SearchType::Nearest => {}
        SearchType::RecommendBestScore
        | SearchType::RecommendSumScores
        | SearchType::Discover
        | SearchType::Context
        | SearchType::FeedbackNaive => return false,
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

#[cfg(test)]
mod tests {
    use super::*;

    const SEGMENT: usize = 62_500;
    const TOTAL: usize = 16 * SEGMENT;

    #[test]
    fn segment_takes_its_share_of_limit_and_candidates() {
        let sizes = sampled_sizes(100, 2.0, 128, SEGMENT, TOTAL);
        // share of 100 and of 200 over 16 equal segments, with the Poisson margin
        assert_eq!(sizes.share, sampling_limit(100, Some(0), SEGMENT, TOTAL));
        assert_eq!(
            sizes.candidates,
            sampling_limit(200, Some(0), SEGMENT, TOTAL)
        );
        assert!(sizes.share < 100 && sizes.candidates < 200, "{sizes:?}");
        assert!(sizes.candidates > sizes.share, "{sizes:?}");
        // beam as without sampling: hnsw_ef >= limit, so 2 * 100
        assert_eq!(sizes.beam, 200);
    }

    #[test]
    fn total_candidates_follow_the_request_not_the_segment_count() {
        // without sampling, each segment rescores oversampling * limit: 16 * 200 here
        let per_segment = sampled_sizes(100, 2.0, 128, SEGMENT, TOTAL).candidates;
        assert!(16 * per_segment < 16 * 200 / 4, "{per_segment}");
    }

    #[test]
    fn no_oversampling_rescores_the_share() {
        let sizes = sampled_sizes(100, 1.0, 128, SEGMENT, TOTAL);
        assert_eq!(sizes.candidates, sizes.share);
        assert_eq!(sizes.beam, 128);
    }

    #[test]
    fn single_segment_is_not_sampled() {
        let sizes = sampled_sizes(100, 2.0, 128, TOTAL, TOTAL);
        assert_eq!(
            sizes,
            SampledSizes {
                share: 100,
                candidates: 200,
                beam: 200,
            },
        );
    }

    #[test]
    fn empty_segment_returns_nothing() {
        assert_eq!(sampled_sizes(100, 2.0, 128, 0, TOTAL).share, 0);
    }
}
