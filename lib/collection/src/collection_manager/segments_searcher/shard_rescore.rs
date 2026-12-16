//! Rescoring of quantized search results once per shard, after merging the segments
//! (`rescoring_strategy: by_shard`).
//!
//! `oversampling` applies to the whole request: `limit` 100 with `oversampling` 2.4 rescores
//! 240 vectors per shard, as documented on `QuantizationSearchParams::oversampling`, whatever
//! the number of segments.
//!
//! 1. Each segment that would rescore its quantized results returns its best
//!    `oversampling * limit` *candidates* instead, scored with quantized vectors only: no
//!    original vector or payload is read. Its graph beam stays the one it searches when it
//!    rescores by itself, `max(hnsw_ef, oversampling * its top)`. With sampling, it returns
//!    its probabilistic share of the candidates. Other segments search as usual.
//! 2. The shard merges the candidates of all segments and keeps the best
//!    `oversampling * limit` by quantized score.
//! 3. Each kept candidate is rescored with its original vector, in the segment that found it
//!    ([`ReadSegmentEntry::rescore_at`]), and merged with the results of the other segments.
//!
//! Quantized scores of different segments are compared in step 2: they all approximate the
//! same original score, as within one segment.
//!
//! [`ReadSegmentEntry::rescore_at`]: segment::entry::entry_point::ReadSegmentEntry::rescore_at

use std::time::Duration;

use segment::data_types::query_context::SegmentQueryContext;
use segment::data_types::vectors::QueryVector;
use segment::types::{
    PointAtOffset, QuantizationSearchParams, ScoredPoint, SearchParams, SegmentConfig,
};
use shard::search::{BatchSearchParams, CoreSearchRequestBatch, SearchType};

use super::BatchOffset;
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::operations::types::{CollectionError, CollectionResult};

/// Search for rescoring candidates in one segment.
#[derive(Debug, PartialEq)]
pub(super) struct CandidateSearch {
    /// Number of candidates, before sampling: `oversampling * top`
    pub top: usize,
    /// `oversampling` of the request, at least 1
    pub oversampling: f64,
    /// Request parameters, with rescoring and oversampling turned off: the segment returns its
    /// `top` best points by quantized score
    pub params: SearchParams,
}

/// Candidate search of this segment, if the segment would rescore the quantized results of
/// this search; `None` searches it as usual.
pub(super) fn candidate_search(
    search_params: &BatchSearchParams,
    segment_config: &SegmentConfig,
) -> Option<CandidateSearch> {
    if !rescores_quantized(search_params, segment_config) {
        return None;
    }
    let params = search_params.params.cloned().unwrap_or_default();
    let QuantizationSearchParams {
        ignore,
        rescore: _,
        oversampling: _,
    } = params.quantization.unwrap_or_default();
    Some(CandidateSearch {
        top: candidate_limit(search_params.top, search_params.params),
        oversampling: oversampling(search_params.params),
        params: SearchParams {
            quantization: Some(QuantizationSearchParams {
                ignore,
                rescore: Some(false),
                // Already in `top`
                oversampling: None,
            }),
            ..params
        },
    })
}

/// Number of candidates the shard rescores for a request returning `top` points:
/// `oversampling * top`, as a segment rescoring by itself computes it.
pub(super) fn candidate_limit(top: usize, params: Option<&SearchParams>) -> usize {
    ((oversampling(params) * top as f64) as usize).max(top)
}

/// `oversampling` of the request, at least 1.
fn oversampling(params: Option<&SearchParams>) -> f64 {
    params
        .and_then(|p| p.quantization)
        .and_then(|q| q.oversampling)
        .map_or(1.0, |oversampling| oversampling.max(1.0))
}

/// Whether a nearest-neighbour search over this segment rescores quantized results with the
/// original vectors, explicitly or by the quantization's default, after its graph search.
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
    let Some(vector_config) = segment_config.vector_data.get(search_params.vector_name) else {
        return false;
    };
    let Some(config) = vector_config.quantization_config.as_ref() else {
        return false;
    };
    // A graph with inline storage scores its beam with the original vectors it stores: its
    // results need no rescoring, and rescoring them again would only read more
    if vector_config.check_inline_vectors() == Ok(true) {
        return false;
    }
    quantization
        .and_then(|q| q.rescore)
        .unwrap_or_else(|| config.rescores_by_default())
}

/// Candidates of one request to rescore in one segment.
pub(super) struct RescoreJob {
    pub batch_id: BatchOffset,
    pub points: Vec<PointAtOffset>,
}

/// Rescores candidates in the segment that found them, with the original vectors, and reads
/// their payload and vectors as the request asks.
///
/// Returns the rescored points of each job, best first. A candidate the segment no longer
/// holds as it found it is left out.
pub(super) fn rescore_in_segment(
    segment: LockedSegment,
    request: &CoreSearchRequestBatch,
    jobs: Vec<RescoreJob>,
    segment_query_context: &SegmentQueryContext,
    timeout: Duration,
) -> CollectionResult<Vec<(BatchOffset, Vec<ScoredPoint>)>> {
    if segment_query_context.is_stopped() {
        return Err(CollectionError::cancelled(
            "Rescoring in segment was cancelled",
        ));
    }

    let locked_segment = segment.get();
    let Some(read_segment) = locked_segment.try_read_for(timeout) else {
        return Err(CollectionError::timeout(timeout, "rescore"));
    };

    jobs.into_iter()
        .map(|RescoreJob { batch_id, points }| {
            let search = &request.searches[batch_id];
            let params = BatchSearchParams::from(search);
            let query_vector = QueryVector::from(search.query.clone());
            let rescored = read_segment.rescore_at(
                params.vector_name,
                &query_vector,
                &points,
                &params.with_payload,
                &params.with_vector,
                segment_query_context,
            )?;
            Ok((batch_id, rescored))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use segment::types::QuantizationSearchParams;

    use super::*;

    fn params(oversampling: Option<f64>) -> SearchParams {
        SearchParams {
            quantization: Some(QuantizationSearchParams {
                ignore: false,
                rescore: Some(true),
                oversampling,
            }),
            ..SearchParams::default()
        }
    }

    #[test]
    fn candidate_limit_is_oversampled_top() {
        assert_eq!(candidate_limit(100, None), 100);
        assert_eq!(candidate_limit(100, Some(&params(None))), 100);
        assert_eq!(candidate_limit(100, Some(&params(Some(1.0)))), 100);
        assert_eq!(candidate_limit(100, Some(&params(Some(2.4)))), 240);
        assert_eq!(candidate_limit(0, Some(&params(Some(2.4)))), 0);
    }
}
