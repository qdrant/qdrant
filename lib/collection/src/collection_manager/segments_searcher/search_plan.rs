//! How each segment of a shard is searched for one request: every execution strategy, and
//! the rules that pick one, are here and nowhere else.
//!
//! # Strategies
//!
//! A segment search is one of:
//!
//! - [`SegmentSearch::AsRequested`]: the request as it came, with the segment's share of
//!   `limit` if the search is sampled. If the search rescores, the segment rescores
//!   `oversampling` times what it returns, with the original vectors.
//! - [`SegmentSearch::RescoreShare`]: the segment returns its probabilistic share of `limit`
//!   and rescores its probabilistic share of `oversampling * limit` by itself.
//! - [`SegmentSearch::Candidates`]: the segment returns its best `oversampling * limit`
//!   points by quantized score (its share of them if sampled), without rescoring or reading
//!   payload and vectors. The shard keeps the best `oversampling * limit` candidates of all
//!   segments and rescores only those (see `shard_rescore`).
//!
//! # Rules
//!
//! Only searches that rescore quantized results ([`rescores_quantized`]) depend on the
//! strategy. For those, in this order:
//!
//! | condition                                         | `by_segment`  | `by_shard`   | `auto`         |
//! |---------------------------------------------------|---------------|--------------|----------------|
//! | the search does not rescore                       | AsRequested   | AsRequested  | AsRequested    |
//! | the segment holds every point of the shard        | AsRequested   | AsRequested  | AsRequested    |
//! | different quantization configs, sampled, HNSW     | AsRequested   | RescoreShare | RescoreShare   |
//! | different quantization configs, otherwise         | AsRequested   | AsRequested  | AsRequested    |
//! | original vectors in RAM, sampled, HNSW index      | AsRequested   | Candidates   | RescoreShare   |
//! | anything else                                     | AsRequested   | Candidates   | Candidates     |
//!
//! - A segment that holds every point of the shard is the only one with candidates: the shard
//!   would rescore exactly what the segment rescores by itself, so it does, in one search.
//! - Candidates of different quantization configs cannot be cut together: their quantized
//!   scores are on different scales (see `shard_quantization`). While a quantization config
//!   change is being applied, each segment rescores its share by itself instead, as `auto`
//!   does in RAM: the rescoring stays close to the shard's `oversampling * limit`, as with
//!   candidates. Without sampling or an HNSW index there is no share: the segment searches as
//!   `by_segment` does.
//! - `auto` lets a segment whose original vectors are in RAM (not `memory: cold`) rescore its
//!   share by itself: reading those vectors is cheap, a second round of tasks for the shard
//!   cut is not. Only with sampling, so that the segment rescores a share of the shard's
//!   `oversampling * limit`, as candidates would be: both approximate the same budget, and the
//!   accuracy of `auto` does not depend on where the vectors are kept as much as it would
//!   with a full `oversampling * limit` per segment.
//! - `by_shard` and `by_segment` never look at where the vectors are kept.
//!
//! # Sizes under `auto`
//!
//! If the request leaves `oversampling` unset, `auto` chooses how many candidates the shard
//! rescores (see `auto_oversampling`), whatever the number of segments. The probabilistic
//! shares are padded, so their sum exceeds what they are shares of, by more the smaller `limit`
//! is and the more segments there are. To rescore the chosen number and no more, a segment of
//! [`SegmentSearch::RescoreShare`] rescores the larger of:
//!
//! - its padded share of `limit`, that it returns anyway;
//! - its exact share of the chosen candidates, by its number of points.
//!
//! The graph beam is then only as wide as the segment's own candidates need. An explicit
//! `oversampling` keeps the padded share of `oversampling * limit`, and the wider beam.
//!
//! A sampled segment that may have returned too few points is searched again without sampling
//! (`search.rs`): for candidates if it returned candidates, `AsRequested` otherwise.

use segment::types::{Indexes, QuantizationSearchParams, SearchParams, SegmentConfig};
use shard::search::{BatchSearchParams, SearchType};
use shard::segment_holder::quantization::ShardQuantization;

use super::auto_oversampling::auto_search_params;
use super::sampling::sampling_limit;
use crate::config::RescoringStrategy;

/// Whether a segment search uses probabilistic sampling of the limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sampling {
    /// The segment returns up to the full limit
    Disabled,
    /// The segment returns its probabilistic share of the limit
    Enabled,
}

/// How one segment is searched for one request, see the [module docs](self).
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SegmentSearch {
    /// The request as it came, for `top` points; `auto_params` replace its params if `auto`
    /// chooses its `oversampling`
    AsRequested {
        top: usize,
        auto_params: Option<SearchParams>,
    },
    /// `top` points, the segment's share of `limit`, rescored by the segment; `params` set its
    /// share of the candidates (as `oversampling`) and the graph beam (as `hnsw_ef`)
    RescoreShare { top: usize, params: SearchParams },
    /// `top` candidates by quantized score, for the shard to rescore; `params` turn rescoring
    /// off and set the graph beam
    Candidates { top: usize, params: SearchParams },
}

impl SegmentSearch {
    /// Number of points the segment returns.
    pub fn top(&self) -> usize {
        match self {
            Self::AsRequested {
                top,
                auto_params: _,
            }
            | Self::RescoreShare { top, params: _ }
            | Self::Candidates { top, params: _ } => *top,
        }
    }
}

/// Who chose the `oversampling` of a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OversamplingSource {
    /// The request, or nobody: it is unset
    Request,
    /// `auto`
    Auto,
}

/// What the search of a segment depends on.
pub(super) struct SegmentSearchInput<'a> {
    pub strategy: RescoringStrategy,
    pub sampling: Sampling,
    pub request: &'a BatchSearchParams<'a>,
    pub segment_config: &'a SegmentConfig,
    /// Quantization configs of all segments of the shard
    pub shard_quantization: &'a ShardQuantization,
    /// Points of the segment
    pub segment_points: usize,
    /// Points of the shard
    pub total_points: usize,
}

/// Picks how to search a segment for a request, see the [module docs](self).
pub(super) fn plan_segment_search(input: &SegmentSearchInput) -> SegmentSearch {
    let SegmentSearchInput {
        strategy,
        sampling,
        request,
        segment_config,
        shard_quantization,
        segment_points,
        total_points,
    } = *input;

    let ef_construct = hnsw_ef_construct(input);
    // Graph beam of the request, `None` without an HNSW index
    let hnsw_ef = request.params.and_then(|p| p.hnsw_ef).or(ef_construct);
    let sampled = |top: usize, ef: Option<usize>| match sampling {
        Sampling::Enabled => sampling_limit(top, ef, segment_points, total_points),
        Sampling::Disabled => top,
    };
    let top = sampled(request.top, hnsw_ef);

    if !rescores_quantized(request, segment_config) {
        return SegmentSearch::AsRequested {
            top,
            auto_params: None,
        };
    }

    let auto_params = match strategy {
        RescoringStrategy::Auto => auto_search_params(request, shard_quantization),
        RescoringStrategy::BySegment | RescoringStrategy::ByShard => None,
    };
    let source = match auto_params {
        Some(_) => OversamplingSource::Auto,
        None => OversamplingSource::Request,
    };
    let params = auto_params.as_ref().or(request.params);
    let as_requested = SegmentSearch::AsRequested {
        top,
        auto_params: auto_params.clone(),
    };

    let is_whole_shard = total_points > 0 && segment_points >= total_points;
    if is_whole_shard {
        return as_requested;
    }
    let is_in_ram = segment_config
        .vector_data
        .get(request.vector_name)
        .is_some_and(|config| !config.is_cold());

    let one_scale = shard_quantization.rescores_on_one_scale(request);

    match (strategy, one_scale) {
        (RescoringStrategy::BySegment, _) => as_requested,
        // Candidates of the segments could not be compared
        (RescoringStrategy::Auto | RescoringStrategy::ByShard, false) => {
            match (sampling, ef_construct) {
                (Sampling::Enabled, Some(_)) => rescore_share(input, params, source, hnsw_ef),
                (Sampling::Disabled, _) | (Sampling::Enabled, None) => as_requested,
            }
        }
        (RescoringStrategy::Auto, true) => match (is_in_ram, sampling, ef_construct) {
            (true, Sampling::Enabled, Some(_)) => rescore_share(input, params, source, hnsw_ef),
            (true, Sampling::Disabled, _) | (true, Sampling::Enabled, None) | (false, _, _) => {
                candidates(input, params, source, hnsw_ef)
            }
        },
        (RescoringStrategy::ByShard, true) => candidates(input, params, source, hnsw_ef),
    }
}

/// [`SegmentSearch::Candidates`], for the request with `params`
fn candidates(
    input: &SegmentSearchInput,
    params: Option<&SearchParams>,
    source: OversamplingSource,
    hnsw_ef: Option<usize>,
) -> SegmentSearch {
    let limit = candidate_limit(input.request.top, params);
    let beam = |hnsw_ef: usize| match source {
        OversamplingSource::Request => beam(input, hnsw_ef),
        OversamplingSource::Auto => {
            let share = sampling_limit(limit, Some(0), input.segment_points, input.total_points);
            hnsw_ef.max(share)
        }
    };

    let mut params = params.cloned().unwrap_or_default();
    let QuantizationSearchParams {
        ignore,
        rescore: _,
        oversampling: _,
    } = params.quantization.unwrap_or_default();
    params.quantization = Some(QuantizationSearchParams {
        ignore,
        rescore: Some(false),
        // Already in the number of candidates
        oversampling: None,
    });

    let top = match input.sampling {
        Sampling::Enabled => {
            // Scoring the beam reads no original vector. Without sampling, the graph search
            // widens the beam to the candidates itself.
            if let Some(hnsw_ef) = hnsw_ef {
                params.hnsw_ef = Some(beam(hnsw_ef));
            }
            sampling_limit(limit, hnsw_ef, input.segment_points, input.total_points)
        }
        Sampling::Disabled => limit,
    };
    SegmentSearch::Candidates { top, params }
}

/// [`SegmentSearch::RescoreShare`]: the segment's share of `limit`, and of
/// candidates to rescore, for the request with `params`. See the [module docs](self).
fn rescore_share(
    input: &SegmentSearchInput,
    params: Option<&SearchParams>,
    source: OversamplingSource,
    hnsw_ef: Option<usize>,
) -> SegmentSearch {
    let SegmentSearchInput {
        strategy: _,
        sampling: _,
        request,
        segment_config: _,
        shard_quantization: _,
        segment_points,
        total_points,
    } = *input;
    // Shares without the raise to `hnsw_ef` of a sampled search: the beam covers it
    let share_of = |n: usize| sampling_limit(n, Some(0), segment_points, total_points);

    let share = share_of(request.top);
    if share == 0 {
        return SegmentSearch::AsRequested {
            top: 0,
            auto_params: None,
        };
    }
    let shard_candidates = candidate_limit(request.top, params);
    let candidates = match source {
        OversamplingSource::Request => share_of(shard_candidates),
        OversamplingSource::Auto => exact_share(shard_candidates, segment_points, total_points),
    }
    .max(share);
    let mut params = params.cloned().unwrap_or_default();
    if let Some(hnsw_ef) = hnsw_ef {
        params.hnsw_ef = Some(match source {
            OversamplingSource::Request => beam(input, hnsw_ef),
            OversamplingSource::Auto => hnsw_ef.max(candidates),
        });
    }
    let quantization = params.quantization.unwrap_or_default();
    params.quantization = Some(QuantizationSearchParams {
        // The segment rescores `floor(oversampling * share)` = `candidates`
        oversampling: Some((candidates as f64 + 0.5) / share as f64),
        ..quantization
    });
    SegmentSearch::RescoreShare { top: share, params }
}

/// The segment's share of `n`, by its number of points and without padding, rounded up.
fn exact_share(n: usize, segment_points: usize, total_points: usize) -> usize {
    let share = (n as f64 * segment_points as f64 / total_points as f64).ceil();
    (share as usize).min(n)
}

/// Graph beam of a sampled segment search: the one it searches when it rescores by itself,
/// `max(hnsw_ef, oversampling * its sampled top)`.
fn beam(input: &SegmentSearchInput, hnsw_ef: usize) -> usize {
    let request = input.request;
    let top = sampling_limit(
        request.top,
        Some(hnsw_ef),
        input.segment_points,
        input.total_points,
    );
    hnsw_ef.max(candidate_limit(top, request.params))
}

/// Number of candidates the shard rescores for a request returning `top` points:
/// `oversampling * top`, as a segment rescoring by itself computes it.
pub(super) fn candidate_limit(top: usize, params: Option<&SearchParams>) -> usize {
    let oversampling = params
        .and_then(|p| p.quantization)
        .and_then(|q| q.oversampling)
        .unwrap_or(1.0);
    ((oversampling * top as f64) as usize).max(top)
}

/// HNSW `ef_construct` of the searched vector, `None` without an HNSW index.
fn hnsw_ef_construct(input: &SegmentSearchInput) -> Option<usize> {
    let config = input
        .segment_config
        .vector_data
        .get(input.request.vector_name)?;
    match &config.index {
        Indexes::Plain {} => None,
        Indexes::Hnsw(hnsw) => Some(hnsw.ef_construct()),
    }
}

/// Whether a nearest-neighbour search over this segment rescores quantized results with the
/// original vectors, explicitly or by the quantization's default, after its graph search.
fn rescores_quantized(request: &BatchSearchParams, segment_config: &SegmentConfig) -> bool {
    match request.search_type {
        SearchType::Nearest => {}
        SearchType::RecommendBestScore
        | SearchType::RecommendSumScores
        | SearchType::Discover
        | SearchType::Context
        | SearchType::FeedbackNaive => return false,
    }
    let params = request.params;
    if params.is_some_and(|p| p.exact) {
        return false;
    }
    let quantization = params.and_then(|p| p.quantization);
    if quantization.is_some_and(|q| q.ignore) {
        return false;
    }
    let Some(vector_config) = segment_config.vector_data.get(request.vector_name) else {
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

#[cfg(test)]
#[path = "search_plan_tests.rs"]
mod tests;
