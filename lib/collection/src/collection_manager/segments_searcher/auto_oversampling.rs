//! How much `auto` rescores when the request leaves `oversampling` unset.
//!
//! The shard rescores `top * factor` candidates, where the factor depends on how coarse the
//! quantization is ([`oversampling_factor`]) and nothing else: recall follows the number of
//! rescored candidates per returned point, whatever `top` and the number of segments are. At
//! most [`MAX_EXTRA_CANDIDATES`] are rescored beyond `top`.
//!
//! How the segments share these candidates is decided by [`search_plan`](super::search_plan).
//!
//! An explicit `oversampling` is kept as is: `auto` then only decides how to rescore.

use std::borrow::Cow;

use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, BinaryQuantizationEncoding, QuantizationConfig,
    QuantizationSearchParams, SearchParams, TurboQuantBitSize, TurboQuantQuantizationConfig,
    TurboQuantization,
};
use shard::search::{BatchSearchParams, CoreSearchRequestBatch};
use shard::segment_holder::quantization::ShardQuantization;

/// Most candidates rescored beyond `top`: a search with a large `top` reads about as many
/// original vectors as `by_segment` does, at the price of a lower recall there.
const MAX_EXTRA_CANDIDATES: usize = 500;

/// Candidates rescored per returned point (`k`), by quantization config.
///
/// Tuned for TurboQuant: the coarser sizes get about the recall that 4 bits, its default, have
/// without rescoring (0.94 to 0.95), until [`MAX_EXTRA_CANDIDATES`] applies. From a sweep with
/// `limit` 10 to 1000 over 4 datasets: dbpedia (1M points, 1536 dimensions), cohere-wiki (1M,
/// 768), laion (1M, 512) and arxiv (2.1M, 384).
///
/// Binary is not tuned: it borrows the factors of TurboQuant with the same number of bits, and
/// gets a lower recall with them.
///
/// A quantization that does not rescore by default (scalar, product, TurboQuant 4 and 8
/// bits) and is rescored with `rescore: true` keeps rescoring `top`.
///
/// # Calibrating a new quantization
///
/// Don't copy the factor of another quantization with the same number of bits, measure it:
///
/// 1. Index the datasets above with the new quantization, and with TurboQuant 4 bits as the
///    reference, in shards of several segments (the sweep had 7).
/// 2. Measure recall@`limit` against exact search, without rescoring. If it matches the
///    reference, the factor is 1 and [`QuantizationConfig::rescores_by_default`] is `false`.
/// 3. Otherwise search with `rescoring_strategy: by_shard`, `rescore: true` and an explicit
///    `oversampling` of 1 to 8 or more, at `limit` 10 and 100. The shard then rescores
///    `oversampling * limit` candidates.
/// 4. Take the smallest whole factor that matches the reference on each dataset, not only on
///    average. [`MAX_EXTRA_CANDIDATES`] caps it at 6 for `limit` 100, and at 1.5 for 1000.
/// 5. Confirm with `auto`, with the original vectors in RAM and on `memory: cold`, in one and in
///    several segments: segments in RAM share the candidates differently.
#[expect(
    deprecated,
    reason = "the structs still have the deprecated `always_ram` field"
)]
fn oversampling_factor(config: &QuantizationConfig) -> usize {
    match config {
        QuantizationConfig::Binary(BinaryQuantization {
            binary:
                BinaryQuantizationConfig {
                    encoding,
                    always_ram: _,
                    memory: _,
                    query_encoding: _,
                },
        }) => match encoding.unwrap_or_default() {
            BinaryQuantizationEncoding::OneBit => 4,
            BinaryQuantizationEncoding::OneAndHalfBits => 3,
            BinaryQuantizationEncoding::TwoBits => 2,
        },
        QuantizationConfig::Turbo(TurboQuantization {
            turbo:
                TurboQuantQuantizationConfig {
                    bits,
                    always_ram: _,
                    memory: _,
                },
        }) => match bits.unwrap_or_default() {
            TurboQuantBitSize::Bits1 => 4,
            TurboQuantBitSize::Bits1_5 => 3,
            TurboQuantBitSize::Bits2 => 2,
            TurboQuantBitSize::Bits4 | TurboQuantBitSize::Bits8 => 1,
        },
        QuantizationConfig::Scalar(_) | QuantizationConfig::Product(_) => 1,
    }
}

/// Candidates that `auto` rescores in the shard for `request`, if the request leaves
/// `oversampling` unset and some segment rescores it. Uses the largest factor of the configs
/// that rescore it. `None` if there is nothing to rescore beyond `top`.
fn auto_candidates(
    request: &BatchSearchParams,
    shard_quantization: &ShardQuantization,
) -> Option<usize> {
    let explicit = request
        .params
        .and_then(|params| params.quantization)
        .and_then(|quantization| quantization.oversampling);
    if explicit.is_some() {
        return None;
    }
    let factor = shard_quantization
        .rescoring_configs(request)
        .map(oversampling_factor)
        .max()?;
    let extra = request
        .top
        .saturating_mul(factor.saturating_sub(1))
        .min(MAX_EXTRA_CANDIDATES);
    (extra > 0).then(|| request.top.saturating_add(extra))
}

/// Search params of `request` with the `oversampling` that `auto` chooses, or `None` if `auto`
/// leaves the request as it is.
pub(super) fn auto_search_params(
    request: &BatchSearchParams,
    shard_quantization: &ShardQuantization,
) -> Option<SearchParams> {
    let candidates = auto_candidates(request, shard_quantization)?;
    let mut params = request.params.cloned().unwrap_or_default();
    let QuantizationSearchParams {
        ignore,
        rescore,
        oversampling: _,
    } = params.quantization.unwrap_or_default();
    params.quantization = Some(QuantizationSearchParams {
        ignore,
        rescore,
        // `floor(oversampling * top)` = `candidates`, whatever the rounding of the division
        oversampling: Some((candidates as f64 + 0.5) / request.top as f64),
    });
    Some(params)
}

/// The batch with the `oversampling` that `auto` chooses filled in ([`auto_search_params`]).
pub(super) fn with_auto_oversampling<'a>(
    batch: &'a CoreSearchRequestBatch,
    shard_quantization: &ShardQuantization,
) -> Cow<'a, CoreSearchRequestBatch> {
    let auto_params: Vec<_> = batch
        .searches
        .iter()
        .map(|request| auto_search_params(&BatchSearchParams::from(request), shard_quantization))
        .collect();
    if auto_params.iter().all(Option::is_none) {
        return Cow::Borrowed(batch);
    }
    let searches = batch
        .searches
        .iter()
        .zip(auto_params)
        .map(|(request, auto_params)| {
            let mut request = request.clone();
            if auto_params.is_some() {
                request.params = auto_params;
            }
            request
        })
        .collect();
    Cow::Owned(CoreSearchRequestBatch { searches })
}

#[cfg(test)]
#[path = "auto_oversampling_tests.rs"]
mod tests;
