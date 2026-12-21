//! How much `auto` rescores when the request leaves `oversampling` unset.
//!
//! Under `rescoring_strategy: auto`, a search that rescores quantized results and does not
//! set `oversampling` rescores enough candidates to reach a recall@10 of about 0.98. The shard
//! rescores `top + extra` candidates, where `extra` depends on how coarse the quantization is
//! ([`extra_candidates`]). The searcher fills in the matching `oversampling` before planning
//! the segment searches, so every strategy (`RescoreShare` in RAM, the shard cut on cold
//! storage, `AsRequested` on a single segment) sizes its rescoring from it.
//!
//! An explicit `oversampling` is kept as is: `auto` then only decides how to rescore.
//!
//! The numbers of [`extra_candidates`] are a first draft: only binary 1-bit is measured, see
//! the function.

use std::borrow::Cow;

use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, BinaryQuantizationEncoding, QuantizationConfig,
    QuantizationSearchParams, TurboQuantBitSize, TurboQuantQuantizationConfig, TurboQuantization,
};
use shard::search::{BatchSearchParams, CoreSearchRequest, CoreSearchRequestBatch};
use shard::segment_holder::quantization::ShardQuantization;

/// Candidates rescored beyond `top`, for a recall@10 of about 0.98, by quantization config.
///
/// - Binary 1-bit: measured on dbpedia-1M (1536 dimensions, 9 segments, `limit` 10). The shard
///   cut of 150 candidates gives 0.976, the per-segment shares of `oversampling` 15 give 0.984.
/// - Every other value is an estimate, to be calibrated with a benchmark sweep.
/// - A quantization that does not rescore by default (scalar, product, TurboQuant 4 and 8
///   bits) and is rescored with `rescore: true` keeps rescoring `top`.
#[expect(
    deprecated,
    reason = "the structs still have the deprecated `always_ram` field"
)]
fn extra_candidates(config: &QuantizationConfig) -> usize {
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
            BinaryQuantizationEncoding::OneBit => 140,
            BinaryQuantizationEncoding::OneAndHalfBits => 100,
            BinaryQuantizationEncoding::TwoBits => 70,
        },
        QuantizationConfig::Turbo(TurboQuantization {
            turbo:
                TurboQuantQuantizationConfig {
                    bits,
                    always_ram: _,
                    memory: _,
                },
        }) => match bits.unwrap_or_default() {
            TurboQuantBitSize::Bits1 => 140,
            TurboQuantBitSize::Bits1_5 => 100,
            TurboQuantBitSize::Bits2 => 70,
            TurboQuantBitSize::Bits4 | TurboQuantBitSize::Bits8 => 0,
        },
        QuantizationConfig::Scalar(_) | QuantizationConfig::Product(_) => 0,
    }
}

/// `oversampling` that `auto` searches `request` with, if the request leaves it unset and
/// some segment rescores it: `(top + extra) / top`, with the largest `extra` of the configs
/// that rescore it.
fn auto_oversampling(
    request: &CoreSearchRequest,
    shard_quantization: &ShardQuantization,
) -> Option<f64> {
    let explicit = request
        .params
        .as_ref()
        .and_then(|params| params.quantization)
        .and_then(|quantization| quantization.oversampling);
    if explicit.is_some() {
        return None;
    }
    let top = request.limit + request.offset;
    if top == 0 {
        return None;
    }
    let extra = shard_quantization
        .rescoring_configs(&BatchSearchParams::from(request))
        .map(extra_candidates)
        .max()
        .filter(|&extra| extra > 0)?;
    Some((top + extra) as f64 / top as f64)
}

/// The batch as `auto` searches it: with `oversampling` filled in where [`auto_oversampling`]
/// sets one, or unchanged.
pub(super) fn with_auto_oversampling<'a>(
    batch: &'a CoreSearchRequestBatch,
    shard_quantization: &ShardQuantization,
) -> Cow<'a, CoreSearchRequestBatch> {
    let oversamplings: Vec<_> = batch
        .searches
        .iter()
        .map(|request| auto_oversampling(request, shard_quantization))
        .collect();
    if oversamplings.iter().all(Option::is_none) {
        return Cow::Borrowed(batch);
    }
    let searches = batch
        .searches
        .iter()
        .zip(oversamplings)
        .map(|(request, oversampling)| {
            let mut request = request.clone();
            if let Some(oversampling) = oversampling {
                let mut params = request.params.unwrap_or_default();
                let QuantizationSearchParams {
                    ignore,
                    rescore,
                    oversampling: _,
                } = params.quantization.unwrap_or_default();
                params.quantization = Some(QuantizationSearchParams {
                    ignore,
                    rescore,
                    oversampling: Some(oversampling),
                });
                request.params = Some(params);
            }
            request
        })
        .collect();
    Cow::Owned(CoreSearchRequestBatch { searches })
}

#[cfg(test)]
#[path = "auto_oversampling_tests.rs"]
mod tests;
