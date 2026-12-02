//! Blocked dot products for `float16` vectors (see the parent module).
//!
//! Each kernel reproduces the one-vector kernel that `DotProductMetric::similarity` picks on
//! the same CPU, sums and summation order included, so the scores are bit for bit the same.

#[cfg(target_arch = "x86_64")]
mod avx;
#[cfg(target_arch = "x86_64")]
mod avx512;
#[cfg(all(target_arch = "aarch64", target_feature = "neon", not(windows)))]
mod neon;
#[cfg(test)]
mod tests;

use common::types::ScoreType;

use super::{PassKernel, block_len, score_in_passes};
use crate::data_types::vectors::VectorElementTypeHalf;
use crate::spaces::metric::default_similarity_batch;
use crate::spaces::simple::DotProductMetric;

/// Values of the query in one block.
const BLOCK: usize = block_len::<VectorElementTypeHalf>();

/// `DotProductMetric::similarity` of `query` with each of `vectors`, written to `scores`.
pub(crate) fn dot_similarity_half_batch(
    query: &[VectorElementTypeHalf],
    vectors: &[impl AsRef<[VectorElementTypeHalf]>],
    scores: &mut [ScoreType],
) {
    debug_assert_eq!(vectors.len(), scores.len());

    // A single vector shares nothing, and a query shorter than a block has no block
    if vectors.len() > 1
        && query.len() >= BLOCK
        && let Some(kernel) = pass_kernel()
    {
        // SAFETY: `pass_kernel` picked a kernel this CPU supports, the query has at least one
        // block, and there are at least two vectors.
        unsafe { score_in_passes(kernel, query, vectors, scores) };
        return;
    }

    default_similarity_batch::<_, DotProductMetric>(query, vectors, scores);
}

/// The blocked kernel for this CPU's widest supported instruction set, if any. It reproduces
/// the kernel of `DotProductMetric::similarity`, so it needs the same CPU features.
fn pass_kernel() -> Option<PassKernel<VectorElementTypeHalf>> {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx")
            && is_x86_feature_detected!("fma")
            && is_x86_feature_detected!("f16c")
        {
            if is_x86_feature_detected!("avx512f") {
                return Some(avx512::dot_similarity_half_blocked_avx512);
            }
            return Some(avx::dot_similarity_half_blocked_avx);
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon", not(windows)))]
    {
        if std::arch::is_aarch64_feature_detected!("neon")
            && std::arch::is_aarch64_feature_detected!("fp16")
        {
            return Some(neon::dot_similarity_half_blocked_neon);
        }
    }

    None
}
