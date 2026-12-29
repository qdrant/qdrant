//! Blocked dot products and cosine similarities for `uint8` vectors (see the parent module).
//!
//! Each kernel reproduces the one-vector kernel that `DotProductMetric::similarity` or
//! `CosineMetric::similarity` picks on the same CPU, so the scores are bit for bit the same:
//! the products are summed exactly in integers, and the integer sums are turned into floats
//! the same way.

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(target_arch = "x86_64")]
mod avx512;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon;
#[cfg(test)]
mod tests;

use common::types::ScoreType;

use super::{PassKernel, block_len, score_in_passes};
use crate::data_types::vectors::VectorElementTypeByte;
use crate::spaces::metric::{Metric, default_similarity_batch};
use crate::spaces::simple::{CosineMetric, DotProductMetric};

/// Values of the query in one block.
const BLOCK: usize = block_len::<VectorElementTypeByte>();

/// What a kernel computes: the dot product alone, or the cosine similarity, which also needs
/// the norm of every vector.
pub(super) trait BytesSimilarity {
    /// Whether the kernel sums the squares of each vector's values.
    const NORMS: bool;
}

/// `DotProductMetric::similarity` of bytes.
pub(super) struct Dot;

/// `CosineMetric::similarity` of bytes.
pub(super) struct Cosine;

impl BytesSimilarity for Dot {
    const NORMS: bool = false;
}

impl BytesSimilarity for Cosine {
    const NORMS: bool = true;
}

/// `DotProductMetric::similarity` of `query` with each of `vectors`, written to `scores`.
pub(crate) fn dot_similarity_bytes_batch(
    query: &[VectorElementTypeByte],
    vectors: &[impl AsRef<[VectorElementTypeByte]>],
    scores: &mut [ScoreType],
) {
    similarity_batch::<Dot, DotProductMetric>(query, vectors, scores);
}

/// `CosineMetric::similarity` of `query` with each of `vectors`, written to `scores`.
pub(crate) fn cosine_similarity_bytes_batch(
    query: &[VectorElementTypeByte],
    vectors: &[impl AsRef<[VectorElementTypeByte]>],
    scores: &mut [ScoreType],
) {
    similarity_batch::<Cosine, CosineMetric>(query, vectors, scores);
}

/// The batch of `S`, falling back to `M::similarity` per vector.
fn similarity_batch<S: BytesSimilarity, M: Metric<VectorElementTypeByte>>(
    query: &[VectorElementTypeByte],
    vectors: &[impl AsRef<[VectorElementTypeByte]>],
    scores: &mut [ScoreType],
) {
    debug_assert_eq!(vectors.len(), scores.len());

    // A single vector shares nothing, and a query shorter than a block has no block
    if vectors.len() > 1
        && query.len() >= BLOCK
        && let Some(kernel) = pass_kernel::<S>()
    {
        // SAFETY: `pass_kernel` picked a kernel this CPU supports, the query has at least one
        // block, and there are at least two vectors.
        unsafe { score_in_passes(kernel, query, vectors, scores) };
        return;
    }

    default_similarity_batch::<_, M>(query, vectors, scores);
}

/// The blocked kernel of `S` for this CPU's widest supported instruction set, if any. It
/// reproduces the one-vector kernel of the metric, so it needs the same CPU features.
fn pass_kernel<S: BytesSimilarity>() -> Option<PassKernel<VectorElementTypeByte>> {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx")
            && is_x86_feature_detected!("avx2")
            && is_x86_feature_detected!("fma")
        {
            if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw") {
                return Some(avx512::similarity_bytes_blocked_avx512::<S>);
            }
            return Some(avx2::similarity_bytes_blocked_avx2::<S>);
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        if std::arch::is_aarch64_feature_detected!("dotprod") {
            return Some(neon::similarity_bytes_blocked_neon_udot::<S>);
        }
        if std::arch::is_aarch64_feature_detected!("neon") {
            return Some(neon::similarity_bytes_blocked_neon::<S>);
        }
    }

    None
}
