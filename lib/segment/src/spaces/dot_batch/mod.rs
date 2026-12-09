//! Dot products of one query with a batch of stored vectors, blocked over the batch: `float32`
//! here, `float16` in [`half`], and `uint8` (dot and cosine) in [`bytes`].
//!
//! The query is cut into blocks of [`BLOCK_BYTES`] bytes. A block is loaded into registers once
//! and multiplied with the same block of every vector of a pass before the next block, so
//! the query loads are shared by the whole pass. Before a pass starts, the first block of every
//! vector is prefetched. While a vector's block is scored, the cache lines of its next block
//! (after its last block: of its tail, if the length is not a multiple of the block) are
//! prefetched, so they are on their way during the visits to the other vectors of the pass.
//!
//! Every kernel reproduces the one-vector kernel that the metric's `similarity` uses on the
//! same CPU: it keeps the same partial sums and adds the same products to them in the same
//! order (or, for `uint8`, sums them exactly in integers). So the scores are bit for bit the
//! same: a point scores the same alone, in a batch, in a full scan or on another replica of the
//! same CPU kind.

#[cfg(target_arch = "x86_64")]
mod avx;
#[cfg(target_arch = "x86_64")]
mod avx512;
pub(crate) mod bytes;
pub(crate) mod half;
#[cfg(target_arch = "x86_64")]
mod hsum;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon;
#[cfg(test)]
mod tests;

use common::types::ScoreType;

use super::metric::default_similarity_batch;
use super::simple::DotProductMetric;
use crate::data_types::vectors::VectorElementType;

/// Bytes of each vector scored per visit, the same for every element type: 4 cache lines.
const BLOCK_BYTES: usize = 256;

/// Floats of the query held in registers at a time: one block of [`BLOCK_BYTES`].
const BLOCK: usize = BLOCK_BYTES / size_of::<VectorElementType>();

/// Most vectors in one pass over the query blocks. More vectors share each query load, but
/// each one is another memory stream in flight. 16 is about the number of new neighbors of
/// one HNSW expansion, so a typical HNSW batch is one pass; larger batches are split into
/// passes of nearly equal size (17 vectors: 9 and 8).
const MAX_PASS: usize = 16;

/// A kernel that scores one pass.
///
/// # Safety
/// The CPU must support the kernel's instruction set. `query` has at least one block
/// ([`BLOCK_BYTES`]) of elements, every vector as many as `query`, `scores` one slot per
/// vector, and there are at most [`MAX_PASS`] vectors.
type PassKernel<T> = unsafe fn(&[T], &[&[T]], &mut [ScoreType]);

/// `DotProductMetric::similarity` of `query` with each of `vectors`, written to `scores`.
pub(crate) fn dot_similarity_batch(
    query: &[VectorElementType],
    vectors: &[impl AsRef<[VectorElementType]>],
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
fn pass_kernel() -> Option<PassKernel<VectorElementType>> {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx") && is_x86_feature_detected!("fma") {
            if is_x86_feature_detected!("avx512f") {
                return Some(avx512::dot_similarity_blocked_avx512);
            }
            return Some(avx::dot_similarity_blocked_avx);
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        if std::arch::is_aarch64_feature_detected!("neon") {
            return Some(neon::dot_similarity_blocked_neon);
        }
    }

    None
}

/// Scores `vectors` with `kernel` in passes of nearly equal size, at most [`MAX_PASS`] each.
/// There must be at least one vector.
///
/// # Safety
/// The CPU must support `kernel`'s instruction set, and `query` has at least one block of
/// elements.
unsafe fn score_in_passes<T>(
    kernel: PassKernel<T>,
    query: &[T],
    vectors: &[impl AsRef<[T]>],
    scores: &mut [ScoreType],
) {
    debug_assert!(query.len() >= block_len::<T>());
    debug_assert!(!vectors.is_empty());
    // The kernels write one score per vector of a pass, so every pass needs as many score
    // slots as vectors
    assert_eq!(vectors.len(), scores.len());
    let passes = vectors.len().div_ceil(MAX_PASS);
    let pass_size = vectors.len().div_ceil(passes);

    let mut pass: [&[T]; MAX_PASS] = [&[]; MAX_PASS];
    for (vectors, scores) in vectors.chunks(pass_size).zip(scores.chunks_mut(pass_size)) {
        let pass = &mut pass[..vectors.len()];
        for (slot, vector) in pass.iter_mut().zip(vectors) {
            *slot = vector.as_ref();
            // The kernels read `query.len()` elements of every vector
            assert_eq!(slot.len(), query.len());
        }
        // The kernels prefetch the next block while scoring the current one. Issue hints for
        // every vector's first block before scoring any, so the initial waits can overlap too.
        #[cfg(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_feature = "neon")
        ))]
        for vector in pass.iter() {
            prefetch_first_block(vector.as_ptr());
        }
        // SAFETY: the caller guarantees a kernel this CPU supports and a query of at least one
        // block; the pass has at most `MAX_PASS` vectors of the query's length and one score
        // slot each.
        unsafe { kernel(query, pass, scores) };
    }
}

/// Elements of type `T` in one block of [`BLOCK_BYTES`].
const fn block_len<T>() -> usize {
    BLOCK_BYTES / size_of::<T>()
}

/// Cache line size assumed by the prefetches, in bytes.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
const CACHE_LINE: usize = 64;

/// Prefetches every cache line touched by a pass's first block.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[inline(always)]
fn prefetch_first_block<T>(block: *const T) {
    let block = block.cast::<u8>();
    if !block.addr().is_multiple_of(CACHE_LINE) {
        common::prefetch::prefetch_read(block);
    }
    prefetch_block(block);
}

/// Prefetches the cache lines that start inside the block at `block`: 4 lines of 64 bytes.
/// A line that starts before `block` belongs to the block before.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[inline(always)]
fn prefetch_block<T>(block: *const T) {
    let block = block.cast::<u8>();
    let first = block.wrapping_add(block.addr().wrapping_neg() % CACHE_LINE);
    for line in 0..BLOCK_BYTES / CACHE_LINE {
        common::prefetch::prefetch_read(first.wrapping_add(line * CACHE_LINE));
    }
}

/// The most cache lines that can start inside a tail of `len` elements: [`prefetch_tail`]'s
/// `lines` for every vector of a pass.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[inline(always)]
fn lines_in_tail<T>(len: usize) -> usize {
    (len * size_of::<T>()).div_ceil(CACHE_LINE)
}

/// Prefetches the cache lines that start inside the tail `start..end` of a vector, the values
/// after its last block (less than a block). A line that starts before `start` belongs to the
/// last block.
///
/// Without it, a vector of one block and a tail (such as 96 or 100 `float32` values) gets no
/// prefetch at all, and its tail is read only after the pass's last block.
///
/// It always issues `lines` prefetches ([`lines_in_tail`] of the tail's length), each address
/// clamped to the line holding the vector's last byte: a tail that starts fewer lines prefetches
/// that line again, which is already on its way. How many lines start inside a tail depends on
/// the vector's alignment, which changes from vector to vector when the vector length is not a
/// multiple of the line size; a loop that stopped at the vector's end would mispredict its exit.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[inline(always)]
fn prefetch_tail<T>(start: *const T, end: *const T, lines: usize) {
    let start = start.cast::<u8>();
    let last = end.cast::<u8>().wrapping_sub(1);
    let last = last.wrapping_sub(last.addr() % CACHE_LINE);
    let first = start.wrapping_add(start.addr().wrapping_neg() % CACHE_LINE);
    for line in 0..lines {
        common::prefetch::prefetch_read(first.wrapping_add(line * CACHE_LINE).min(last));
    }
}

/// The accumulators of the `len` vectors of a pass: the first `len` of the [`MAX_PASS`] `slots`,
/// each set to `zero`. Only these are written: zeroing all slots costs more than it saves when
/// a pass has a few vectors, as in HNSW searches on sparse graphs.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
#[inline(always)]
fn pass_sums<A: Copy>(
    slots: &mut [std::mem::MaybeUninit<A>; MAX_PASS],
    len: usize,
    zero: A,
) -> &mut [A] {
    let slots = &mut slots[..len];
    for slot in slots.iter_mut() {
        slot.write(zero);
    }
    // SAFETY: the `len` slots were set just above.
    unsafe { common::maybe_uninit::assume_init_mut(slots) }
}
