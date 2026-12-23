use common::types::ScoreType;

use super::BLOCK;
use crate::data_types::vectors::VectorElementTypeHalf;
use crate::spaces::dot_batch::MAX_PASS;

// `neon.c` sizes its accumulators and blocks with `HALF_MAX_PASS` 16 and `HALF_BLOCK` 128
const _: () = assert!(MAX_PASS == 16 && BLOCK == 128);

unsafe extern "C" {
    /// `spaces/metric_f16/cpp/neon.c`: the blocked form of `dotProduct_half_4x4`, which
    /// `neon_dot_similarity_half` calls; same sums in the same order, so the same scores.
    fn dotProduct_half_blocked(
        query: *const VectorElementTypeHalf,
        vectors: *const *const VectorElementTypeHalf,
        count: u32,
        n: u32,
        scores: *mut ScoreType,
    );
}

/// Blocked dot products (see the parent modules), in C because Rust has no stable intrinsics
/// for NEON's half-precision arithmetic, which `neon_dot_similarity_half` sums in.
///
/// # Safety
/// The CPU must support NEON and FP16 arithmetic. `query` has at least [`BLOCK`] values, every
/// vector as many as `query`, `scores` one slot per vector, and there are at most
/// [`MAX_PASS`] vectors.
pub(super) unsafe fn dot_similarity_half_blocked_neon(
    query: &[VectorElementTypeHalf],
    vectors: &[&[VectorElementTypeHalf]],
    scores: &mut [ScoreType],
) {
    debug_assert!(query.len() >= BLOCK);
    debug_assert_eq!(vectors.len(), scores.len());
    // The C function's accumulators have room for `MAX_PASS` vectors
    assert!(vectors.len() <= MAX_PASS);

    let mut pointers = [std::ptr::null::<VectorElementTypeHalf>(); MAX_PASS];
    for (pointer, vector) in pointers.iter_mut().zip(vectors) {
        *pointer = vector.as_ptr();
    }
    let count = u32::try_from(vectors.len()).unwrap();
    let n = u32::try_from(query.len()).unwrap();
    // SAFETY: as documented above; the C function reads `n` values of the query and of each of
    // the `count` vectors and writes `count` scores.
    unsafe {
        dotProduct_half_blocked(
            query.as_ptr(),
            pointers.as_ptr(),
            count,
            n,
            scores.as_mut_ptr(),
        );
    }
}
