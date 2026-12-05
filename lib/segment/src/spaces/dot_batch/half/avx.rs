use std::arch::x86_64::*;
use std::mem::MaybeUninit;

use common::types::ScoreType;

use super::BLOCK;
use crate::data_types::vectors::VectorElementTypeHalf;
use crate::spaces::dot_batch::hsum::hsum256_ps_avx;
use crate::spaces::dot_batch::{MAX_PASS, lines_in_tail, pass_sums, prefetch_block, prefetch_tail};

/// Values per register.
const LANES: usize = 8;

/// Values per step of `avx_dot_similarity_half`: one register for each of its 4 sums.
const STEP: usize = 4 * LANES;

/// Blocked dot products (see the parent modules), the query block converted to f32 once per
/// pass.
///
/// Every vector keeps the 4 sums of `avx_dot_similarity_half`, adds the same products to them
/// in the same order and adds them up the same way, so the scores are bit for bit those of
/// `avx_dot_similarity_half`.
///
/// # Safety
/// The CPU must support AVX, FMA and F16C. `query` has at least [`BLOCK`] values, every vector
/// as many as `query`, `scores` one slot per vector, and there are at most [`MAX_PASS`]
/// vectors.
#[target_feature(enable = "avx,fma,f16c")]
pub(super) unsafe fn dot_similarity_half_blocked_avx(
    query: &[VectorElementTypeHalf],
    vectors: &[&[VectorElementTypeHalf]],
    scores: &mut [ScoreType],
) {
    debug_assert!(query.len() >= BLOCK && vectors.len() <= MAX_PASS);
    debug_assert_eq!(vectors.len(), scores.len());

    unsafe {
        let n = query.len();
        let blocked = n - n % BLOCK;
        // Prefetches per tail, the same for every vector of the pass
        let tail_lines = lines_in_tail::<VectorElementTypeHalf>(n - blocked);
        let q = query.as_ptr();
        let mut slots = [const { MaybeUninit::uninit() }; MAX_PASS];
        let sums = pass_sums(&mut slots, vectors.len(), [_mm256_setzero_ps(); 4]);

        let mut b = 0;
        while b < blocked {
            let mut query_block = [_mm256_setzero_ps(); BLOCK / LANES];
            for (k, reg) in query_block.iter_mut().enumerate() {
                *reg = load_half(q.add(b + k * LANES));
            }
            let has_next = b + BLOCK < blocked;
            // After the last block, its tail if there is one
            let has_tail = !has_next && blocked < n;
            for (vector, sums) in vectors.iter().zip(sums.iter_mut()) {
                let p = vector.as_ptr().add(b);
                if has_next {
                    prefetch_block(p.add(BLOCK));
                } else if has_tail {
                    prefetch_tail(p.add(BLOCK), vector.as_ptr().add(n), tail_lines);
                }
                for (k, reg) in query_block.iter().enumerate() {
                    let sum = &mut sums[k % 4];
                    *sum = _mm256_fmadd_ps(*reg, load_half(p.add(k * LANES)), *sum);
                }
            }
            b += BLOCK;
        }

        for ((score, vector), sums) in scores.iter_mut().zip(vectors).zip(sums.iter_mut()) {
            let p = vector.as_ptr();
            let mut i = blocked;
            while i + STEP <= n {
                for (k, sum) in sums.iter_mut().enumerate() {
                    let offset = i + k * LANES;
                    *sum =
                        _mm256_fmadd_ps(load_half(q.add(offset)), load_half(p.add(offset)), *sum);
                }
                i += STEP;
            }
            let mut result = hsum256_ps_avx(sums[0])
                + hsum256_ps_avx(sums[1])
                + hsum256_ps_avx(sums[2])
                + hsum256_ps_avx(sums[3]);
            while i < n {
                result += (*q.add(i)).to_f32() * (*p.add(i)).to_f32();
                i += 1;
            }
            *score = result;
        }
    }
}

/// 8 values from `p` as f32.
///
/// # Safety
/// The CPU must support AVX and F16C, and `p` must have 8 readable values.
#[inline]
#[target_feature(enable = "avx,f16c")]
unsafe fn load_half(p: *const VectorElementTypeHalf) -> __m256 {
    unsafe { _mm256_cvtph_ps(_mm_loadu_si128(p.cast::<__m128i>())) }
}
