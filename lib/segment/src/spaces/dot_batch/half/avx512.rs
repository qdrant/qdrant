use std::arch::x86_64::*;
use std::mem::MaybeUninit;

use common::types::ScoreType;

use super::BLOCK;
use crate::data_types::vectors::VectorElementTypeHalf;
use crate::spaces::dot_batch::hsum::hsum256_ps_avx;
use crate::spaces::dot_batch::{MAX_PASS, lines_in_tail, pass_sums, prefetch_block, prefetch_tail};

/// Values per register.
const LANES: usize = 16;

/// Values per step of `avx_dot_similarity_half`, which this kernel reproduces.
const STEP: usize = 2 * LANES;

/// Blocked dot products (see the parent modules), the query block converted to f32 once per
/// pass and held in 8 registers.
///
/// Every vector keeps the 4 sums of `avx_dot_similarity_half` (8 values each) lane by lane in
/// two registers, `[sum 1 | sum 2]` and `[sum 3 | sum 4]`, adds the same products to them in
/// the same order and adds them up the same way, so the scores are bit for bit those of
/// `avx_dot_similarity_half`.
///
/// # Safety
/// The CPU must support AVX-512F, AVX, FMA and F16C. `query` has at least [`BLOCK`] values,
/// every vector as many as `query`, `scores` one slot per vector, and there are at most
/// [`MAX_PASS`] vectors.
#[target_feature(enable = "avx512f,avx,fma,f16c")]
pub(super) unsafe fn dot_similarity_half_blocked_avx512(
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
        let sums = pass_sums(&mut slots, vectors.len(), [_mm512_setzero_ps(); 2]);

        let mut b = 0;
        while b < blocked {
            let mut query_block = [_mm512_setzero_ps(); BLOCK / LANES];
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
                    let sum = &mut sums[k % 2];
                    *sum = _mm512_fmadd_ps(*reg, load_half(p.add(k * LANES)), *sum);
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
                        _mm512_fmadd_ps(load_half(q.add(offset)), load_half(p.add(offset)), *sum);
                }
                i += STEP;
            }
            let [sum12, sum34] = *sums;
            let mut result = hsum256_ps_avx(low_half(sum12))
                + hsum256_ps_avx(high_half(sum12))
                + hsum256_ps_avx(low_half(sum34))
                + hsum256_ps_avx(high_half(sum34));
            while i < n {
                result += (*q.add(i)).to_f32() * (*p.add(i)).to_f32();
                i += 1;
            }
            *score = result;
        }
    }
}

/// 16 values from `p` as f32.
///
/// # Safety
/// The CPU must support AVX-512F, and `p` must have 16 readable values.
#[inline]
#[target_feature(enable = "avx512f")]
unsafe fn load_half(p: *const VectorElementTypeHalf) -> __m512 {
    unsafe { _mm512_cvtph_ps(_mm256_loadu_si256(p.cast::<__m256i>())) }
}

/// Lanes 0 to 7.
#[inline]
#[target_feature(enable = "avx512f")]
fn low_half(x: __m512) -> __m256 {
    _mm512_castps512_ps256(x)
}

/// Lanes 8 to 15.
#[inline]
#[target_feature(enable = "avx512f")]
fn high_half(x: __m512) -> __m256 {
    _mm256_castpd_ps(_mm512_extractf64x4_pd::<1>(_mm512_castps_pd(x)))
}
