use std::arch::x86_64::*;
use std::mem::MaybeUninit;

use common::types::ScoreType;

use super::{BLOCK, BytesSimilarity};
use crate::spaces::dot_batch::hsum::hsum256_ps_avx;
use crate::spaces::dot_batch::{MAX_PASS, lines_in_tail, pass_sums, prefetch_block, prefetch_tail};

/// Bytes per register and per step of `avx_dot_similarity_bytes` and
/// `avx_cosine_similarity_bytes`.
const STEP: usize = 32;

/// Blocked dot products or cosine similarities (see the parent modules), the query's block split
/// once per pass into its even and its odd bytes, as 16-bit values. That is 16 registers' worth,
/// and AVX2 has 16 in all, so part of it is kept on the stack.
///
/// Every vector sums the same 16-bit products as `avx_dot_similarity_bytes` (and, for cosine,
/// the same squares as `avx_cosine_similarity_bytes`) into the same lanes of 32-bit integers,
/// which is exact in any order, and turns them into a score the same way, so the scores are
/// bit for bit those kernels'.
///
/// # Safety
/// The CPU must support AVX, AVX2 and FMA. `query` has at least [`BLOCK`] values, every vector
/// as many as `query`, `scores` one slot per vector, and there are at most [`MAX_PASS`]
/// vectors.
#[target_feature(enable = "avx,avx2,fma")]
pub(super) unsafe fn similarity_bytes_blocked_avx2<S: BytesSimilarity>(
    query: &[u8],
    vectors: &[&[u8]],
    scores: &mut [ScoreType],
) {
    debug_assert!(query.len() >= BLOCK && vectors.len() <= MAX_PASS);
    debug_assert_eq!(vectors.len(), scores.len());

    unsafe {
        let n = query.len();
        let blocked = n - n % BLOCK;
        // Prefetches per tail, the same for every vector of the pass
        let tail_lines = lines_in_tail::<u8>(n - blocked);
        let q = query.as_ptr();
        let mut dot_slots = [const { MaybeUninit::uninit() }; MAX_PASS];
        let mut norm_slots = [const { MaybeUninit::uninit() }; MAX_PASS];
        let dots = pass_sums(&mut dot_slots, vectors.len(), _mm256_setzero_si256());
        let norms = pass_sums(&mut norm_slots, vectors.len(), _mm256_setzero_si256());

        let mut b = 0;
        while b < blocked {
            let mut query_block = [[_mm256_setzero_si256(); 2]; BLOCK / STEP];
            for (k, planes) in query_block.iter_mut().enumerate() {
                *planes = split(load(q.add(b + k * STEP)));
            }
            let has_next = b + BLOCK < blocked;
            // After the last block, its tail if there is one
            let has_tail = !has_next && blocked < n;
            for (vector, (dot, norm)) in vectors.iter().zip(dots.iter_mut().zip(norms.iter_mut())) {
                let p = vector.as_ptr().add(b);
                if has_next {
                    prefetch_block(p.add(BLOCK));
                } else if has_tail {
                    prefetch_tail(p.add(BLOCK), vector.as_ptr().add(n), tail_lines);
                }
                for (k, [query_low, query_high]) in query_block.iter().enumerate() {
                    let [low, high] = split(load(p.add(k * STEP)));
                    *dot = _mm256_add_epi32(*dot, _mm256_madd_epi16(*query_low, low));
                    *dot = _mm256_add_epi32(*dot, _mm256_madd_epi16(*query_high, high));
                    if S::NORMS {
                        *norm = _mm256_add_epi32(*norm, _mm256_madd_epi16(low, low));
                        *norm = _mm256_add_epi32(*norm, _mm256_madd_epi16(high, high));
                    }
                }
            }
            b += BLOCK;
        }

        finish::<S>(query, vectors, blocked, dots, norms, scores);
    }
}

/// Completes the scores of a pass from the integer sums of its first `start` values (a
/// multiple of [`STEP`]): the remaining steps and values like the one-vector kernels, then the
/// score from the sums.
///
/// # Safety
/// The CPU must support AVX, AVX2 and FMA; the slices as for
/// [`similarity_bytes_blocked_avx2`], and one sum per vector in `dots` and `norms`.
#[inline]
#[target_feature(enable = "avx,avx2,fma")]
pub(super) unsafe fn finish<S: BytesSimilarity>(
    query: &[u8],
    vectors: &[&[u8]],
    start: usize,
    dots: &[__m256i],
    norms: &[__m256i],
    scores: &mut [ScoreType],
) {
    unsafe {
        let query_norm = if S::NORMS { norm(query) } else { 0.0 };
        let n = query.len();
        let steps = n - n % STEP;
        let q = query.as_ptr();
        for (((score, vector), &dot), &norm) in scores.iter_mut().zip(vectors).zip(dots).zip(norms)
        {
            let p = vector.as_ptr();
            let (mut dot, mut norm) = (dot, norm);
            let mut i = start;
            while i < steps {
                let [query_low, query_high] = split(load(q.add(i)));
                let [low, high] = split(load(p.add(i)));
                dot = _mm256_add_epi32(dot, _mm256_madd_epi16(query_low, low));
                dot = _mm256_add_epi32(dot, _mm256_madd_epi16(query_high, high));
                if S::NORMS {
                    norm = _mm256_add_epi32(norm, _mm256_madd_epi16(low, low));
                    norm = _mm256_add_epi32(norm, _mm256_madd_epi16(high, high));
                }
                i += STEP;
            }
            let mut dot_product = hsum256_ps_avx(_mm256_cvtepi32_ps(dot));
            let mut vector_norm = if S::NORMS {
                hsum256_ps_avx(_mm256_cvtepi32_ps(norm))
            } else {
                0.0
            };
            if steps < n {
                let (mut rest_dot, mut rest_norm) = (0i32, 0i32);
                for j in steps..n {
                    let (a, b) = (i32::from(*q.add(j)), i32::from(*p.add(j)));
                    rest_dot += a * b;
                    rest_norm += b * b;
                }
                dot_product += rest_dot as f32;
                vector_norm += rest_norm as f32;
            }
            *score = if S::NORMS {
                let denominator = query_norm * vector_norm;
                if denominator == 0.0 {
                    0.0
                } else {
                    dot_product / denominator.sqrt()
                }
            } else {
                dot_product
            };
        }
    }
}

/// The sum of squares of `vector`, as `avx_cosine_similarity_bytes` computes it for its first
/// vector.
#[inline]
#[target_feature(enable = "avx,avx2,fma")]
unsafe fn norm(vector: &[u8]) -> f32 {
    unsafe {
        let n = vector.len();
        let steps = n - n % STEP;
        let p = vector.as_ptr();
        let mut sum = _mm256_setzero_si256();
        let mut i = 0;
        while i < steps {
            let [low, high] = split(load(p.add(i)));
            sum = _mm256_add_epi32(sum, _mm256_madd_epi16(low, low));
            sum = _mm256_add_epi32(sum, _mm256_madd_epi16(high, high));
            i += STEP;
        }
        let mut norm = hsum256_ps_avx(_mm256_cvtepi32_ps(sum));
        if steps < n {
            let rest: i32 = vector[steps..]
                .iter()
                .map(|&x| i32::from(x) * i32::from(x))
                .sum();
            norm += rest as f32;
        }
        norm
    }
}

/// 32 bytes from `p`.
///
/// # Safety
/// The CPU must support AVX, and `p` must have 32 readable bytes.
#[inline]
#[target_feature(enable = "avx")]
unsafe fn load(p: *const u8) -> __m256i {
    unsafe { _mm256_loadu_si256(p.cast::<__m256i>()) }
}

/// The even and the odd bytes of `x` as 16-bit values, like the one-vector kernels split them.
#[inline]
#[target_feature(enable = "avx2")]
fn split(x: __m256i) -> [__m256i; 2] {
    let mask = _mm256_set1_epi16(0xFF);
    [
        _mm256_and_si256(x, mask),
        _mm256_and_si256(_mm256_bsrli_epi128::<1>(x), mask),
    ]
}
