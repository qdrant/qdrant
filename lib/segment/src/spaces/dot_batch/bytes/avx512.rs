use std::arch::x86_64::*;
use std::mem::MaybeUninit;

use common::types::ScoreType;

use super::{BLOCK, BytesSimilarity, avx2};
use crate::spaces::dot_batch::{MAX_PASS, lines_in_tail, pass_sums, prefetch_block, prefetch_tail};

/// Bytes per register: two steps of the AVX2 one-vector kernels.
const LANES: usize = 64;

/// Blocked dot products or cosine similarities (see the parent modules), the query's block in
/// 8 registers: its even and its odd bytes, as 16-bit values.
///
/// The two 256-bit halves of each 512-bit sum hold the 32-bit lanes of two steps of the AVX2
/// one-vector kernels; they are added at the end, which is exact, and the scores are completed
/// by the AVX2 code, so they are bit for bit those of `avx_dot_similarity_bytes` and
/// `avx_cosine_similarity_bytes`.
///
/// # Safety
/// The CPU must support AVX-512F, AVX-512BW, AVX, AVX2 and FMA. `query` has at least [`BLOCK`]
/// values, every vector as many as `query`, `scores` one slot per vector, and there are at
/// most [`MAX_PASS`] vectors.
#[target_feature(enable = "avx512f,avx512bw,avx,avx2,fma")]
pub(super) unsafe fn similarity_bytes_blocked_avx512<S: BytesSimilarity>(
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
        let dots = pass_sums(&mut dot_slots, vectors.len(), _mm512_setzero_si512());
        let norms = pass_sums(&mut norm_slots, vectors.len(), _mm512_setzero_si512());

        let mut b = 0;
        while b < blocked {
            let mut query_block = [[_mm512_setzero_si512(); 2]; BLOCK / LANES];
            for (k, planes) in query_block.iter_mut().enumerate() {
                *planes = split(load(q.add(b + k * LANES)));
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
                    let [low, high] = split(load(p.add(k * LANES)));
                    *dot = _mm512_add_epi32(*dot, _mm512_madd_epi16(*query_low, low));
                    *dot = _mm512_add_epi32(*dot, _mm512_madd_epi16(*query_high, high));
                    if S::NORMS {
                        *norm = _mm512_add_epi32(*norm, _mm512_madd_epi16(low, low));
                        *norm = _mm512_add_epi32(*norm, _mm512_madd_epi16(high, high));
                    }
                }
            }
            b += BLOCK;
        }

        let mut dot_slots_256 = [const { MaybeUninit::uninit() }; MAX_PASS];
        let mut norm_slots_256 = [const { MaybeUninit::uninit() }; MAX_PASS];
        let dots_256 = pass_sums(&mut dot_slots_256, vectors.len(), _mm256_setzero_si256());
        let norms_256 = pass_sums(&mut norm_slots_256, vectors.len(), _mm256_setzero_si256());
        for ((dot_256, norm_256), (dot, norm)) in dots_256
            .iter_mut()
            .zip(norms_256.iter_mut())
            .zip(dots.iter().zip(norms.iter()))
        {
            *dot_256 = fold(*dot);
            *norm_256 = fold(*norm);
        }
        avx2::finish::<S>(query, vectors, blocked, dots_256, norms_256, scores);
    }
}

/// 64 bytes from `p`.
///
/// # Safety
/// The CPU must support AVX-512F, and `p` must have 64 readable bytes.
#[inline]
#[target_feature(enable = "avx512f")]
unsafe fn load(p: *const u8) -> __m512i {
    unsafe { _mm512_loadu_si512(p.cast::<__m512i>()) }
}

/// The even and the odd bytes of `x` as 16-bit values, like the AVX2 kernels split each of its
/// 32-byte halves.
#[inline]
#[target_feature(enable = "avx512f,avx512bw")]
fn split(x: __m512i) -> [__m512i; 2] {
    let mask = _mm512_set1_epi16(0xFF);
    [
        _mm512_and_si512(x, mask),
        _mm512_and_si512(_mm512_bsrli_epi128::<1>(x), mask),
    ]
}

/// The sum of the two 256-bit halves of `x`, lane by lane.
#[inline]
#[target_feature(enable = "avx512f,avx2")]
fn fold(x: __m512i) -> __m256i {
    _mm256_add_epi32(_mm512_castsi512_si256(x), _mm512_extracti64x4_epi64::<1>(x))
}
