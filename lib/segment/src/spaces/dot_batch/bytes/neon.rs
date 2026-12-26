use std::arch::aarch64::*;
use std::mem::MaybeUninit;

use common::types::ScoreType;

use super::{BLOCK, BytesSimilarity};
use crate::spaces::dot_batch::{MAX_PASS, lines_in_tail, pass_sums, prefetch_block, prefetch_tail};

/// Bytes per register and per step of `neon_dot_similarity_bytes` and
/// `neon_cosine_similarity_bytes`.
const STEP: usize = 16;

/// Blocked dot products or cosine similarities (see the parent modules), the query's block in
/// 16 registers.
///
/// Every vector sums the same 16-bit products as `neon_dot_similarity_bytes` (and, for cosine,
/// the same squares as `neon_cosine_similarity_bytes`) into 32-bit integers. Those kernels
/// turn the total of all lanes into a float, and an integer total is the same in any order, so
/// the scores are bit for bit theirs.
///
/// # Safety
/// The CPU must support NEON. `query` has at least [`BLOCK`] values, every vector as many as
/// `query`, `scores` one slot per vector, and there are at most [`MAX_PASS`] vectors.
pub(super) unsafe fn similarity_bytes_blocked_neon<S: BytesSimilarity>(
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
        let dots = pass_sums(&mut dot_slots, vectors.len(), vdupq_n_u32(0));
        let norms = pass_sums(&mut norm_slots, vectors.len(), vdupq_n_u32(0));

        let mut b = 0;
        while b < blocked {
            let mut query_block = [vdupq_n_u8(0); BLOCK / STEP];
            for (k, reg) in query_block.iter_mut().enumerate() {
                *reg = vld1q_u8(q.add(b + k * STEP));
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
                for (k, reg) in query_block.iter().enumerate() {
                    let x = vld1q_u8(p.add(k * STEP));
                    accumulate::<S>(dot, norm, *reg, x);
                }
            }
            b += BLOCK;
        }

        let query_norm = if S::NORMS { norm(query) } else { 0.0 };
        let steps = n - n % STEP;
        for (((score, vector), &dot), &norm) in scores
            .iter_mut()
            .zip(vectors)
            .zip(dots.iter())
            .zip(norms.iter())
        {
            let p = vector.as_ptr();
            let (mut dot, mut norm) = (dot, norm);
            let mut i = blocked;
            while i < steps {
                accumulate::<S>(&mut dot, &mut norm, vld1q_u8(q.add(i)), vld1q_u8(p.add(i)));
                i += STEP;
            }
            let mut dot_product = vaddvq_u32(dot) as f32;
            let mut vector_norm = vaddvq_u32(norm) as f32;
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

/// Adds the products of 16 query bytes `q` and vector bytes `x` to `dot` and, for cosine, the
/// squares of `x` to `norm`.
#[inline(always)]
unsafe fn accumulate<S: BytesSimilarity>(
    dot: &mut uint32x4_t,
    norm: &mut uint32x4_t,
    q: uint8x16_t,
    x: uint8x16_t,
) {
    unsafe {
        let (x_low, x_high) = (vget_low_u8(x), vget_high_u8(x));
        *dot = vpadalq_u16(*dot, vmull_u8(vget_low_u8(q), x_low));
        *dot = vpadalq_u16(*dot, vmull_u8(vget_high_u8(q), x_high));
        if S::NORMS {
            *norm = vpadalq_u16(*norm, vmull_u8(x_low, x_low));
            *norm = vpadalq_u16(*norm, vmull_u8(x_high, x_high));
        }
    }
}

/// The sum of squares of `vector`, as `neon_cosine_similarity_bytes` computes it for its first
/// vector.
#[inline]
unsafe fn norm(vector: &[u8]) -> f32 {
    unsafe {
        let n = vector.len();
        let steps = n - n % STEP;
        let p = vector.as_ptr();
        let mut sum = vdupq_n_u32(0);
        let mut i = 0;
        while i < steps {
            let x = vld1q_u8(p.add(i));
            let (low, high) = (vget_low_u8(x), vget_high_u8(x));
            sum = vpadalq_u16(sum, vmull_u8(low, low));
            sum = vpadalq_u16(sum, vmull_u8(high, high));
            i += STEP;
        }
        let mut norm = vaddvq_u32(sum) as f32;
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

/// ARMv8.2-A `udot` (`dotprod`) counterpart of [`similarity_bytes_blocked_neon`]: accumulates
/// each 256-byte block with four independent `vdotq_u32` chains (64 bytes per inner step),
/// producing bit-for-bit identical scores.
///
/// # Safety
/// The CPU must support `neon` and `dotprod`. `query` has at least [`BLOCK`] values, every
/// vector as many as `query`, `scores` one slot per vector, and there are at most [`MAX_PASS`]
/// vectors.
#[target_feature(enable = "neon,dotprod")]
pub(super) unsafe fn similarity_bytes_blocked_neon_udot<S: BytesSimilarity>(
    query: &[u8],
    vectors: &[&[u8]],
    scores: &mut [ScoreType],
) {
    const { assert!(BLOCK.is_multiple_of(4 * STEP)) };
    debug_assert!(query.len() >= BLOCK && vectors.len() <= MAX_PASS);
    debug_assert_eq!(vectors.len(), scores.len());

    unsafe {
        let n = query.len();
        let blocked = n - n % BLOCK;
        let tail_lines = lines_in_tail::<u8>(n - blocked);
        let q = query.as_ptr();
        let mut dot_slots = [const { MaybeUninit::uninit() }; MAX_PASS];
        let mut norm_slots = [const { MaybeUninit::uninit() }; MAX_PASS];
        let dots = pass_sums(&mut dot_slots, vectors.len(), vdupq_n_u32(0));
        let norms = pass_sums(&mut norm_slots, vectors.len(), vdupq_n_u32(0));

        let mut b = 0;
        while b < blocked {
            let mut query_block = [vdupq_n_u8(0); BLOCK / STEP];
            for (k, reg) in query_block.iter_mut().enumerate() {
                *reg = vld1q_u8(q.add(b + k * STEP));
            }
            let has_next = b + BLOCK < blocked;
            let has_tail = !has_next && blocked < n;
            for (vector, (dot, norm)) in vectors.iter().zip(dots.iter_mut().zip(norms.iter_mut())) {
                let p = vector.as_ptr().add(b);
                if has_next {
                    prefetch_block(p.add(BLOCK));
                } else if has_tail {
                    prefetch_tail(p.add(BLOCK), vector.as_ptr().add(n), tail_lines);
                }
                let (mut d0, mut d1, mut d2, mut d3) =
                    (*dot, vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0));
                let (mut n0, mut n1, mut n2, mut n3) =
                    (*norm, vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0));
                let mut k = 0;
                while k < BLOCK / STEP {
                    let x0 = vld1q_u8(p.add(k * STEP));
                    let x1 = vld1q_u8(p.add((k + 1) * STEP));
                    let x2 = vld1q_u8(p.add((k + 2) * STEP));
                    let x3 = vld1q_u8(p.add((k + 3) * STEP));
                    d0 = vdotq_u32(d0, query_block[k], x0);
                    d1 = vdotq_u32(d1, query_block[k + 1], x1);
                    d2 = vdotq_u32(d2, query_block[k + 2], x2);
                    d3 = vdotq_u32(d3, query_block[k + 3], x3);
                    if S::NORMS {
                        n0 = vdotq_u32(n0, x0, x0);
                        n1 = vdotq_u32(n1, x1, x1);
                        n2 = vdotq_u32(n2, x2, x2);
                        n3 = vdotq_u32(n3, x3, x3);
                    }
                    k += 4;
                }
                *dot = vaddq_u32(vaddq_u32(d0, d1), vaddq_u32(d2, d3));
                if S::NORMS {
                    *norm = vaddq_u32(vaddq_u32(n0, n1), vaddq_u32(n2, n3));
                }
            }
            b += BLOCK;
        }

        let query_norm = if S::NORMS { norm_udot(query) } else { 0.0 };
        let steps = n - n % STEP;
        for (((score, vector), &dot), &norm) in scores
            .iter_mut()
            .zip(vectors)
            .zip(dots.iter())
            .zip(norms.iter())
        {
            let p = vector.as_ptr();
            let (mut dot, mut norm) = (dot, norm);
            let mut i = blocked;
            while i < steps {
                let qv = vld1q_u8(q.add(i));
                let xv = vld1q_u8(p.add(i));
                dot = vdotq_u32(dot, qv, xv);
                if S::NORMS {
                    norm = vdotq_u32(norm, xv, xv);
                }
                i += STEP;
            }
            let mut dot_product = vaddvq_u32(dot) as f32;
            let mut vector_norm = vaddvq_u32(norm) as f32;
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

/// The sum of squares of `vector` via `vdotq_u32`, bit-equal to [`norm`].
#[inline]
#[target_feature(enable = "neon,dotprod")]
unsafe fn norm_udot(vector: &[u8]) -> f32 {
    unsafe {
        let n = vector.len();
        let p = vector.as_ptr();
        let (mut s0, mut s1, mut s2, mut s3) = (
            vdupq_n_u32(0),
            vdupq_n_u32(0),
            vdupq_n_u32(0),
            vdupq_n_u32(0),
        );
        let mut i = 0;
        while i + 4 * STEP <= n {
            let x0 = vld1q_u8(p.add(i));
            let x1 = vld1q_u8(p.add(i + STEP));
            let x2 = vld1q_u8(p.add(i + 2 * STEP));
            let x3 = vld1q_u8(p.add(i + 3 * STEP));
            s0 = vdotq_u32(s0, x0, x0);
            s1 = vdotq_u32(s1, x1, x1);
            s2 = vdotq_u32(s2, x2, x2);
            s3 = vdotq_u32(s3, x3, x3);
            i += 4 * STEP;
        }
        while i + STEP <= n {
            let x0 = vld1q_u8(p.add(i));
            s0 = vdotq_u32(s0, x0, x0);
            i += STEP;
        }
        let mut norm = vaddvq_u32(vaddq_u32(vaddq_u32(s0, s1), vaddq_u32(s2, s3))) as f32;
        if i < n {
            let rest: i32 = vector[i..]
                .iter()
                .map(|&x| i32::from(x) * i32::from(x))
                .sum();
            norm += rest as f32;
        }
        norm
    }
}
