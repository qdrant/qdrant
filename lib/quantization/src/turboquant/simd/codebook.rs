//! Fused single-pass SIMD and branchless scalar encoders for the Lloyd-Max
//! codebook widths (1, 1.5, 2, and 4 bits), see `TurboQuantizer::finish_codebook`.
//!
//! Replaces the two-pass `compute_centroid_norm` + `pack_vector` path (two
//! `partition_point` binary searches per coordinate plus bit-by-bit `BitWriter`
//! packing) with a single branchless pass that:
//!
//! * casts each `f64` to `f32` and counts strictly-exceeded decision boundaries
//!   (`∑_j [(val as f32) > b_j]`), which is bit-identical to
//!   `boundaries.partition_point(|&b| (val as f32) > b)` for every `f64`
//!   including `±0.0`, subnormals, `±inf`, exact boundaries, and `NaN`;
//! * packs 8 (1-bit), 4 (2-bit), or 2 (4-bit) LSB-first codes directly into
//!   output bytes with no per-element branches;
//! * accumulates exact integer symmetric-centroid counts (`|c_k| = |c_{N-1-k}|`)
//!   and evaluates `Σ count[k] · c_k²` once at the end, so every backend (AVX2
//!   and scalar) produces bit-identical packed codes and centroid norms.

use crate::turboquant::TQBits;
use crate::turboquant::lloyd_max::{
    CENTROIDS_1BIT, CENTROIDS_1BIT_BOUNDARIES, CENTROIDS_2BIT, CENTROIDS_2BIT_BOUNDARIES,
    CENTROIDS_4BIT, CENTROIDS_4BIT_BOUNDARIES,
};

const fn verify_symmetric<const N: usize>(centroids: &[f32; N]) {
    let mut i = 0;
    while i < N / 2 {
        assert!(
            centroids[i].to_bits() == (-centroids[N - 1 - i]).to_bits(),
            "Lloyd-Max centroids must be odd-symmetric around 0",
        );
        i += 1;
    }
}

const fn verify_strictly_sorted<const B: usize>(boundaries: &[f32; B]) {
    let mut i = 0;
    while i < B {
        assert!(boundaries[i].is_finite(), "boundary must be finite");
        if i + 1 < B {
            assert!(
                boundaries[i] < boundaries[i + 1],
                "boundaries must be strictly ascending",
            );
        }
        i += 1;
    }
}

/// Squared magnitude of both 1-bit centroids (`(-c)² == c²`).
const SQ_1BIT: f64 = {
    verify_symmetric(&CENTROIDS_1BIT);
    verify_strictly_sorted(&CENTROIDS_1BIT_BOUNDARIES);
    let c = CENTROIDS_1BIT[0] as f64;
    c * c
};

/// Squared magnitudes of the 2-bit symmetric centroid pairs:
/// `[0]` = outer `{0, 3}`, `[1]` = inner `{1, 2}`.
const SQ_2BIT: [f64; 2] = {
    verify_symmetric(&CENTROIDS_2BIT);
    verify_strictly_sorted(&CENTROIDS_2BIT_BOUNDARIES);
    let c0 = CENTROIDS_2BIT[0] as f64;
    let c1 = CENTROIDS_2BIT[1] as f64;
    [c0 * c0, c1 * c1]
};

/// Squared magnitudes of the 4-bit symmetric centroid pairs:
/// `SQ_4BIT[k]` is `CENTROIDS_4BIT[k]² == CENTROIDS_4BIT[15 - k]²` for `k < 8`.
const SQ_4BIT: [f64; 8] = {
    verify_symmetric(&CENTROIDS_4BIT);
    verify_strictly_sorted(&CENTROIDS_4BIT_BOUNDARIES);
    let mut sq = [0.0; 8];
    let mut k = 0;
    while k < 8 {
        let c = CENTROIDS_4BIT[k] as f64;
        sq[k] = c * c;
        k += 1;
    }
    sq
};

/// The Lloyd-Max codebook bit-widths handled by [`CodebookBackend`].
/// `TQBits::Bits1_5` uses the 1-bit codebook with 1.5x padded dimension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodebookWidth {
    Bits1,
    Bits2,
    Bits4,
}

impl CodebookWidth {
    pub(crate) fn of(bits: TQBits) -> Option<Self> {
        match bits {
            TQBits::Bits1 | TQBits::Bits1_5 => Some(CodebookWidth::Bits1),
            TQBits::Bits2 => Some(CodebookWidth::Bits2),
            TQBits::Bits4 => Some(CodebookWidth::Bits4),
            TQBits::Bits8 | TQBits::Bits16 => None,
        }
    }

    /// Codes packed per output byte.
    pub(crate) fn per_byte(self) -> usize {
        match self {
            CodebookWidth::Bits1 => 8,
            CodebookWidth::Bits2 => 4,
            CodebookWidth::Bits4 => 2,
        }
    }

    /// Number of packed code bytes for `padded_dim` coordinates.
    pub(crate) fn code_bytes(self, padded_dim: usize) -> usize {
        debug_assert!(padded_dim.is_multiple_of(self.per_byte()));
        padded_dim / self.per_byte()
    }
}

/// Statistics accumulated during [`CodebookBackend::encode`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct CodebookStats {
    /// Sum of squared quantized centroids `Σ c_i²` (`0.0` when `need_centroid_sq` is `false`).
    pub centroid_sq_sum: f64,
    /// Sum of squared input coordinates `Σ buf[i]²` (`0.0` when `need_input_sq` is `false`).
    pub input_sq_sum: f64,
}

/// Encoder backend for Lloyd-Max codebook widths. Holding `Avx2` proves CPU
/// support so its methods are safe to call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodebookBackend {
    #[cfg(target_arch = "x86_64")]
    Avx2,
    Scalar,
}

impl CodebookBackend {
    pub(crate) fn detect() -> Self {
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("avx2") {
            return CodebookBackend::Avx2;
        }
        CodebookBackend::Scalar
    }

    /// Quantize `buf` using `width`'s Lloyd-Max decision boundaries and write
    /// the LSB-first packed codes into `out`.
    ///
    /// # Panics
    ///
    /// Panics if `buf.len()` is not a multiple of `width.per_byte()`, or if
    /// `out.len() != width.code_bytes(buf.len())`.
    pub(crate) fn encode(
        self,
        width: CodebookWidth,
        buf: &[f64],
        need_centroid_sq: bool,
        need_input_sq: bool,
        out: &mut [u8],
    ) -> CodebookStats {
        assert!(
            buf.len().is_multiple_of(width.per_byte()),
            "buf.len() ({}) must be a multiple of {}",
            buf.len(),
            width.per_byte(),
        );
        assert_eq!(out.len(), width.code_bytes(buf.len()));

        match (self, need_centroid_sq, need_input_sq) {
            #[cfg(target_arch = "x86_64")]
            (CodebookBackend::Avx2, false, false) => unsafe {
                x86::encode::<false, false>(width, buf, out)
            },
            #[cfg(target_arch = "x86_64")]
            (CodebookBackend::Avx2, true, false) => unsafe {
                x86::encode::<true, false>(width, buf, out)
            },
            #[cfg(target_arch = "x86_64")]
            (CodebookBackend::Avx2, false, true) => unsafe {
                x86::encode::<false, true>(width, buf, out)
            },
            #[cfg(target_arch = "x86_64")]
            (CodebookBackend::Avx2, true, true) => unsafe {
                x86::encode::<true, true>(width, buf, out)
            },
            (CodebookBackend::Scalar, false, false) => {
                scalar::encode::<false, false>(width, buf, out)
            }
            (CodebookBackend::Scalar, true, false) => {
                scalar::encode::<true, false>(width, buf, out)
            }
            (CodebookBackend::Scalar, false, true) => {
                scalar::encode::<false, true>(width, buf, out)
            }
            (CodebookBackend::Scalar, true, true) => scalar::encode::<true, true>(width, buf, out),
        }
    }
}

/// Computes `Σ (centroids[code_i] / scale[i] - shift[i])²` directly from
/// already-packed codes for TQ+ (`ErrorCorrection`), avoiding a second
/// quantization pass over `buf`.
pub(crate) fn centroid_sq_sum_with_ec(
    width: CodebookWidth,
    codes: &[u8],
    shift: &[f32],
    scale: &[f32],
) -> f64 {
    let dim = codes.len() * width.per_byte();
    debug_assert_eq!(shift.len(), dim);
    debug_assert_eq!(scale.len(), dim);

    let mut sq_sum = 0.0_f64;
    match width {
        CodebookWidth::Bits1 => {
            for (byte_idx, &byte) in codes.iter().enumerate() {
                let base = byte_idx * 8;
                for bit in 0..8 {
                    let idx = ((byte >> bit) & 1) as usize;
                    let i = base + bit;
                    let c = f64::from(CENTROIDS_1BIT[idx]);
                    let c_reverted = c / f64::from(scale[i]) - f64::from(shift[i]);
                    sq_sum += c_reverted * c_reverted;
                }
            }
        }
        CodebookWidth::Bits2 => {
            for (byte_idx, &byte) in codes.iter().enumerate() {
                let base = byte_idx * 4;
                for lane in 0..4 {
                    let idx = ((byte >> (2 * lane)) & 0x3) as usize;
                    let i = base + lane;
                    let c = f64::from(CENTROIDS_2BIT[idx]);
                    let c_reverted = c / f64::from(scale[i]) - f64::from(shift[i]);
                    sq_sum += c_reverted * c_reverted;
                }
            }
        }
        CodebookWidth::Bits4 => {
            for (byte_idx, &byte) in codes.iter().enumerate() {
                let base = byte_idx * 2;
                let idx0 = (byte & 0xF) as usize;
                let idx1 = (byte >> 4) as usize;
                let c0 = f64::from(CENTROIDS_4BIT[idx0]) / f64::from(scale[base])
                    - f64::from(shift[base]);
                let c1 = f64::from(CENTROIDS_4BIT[idx1]) / f64::from(scale[base + 1])
                    - f64::from(shift[base + 1]);
                sq_sum += c0 * c0;
                sq_sum += c1 * c1;
            }
        }
    }
    sq_sum
}

mod scalar {
    use super::{
        CENTROIDS_1BIT_BOUNDARIES, CENTROIDS_2BIT_BOUNDARIES, CENTROIDS_4BIT_BOUNDARIES,
        CodebookStats, CodebookWidth, SQ_1BIT, SQ_2BIT, SQ_4BIT,
    };

    #[inline]
    pub(super) fn quantize_1bit(val: f64) -> u8 {
        u8::from((val as f32) > CENTROIDS_1BIT_BOUNDARIES[0])
    }

    #[inline]
    pub(super) fn quantize_2bit(val: f64) -> u8 {
        let x = val as f32;
        u8::from(x > CENTROIDS_2BIT_BOUNDARIES[0])
            + u8::from(x > CENTROIDS_2BIT_BOUNDARIES[1])
            + u8::from(x > CENTROIDS_2BIT_BOUNDARIES[2])
    }

    #[inline]
    pub(super) fn quantize_4bit(val: f64) -> u8 {
        let x = val as f32;
        let b = &CENTROIDS_4BIT_BOUNDARIES;
        let s0 = u8::from(x > b[0]) + u8::from(x > b[1]) + u8::from(x > b[2]) + u8::from(x > b[3]);
        let s1 = u8::from(x > b[4]) + u8::from(x > b[5]) + u8::from(x > b[6]) + u8::from(x > b[7]);
        let s2 =
            u8::from(x > b[8]) + u8::from(x > b[9]) + u8::from(x > b[10]) + u8::from(x > b[11]);
        let s3 = u8::from(x > b[12]) + u8::from(x > b[13]) + u8::from(x > b[14]);
        (s0 + s1) + (s2 + s3)
    }

    pub(super) fn encode<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        width: CodebookWidth,
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        match width {
            CodebookWidth::Bits1 => encode_1bit::<CENTROID_SQ, INPUT_SQ>(buf, out),
            CodebookWidth::Bits2 => encode_2bit::<CENTROID_SQ, INPUT_SQ>(buf, out),
            CodebookWidth::Bits4 => encode_4bit::<CENTROID_SQ, INPUT_SQ>(buf, out),
        }
    }

    fn encode_1bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let mut input_sq_sum = 0.0_f64;
        for (chunk, dst) in buf.as_chunks::<8>().0.iter().zip(out.iter_mut()) {
            if INPUT_SQ {
                for &v in chunk {
                    input_sq_sum += v * v;
                }
            }
            *dst = quantize_1bit(chunk[0])
                | (quantize_1bit(chunk[1]) << 1)
                | (quantize_1bit(chunk[2]) << 2)
                | (quantize_1bit(chunk[3]) << 3)
                | (quantize_1bit(chunk[4]) << 4)
                | (quantize_1bit(chunk[5]) << 5)
                | (quantize_1bit(chunk[6]) << 6)
                | (quantize_1bit(chunk[7]) << 7);
        }
        let centroid_sq_sum = if CENTROID_SQ {
            (buf.len() as f64) * SQ_1BIT
        } else {
            0.0
        };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }

    pub(super) fn encode_2bit_tail<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
        inner_count: &mut usize,
        input_sq_sum: &mut f64,
    ) {
        for (chunk, dst) in buf.as_chunks::<4>().0.iter().zip(out.iter_mut()) {
            if INPUT_SQ {
                for &v in chunk {
                    *input_sq_sum += v * v;
                }
            }
            let q0 = quantize_2bit(chunk[0]);
            let q1 = quantize_2bit(chunk[1]);
            let q2 = quantize_2bit(chunk[2]);
            let q3 = quantize_2bit(chunk[3]);
            *dst = q0 | (q1 << 2) | (q2 << 4) | (q3 << 6);
            if CENTROID_SQ {
                // Codes 1 and 2 are the inner centroids; 0 and 3 are outer.
                *inner_count += usize::from(q0 == 1 || q0 == 2)
                    + usize::from(q1 == 1 || q1 == 2)
                    + usize::from(q2 == 1 || q2 == 2)
                    + usize::from(q3 == 1 || q3 == 2);
            }
        }
    }

    fn encode_2bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let mut inner_count = 0usize;
        let mut input_sq_sum = 0.0_f64;
        encode_2bit_tail::<CENTROID_SQ, INPUT_SQ>(buf, out, &mut inner_count, &mut input_sq_sum);
        let centroid_sq_sum = if CENTROID_SQ {
            let outer_count = buf.len() - inner_count;
            (outer_count as f64) * SQ_2BIT[0] + (inner_count as f64) * SQ_2BIT[1]
        } else {
            0.0
        };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }

    pub(super) fn encode_4bit_tail<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
        counts: &mut [usize; 7],
        input_sq_sum: &mut f64,
    ) {
        for (chunk, dst) in buf.as_chunks::<2>().0.iter().zip(out.iter_mut()) {
            if INPUT_SQ {
                *input_sq_sum += chunk[0] * chunk[0];
                *input_sq_sum += chunk[1] * chunk[1];
            }
            let q0 = quantize_4bit(chunk[0]);
            let q1 = quantize_4bit(chunk[1]);
            *dst = q0 | (q1 << 4);
            if CENTROID_SQ {
                let s0 = usize::from(q0.min(15 - q0));
                let s1 = usize::from(q1.min(15 - q1));
                if s0 < 7 {
                    counts[s0] += 1;
                }
                if s1 < 7 {
                    counts[s1] += 1;
                }
            }
        }
    }

    fn encode_4bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let mut counts = [0usize; 7];
        let mut input_sq_sum = 0.0_f64;
        encode_4bit_tail::<CENTROID_SQ, INPUT_SQ>(buf, out, &mut counts, &mut input_sq_sum);
        let centroid_sq_sum = if CENTROID_SQ {
            finalize_4bit_sq_sum(buf.len(), &counts)
        } else {
            0.0
        };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }

    #[inline]
    pub(super) fn finalize_4bit_sq_sum(total: usize, counts: &[usize; 7]) -> f64 {
        let counted: usize = counts.iter().sum();
        let mut sq_sum = 0.0_f64;
        for k in 0..7 {
            sq_sum += (counts[k] as f64) * SQ_4BIT[k];
        }
        sq_sum += ((total - counted) as f64) * SQ_4BIT[7];
        sq_sum
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use core::arch::x86_64::*;

    use super::scalar;
    use super::{
        CENTROIDS_1BIT_BOUNDARIES, CENTROIDS_2BIT_BOUNDARIES, CENTROIDS_4BIT_BOUNDARIES,
        CodebookStats, CodebookWidth, SQ_1BIT, SQ_2BIT,
    };

    /// # Safety
    /// CPU must support AVX and AVX2; `buf.len()` must be a multiple of
    /// `width.per_byte()` and `out.len() == width.code_bytes(buf.len())`.
    #[target_feature(enable = "avx,avx2")]
    pub(super) unsafe fn encode<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        width: CodebookWidth,
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        match width {
            CodebookWidth::Bits1 => unsafe { encode_1bit::<CENTROID_SQ, INPUT_SQ>(buf, out) },
            CodebookWidth::Bits2 => unsafe { encode_2bit::<CENTROID_SQ, INPUT_SQ>(buf, out) },
            CodebookWidth::Bits4 => unsafe { encode_4bit::<CENTROID_SQ, INPUT_SQ>(buf, out) },
        }
    }

    /// Loads 8 `f64` values from `p`, optionally accumulates `Σ x²` into
    /// `input_sq`, and converts them to 8 `f32` lanes in exact order.
    ///
    /// # Safety
    /// `p .. p + 8` must be valid for reads; CPU must support AVX and AVX2.
    #[inline]
    #[target_feature(enable = "avx,avx2")]
    unsafe fn load8_f64_as_f32<const INPUT_SQ: bool>(
        p: *const f64,
        input_sq: &mut __m256d,
    ) -> __m256 {
        // SAFETY: caller guarantees 8 readable f64 values at `p`.
        let (d0, d1) = unsafe { (_mm256_loadu_pd(p), _mm256_loadu_pd(p.add(4))) };
        if INPUT_SQ {
            *input_sq = _mm256_add_pd(*input_sq, _mm256_mul_pd(d0, d0));
            *input_sq = _mm256_add_pd(*input_sq, _mm256_mul_pd(d1, d1));
        }
        let lo = _mm256_cvtpd_ps(d0);
        let hi = _mm256_cvtpd_ps(d1);
        _mm256_insertf128_ps::<1>(_mm256_castps128_ps256(lo), hi)
    }

    #[inline]
    #[target_feature(enable = "avx,avx2")]
    fn hsum_f64(v: __m256d) -> f64 {
        let mut lanes = [0.0_f64; 4];
        // SAFETY: `lanes` holds 4 f64 values.
        unsafe { _mm256_storeu_pd(lanes.as_mut_ptr(), v) };
        lanes.iter().sum()
    }

    /// Packs two 8-lane `i32` code vectors (`[q0..q7]` and `[q8..q15]`, each
    /// lane in `0..=15`) into 16 `u8` lanes in exact element order `[q0..q15]`.
    #[inline]
    #[target_feature(enable = "avx,avx2")]
    fn pack16_i32_to_u8(idx0: __m256i, idx1: __m256i) -> __m128i {
        // `_mm256_packus_epi32` interleaves per 128-bit lane:
        //   lo128 = [q0..q3, q8..q11], hi128 = [q4..q7, q12..q15].
        // Permuting qwords with 0xD8 (`[0, 2, 1, 3]`) restores linear order.
        let packed16 = _mm256_permute4x64_epi64::<0xD8>(_mm256_packus_epi32(idx0, idx1));
        _mm_packus_epi16(
            _mm256_castsi256_si128(packed16),
            _mm256_extracti128_si256::<1>(packed16),
        )
    }

    /// # Safety
    /// CPU must support AVX and AVX2; `buf.len() % 8 == 0` and
    /// `out.len() == buf.len() / 8`.
    #[target_feature(enable = "avx,avx2")]
    unsafe fn encode_1bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let b0 = _mm256_set1_ps(CENTROIDS_1BIT_BOUNDARIES[0]);
        let mut input_sq = _mm256_setzero_pd();
        let blocks32 = buf.len() / 32;
        for b in 0..blocks32 {
            let at = b * 32;
            // SAFETY: `at + 32 <= buf.len()` and `4 * b + 4 <= out.len()`.
            unsafe {
                let p = buf.as_ptr().add(at);
                let x0 = load8_f64_as_f32::<INPUT_SQ>(p, &mut input_sq);
                let x1 = load8_f64_as_f32::<INPUT_SQ>(p.add(8), &mut input_sq);
                let x2 = load8_f64_as_f32::<INPUT_SQ>(p.add(16), &mut input_sq);
                let x3 = load8_f64_as_f32::<INPUT_SQ>(p.add(24), &mut input_sq);

                let m0 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(x0, b0)) as u32;
                let m1 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(x1, b0)) as u32;
                let m2 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(x2, b0)) as u32;
                let m3 = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(x3, b0)) as u32;
                let packed = m0 | (m1 << 8) | (m2 << 16) | (m3 << 24);
                out[4 * b..4 * b + 4].copy_from_slice(&packed.to_le_bytes());
            }
        }
        let mut at = blocks32 * 32;
        while at < buf.len() {
            // SAFETY: `buf.len() % 8 == 0`, so `at + 8 <= buf.len()`.
            unsafe {
                let x = load8_f64_as_f32::<INPUT_SQ>(buf.as_ptr().add(at), &mut input_sq);
                out[at / 8] = _mm256_movemask_ps(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b0)) as u8;
            }
            at += 8;
        }
        let centroid_sq_sum = if CENTROID_SQ {
            (buf.len() as f64) * SQ_1BIT
        } else {
            0.0
        };
        let input_sq_sum = if INPUT_SQ { hsum_f64(input_sq) } else { 0.0 };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }

    #[inline]
    #[target_feature(enable = "avx,avx2")]
    fn quantize8_2bit<const CENTROID_SQ: bool>(
        x: __m256,
        vb0: __m256,
        vb1: __m256,
        vb2: __m256,
    ) -> (__m256i, u32) {
        let c0 = _mm256_cmp_ps::<_CMP_GT_OQ>(x, vb0);
        let c1 = _mm256_cmp_ps::<_CMP_GT_OQ>(x, vb1);
        let c2 = _mm256_cmp_ps::<_CMP_GT_OQ>(x, vb2);
        let sum = _mm256_add_epi32(
            _mm256_add_epi32(_mm256_castps_si256(c0), _mm256_castps_si256(c1)),
            _mm256_castps_si256(c2),
        );
        let idx = _mm256_sub_epi32(_mm256_setzero_si256(), sum);
        // Inner centroids are `{1, 2}`: `x > b0 && !(x > b2)`, i.e. `c0 & !c2`.
        let inner = if CENTROID_SQ {
            (_mm256_movemask_ps(_mm256_andnot_ps(c2, c0)) as u32).count_ones()
        } else {
            0
        };
        (idx, inner)
    }

    /// # Safety
    /// CPU must support AVX and AVX2; `buf.len() % 4 == 0` and
    /// `out.len() == buf.len() / 4`.
    #[target_feature(enable = "avx,avx2")]
    unsafe fn encode_2bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let vb0 = _mm256_set1_ps(CENTROIDS_2BIT_BOUNDARIES[0]);
        let vb1 = _mm256_set1_ps(CENTROIDS_2BIT_BOUNDARIES[1]);
        let vb2 = _mm256_set1_ps(CENTROIDS_2BIT_BOUNDARIES[2]);
        let w_pair = _mm_set1_epi16(0x0401);
        let w_quad = _mm_set1_epi32(0x0010_0001);
        let shuf = _mm_setr_epi8(0, 4, 8, 12, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1);

        let mut inner_count = 0usize;
        let mut input_sq = _mm256_setzero_pd();
        let blocks16 = buf.len() / 16;
        for b in 0..blocks16 {
            let at = b * 16;
            // SAFETY: `at + 16 <= buf.len()` and `4 * b + 4 <= out.len()`.
            unsafe {
                let p = buf.as_ptr().add(at);
                let x0 = load8_f64_as_f32::<INPUT_SQ>(p, &mut input_sq);
                let x1 = load8_f64_as_f32::<INPUT_SQ>(p.add(8), &mut input_sq);
                let (idx0, in0) = quantize8_2bit::<CENTROID_SQ>(x0, vb0, vb1, vb2);
                let (idx1, in1) = quantize8_2bit::<CENTROID_SQ>(x1, vb0, vb1, vb2);
                if CENTROID_SQ {
                    inner_count += (in0 + in1) as usize;
                }
                let bytes = pack16_i32_to_u8(idx0, idx1);
                let m1 = _mm_maddubs_epi16(bytes, w_pair);
                let m2 = _mm_madd_epi16(m1, w_quad);
                let packed = _mm_cvtsi128_si32(_mm_shuffle_epi8(m2, shuf));
                out[4 * b..4 * b + 4].copy_from_slice(&packed.to_le_bytes());
            }
        }

        let done = blocks16 * 16;
        let mut input_sq_sum = if INPUT_SQ { hsum_f64(input_sq) } else { 0.0 };
        if done < buf.len() {
            scalar::encode_2bit_tail::<CENTROID_SQ, INPUT_SQ>(
                &buf[done..],
                &mut out[done / 4..],
                &mut inner_count,
                &mut input_sq_sum,
            );
        }

        let centroid_sq_sum = if CENTROID_SQ {
            let outer_count = buf.len() - inner_count;
            (outer_count as f64) * SQ_2BIT[0] + (inner_count as f64) * SQ_2BIT[1]
        } else {
            0.0
        };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }

    #[inline]
    #[target_feature(enable = "avx,avx2")]
    fn quantize8_4bit(x: __m256, b: &[__m256; 15]) -> __m256i {
        let c0 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[0]));
        let c1 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[1]));
        let c2 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[2]));
        let c3 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[3]));
        let s0 = _mm256_add_epi32(_mm256_add_epi32(c0, c1), _mm256_add_epi32(c2, c3));

        let c4 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[4]));
        let c5 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[5]));
        let c6 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[6]));
        let c7 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[7]));
        let s1 = _mm256_add_epi32(_mm256_add_epi32(c4, c5), _mm256_add_epi32(c6, c7));

        let c8 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[8]));
        let c9 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[9]));
        let c10 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[10]));
        let c11 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[11]));
        let s2 = _mm256_add_epi32(_mm256_add_epi32(c8, c9), _mm256_add_epi32(c10, c11));

        let c12 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[12]));
        let c13 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[13]));
        let c14 = _mm256_castps_si256(_mm256_cmp_ps::<_CMP_GT_OQ>(x, b[14]));
        let s3 = _mm256_add_epi32(_mm256_add_epi32(c12, c13), c14);

        let neg_idx = _mm256_add_epi32(_mm256_add_epi32(s0, s1), _mm256_add_epi32(s2, s3));
        _mm256_sub_epi32(_mm256_setzero_si256(), neg_idx)
    }

    /// # Safety
    /// CPU must support AVX and AVX2; `buf.len() % 2 == 0` and
    /// `out.len() == buf.len() / 2`.
    #[target_feature(enable = "avx,avx2")]
    unsafe fn encode_4bit<const CENTROID_SQ: bool, const INPUT_SQ: bool>(
        buf: &[f64],
        out: &mut [u8],
    ) -> CodebookStats {
        let boundaries: [__m256; 15] =
            std::array::from_fn(|j| _mm256_set1_ps(CENTROIDS_4BIT_BOUNDARIES[j]));
        let w_nibble = _mm256_set1_epi16(0x1001);
        let fifteen = _mm256_set1_epi8(15);
        let bin_keys: [__m256i; 7] = std::array::from_fn(|k| _mm256_set1_epi8(k as i8));

        let mut counts = [0usize; 7];
        let mut input_sq = _mm256_setzero_pd();
        let blocks32 = buf.len() / 32;
        for b in 0..blocks32 {
            let at = b * 32;
            // SAFETY: `at + 32 <= buf.len()` and `16 * b + 16 <= out.len()`.
            unsafe {
                let p = buf.as_ptr().add(at);
                let x0 = load8_f64_as_f32::<INPUT_SQ>(p, &mut input_sq);
                let x1 = load8_f64_as_f32::<INPUT_SQ>(p.add(8), &mut input_sq);
                let x2 = load8_f64_as_f32::<INPUT_SQ>(p.add(16), &mut input_sq);
                let x3 = load8_f64_as_f32::<INPUT_SQ>(p.add(24), &mut input_sq);

                let idx0 = quantize8_4bit(x0, &boundaries);
                let idx1 = quantize8_4bit(x1, &boundaries);
                let idx2 = quantize8_4bit(x2, &boundaries);
                let idx3 = quantize8_4bit(x3, &boundaries);

                let lo16 = pack16_i32_to_u8(idx0, idx1);
                let hi16 = pack16_i32_to_u8(idx2, idx3);
                let u8x32 = _mm256_set_m128i(hi16, lo16);

                let nibbles = _mm256_maddubs_epi16(u8x32, w_nibble);
                let packed = _mm_packus_epi16(
                    _mm256_castsi256_si128(nibbles),
                    _mm256_extracti128_si256::<1>(nibbles),
                );
                _mm_storeu_si128(out.as_mut_ptr().add(16 * b).cast::<__m128i>(), packed);

                if CENTROID_SQ {
                    let sym = _mm256_min_epu8(u8x32, _mm256_sub_epi8(fifteen, u8x32));
                    for k in 0..7 {
                        let eq = _mm256_cmpeq_epi8(sym, bin_keys[k]);
                        counts[k] += (_mm256_movemask_epi8(eq) as u32).count_ones() as usize;
                    }
                }
            }
        }

        let done = blocks32 * 32;
        let mut input_sq_sum = if INPUT_SQ { hsum_f64(input_sq) } else { 0.0 };
        if done < buf.len() {
            scalar::encode_4bit_tail::<CENTROID_SQ, INPUT_SQ>(
                &buf[done..],
                &mut out[done / 2..],
                &mut counts,
                &mut input_sq_sum,
            );
        }

        let centroid_sq_sum = if CENTROID_SQ {
            scalar::finalize_4bit_sq_sum(buf.len(), &counts)
        } else {
            0.0
        };
        CodebookStats {
            centroid_sq_sum,
            input_sq_sum,
        }
    }
}
