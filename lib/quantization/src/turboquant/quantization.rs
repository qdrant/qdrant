use num_traits::AsPrimitive;

use crate::DistanceType;
use crate::turboquant::angular::AngularCorrection;
use crate::turboquant::encoding::TqVectorExtras;
use crate::turboquant::rotation::HadamardRotation;
use crate::turboquant::simd::codebook::{CodebookBackend, CodebookWidth, centroid_sq_sum_with_ec};
use crate::turboquant::simd::grid::{GridSimd, GridWidth, WriteBack};
use crate::turboquant::simd::{
    BlockedFactors, CODEBOOK_SCALE_SQ_2BIT, CODEBOOK_SCALE_SQ_4BIT, FoldedBits, FoldedQuery,
    Query1bitSimd, Query1bitWideSimd, Query2bitSimd, Query4bitSimd, Query8bitSimd, Query16bitSimd,
    score_1bit_internal, score_2bit_internal, score_2bit_internal_folded, score_4bit_internal,
    score_4bit_internal_folded, score_8bit_internal, score_16bit_internal,
};
use crate::turboquant::{
    AsymmetricQueryTQ, EncodedQueryTQ, EncodedQueryTQData, EncodedQueryTQForm, StoredQueryTQ,
    TQBits, TQMode, TQRotation,
};

/// Quantize vectors using TurboQuant.
pub struct TurboQuantizer {
    rotation: HadamardRotation,
    pub(super) bits: TQBits,
    pub(super) mode: TQMode,
    pub(super) distance: DistanceType,
    pub(crate) padded_dim: usize,
    pub(super) error_correction: Option<ErrorCorrection>,
    /// TQ+ 2 and 4 bits on CPUs with block-order kernels: `ErrorCorrection::d_prime_q15` in
    /// block order, for [`Self::stored_query`] and the symmetric scores
    folded_factors: Option<BlockedFactors>,
    /// TQ+ 1 and 1.5 bits for Euclid: how the symmetric scores come from the sign scores
    pub(super) angular: Option<AngularCorrection>,
}

/// TQ+ per-coordinate shift+scale: pulls each rotated, length-rescaled
/// coordinate onto the Lloyd-Max codebook's N(0, 1) grid before quantization.
///
/// `apply` maps `x → (x + shift) · scale = (x − M) / D'` where `M = -shift`
/// and `D' = 1 / scale`. `revert` is the exact inverse.
pub struct ErrorCorrection {
    pub(crate) shift: Vec<f32>,
    pub(crate) scale: Vec<f32>,
    /// `D'_i = 1 / scale_i` per coordinate relative to the largest, in Q15:
    /// `round(D'_i · q15_scale)`, at most `i16::MAX`. Symmetric scoring of
    /// Bits2/Bits4 scales each code's signed codebook value by it
    /// (`fold_q15`, as `pmulhrsw` / `vqrdmulh` round), so the scaled values
    /// stay in i8 and their products carry `D'_i²`; the matrix operands
    /// decode the same values, which keeps them exact. Recomputed from
    /// `scale` rather than persisted — `scale` is the single source of truth.
    pub(super) d_prime_q15: Vec<i16>,
    /// `i16::MAX / max(D')`, see `d_prime_q15`. `1.0` if all `D'` are
    /// effectively zero (degenerate quantizer).
    pub(super) q15_scale: f32,
    /// `⟨M, M⟩ = Σ shift²` global constant. Used in symmetric TQ+ scoring to
    /// cancel the double-counted `⟨M, M⟩` from `xm_a + xm_b`.
    pub(super) mm_const: f32,
}

impl ErrorCorrection {
    pub(crate) fn new(shift: Vec<f32>, scale: Vec<f32>) -> Self {
        debug_assert_eq!(
            shift.len(),
            scale.len(),
            "ErrorCorrection shift/scale length mismatch",
        );
        let mm_const = shift.iter().map(|&s| s * s).sum();

        // `D'` per coord, quantized with a single global scale chosen from
        // the largest, so the factors span the whole Q15 range.
        let d_prime_f32: Vec<f32> = scale
            .iter()
            .map(|&s| {
                if s.abs() > f32::EPSILON {
                    s.abs().recip()
                } else {
                    0.0
                }
            })
            .collect();
        let max_d_prime = d_prime_f32.iter().copied().fold(0.0f32, f32::max);
        let q15_scale = if max_d_prime > f32::EPSILON {
            f32::from(i16::MAX) / max_d_prime
        } else {
            1.0
        };
        let d_prime_q15: Vec<i16> = d_prime_f32
            .iter()
            .map(|&x| (x * q15_scale).round().clamp(0.0, f32::from(i16::MAX)) as i16)
            .collect();

        ErrorCorrection {
            shift,
            scale,
            d_prime_q15,
            q15_scale,
            mm_const,
        }
    }

    /// The correction of symmetric scores of `bits`: 2 or 4, the only widths TQ+ weights, see
    /// [`TurboQuantizer::score_symmetric_ec`].
    pub(crate) fn symmetric(&self, bits: TQBits) -> SymmetricCorrection {
        let codebook_scale_sq = match bits {
            TQBits::Bits2 => CODEBOOK_SCALE_SQ_2BIT,
            TQBits::Bits4 => CODEBOOK_SCALE_SQ_4BIT,
            TQBits::Bits1 | TQBits::Bits1_5 | TQBits::Bits8 | TQBits::Bits16 => {
                unreachable!("TQ+ weights the symmetric scores of 2 and 4 bits only, not {bits:?}")
            }
        };
        // `fold_q15` divides by 2¹⁵ while scaling by `D' · q15_scale`
        let factor_scale = self.q15_scale / 32768.0;
        SymmetricCorrection {
            div: codebook_scale_sq * factor_scale * factor_scale,
            mm: self.mm_const,
        }
    }
}

/// How TQ+ turns the folded code sum `Σ q_a · q_b` of two vectors, the codebook values scaled
/// by `D'` as the integers the kernels multiply, into their centroid dot: divided by
/// `CODEBOOK_SCALE² · (q15_scale / 2¹⁵)²`, plus `xm_a + xm_b − ⟨M, M⟩`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SymmetricCorrection {
    div: f32,
    mm: f32,
}

/// The codes of a stored query folded once, see [`TurboQuantizer::stored_query`].
pub(crate) struct FoldedStoredQuery {
    query: FoldedQuery,
    /// [`ErrorCorrection::symmetric`] of the quantizer's bits
    correction: SymmetricCorrection,
}

impl SymmetricCorrection {
    /// The `div` and `mm` of [`Self::centroid_dot`]: `folded / div + correction_a +
    /// correction_b - mm`.
    pub(crate) fn div_and_mm(self) -> (f32, f32) {
        (self.div, self.mm)
    }

    #[inline(always)]
    pub(crate) fn centroid_dot(
        self,
        folded: f32,
        values_a: &SymmetricValues,
        values_b: &SymmetricValues,
    ) -> f32 {
        folded / self.div + values_a.correction + values_b.correction - self.mm
    }
}

/// What [`TurboQuantizer::score_symmetric`] reads of a vector besides its codes, the others 0.
/// The matrix operands keep these per vector.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SymmetricValues {
    /// [`TqVectorExtras::scaling_factor`]
    pub scale: f32,
    /// [`TqVectorExtras::l2_length`] squared, for L2
    pub l2_sq: f32,
    /// For TQ+: [`TqVectorExtras::ec_correction`] of 2 and 4 bits, or
    /// [`AngularCorrection::radius`] of 1 and 1.5 bits for Euclid
    pub correction: f32,
}

/// The last step of [`TurboQuantizer::score_symmetric`] for Dot and Cosine, or L2 if `l2`: the
/// score of two vectors from their centroid dot `raw` and their values.
#[inline(always)]
pub(crate) fn symmetric_score(
    l2: bool,
    raw: f32,
    values_a: &SymmetricValues,
    values_b: &SymmetricValues,
) -> f32 {
    if l2 {
        // ||v1 - v2||² = ||v1||² + ||v2||² - 2·⟨v1, v2⟩.
        // `v*_scale = l2 / cn` already folds renorm in, so the cross
        // term `2 · raw_dot · sf_a · sf_b` reconstructs `2·⟨v1, v2⟩`
        // exactly the way Dot/Cosine do. `l2_length` is fetched
        // separately for the `||v||²` term — we can't read it back
        // out of `sf` without `cn`.
        values_a.l2_sq + values_b.l2_sq - 2.0 * values_a.scale * values_b.scale * raw
    } else {
        raw * values_a.scale * values_b.scale
    }
}

/// Vectors per sub-run of [`TurboQuantizer::score_precomputed_batch`]: 64
/// vectors of up to 512 bytes stay in L1 between the kernel pass and the
/// extras pass.
const SCORE_SUB_RUN: usize = 64;

impl TurboQuantizer {
    /// Heap memory owned by the quantizer: the rotation tables and, in TQ+
    /// mode, the per-coordinate error-correction vectors. Resident in RAM
    /// regardless of whether the encoded vectors are stored in RAM or mmap.
    pub(crate) fn heap_size_bytes(&self) -> usize {
        let Self {
            rotation: _,
            bits: _,
            mode: _,
            distance: _,
            padded_dim: _,
            error_correction,
            folded_factors,
            angular,
        } = self;

        folded_factors.as_ref().map_or(0, BlockedFactors::ram_usage)
            + angular
                .as_ref()
                .map_or(0, AngularCorrection::heap_size_bytes)
            + error_correction.as_ref().map_or(0, |ec| {
                let ErrorCorrection {
                    shift,
                    scale,
                    d_prime_q15,
                    q15_scale: _,
                    mm_const: _,
                } = ec;
                shift.capacity() * size_of::<f32>()
                    + scale.capacity() * size_of::<f32>()
                    + d_prime_q15.capacity() * size_of::<i16>()
            })
    }

    /// Initialize a new TurboQuantizer.
    pub fn new(
        dim: usize,
        bits: TQBits,
        mode: TQMode,
        distance: DistanceType,
        rotation_span: TQRotation,
        error_correction: Option<ErrorCorrection>,
    ) -> Self {
        // Bits1_5 encodes extra precision by rotating *into* its x1.5 padding;
        // an unpadded rotation would leave half the codes carrying nothing.
        debug_assert!(
            !(matches!(bits, TQBits::Bits1_5) && rotation_span == TQRotation::Unpadded),
            "Bits1_5 requires TQRotation::Padded",
        );
        // The grid widths quantize with a per-vector scale that EC's revert
        // can't see.
        debug_assert!(
            !(bits.grid_max().is_some() && error_correction.is_some()),
            "{bits:?} does not support TQ+ error correction",
        );

        let padded_dim = Self::padded_dim(dim, bits);
        let rotation_dim = match rotation_span {
            TQRotation::Padded => padded_dim,
            TQRotation::Unpadded => dim,
        };
        let rotation = HadamardRotation::new(rotation_dim);
        TurboQuantizer {
            rotation,
            bits,
            mode,
            distance,
            padded_dim,
            folded_factors: Self::folded_factors(bits, error_correction.as_ref()),
            angular: Self::angular(
                bits,
                distance,
                padded_dim,
                rotation_dim,
                error_correction.as_ref(),
            ),
            error_correction,
        }
    }

    /// TQ+ 1 and 1.5 bits for Euclid: the correction of the symmetric scores, `None` otherwise.
    /// `rotation_dim` is the coordinates the rotation fills, fewer than `padded_dim` with
    /// [`TQRotation::Unpadded`].
    fn angular(
        bits: TQBits,
        distance: DistanceType,
        padded_dim: usize,
        rotation_dim: usize,
        error_correction: Option<&ErrorCorrection>,
    ) -> Option<AngularCorrection> {
        match bits {
            TQBits::Bits1 | TQBits::Bits1_5 => {}
            TQBits::Bits2 | TQBits::Bits4 | TQBits::Bits8 | TQBits::Bits16 => return None,
        }
        match distance {
            DistanceType::L2 => {}
            DistanceType::Cosine | DistanceType::Dot | DistanceType::L1 => return None,
        }
        let ec = error_correction?;
        // The rotation leaves the other coordinates at zero in every vector, so their shift is
        // zero too: the angle and `symmetric_vector` take it to be
        debug_assert!(
            ec.shift[rotation_dim..].iter().all(|&shift| shift == 0.0),
            "TQ+ shift past the {rotation_dim} rotated coordinates",
        );
        Some(AngularCorrection::new(
            padded_dim,
            rotation_dim,
            ec.mm_const,
        ))
    }

    /// TQ+ 2 and 4 bits: the factors in block order, `None` without block-order kernels.
    fn folded_factors(
        bits: TQBits,
        error_correction: Option<&ErrorCorrection>,
    ) -> Option<BlockedFactors> {
        let bits = match bits {
            TQBits::Bits2 => FoldedBits::Two,
            TQBits::Bits4 => FoldedBits::Four,
            TQBits::Bits1 | TQBits::Bits1_5 | TQBits::Bits8 | TQBits::Bits16 => return None,
        };
        BlockedFactors::new(bits, &error_correction?.d_prime_q15)
    }

    /// Pad, rotate, and length-rescale `vec` into `buf`. After this call `buf`
    /// holds rotated coordinates whose per-vector L2 norm is `sqrt(padded_dim)`,
    /// matching the Lloyd-Max N(0, 1) centroid grid. Returns the original L2
    /// length (pre-rescale) for distance metrics that store it; `None` for
    /// Cosine.
    ///
    /// Used both by [`Self::quantize`] and by the TQ+ first pass in
    /// `EncodedVectorsTQ::encode` (in the `quantization` crate) when computing
    /// per-coordinate stats over rescaled rotated samples.
    pub(crate) fn preprocess_into(
        &self,
        vec: &[f32],
        buf: &mut [f64],
        rotate: bool,
    ) -> Option<f32> {
        debug_assert!(vec.len() <= self.padded_dim);
        debug_assert_eq!(buf.len(), self.padded_dim);

        // Convert to f64 and zero-pad up to `padded_dim`. Plain slice loops,
        // which the compiler vectorizes.
        let (head, tail) = buf.split_at_mut(vec.len().min(buf.len()));
        for (b, &x) in head.iter_mut().zip(vec) {
            *b = f64::from(x);
        }
        tail.fill(0.0);

        // Rotate the vector, unless the input is already rotated (re-quantizing a
        // TQ-as-datatype storage). For an unpadded rotation only the original
        // coordinates are touched — the zero padding stays exactly zero.
        if rotate {
            self.rotation.apply(&mut buf[..self.rotation.dim()]);
        }

        let l2_length = self.compute_l2_length(buf);

        // Rescale so per-coordinate variance is ~1 — matching the Lloyd-Max
        // N(0, 1) centroid grid. Guard against zero-length inputs: the rescale
        // would be 0 · ∞ = NaN, which corrupts both the packing (via NaN
        // partition_point) and the TQ+ stats first pass (Welford on NaN poisons
        // every coordinate).
        let length = f64::from(l2_length.unwrap_or(1.0));
        if length > 0.0 {
            let length_scale = (self.padded_dim as f64).sqrt() / length;
            for v in buf.iter_mut() {
                *v *= length_scale;
            }
        }

        l2_length
    }

    /// Quantize a given vector with TurboQuant.
    pub fn quantize(&self, vec: &[f32], buf: &mut [f64]) -> Vec<u8> {
        self.quantize_impl(vec, buf, true)
    }

    /// Quantize a vector that is already in this quantizer's rotated space, so
    /// the rotation step is skipped. Used when re-quantizing a TQ-as-datatype
    /// storage whose vectors are stored pre-rotated.
    pub(crate) fn quantize_prerotated(&self, vec: &[f32], buf: &mut [f64]) -> Vec<u8> {
        self.quantize_impl(vec, buf, false)
    }

    fn quantize_impl(&self, vec: &[f32], buf: &mut [f64], rotate: bool) -> Vec<u8> {
        let l2_length = self.preprocess_into(vec, buf, rotate);
        if self.error_correction.is_none()
            && let Some(width) = GridWidth::of(self.bits)
            && let Some(simd) = GridSimd::detect()
        {
            return self.finish_grid_simd(simd, width, buf, l2_length);
        }
        if let Some(width) = CodebookWidth::of(self.bits) {
            return self.finish_codebook(CodebookBackend::detect(), width, buf, l2_length);
        }
        self.finish_quantize(buf, l2_length)
    }

    /// The rest of [`Self::quantize_impl`] after `preprocess_into`: error
    /// correction, the grid scale, the centroid norm, and packing.
    fn finish_quantize(&self, buf: &mut [f64], l2_length: Option<f32>) -> Vec<u8> {
        // After `preprocess_into` the rescale is already in `buf`; from here on
        // we treat `buf` as the rescaled vector and don't re-multiply by
        // `scale`. Centroid-norm and packing operate on `buf` directly.
        let scale = 1.0_f64;

        // TQ+: stash `xm = ⟨X, M⟩ = -Σ X_i · shift_i` (computed on the
        // rescaled pre-EC vector) for the symmetric-scoring slow path, then
        // apply the per-coordinate shift+scale that pulls each coord onto the
        // codebook's N(0, 1) grid.
        //
        // Zero-input guard: if the rescaled vector is identically zero (e.g.
        // Cosine zero vector — the length-rescale guard preserves zero), the
        // true scoring contract is `score == 0`. Applying EC would inject
        // `shift · scale` into every coord and the resulting quantization
        // noise overwhelms the small centroid_norm, blowing past the test
        // tolerance. Skip EC for zero inputs and store `xm = 0`.
        let xm = self.error_correction.as_ref().map(|ec| {
            let rescaled_l2_sq: f64 = buf.iter().map(|&x| x * x).sum();
            if rescaled_l2_sq < 1e-12 {
                return 0.0_f32;
            }
            let xm: f64 = buf
                .iter()
                .zip(ec.shift.iter())
                .map(|(&x, &s)| x * f64::from(-s))
                .sum();
            for (i, v) in buf.iter_mut().enumerate() {
                *v = (*v + f64::from(ec.shift[i])) * f64::from(ec.scale[i]);
            }
            xm as f32
        });

        // Bits8 / Bits16: scale onto the uniform grid `[−g, g]` by the
        // vector's own max magnitude — no clipping, and the scale cancels in
        // the renormalized score (`scaling_factor = l2 / ‖grid values‖`).
        if let Some(grid_max) = self.bits.grid_max() {
            let abs_max = buf.iter().fold(0.0_f64, |m, &x| m.max(x.abs()));
            if abs_max > 0.0 {
                let grid_scale = grid_max / abs_max;
                for v in buf.iter_mut() {
                    *v *= grid_scale;
                }
            }
        }

        // Compute the post-quantization centroid norm for Dot and Cosine so
        // re-normalized scoring can divide by ||c|| instead of sqrt(d).
        //
        // Cosine guard: a zero (or near-zero) input produces an all-zero
        // rotated buf, which quantizes to the small "middle" centroids.
        // ||c|| collapses, and renormalizing would amplify quantization
        // noise instead of correcting bias. Substitute sqrt(padded_dim) so
        // the renormalized denominator equals padded_dim — i.e. renorm is a
        // no-op for these degenerate inputs, preserving baseline behavior.
        let centroid_norm = match self.distance {
            DistanceType::Dot | DistanceType::L2 => Some(self.compute_centroid_norm(buf, scale)),
            DistanceType::Cosine => {
                let rotated_l2_sq: f64 = buf.iter().map(|&x| x * x).sum();
                if rotated_l2_sq < 1e-12 {
                    Some((self.padded_dim as f32).sqrt())
                } else {
                    Some(self.compute_centroid_norm(buf, scale))
                }
            }
            DistanceType::L1 => None,
        };

        let mut extras_bytes = Vec::with_capacity(TqVectorExtras::size_for(
            self.bits,
            self.distance,
            self.mode,
        ));
        self.pack_extras_into(l2_length, centroid_norm, xm, &mut extras_bytes);
        let extras = TqVectorExtras::from_bytes(&extras_bytes);

        // Encode and return packed vector.
        self.pack_vector(buf.iter().map(|&val| val * scale), extras)
    }

    /// [`Self::finish_quantize`] for the grid widths (8 and 16 bits) without
    /// error correction, with SIMD: the same bytes and the same scratch
    /// buffer, bit for bit, in two passes over `buf` instead of seven.
    ///
    /// The Cosine guard needs no sum: it fires if the scaled squares add up
    /// to less than 1e-12. With a nonzero largest magnitude, that value is
    /// scaled to the grid limit (or the sum is NaN or infinite), so the guard
    /// can't fire; with a zero largest magnitude nothing is scaled, and the
    /// sum is 0 unless a NaN makes it NaN.
    fn finish_grid_simd(
        &self,
        simd: GridSimd,
        width: GridWidth,
        buf: &mut [f64],
        l2_length: Option<f32>,
    ) -> Vec<u8> {
        let (abs_max, has_nan) = simd.abs_max(buf);
        let (grid_scale, write_back) = if abs_max > 0.0 {
            (width.grid_max() / abs_max, WriteBack::Yes)
        } else {
            (1.0, WriteBack::No)
        };
        let codes = buf.len() * width.code_bytes();
        let mut out = vec![0_u8; codes];
        out.reserve_exact(self.quantized_size() - codes);
        let sq_sum = simd.scale_encode(buf, grid_scale, width, write_back, &mut out);
        let norm = || {
            if sq_sum > 0.0 {
                sq_sum.sqrt() as f32
            } else {
                1.0
            }
        };
        let centroid_norm = match self.distance {
            DistanceType::Dot | DistanceType::L2 => Some(norm()),
            DistanceType::Cosine => {
                if abs_max == 0.0 && !has_nan {
                    Some((self.padded_dim as f32).sqrt())
                } else {
                    Some(norm())
                }
            }
            DistanceType::L1 => None,
        };
        self.pack_extras_into(l2_length, centroid_norm, None, &mut out);
        out
    }

    /// [`Self::finish_quantize`] for the Lloyd-Max codebook widths (1, 1.5, 2,
    /// and 4 bits): fuses boundary lookup, direct byte packing, centroid-norm
    /// accumulation, and (for Cosine) the zero-vector guard into a single pass
    /// with one output allocation.
    fn finish_codebook(
        &self,
        backend: CodebookBackend,
        width: CodebookWidth,
        buf: &mut [f64],
        l2_length: Option<f32>,
    ) -> Vec<u8> {
        let xm = self.error_correction.as_ref().map(|ec| {
            let rescaled_l2_sq: f64 = buf.iter().map(|&x| x * x).sum();
            if rescaled_l2_sq < 1e-12 {
                return 0.0_f32;
            }
            let xm: f64 = buf
                .iter()
                .zip(ec.shift.iter())
                .map(|(&x, &s)| x * f64::from(-s))
                .sum();
            for (i, v) in buf.iter_mut().enumerate() {
                *v = (*v + f64::from(ec.shift[i])) * f64::from(ec.scale[i]);
            }
            xm as f32
        });

        let code_bytes = width.code_bytes(buf.len());
        let mut out = Vec::with_capacity(self.quantized_size());
        out.resize(code_bytes, 0);

        let need_input_sq = self.distance == DistanceType::Cosine;
        let need_centroid_sq = self.error_correction.is_none() && self.distance != DistanceType::L1;
        let stats = backend.encode(
            width,
            buf,
            need_centroid_sq,
            need_input_sq,
            &mut out[..code_bytes],
        );

        let compute_norm = || {
            let sq_sum = match &self.error_correction {
                Some(ec) => {
                    centroid_sq_sum_with_ec(width, &out[..code_bytes], &ec.shift, &ec.scale)
                }
                None => stats.centroid_sq_sum,
            };
            let norm = sq_sum.sqrt() as f32;
            debug_assert!(
                norm.is_finite() && norm > 0.0,
                "centroid_norm must be finite and positive, got {norm}"
            );
            norm
        };

        let centroid_norm = match self.distance {
            DistanceType::Dot | DistanceType::L2 => Some(compute_norm()),
            DistanceType::Cosine => {
                if stats.input_sq_sum < 1e-12 {
                    Some((self.padded_dim as f32).sqrt())
                } else {
                    Some(compute_norm())
                }
            }
            DistanceType::L1 => None,
        };

        self.pack_extras_into(l2_length, centroid_norm, xm, &mut out);
        out
    }

    /// L2 norm of the centroid vector chosen by quantizing `buf * scale`.
    /// For TQ+, the stored centroids approximate `X+`, but renorm scoring
    /// needs `cn` to track `‖rescaled_quantized‖` so the per-vector correction
    /// stays close to deterministic `sqrt(d)`. We undo EC on each centroid
    /// (`c · D' + M`) before measuring, matching llama-turbo-quant's approach.
    fn compute_centroid_norm(&self, buf: &[f64], scale: f64) -> f32 {
        if let Some(grid_max) = self.bits.grid_max() {
            let sq_sum: f64 = buf
                .iter()
                .map(|&val| (val * scale).round().clamp(-grid_max, grid_max).powi(2))
                .sum();
            // An all-zero vector: any positive norm keeps its score at 0.
            return if sq_sum > 0.0 {
                sq_sum.sqrt() as f32
            } else {
                1.0
            };
        }
        let centroids = self.bits.get_centroids();
        let boundaries = self.bits.get_centroid_boundaries();
        let mut sq_sum = 0.0_f64;
        for (i, &val) in buf.iter().enumerate() {
            let scaled = val * scale;
            let idx = boundaries.partition_point(|&b| (scaled as f32) > b);
            let c = f64::from(centroids[idx]);
            // For TQ+, revert EC so `c_reverted` lives in rescaled-space.
            // `‖rescaled‖ = sqrt(d)` deterministically across vectors, so
            // `cn` only drifts from `sqrt(d)` due to quantization noise —
            // exactly what renorm's `l2 / cn` is designed to correct.
            let c_reverted = match &self.error_correction {
                Some(ec) => c / f64::from(ec.scale[i]) - f64::from(ec.shift[i]),
                None => c,
            };
            sq_sum += c_reverted * c_reverted;
        }
        let norm = sq_sum.sqrt() as f32;
        debug_assert!(
            norm.is_finite() && norm > 0.0,
            "centroid_norm must be finite and positive, got {norm}"
        );
        norm
    }

    pub fn dequantize<T>(&self, quantized: &[u8]) -> Vec<T>
    where
        T: Copy + 'static,
        f64: AsPrimitive<T>,
    {
        let (unpacked_iter, extras) = self.unpack_vector(quantized);
        let scaling_factor = f64::from(extras.scaling_factor());
        // TQ+: stored centroids approximate `X+`; revert EC to recover the
        // rescaled coordinates.
        let values: Vec<f64> = match &self.error_correction {
            Some(ec) => unpacked_iter
                .enumerate()
                .map(|(i, x)| x / f64::from(ec.scale[i]) - f64::from(ec.shift[i]))
                .collect(),
            None => unpacked_iter.collect(),
        };

        // Stored `scaling_factor` is `l2/cn_quant` for Dot/Cosine/L2 (`l2 ==
        // 1.0` for Cosine), with `cn_quant` the norm of all the values. Dot and
        // Cosine recover `l2` from it, L2 stores it directly and L1 stores it
        // as `scaling_factor`.
        let recovered_l2 = match self.distance {
            DistanceType::Dot | DistanceType::Cosine => {
                scaling_factor * values.iter().map(|&x| x * x).sum::<f64>().sqrt()
            }
            DistanceType::L2 => f64::from(extras.l2_length()),
            DistanceType::L1 => scaling_factor,
        };

        // Scale to the vector's own length, as scoring does. `l2 / sqrt(padded_dim)`
        // left it as short as its centroids: 0.8 of its length at 1 bit. An
        // unpadded rotation keeps the padding out of the norm.
        let norm = values[..self.rotation.dim()]
            .iter()
            .map(|&x| x * x)
            .sum::<f64>()
            .sqrt();
        let scale = if norm > 0.0 { recovered_l2 / norm } else { 0.0 };
        values.into_iter().map(|x| (x * scale).as_()).collect()
    }

    /// `quantized` as a vector of the rotated, padded space: its centroids times its scaling
    /// factor. The dot product of two such vectors is the [`Self::score_symmetric`] of Dot and
    /// Cosine, and the cross term of L2's.
    ///
    /// For 2 and 4 bits, whose score TQ+ weights, the centroids with the correction reverted.
    /// The score adds the stored `⟨X, M⟩` of each vector where these have their centroids' own,
    /// so for them the dot product is only close.
    ///
    /// Their squared distance is L2's score only where a vector's stored length is its own. At 1
    /// and 1.5 bits with TQ+, L2 scores the vectors that [`AngularCorrection`] rebuilds around
    /// the shift, so those are returned: the shift plus the signs at the vector's radius in the
    /// coordinates the rotation fills, the shift alone (zero) in the others, times its length.
    /// Their distance is only close to the score, which takes the cosine of the angle between
    /// the signs where the vectors have its linear estimate.
    ///
    /// L1 isn't represented at any width: its score is taken after the inverse rotation, which
    /// doesn't preserve L1 distances.
    pub(crate) fn symmetric_vector<'a>(
        &'a self,
        quantized: &'a [u8],
    ) -> impl Iterator<Item = f32> + 'a {
        /// How a centroid becomes a value of the vector, before its scale.
        enum Decode<'a> {
            /// As it is
            Centroid,
            /// With the TQ+ correction reverted
            Reverted(&'a ErrorCorrection),
            /// Its sign, `step` away from the shift, in the `rotation_dim` coordinates the
            /// rotation fills; the shift in the others
            Rebuilt {
                ec: &'a ErrorCorrection,
                step: f64,
                rotation_dim: usize,
            },
        }
        let (centroids, extras) = self.unpack_vector(quantized);
        let (scale, decode) = match (&self.angular, &self.error_correction) {
            (Some(angular), Some(ec)) => (
                angular.scale(extras.l2_length()),
                Decode::Rebuilt {
                    ec,
                    step: f64::from(angular.step(extras.ec_correction())),
                    rotation_dim: self.rotation.dim(),
                },
            ),
            (None, Some(ec)) if self.scores_correction() => {
                (extras.scaling_factor(), Decode::Reverted(ec))
            }
            (Some(_) | None, Some(_) | None) => (extras.scaling_factor(), Decode::Centroid),
        };
        let scale = f64::from(scale);
        centroids.enumerate().map(move |(i, c)| {
            let c = match decode {
                Decode::Centroid => c,
                Decode::Reverted(ec) => c / f64::from(ec.scale[i]) - f64::from(ec.shift[i]),
                Decode::Rebuilt {
                    ec,
                    step,
                    rotation_dim,
                } => {
                    let sign = if i < rotation_dim {
                        step.copysign(c)
                    } else {
                        0.0
                    };
                    sign - f64::from(ec.shift[i])
                }
            };
            (c * scale) as f32
        })
    }

    pub fn get_padded_dim(&self) -> usize {
        self.padded_dim
    }

    pub fn bits(&self) -> TQBits {
        self.bits
    }

    /// Undo the rotation applied during quantization on a `padded_dim`-sized
    /// dequantized buffer. Only the rotated prefix is touched: for
    /// [`TQRotation::Unpadded`] the padding tail is left as-is (it carries
    /// nothing but quantized zeros and is dropped by the caller).
    pub fn apply_inverse_rotation(&self, buf: &mut [f64]) {
        self.rotation.apply_inverse(&mut buf[..self.rotation.dim()]);
    }

    /// Similarity score between two vectors that were both encoded with this
    /// quantizer. Returns an approximate `<v1, v2>` for Dot and `cos(θ)` for
    /// Cosine.
    ///
    /// For asymmetric scoring (original vector against quantized vector), refer to [`Self::score_precomputed`]
    /// and precompute the query first.
    pub fn score_symmetric(&self, v1: &[u8], v2: &[u8]) -> f32 {
        if self.distance == DistanceType::L1 {
            return self.score_symmetric_l1(v1, v2);
        }
        let (data_v1, extra_v1) = self.split_vector(v1);
        let values_v1 = self.symmetric_values(&extra_v1);
        self.score_symmetric_split(data_v1, &values_v1, v2)
    }

    /// [`Self::score_symmetric`] of a stored vector, given as its codes and its values, against
    /// `v2`. Not for L1, which [`Self::score_symmetric_l1`] scores.
    fn score_symmetric_split(&self, data_v1: &[u8], values_v1: &SymmetricValues, v2: &[u8]) -> f32 {
        let l2 = match self.distance {
            DistanceType::Cosine | DistanceType::Dot => false,
            DistanceType::L2 => true,
            DistanceType::L1 => unreachable!("L1 is scored by `score_symmetric_l1`"),
        };
        let (data_v2, extra_v2) = self.split_vector(v2);
        let values_v2 = self.symmetric_values(&extra_v2);

        // For TQ+, the per-coord-weighted `Σ X+_a_i · X+_b_i · D'_i²` comes
        // from the folded kernels, plus the precomputed `xm_a + xm_b − ⟨M, M⟩`.
        let raw_dot = match &self.error_correction {
            Some(ec) => self.score_symmetric_ec(data_v1, data_v2, values_v1, &values_v2, ec),
            None => match self.bits {
                TQBits::Bits1 => score_1bit_internal(data_v1, data_v2),
                TQBits::Bits1_5 => score_1bit_internal(data_v1, data_v2),
                TQBits::Bits2 => score_2bit_internal(data_v1, data_v2),
                TQBits::Bits4 => score_4bit_internal(data_v1, data_v2),
                TQBits::Bits8 => score_8bit_internal(data_v1, data_v2),
                TQBits::Bits16 => score_16bit_internal(data_v1, data_v2),
            },
        };

        symmetric_score(l2, raw_dot, values_v1, &values_v2)
    }

    /// The stored vector `record` as a query that scores the others as [`Self::score_symmetric`]
    /// scores it against them, for [`Self::score_precomputed`] and
    /// [`Self::score_precomputed_batch`]. Building an index with it needs only the codes.
    pub fn stored_query(&self, record: &[u8]) -> EncodedQueryTQ {
        let (_, extras) = self.split_vector(record);
        let values = self.symmetric_values(&extras);
        EncodedQueryTQ(EncodedQueryTQForm::Stored(StoredQueryTQ {
            record: record.to_vec(),
            values,
            folded: self.fold_stored(record),
        }))
    }

    /// TQ+ 2 and 4 bits, not L1: the codes of `record` folded once, so that
    /// [`Self::score_stored`] unpacks and folds only the other vector of a pair.
    fn fold_stored(&self, record: &[u8]) -> Option<FoldedStoredQuery> {
        let factors = self.folded_factors.as_ref()?;
        let ec = self.error_correction.as_ref()?;
        match self.distance {
            DistanceType::Cosine | DistanceType::Dot | DistanceType::L2 => {}
            DistanceType::L1 => return None,
        }
        let (codes, _) = self.split_vector(record);
        Some(FoldedStoredQuery {
            query: FoldedQuery::new(codes, factors),
            correction: ec.symmetric(self.bits),
        })
    }

    /// [`Self::score_symmetric`] of the stored vector of `query` against `vec`.
    fn score_stored(&self, query: &StoredQueryTQ, vec: &[u8]) -> f32 {
        let StoredQueryTQ {
            record,
            values,
            folded,
        } = query;
        if let (Some(folded), Some(factors)) = (folded, &self.folded_factors) {
            return self.score_stored_folded(folded, factors, values, vec);
        }
        if self.distance == DistanceType::L1 {
            return self.score_symmetric_l1(record, vec);
        }
        let (codes, _) = self.split_vector(record);
        self.score_symmetric_split(codes, values, vec)
    }

    /// [`Self::score_stored`] of a folded query: [`Self::score_symmetric_split`] and
    /// [`Self::score_symmetric_ec`], with the query's side of the folded dot already folded.
    fn score_stored_folded(
        &self,
        folded: &FoldedStoredQuery,
        factors: &BlockedFactors,
        values: &SymmetricValues,
        vec: &[u8],
    ) -> f32 {
        let l2 = match self.distance {
            DistanceType::Cosine | DistanceType::Dot => false,
            DistanceType::L2 => true,
            DistanceType::L1 => unreachable!("an L1 query isn't folded"),
        };
        let (codes, extras) = self.split_vector(vec);
        let values_vec = self.symmetric_values(&extras);
        let raw_int = folded.query.score(codes, factors);
        let raw_dot = folded
            .correction
            .centroid_dot(raw_int as f32, values, &values_vec);
        symmetric_score(l2, raw_dot, values, &values_vec)
    }

    /// [`Self::score_symmetric`] for L1, where we need to fully dequantize both vectors.
    fn score_symmetric_l1(&self, v1: &[u8], v2: &[u8]) -> f32 {
        // The rotation is linear, so `|R⁻¹d1 - R⁻¹d2| = |R⁻¹(d1 - d2)|`:
        // subtracting in rotated space needs one inverse rotation, not two.
        let deq_v1: Vec<f64> = self.dequantize(v1);
        let mut diff: Vec<f64> = self.dequantize(v2);
        for (d, &x) in diff.iter_mut().zip(&deq_v1) {
            *d = x - *d;
        }
        self.apply_inverse_rotation(diff.as_mut_slice());
        diff.iter().map(|&x| x.abs() as f32).sum()
    }

    /// The values of a vector that [`Self::score_symmetric`] reads besides its codes.
    #[inline]
    pub(crate) fn symmetric_values(&self, extras: &TqVectorExtras<'_>) -> SymmetricValues {
        let l2_sq = match self.distance {
            DistanceType::L2 => {
                let l2 = extras.l2_length();
                l2 * l2
            }
            DistanceType::Cosine | DistanceType::Dot | DistanceType::L1 => 0.0,
        };
        // TQ+ 1 and 1.5 bits for Euclid: the rescaled dot of `AngularCorrection` needs the
        // radius, and no centroid norm in the scale, as it estimates the vectors and not their
        // codes
        if let Some(angular) = &self.angular {
            return SymmetricValues {
                scale: angular.scale(extras.l2_length()),
                l2_sq,
                correction: angular.radius(extras.ec_correction()),
            };
        }
        let correction = if self.scores_correction() {
            extras.ec_correction()
        } else {
            0.0
        };
        SymmetricValues {
            scale: extras.scaling_factor(),
            l2_sq,
            correction,
        }
    }

    /// Whether [`Self::score_symmetric`] weights by TQ+ and adds the correction stored with each
    /// vector: at 2 and 4 bits only, see [`Self::score_symmetric_ec`].
    fn scores_correction(&self) -> bool {
        match (&self.error_correction, self.bits) {
            (Some(_), TQBits::Bits2 | TQBits::Bits4) => true,
            (Some(_), TQBits::Bits1 | TQBits::Bits1_5 | TQBits::Bits8 | TQBits::Bits16)
            | (None, _) => false,
        }
    }

    /// Whether each vector stores a TQ+ correction that [`Self::score_symmetric`] ignores, as at 1
    /// and 1.5 bits for Dot and Cosine: vectors then score alike against every other with
    /// different bytes. Euclid reads it there, see [`AngularCorrection`].
    pub(crate) fn stores_ignored_correction(&self) -> bool {
        self.error_correction.is_some() && !self.scores_correction() && self.angular.is_none()
    }

    /// TQ+ symmetric-scoring slow path.
    ///
    /// **Bits1 / Bits1_5, Dot and Cosine**: plain `Σ c_a · c_b` — no `D'²`
    /// weighting, no `xm`/`mm` fold-in. Matches llama-turbo-quant's 1-bit
    /// symmetric path. This computes `⟨X⁺_a, X⁺_b⟩` (centered+normalized
    /// space), not the rescaled-space dot. Mathematically a different
    /// quantity, but for HNSW ranking it's stable: no `D'⁴` variance
    /// amplification on anisotropic coords. Adding `xm + xm − ⟨M, M⟩`
    /// *without* `D'²` scrambles scales (centroid dot is in `X⁺`-space
    /// units, `xm`/`mm` are in `X`-space units) and destroys ranking entirely.
    ///
    /// **Bits1 / Bits1_5, Euclid**: the centered dot can't stand in for the
    /// dot there, as the distance subtracts it from the norms of the vectors
    /// themselves, and the nearest neighbors become the vectors of the
    /// smallest norm. [`AngularCorrection`] rebuilds the rescaled-space dot
    /// from the angle that the sign agreement measures, in the units of `xm`.
    ///
    /// **Bits2 / Bits4**: full math-correct form
    /// `Σ c_a c_b D'_i² + xm_a + xm_b − ⟨M, M⟩`, with `c · D'` folded into i8
    /// on both sides ([`ErrorCorrection::d_prime_q15`]). Codebooks are
    /// fine-grained enough that the quantization noise stays small even
    /// after `D'⁴` amplification.
    fn score_symmetric_ec(
        &self,
        data_v1: &[u8],
        data_v2: &[u8],
        values_v1: &SymmetricValues,
        values_v2: &SymmetricValues,
        ec: &ErrorCorrection,
    ) -> f32 {
        // Bits2 / Bits4: the kernel returns `Σ q_a · q_b` of the folded i8
        // values, which the correction divides back by `CODEBOOK_SCALE²` and
        // the square of the factors' scale to recover the f32 centroid dot.
        // AVX-512, AVX2 and NEON score it in block order
        if let Some(factors) = &self.folded_factors {
            let raw_int = factors.score_symmetric(data_v1, data_v2);
            return ec
                .symmetric(self.bits)
                .centroid_dot(raw_int as f32, values_v1, values_v2);
        }
        let raw_int = match self.bits {
            TQBits::Bits2 => score_2bit_internal_folded(data_v1, data_v2, &ec.d_prime_q15),
            TQBits::Bits4 => score_4bit_internal_folded(data_v1, data_v2, &ec.d_prime_q15),
            TQBits::Bits8 | TQBits::Bits16 => {
                unreachable!("{:?} does not support TQ+ error correction", self.bits)
            }
            TQBits::Bits1 | TQBits::Bits1_5 => {
                // For Dot and Cosine, 1-bit TQ+ ignores `D'²` weighting and `xm`/`mm`
                // corrections (see doc comment above `score_symmetric_ec`), so the score
                // reduces to the plain centroid dot — exactly what `score_1bit_internal`
                // computes via SIMD XOR-popcount. Euclid corrects that same sign score.
                let sign_score = score_1bit_internal(data_v1, data_v2);
                return match &self.angular {
                    Some(angular) => angular.rescaled_dot(sign_score, values_v1, values_v2),
                    None => sign_score,
                };
            }
        };
        ec.symmetric(self.bits)
            .centroid_dot(raw_int as f32, values_v1, values_v2)
    }

    /// Precompute the Hadamard rotation of `query` and hand it to the
    /// bit-width's SIMD encoder.  Subsequent [`Self::score_precomputed`]
    /// calls reuse this precomputation — rotation runs once, not per score.
    pub fn precompute_query(&self, query: &[f32]) -> EncodedQueryTQ {
        debug_assert!(query.len() <= self.padded_dim);

        let mut rotated: Vec<f64> = query
            .iter()
            .map(|&x| f64::from(x))
            .chain(std::iter::repeat(0.0))
            .take(self.padded_dim)
            .collect();
        self.rotation.apply(&mut rotated[..self.rotation.dim()]);

        let l2_norm = match self.distance {
            DistanceType::L1 | DistanceType::L2 | DistanceType::Dot => {
                Some(rotated.iter().map(|&i| i * i).sum::<f64>().sqrt() as f32)
            }
            DistanceType::Cosine => None,
        };

        // TQ+ asymmetric: ⟨Q, X⟩ = ⟨Q .* D', X+⟩ + ⟨Q, M⟩, where D' = 1/scale
        // and M = -shift. Pre-scale `rotated` by `D'` so the existing SIMD
        // raw_dot computes ⟨Q+, X+⟩, and stash `qm = ⟨Q, M⟩` for the scalar
        // correction. The whole point of TQ+ is that scoring code-paths stay
        // identical — only the query precomputation changes.
        let ec_correction: f32 = if let Some(ec) = &self.error_correction {
            let qm: f64 = rotated
                .iter()
                .zip(ec.shift.iter())
                .map(|(&q, &s)| q * f64::from(-s))
                .sum();
            for (q, &s) in rotated.iter_mut().zip(ec.scale.iter()) {
                *q /= f64::from(s);
            }
            qm as f32
        } else {
            0.0
        };

        let query = match self.distance {
            DistanceType::L1 => Some(query.to_vec()),
            DistanceType::Cosine | DistanceType::Dot | DistanceType::L2 => None,
        };

        // SIMD encoders consume f32 (the quantization step will re-bucket into
        // integer codebooks anyway, so the extra f64 precision from rotation
        // has no downstream benefit here).
        let rotated_f32: Vec<f32> = rotated.iter().map(|&x| x as f32).collect();

        // For TQ+ + Bits1 storage, widen the query from 8 to 16 bits: the
        // per-coord `D'` pre-scaling can push some coords toward the small
        // end of the integer range, where 8 bits lose too much.
        let use_wide_query =
            self.error_correction.is_some() && matches!(self.bits, TQBits::Bits1 | TQBits::Bits1_5);
        let data = match self.bits {
            TQBits::Bits1 | TQBits::Bits1_5 if use_wide_query => {
                EncodedQueryTQData::Bits1Wide(Query1bitWideSimd::new(&rotated_f32))
            }
            TQBits::Bits1 | TQBits::Bits1_5 => {
                EncodedQueryTQData::Bits1(Query1bitSimd::new(&rotated_f32))
            }
            TQBits::Bits2 => EncodedQueryTQData::Bits2(Query2bitSimd::new(&rotated_f32)),
            TQBits::Bits4 => EncodedQueryTQData::Bits4(Query4bitSimd::new(&rotated_f32)),
            TQBits::Bits8 => EncodedQueryTQData::Bits8(Query8bitSimd::new(&rotated_f32)),
            TQBits::Bits16 => EncodedQueryTQData::Bits16(Query16bitSimd::new(&rotated_f32)),
        };
        EncodedQueryTQ(EncodedQueryTQForm::Asymmetric(AsymmetricQueryTQ {
            data,
            l2_norm,
            query,
            ec_correction,
        }))
    }

    /// Similarity score with a query that has already been rotated via
    /// [`Self::precompute_query`]. Returns an approximate `<query, v>` for Dot
    /// and `cos(θ)` for Cosine. A query from [`Self::stored_query`] scores as
    /// [`Self::score_symmetric`].
    pub fn score_precomputed(&self, query: &EncodedQueryTQ, vec: &[u8]) -> f32 {
        let query = match &query.0 {
            EncodedQueryTQForm::Asymmetric(query) => query,
            EncodedQueryTQForm::Stored(query) => return self.score_stored(query, vec),
        };
        if matches!(self.distance, DistanceType::L1) {
            return self.score_precomputed_l1(query, vec);
        }
        let (data_bytes, vector_extras) = self.split_vector(vec);
        let raw_dot = Self::raw_dotprod(query, data_bytes);
        self.score_from_raw_dot(query, raw_dot, &vector_extras)
    }

    /// Batch counterpart of [`Self::score_precomputed`] for a contiguous run
    /// of encoded vectors stored `stride` bytes apart — the storage's record
    /// size, packed codes followed by the extras: scores the vector at
    /// `data[v * stride..]` into `scores[v]`.  The width's kernel scores the
    /// whole run in one call (see
    /// [`crate::turboquant::simd::QuerySimd::dotprod_batch`]), then the
    /// extras are applied per vector.
    ///
    /// # Panics
    /// Panics if `data` holds fewer than `scores.len()` records of `stride`
    /// bytes, or `stride` is too short for a record.
    pub fn score_precomputed_batch(
        &self,
        query: &EncodedQueryTQ,
        data: &[u8],
        stride: usize,
        scores: &mut [f32],
    ) {
        assert!(
            scores
                .len()
                .checked_mul(stride)
                .is_some_and(|required_len| data.len() >= required_len),
            "score_precomputed_batch: {} vectors of {stride} bytes don't fit into {} data bytes",
            scores.len(),
            data.len(),
        );

        let query = match &query.0 {
            EncodedQueryTQForm::Asymmetric(query) => query,
            EncodedQueryTQForm::Stored(query) => {
                // The symmetric kernels score one pair at a time
                for (v, score) in scores.iter_mut().enumerate() {
                    *score = self.score_stored(query, &data[v * stride..(v + 1) * stride]);
                }
                return;
            }
        };

        if matches!(self.distance, DistanceType::L1) {
            // Dequantizes per vector — nothing to batch.
            for (v, score) in scores.iter_mut().enumerate() {
                *score = self.score_precomputed_l1(query, &data[v * stride..(v + 1) * stride]);
            }
            return;
        }

        let extras_len = TqVectorExtras::size_for(self.bits, self.distance, self.mode);
        let codes_len = stride.checked_sub(extras_len).unwrap_or_else(|| {
            panic!("score_precomputed_batch: stride {stride} < extras {extras_len}")
        });

        // Two passes per sub-run — the kernel over the codes, then the extras
        // — sized so the sub-run's bytes are still in L1 for the second pass;
        // one pair of passes over a long run would refetch the extras from L2.
        for (sub_run, scores) in scores.chunks_mut(SCORE_SUB_RUN).enumerate() {
            let data = &data[sub_run * SCORE_SUB_RUN * stride..];
            match &query.data {
                EncodedQueryTQData::Bits1(q) => q.dotprod_batch(data, stride, scores),
                EncodedQueryTQData::Bits1Wide(q) => q.dotprod_batch(data, stride, scores),
                EncodedQueryTQData::Bits2(q) => q.dotprod_batch(data, stride, scores),
                EncodedQueryTQData::Bits4(q) => q.dotprod_batch(data, stride, scores),
                EncodedQueryTQData::Bits8(q) => q.dotprod_batch(data, stride, scores),
                EncodedQueryTQData::Bits16(q) => q.dotprod_batch(data, stride, scores),
            }

            for (v, score) in scores.iter_mut().enumerate() {
                let extras =
                    TqVectorExtras::from_bytes(&data[v * stride + codes_len..(v + 1) * stride]);
                *score = self.score_from_raw_dot(query, *score, &extras);
            }
        }
    }

    /// `Σ query · centroid` over the packed codes, from the bit-width's SIMD
    /// kernel.
    fn raw_dotprod(query: &AsymmetricQueryTQ, codes: &[u8]) -> f32 {
        match &query.data {
            EncodedQueryTQData::Bits1(q) => q.dotprod(codes),
            EncodedQueryTQData::Bits1Wide(q) => q.dotprod(codes),
            EncodedQueryTQData::Bits2(q) => q.dotprod(codes),
            EncodedQueryTQData::Bits4(q) => q.dotprod(codes),
            EncodedQueryTQData::Bits8(q) => q.dotprod(codes),
            EncodedQueryTQData::Bits16(q) => q.dotprod(codes),
        }
    }

    /// Turn the raw codebook dot product of one vector into its score for
    /// every distance but L1, using the extras stored alongside its codes.
    fn score_from_raw_dot(
        &self,
        query: &AsymmetricQueryTQ,
        raw_dot: f32,
        vector_extras: &TqVectorExtras<'_>,
    ) -> f32 {
        // TQ+: SIMD raw_dot ≈ ⟨Q · D', X+⟩; add `qm = ⟨Q, M⟩` to recover
        // ⟨Q, rescaled_v⟩, which is the quantity the existing arms expect.
        let dot = raw_dot + query.ec_correction;

        match self.distance {
            DistanceType::Cosine | DistanceType::Dot => {
                let scaling_factor = vector_extras.scaling_factor();
                dot * scaling_factor
            }
            DistanceType::L2 => {
                // ||q - v||² = ||q||² + ||v||² - 2·⟨q, v⟩.
                // `scaling_factor = l2 / cn` folds renorm in, so `dot · sf`
                // reconstructs `⟨q, v⟩`. Query side isn't quantized → no `cn`
                // factor on that side. `l2_length` is the raw `||v||`.
                let scaling_factor = vector_extras.scaling_factor();
                let l2 = vector_extras.l2_length();
                let query_l2 = query.l2_norm.unwrap_or(1.0);
                query_l2 * query_l2 + l2 * l2 - 2.0 * dot * scaling_factor
            }
            DistanceType::L1 => unreachable!("L1 is scored by `score_precomputed_l1`"),
        }
    }

    /// L1 distance: dequantize the vector and compare it with the original
    /// query coordinate by coordinate.
    fn score_precomputed_l1(&self, query: &AsymmetricQueryTQ, vec: &[u8]) -> f32 {
        let mut deq_v: Vec<f64> = self.dequantize(vec);
        self.apply_inverse_rotation(deq_v.as_mut_slice());
        query
            .query
            .as_ref()
            .unwrap()
            .iter()
            .zip(deq_v.iter())
            .map(|(&q, &v)| (f64::from(q) - v).abs() as f32)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use common::bitpacking::BitReader;
    use rand::prelude::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;

    fn make_tq(dim: usize, bits: TQBits, distance: DistanceType) -> TurboQuantizer {
        TurboQuantizer::new(
            dim,
            bits,
            TQMode::Normal,
            distance,
            TQRotation::Padded,
            None,
        )
    }

    fn make_tq_unpadded(dim: usize, bits: TQBits, distance: DistanceType) -> TurboQuantizer {
        TurboQuantizer::new(
            dim,
            bits,
            TQMode::Normal,
            distance,
            TQRotation::Unpadded,
            None,
        )
    }

    /// Build a vector pair that has a given magnitude of similarity, tuned by `similarity`.
    /// `similarity = 1` means identical and `similarity = 0` means independent random vectors.
    fn generate_random_vector_pair_with_similarity(
        dim: usize,
        similarity: f32,
        rng: &mut rand::prelude::StdRng,
    ) -> (Vec<f32>, Vec<f32>) {
        let a: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
        let noise: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
        let b: Vec<f32> = a
            .iter()
            .zip(noise.iter())
            .map(|(&x, &n)| similarity * x + (1.0 - similarity) * n)
            .collect();
        (a, b)
    }

    /// Build a single random vector with components uniformly in `[-1, 1]`.
    fn random_vector(dim: usize, rng: &mut StdRng) -> Vec<f32> {
        (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect()
    }

    fn l2_norm(v: &[f32]) -> f64 {
        v.iter()
            .map(|&x| f64::from(x) * f64::from(x))
            .sum::<f64>()
            .sqrt()
    }

    /// Score an original vector against a quantized one.
    fn asymmetric_score_helper(tq: &TurboQuantizer, query: &[f32], vec: &[u8]) -> f32 {
        let precomputed = tq.precompute_query(query);
        tq.score_precomputed(&precomputed, vec)
    }

    /// Normalize `v` onto the unit sphere — required input for the Cosine
    /// quantizer path.
    fn normalize_vector(v: &[f32]) -> Vec<f32> {
        let len = l2_norm(v) as f32;
        v.iter().map(|&x| x / len).collect()
    }

    /// Helper: unpack all centroid indices from a quantized byte vector.
    fn unpack_indices(packed: &[u8], dim: usize, bits: TQBits) -> Vec<u8> {
        let mut reader = BitReader::new(packed);
        reader.set_bits(bits.bit_size());
        (0..dim).map(|_| reader.read()).collect()
    }

    #[inline]
    fn dot_f32_impl<I, J>(left: I, right: J) -> f32
    where
        I: Iterator<Item = f32>,
        J: Iterator<Item = f32>,
    {
        left.zip(right).map(|(q, u)| q * u).sum::<f32>()
    }

    /// Extreme-magnitude inputs (including values near f32::MAX) must still
    /// produce in-range centroid indices rather than panicking or wrapping.
    #[test]
    fn quantize_extreme_values() {
        for &dim in &[127, 128, 513] {
            for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let mut buf = vec![0.0f64; tq.padded_dim];
                let n_centroids = 1u8 << bits.bit_size();

                for &val in &[1000.0f32, -1000.0, f32::MAX / 2.0, f32::MIN / 2.0] {
                    let vec = vec![val; dim];
                    let result = tq.quantize(&vec, &mut buf);

                    let indices = unpack_indices(&result, dim, bits);
                    for &idx in &indices {
                        assert!(
                            idx < n_centroids,
                            "dim={dim}, index {idx} out of range for {bits:?}"
                        );
                    }
                }
            }
        }
    }

    /// The SIMD path for 8 and 16 bits gives the same bytes and leaves the
    /// same scratch buffer as the scalar steps, bit for bit, including
    /// rounding ties, zeros, NaN, infinities, and values whose grid scale
    /// overflows.
    #[test]
    fn grid_simd_matches_scalar() {
        let Some(simd) = GridSimd::detect() else {
            return;
        };
        let mut rng = StdRng::seed_from_u64(11);
        for dim in [1, 3, 4, 15, 16, 17, 100, 1536] {
            let mut cases: Vec<Vec<f64>> = vec![vec![0.0; dim], vec![-0.0; dim]];
            for magnitude in [1e-300, 1e-30, 1.0, 1e30] {
                cases.push(
                    (0..dim)
                        .map(|_| rng.random_range(-1.0..1.0) * magnitude)
                        .collect(),
                );
            }
            // 127 first keeps the grid scale at exactly 1, so the others stay ties
            let ties: Vec<f64> = [127.0, 126.5, -126.5, 0.5, -0.5, 1.5, -1.5, 2.5, -2.5]
                .into_iter()
                .chain([
                    0.499_999_999_999_999_94,
                    -0.499_999_999_999_999_94,
                    0.0,
                    -0.0,
                ])
                .chain((-127..127).map(|k| f64::from(k) + 0.5))
                .collect();
            cases.push(ties.iter().copied().cycle().take(dim).collect());
            let specials = [
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::MIN_POSITIVE / 1e10,
                -f64::MIN_POSITIVE / 1e10,
            ];
            for special in specials {
                let mut one = cases[4].clone();
                one[dim / 2] = special;
                cases.push(one);
                cases.push(vec![special; dim]);
                let mut with_zeros = vec![0.0; dim];
                with_zeros[0] = special;
                cases.push(with_zeros);
            }
            for (bits, distance) in [TQBits::Bits8, TQBits::Bits16]
                .into_iter()
                .flat_map(|bits| {
                    [
                        DistanceType::Cosine,
                        DistanceType::Dot,
                        DistanceType::L2,
                        DistanceType::L1,
                    ]
                    .map(|distance| (bits, distance))
                })
            {
                let tq = make_tq(dim, bits, distance);
                let width = GridWidth::of(bits).unwrap();
                assert_eq!(tq.padded_dim, dim);
                for (case, values) in cases.iter().enumerate() {
                    // `preprocess_into` gives a length for every distance but Cosine
                    let lengths = match distance {
                        DistanceType::Cosine => vec![None],
                        DistanceType::Dot | DistanceType::L2 | DistanceType::L1 => {
                            vec![Some(0.0), Some(2.5)]
                        }
                    };
                    for l2_length in lengths {
                        let mut scalar_buf = values.clone();
                        let mut simd_buf = values.clone();
                        let scalar = tq.finish_quantize(&mut scalar_buf, l2_length);
                        let simd = tq.finish_grid_simd(simd, width, &mut simd_buf, l2_length);
                        assert_eq!(
                            scalar, simd,
                            "{simd:?}, {bits:?}, dim {dim}, {distance:?}, case {case}, l2 {l2_length:?}: codes"
                        );
                        let raw = |b: &[f64]| b.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                        assert_eq!(
                            raw(&scalar_buf),
                            raw(&simd_buf),
                            "{simd:?}, {bits:?}, dim {dim}, {distance:?}, case {case}, l2 {l2_length:?}: buffer"
                        );
                    }
                }
            }
        }
    }

    /// Exhaustive parity for `finish_codebook` (both SIMD and scalar backends)
    /// against `finish_quantize` across all codebook widths, modes (`Normal` and
    /// `Plus`), distances, non-aligned dimensions, exact decision boundaries,
    /// subnormals, signed zeros, infinities, and `NaN`.
    #[test]
    fn codebook_encode_matches_reference() {
        let mut backends = vec![CodebookBackend::Scalar];
        let detected = CodebookBackend::detect();
        if detected != CodebookBackend::Scalar {
            backends.push(detected);
        }

        let mut rng = StdRng::seed_from_u64(0xC0DE_B00F);

        for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
            let width = CodebookWidth::of(bits).unwrap();
            let boundaries = bits.get_centroid_boundaries();
            // Exercise empty, sub-block, exact-block, odd-tail, and large dims.
            let dims: &[usize] = match bits {
                TQBits::Bits1 => &[8, 16, 24, 32, 40, 64, 128, 300],
                TQBits::Bits1_5 => &[6, 16, 22, 32, 64, 128],
                TQBits::Bits2 => &[4, 8, 12, 16, 20, 28, 32, 36, 128, 300],
                TQBits::Bits4 => &[2, 4, 6, 8, 14, 16, 30, 32, 34, 62, 64, 66, 128, 300],
                TQBits::Bits8 | TQBits::Bits16 => unreachable!(),
            };

            for &dim in dims {
                let padded_dim = TurboQuantizer::padded_dim(dim, bits);
                let mut cases: Vec<Vec<f64>> = vec![
                    vec![0.0; padded_dim],
                    vec![-0.0; padded_dim],
                    (0..padded_dim)
                        .map(|_| rng.random_range(-3.5..3.5))
                        .collect(),
                    (0..padded_dim)
                        .map(|i| f64::from(boundaries[i % boundaries.len()]))
                        .collect(),
                    (0..padded_dim)
                        .map(|i| {
                            let b = boundaries[i % boundaries.len()];
                            match i % 3 {
                                0 => f64::from(b.next_down()),
                                1 => f64::from(b),
                                _ => f64::from(b.next_up()),
                            }
                        })
                        .collect(),
                ];
                // Subnormal f64 that rounds to +0.0_f32 (tests f64->f32 cast parity),
                // ±Inf, and NaN in both lane-0 and tail positions.
                for special in [
                    1e-50_f64,
                    -1e-50_f64,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    f64::NAN,
                ] {
                    let mut mixed = cases[2].clone();
                    mixed[0] = special;
                    mixed[padded_dim - 1] = special;
                    cases.push(mixed);
                    cases.push(vec![special; padded_dim]);
                }

                for &mode in &[TQMode::Normal, TQMode::Plus] {
                    let ec = match mode {
                        TQMode::Normal => None,
                        TQMode::Plus => Some(ErrorCorrection::new(
                            (0..padded_dim)
                                .map(|_| rng.random_range(-0.25..0.25))
                                .collect(),
                            (0..padded_dim)
                                .map(|_| rng.random_range(0.75..1.25))
                                .collect(),
                        )),
                    };
                    for &distance in &[
                        DistanceType::Dot,
                        DistanceType::Cosine,
                        DistanceType::L2,
                        DistanceType::L1,
                    ] {
                        let tq = TurboQuantizer::new(
                            dim,
                            bits,
                            mode,
                            distance,
                            TQRotation::Padded,
                            ec.as_ref()
                                .map(|e| ErrorCorrection::new(e.shift.clone(), e.scale.clone())),
                        );
                        let code_bytes = width.code_bytes(padded_dim);
                        let l2_length = match distance {
                            DistanceType::Cosine => None,
                            DistanceType::Dot | DistanceType::L2 | DistanceType::L1 => Some(2.5),
                        };

                        for (case_idx, values) in cases.iter().enumerate() {
                            let mut ref_buf = values.clone();
                            let reference = tq.finish_quantize(&mut ref_buf, l2_length);
                            let (ref_codes, ref_extras) = tq.split_vector(&reference);

                            let mut prev_backend_out: Option<Vec<u8>> = None;
                            for &backend in &backends {
                                let mut got_buf = values.clone();
                                let got =
                                    tq.finish_codebook(backend, width, &mut got_buf, l2_length);
                                let (got_codes, got_extras) = tq.split_vector(&got);

                                // 1. Packed code bytes must be 100% bit-identical to reference.
                                assert_eq!(
                                    got_codes, ref_codes,
                                    "{backend:?} {bits:?} {mode:?} {distance:?} dim={dim} case={case_idx}: codes mismatch"
                                );
                                // 2. Buffer mutation must be bit-identical to reference.
                                let to_bits =
                                    |b: &[f64]| b.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
                                assert_eq!(
                                    to_bits(&got_buf),
                                    to_bits(&ref_buf),
                                    "{backend:?} {bits:?} {mode:?} {distance:?} dim={dim} case={case_idx}: buf mismatch"
                                );
                                // 3. All backends (AVX2 and Scalar) must be bit-identical to each other.
                                if let Some(prev) = &prev_backend_out {
                                    assert_eq!(
                                        got, *prev,
                                        "{backend:?} vs Scalar {bits:?} {mode:?} {distance:?} dim={dim} case={case_idx}: backend divergence"
                                    );
                                } else {
                                    prev_backend_out = Some(got.clone());
                                }
                                // 4. Extras: exact for L1 and TQ+ (and exact l2_length / ec_correction),
                                //    and within <= 1 ULP for histogram-summed Normal scaling_factor.
                                if distance == DistanceType::L1 || mode == TQMode::Plus {
                                    assert_eq!(
                                        got_extras.as_bytes(),
                                        ref_extras.as_bytes(),
                                        "{backend:?} {bits:?} {mode:?} {distance:?} dim={dim} case={case_idx}: extras mismatch"
                                    );
                                } else {
                                    let got_sf = got_extras.scaling_factor();
                                    let ref_sf = ref_extras.scaling_factor();
                                    assert_eq!(
                                        got_sf.is_nan(),
                                        ref_sf.is_nan(),
                                        "{backend:?} {bits:?} {distance:?} dim={dim} case={case_idx}: NaN mismatch"
                                    );
                                    if !got_sf.is_nan() {
                                        let ulp_diff = got_sf.to_bits().abs_diff(ref_sf.to_bits());
                                        assert!(
                                            ulp_diff <= 1,
                                            "{backend:?} {bits:?} {distance:?} dim={dim} case={case_idx}: scaling_factor ulp diff {ulp_diff} (got={got_sf}, ref={ref_sf})"
                                        );
                                    }
                                    if distance == DistanceType::L2 {
                                        assert_eq!(
                                            got_extras.l2_length().to_bits(),
                                            ref_extras.l2_length().to_bits()
                                        );
                                    }
                                }
                                assert_eq!(got_codes.len(), code_bytes);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Output byte length must be ceil(dim * bit_size / 8).
    #[test]
    fn quantize_output_byte_length() {
        let dims = [64, 128, 300, 384, 512, 768, 1024, 1536];
        let bit_widths = [TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4];

        for &bits in &bit_widths {
            for &dim in &dims {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let mut buf = vec![0.0f64; tq.padded_dim];
                let vec = vec![0.1; dim];
                let result = tq.quantize(&vec, &mut buf);
                let expected_bytes = tq.quantized_size();
                assert_eq!(
                    result.len(),
                    expected_bytes,
                    "dim={dim}, bits={bits:?}: expected {expected_bytes} bytes, got {}",
                    result.len()
                );
            }
        }
    }

    /// Quantizing the same vector twice must produce identical output.
    #[test]
    fn quantize_deterministic() {
        let mut rng = StdRng::seed_from_u64(123);

        for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
            for &dim in &[127, 128, 300, 513, 768] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let mut buf = vec![0.0f64; tq.padded_dim];
                let vec: Vec<f32> = (0..dim).map(|_| rng.random_range(-2.0..2.0)).collect();

                let r1 = tq.quantize(&vec, &mut buf);
                let r2 = tq.quantize(&vec, &mut buf);
                assert_eq!(r1, r2, "dim={dim}, bits={bits:?}: non-deterministic output");
            }
        }
    }

    /// A zero vector, after rotation, stays zero. All indices should map to the
    /// middle boundary region (centroids are symmetric around 0).
    #[test]
    fn quantize_zero_vector() {
        for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
            let n_centroids = 1u8 << bits.bit_size();
            // For symmetric centroids around 0, zero maps to either of the two
            // middle indices. With boundaries being midpoints of consecutive
            // centroids, 0.0 lands at boundary n_centroids/2 - 1 or n_centroids/2.
            let middle_low = n_centroids / 2 - 1;
            let middle_high = n_centroids / 2;

            for &dim in &[127, 128, 256, 512, 513] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let mut buf = vec![0.0f64; tq.padded_dim];
                let vec = vec![0.0; dim];
                let result = tq.quantize(&vec, &mut buf);
                let indices = unpack_indices(&result, dim, bits);

                for (d, &idx) in indices.iter().enumerate() {
                    assert!(
                        idx == middle_low || idx == middle_high,
                        "dim={dim}, bits={bits:?}, d={d}: zero-vector index {idx} \
                         not in [{middle_low}, {middle_high}]"
                    );
                }
            }
        }
    }

    /// Non-power-of-2 dimensions should work correctly (the rotation decomposes
    /// into power-of-2 chunks internally).
    #[test]
    fn quantize_non_power_of_two_dims() {
        let mut rng = StdRng::seed_from_u64(42);
        // Focus on small and odd dims where the Hadamard decomposition
        // into power-of-2 chunks is most likely to trip. The larger
        // non-pow-2 sizes are already covered by quantize_output_byte_length.
        let odd_dims = [3, 50, 127, 700, 1025];

        for &dim in &odd_dims {
            for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let n_centroids = 1u8 << bits.bit_size();
                let vec: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();

                let mut buf = vec![0.0f64; tq.padded_dim];
                let result = tq.quantize(&vec, &mut buf);

                // Correct length.
                let expected_bytes = tq.quantized_size();
                assert_eq!(result.len(), expected_bytes, "dim={dim}, bits={bits:?}");

                // All indices in range.
                let indices = unpack_indices(&result, dim, bits);
                for &idx in &indices {
                    assert!(
                        idx < n_centroids,
                        "dim={dim}, bits={bits:?}: index {idx} out of range"
                    );
                }
            }
        }
    }

    /// Feeding the centroid values yielded by `unpack_vector` back into
    /// `pack_vector` must reproduce the same bytes — and decode to the same
    /// values — across a variety of dims and bit widths.
    #[test]
    fn pack_unpack_vector_roundtrip() {
        let mut rng = StdRng::seed_from_u64(321);

        for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
            let centroids = bits.get_centroids();
            let n_centroids = 1u8 << bits.bit_size();

            for &dim in &[1, 64, 127, 128, 300, 768, 1025] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);
                let indices: Vec<u8> = (0..dim).map(|_| rng.random_range(0..n_centroids)).collect();
                let values: Vec<f64> = indices
                    .iter()
                    .map(|&idx| f64::from(centroids[idx as usize]))
                    .collect();

                // Cosine extras are 4 bytes (centroid_norm); dummy value is fine
                // for this test since we only inspect the unpacked centroid values.
                let dummy_extras = 1.0_f32.to_le_bytes();
                let packed = tq.pack_vector(
                    values.iter().copied(),
                    TqVectorExtras::from_bytes(&dummy_extras),
                );

                let out: Vec<f64> = tq.unpack_vector(&packed).0.collect();

                for (i, (&expected, &value)) in values.iter().zip(out.iter()).enumerate() {
                    assert_eq!(
                        value, expected,
                        "dim={dim}, bits={bits:?}, i={i}: \
                         decoded to {value}, expected {expected}"
                    );
                }
            }
        }
    }

    /// Quantized scores (symmetric and asymmetric paths) stay within tolerance
    /// of the true dot/cosine similarity across a range of pair similarities.
    #[test]
    fn score_approximates_true_similarity() {
        for dim in [127, 128, 300, 512, 513, 1000, 1024, 1025, 2000, 4000] {
            let bits = TQBits::Bits4;
            let mut rng = StdRng::seed_from_u64(42);

            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                for &similarity in &[0.2f32, 0.5, 0.8] {
                    let (a_raw, b_raw) =
                        generate_random_vector_pair_with_similarity(dim, similarity, &mut rng);

                    // Cosine path requires unit-norm inputs.
                    let (a, b) = match distance {
                        DistanceType::Cosine => {
                            (normalize_vector(&a_raw), normalize_vector(&b_raw))
                        }
                        DistanceType::Dot => (a_raw, b_raw),
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };

                    let true_score = dot_f32_impl(a.iter().copied(), b.iter().copied());

                    let a_q = tq.quantize(&a, &mut buf);
                    let b_q = tq.quantize(&b, &mut buf);

                    let sym = tq.score_symmetric(&a_q, &b_q);
                    let asym = asymmetric_score_helper(&tq, &a, &b_q);

                    // Cosine scores are bounded in [-1, 1]; Dot scales with ||a||*||b||.
                    let scale = match distance {
                        DistanceType::Cosine => 1.0,
                        DistanceType::Dot => (l2_norm(&a) * l2_norm(&b)) as f32,
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };
                    let tol = 0.05 * scale;

                    assert!(
                        (sym - true_score).abs() < tol,
                        "symmetric: distance={distance:?}, similarity={similarity}, \
                     got {sym}, expected {true_score} (tol {tol})"
                    );
                    assert!(
                        (asym - true_score).abs() < tol,
                        "asymmetric: distance={distance:?}, similarity={similarity}, \
                     got {asym}, expected {true_score} (tol {tol})"
                    );
                }
            }
        }
    }

    /// score(v, v) must recover ‖v‖² for Dot and 1.0 for Cosine, across both
    /// symmetric and asymmetric scoring paths.
    #[test]
    fn score_self_similarity() {
        let bits = TQBits::Bits4;

        for dim in [127, 128, 300, 512, 513, 1024, 1025, 2000] {
            let mut rng = StdRng::seed_from_u64(42);

            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                let raw = random_vector(dim, &mut rng);
                let v = match distance {
                    DistanceType::Cosine => normalize_vector(&raw),
                    DistanceType::Dot => raw,
                    DistanceType::L1 | DistanceType::L2 => unreachable!(),
                };

                let expected = match distance {
                    DistanceType::Cosine => 1.0,
                    DistanceType::Dot => (l2_norm(&v) * l2_norm(&v)) as f32,
                    DistanceType::L1 | DistanceType::L2 => unreachable!(),
                };
                let tol = 0.05 * expected.abs().max(1.0);

                let v_q = tq.quantize(&v, &mut buf);

                let sym = tq.score_symmetric(&v_q, &v_q);
                let asym = asymmetric_score_helper(&tq, &v, &v_q);

                assert!(
                    (sym - expected).abs() < tol,
                    "symmetric: dim={dim}, distance={distance:?}, \
                     got {sym}, expected {expected} (tol {tol})"
                );
                assert!(
                    (asym - expected).abs() < tol,
                    "asymmetric: dim={dim}, distance={distance:?}, \
                     got {asym}, expected {expected} (tol {tol})"
                );
            }
        }
    }

    /// score(v, -v) must recover -‖v‖² for Dot and -1.0 for Cosine across both
    /// scoring paths — the sign correctness check on the negative end.
    #[test]
    fn score_antipodal_is_negative() {
        let bits = TQBits::Bits4;

        for dim in [127, 128, 300, 512, 513, 1024, 1025, 2000] {
            let mut rng = StdRng::seed_from_u64(42);

            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                let raw = random_vector(dim, &mut rng);
                let v = match distance {
                    DistanceType::Cosine => normalize_vector(&raw),
                    DistanceType::Dot => raw,
                    DistanceType::L1 | DistanceType::L2 => unreachable!(),
                };
                let neg_v: Vec<f32> = v.iter().map(|&x| -x).collect();

                let expected = match distance {
                    DistanceType::Cosine => -1.0,
                    DistanceType::Dot => -(l2_norm(&v) * l2_norm(&v)) as f32,
                    DistanceType::L1 | DistanceType::L2 => unreachable!(),
                };
                let tol = 0.05 * expected.abs().max(1.0);

                let v_q = tq.quantize(&v, &mut buf);
                let neg_q = tq.quantize(&neg_v, &mut buf);

                let sym = tq.score_symmetric(&v_q, &neg_q);
                let asym = asymmetric_score_helper(&tq, &v, &neg_q);

                assert!(
                    (sym - expected).abs() < tol,
                    "symmetric: dim={dim}, distance={distance:?}, \
                     got {sym}, expected {expected} (tol {tol})"
                );
                assert!(
                    (asym - expected).abs() < tol,
                    "asymmetric: dim={dim}, distance={distance:?}, \
                     got {asym}, expected {expected} (tol {tol})"
                );
            }
        }
    }

    /// Higher bit widths must produce lower mean-absolute scoring error:
    /// MAE(Bits4) ≤ MAE(Bits2) ≤ MAE(Bits1) across a batch of random pairs.
    #[test]
    fn higher_bits_reduce_error() {
        let n_pairs = 32;

        for dim in [512, 513] {
            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let mae = |bits: TQBits| -> f32 {
                    let mut rng = StdRng::seed_from_u64(42);
                    let tq = make_tq(dim, bits, distance);
                    let mut buf = vec![0.0f64; tq.padded_dim];

                    let total: f32 = (0..n_pairs)
                        .map(|_| {
                            let (a_raw, b_raw) =
                                generate_random_vector_pair_with_similarity(dim, 0.5, &mut rng);
                            let (a, b) = match distance {
                                DistanceType::Cosine => {
                                    (normalize_vector(&a_raw), normalize_vector(&b_raw))
                                }
                                DistanceType::Dot => (a_raw, b_raw),
                                DistanceType::L1 | DistanceType::L2 => unreachable!(),
                            };
                            let truth = dot_f32_impl(a.iter().copied(), b.iter().copied());
                            let a_q = tq.quantize(&a, &mut buf);
                            let b_q = tq.quantize(&b, &mut buf);
                            (tq.score_symmetric(&a_q, &b_q) - truth).abs()
                        })
                        .sum();
                    total / n_pairs as f32
                };

                let mae_1 = mae(TQBits::Bits1);
                let mae_2 = mae(TQBits::Bits2);
                let mae_4 = mae(TQBits::Bits4);

                assert!(
                    mae_4 <= mae_2 && mae_2 <= mae_1,
                    "dim={dim}, distance={distance:?}: MAE not monotonic in bits — \
                     Bits1={mae_1}, Bits2={mae_2}, Bits4={mae_4}"
                );
            }
        }
    }

    /// Scoring extreme-magnitude (but f32-in-range) vectors must produce finite
    /// results — not NaN or ±Inf — on both symmetric and asymmetric paths.
    #[test]
    fn score_extreme_magnitudes_finite() {
        let bits = TQBits::Bits4;

        for dim in [127, 128, 513] {
            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                for &val in &[1000.0f32, -1000.0, 1e6, -1e6] {
                    let raw = vec![val; dim];
                    let v = match distance {
                        DistanceType::Cosine => normalize_vector(&raw),
                        DistanceType::Dot => raw,
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };

                    let v_q = tq.quantize(&v, &mut buf);
                    let sym = tq.score_symmetric(&v_q, &v_q);
                    let asym = asymmetric_score_helper(&tq, &v, &v_q);

                    assert!(
                        sym.is_finite(),
                        "symmetric: dim={dim}, distance={distance:?}, val={val}: got {sym}"
                    );
                    assert!(
                        asym.is_finite(),
                        "asymmetric: dim={dim}, distance={distance:?}, val={val}: got {asym}"
                    );
                }
            }
        }
    }

    /// Quantized scoring preserves candidate ordering: ranking by quantized
    /// scores matches ranking by true scores on all but a small fraction of
    /// pairwise comparisons.
    #[test]
    fn rank_preservation() {
        let bits = TQBits::Bits4;

        for dim in [512, 513] {
            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let mut rng = StdRng::seed_from_u64(42);
                let tq = make_tq(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                let query_raw = random_vector(dim, &mut rng);
                let similarities: Vec<f32> = (1..=10).map(|i| i as f32 / 10.0).collect();
                let candidates_raw: Vec<Vec<f32>> = similarities
                    .iter()
                    .map(|&s| {
                        let noise = random_vector(dim, &mut rng);
                        query_raw
                            .iter()
                            .zip(&noise)
                            .map(|(&q, &n)| s * q + (1.0 - s) * n)
                            .collect()
                    })
                    .collect();

                let query = match distance {
                    DistanceType::Cosine => normalize_vector(&query_raw),
                    DistanceType::Dot => query_raw,
                    DistanceType::L1 | DistanceType::L2 => unreachable!(),
                };
                let candidates: Vec<Vec<f32>> = candidates_raw
                    .iter()
                    .map(|c| match distance {
                        DistanceType::Cosine => normalize_vector(c),
                        DistanceType::Dot => c.clone(),
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    })
                    .collect();

                let true_scores: Vec<f32> = candidates
                    .iter()
                    .map(|c| dot_f32_impl(query.iter().copied(), c.iter().copied()))
                    .collect();
                let quant_scores: Vec<f32> = candidates
                    .iter()
                    .map(|c| {
                        let cq = tq.quantize(c, &mut buf);
                        asymmetric_score_helper(&tq, &query, &cq)
                    })
                    .collect();

                let n = candidates.len();
                let mut inversions = 0;
                for i in 0..n {
                    for j in (i + 1)..n {
                        let true_sign = (true_scores[i] - true_scores[j]).signum();
                        let quant_sign = (quant_scores[i] - quant_scores[j]).signum();
                        if true_sign != 0.0 && true_sign != quant_sign {
                            inversions += 1;
                        }
                    }
                }
                let total_pairs = n * (n - 1) / 2;

                assert!(
                    inversions * 100 < 15 * total_pairs,
                    "dim={dim}, distance={distance:?}: {inversions}/{total_pairs} pairs inverted"
                );
            }
        }
    }

    /// Dot scoring scales linearly with vector magnitude:
    /// score(q, k·v) ≈ k·⟨q,v⟩  and  score(k·q, k·v) ≈ k²·⟨q,v⟩.
    /// Guards that the stored l2_length extras correctly restore scale.
    /// (Cosine's contract requires unit-norm inputs, so scaling is out-of-scope.)
    #[test]
    fn score_linearity_dot() {
        let bits = TQBits::Bits4;

        for dim in [512, 513] {
            let mut rng = StdRng::seed_from_u64(42);
            let tq = make_tq(dim, bits, DistanceType::Dot);
            let mut buf = vec![0.0f64; tq.padded_dim];

            let (q, v) = generate_random_vector_pair_with_similarity(dim, 0.5, &mut rng);
            let true_dot = dot_f32_impl(q.iter().copied(), v.iter().copied());

            for &k in &[0.5f32, 2.0, 5.0] {
                let q_scaled: Vec<f32> = q.iter().map(|&x| x * k).collect();
                let v_scaled: Vec<f32> = v.iter().map(|&x| x * k).collect();

                let q_scaled_q = tq.quantize(&q_scaled, &mut buf);
                let v_scaled_q = tq.quantize(&v_scaled, &mut buf);

                let expected_asym = k * true_dot;
                let expected_sym = k * k * true_dot;

                let asym = asymmetric_score_helper(&tq, &q, &v_scaled_q);
                let sym = tq.score_symmetric(&q_scaled_q, &v_scaled_q);

                let tol_asym = 0.05 * (l2_norm(&q) * l2_norm(&v_scaled)) as f32;
                let tol_sym = 0.05 * (l2_norm(&q_scaled) * l2_norm(&v_scaled)) as f32;

                assert!(
                    (asym - expected_asym).abs() < tol_asym,
                    "asymmetric: dim={dim}, k={k}, got {asym}, expected {expected_asym} (tol {tol_asym})"
                );
                assert!(
                    (sym - expected_sym).abs() < tol_sym,
                    "symmetric: dim={dim}, k={k}, got {sym}, expected {expected_sym} (tol {tol_sym})"
                );
            }
        }
    }

    /// Edge cases for the pack/unpack roundtrip: uniform all-min and all-max
    /// centroid values exercise the bit-packing boundaries.
    #[test]
    fn pack_unpack_vector_uniform_indices() {
        for &bits in &[TQBits::Bits1, TQBits::Bits1_5, TQBits::Bits2, TQBits::Bits4] {
            let centroids = bits.get_centroids();
            let max_idx = (1u8 << bits.bit_size()) - 1;

            for &dim in &[1, 8, 128, 513] {
                let tq = make_tq(dim, bits, DistanceType::Cosine);

                for &idx in &[0u8, max_idx] {
                    let expected = f64::from(centroids[idx as usize]);
                    let values = vec![expected; dim];
                    // Cosine extras are 4 bytes (centroid_norm); dummy value is
                    // fine here since we only inspect the unpacked centroid values.
                    let dummy_extras = 1.0_f32.to_le_bytes();
                    let packed = tq.pack_vector(
                        values.iter().copied(),
                        TqVectorExtras::from_bytes(&dummy_extras),
                    );

                    let out: Vec<f64> = tq.unpack_vector(&packed).0.collect();

                    // unpack_vector yields padded_dim values; only the first
                    // dim correspond to caller input, the rest are padding.
                    for (i, &v) in out.iter().take(dim).enumerate() {
                        assert_eq!(v, expected, "dim={dim}, bits={bits:?}, idx={idx}, i={i}");
                    }
                }
            }
        }
    }

    /// With [`TQRotation::Unpadded`], the rotation must never touch the zero
    /// padding: after `preprocess_into` every padded coordinate is *exactly*
    /// 0.0, for every bit width's padding amount.
    #[test]
    fn unpadded_rotation_keeps_padding_zero() {
        let mut rng = StdRng::seed_from_u64(42);

        // `Bits1_5` is absent: it rotates into its x1.5 padding, so
        // `TurboQuantizer::new` requires `TQRotation::Padded` for it.
        for &bits in &[TQBits::Bits1, TQBits::Bits2, TQBits::Bits4] {
            // All odd, so every bit width gets a non-empty padding tail.
            for &dim in &[3usize, 7, 127, 513, 1025] {
                for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                    let tq = make_tq_unpadded(dim, bits, distance);
                    assert!(tq.padded_dim > dim, "test requires a padded dim");

                    let v = random_vector(dim, &mut rng);
                    // Poison the scratch tail to prove it is overwritten with zeros.
                    let mut buf = vec![f64::NAN; tq.padded_dim];
                    tq.preprocess_into(&v, &mut buf, true);

                    for (i, &x) in buf[dim..].iter().enumerate() {
                        assert!(
                            x == 0.0,
                            "dim={dim}, bits={bits:?}, {distance:?}: \
                             padding coord {} is {x}, expected exactly 0.0",
                            dim + i,
                        );
                    }
                }
            }
        }
    }

    /// For dims that need no padding, `Unpadded` and `Padded` rotations span
    /// the same coordinates and must be byte- and score-identical, so existing
    /// padding-free storages are unaffected by the rotation-span choice.
    #[test]
    fn unpadded_rotation_matches_padded_for_padding_free_dims() {
        let mut rng = StdRng::seed_from_u64(7);

        // `Bits1_5` is absent: it rotates into its x1.5 padding, so
        // `TurboQuantizer::new` requires `TQRotation::Padded` for it — and it has
        // no padding-free dims anyway, since `padded_dim(8)` is 16.
        for &bits in &[TQBits::Bits1, TQBits::Bits2, TQBits::Bits4] {
            // Multiples of 8 are padding-free for these bit widths.
            for &dim in &[8usize, 64, 128, 512] {
                for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                    let padded = make_tq(dim, bits, distance);
                    let unpadded = make_tq_unpadded(dim, bits, distance);
                    assert_eq!(padded.padded_dim, dim);

                    let raw = random_vector(dim, &mut rng);
                    let v = match distance {
                        DistanceType::Cosine => normalize_vector(&raw),
                        DistanceType::Dot => raw,
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };

                    let mut buf = vec![0.0f64; dim];
                    let q_padded = padded.quantize(&v, &mut buf);
                    let q_unpadded = unpadded.quantize(&v, &mut buf);
                    assert_eq!(
                        q_padded, q_unpadded,
                        "dim={dim}, bits={bits:?}, {distance:?}: encoded bytes diverge",
                    );

                    let s_padded = asymmetric_score_helper(&padded, &v, &q_padded);
                    let s_unpadded = asymmetric_score_helper(&unpadded, &v, &q_unpadded);
                    assert_eq!(
                        s_padded, s_unpadded,
                        "dim={dim}, bits={bits:?}, {distance:?}: scores diverge",
                    );
                }
            }
        }
    }

    /// Score quality must hold for padded (odd) dims with the unpadded
    /// rotation: same tolerance as `score_approximates_true_similarity`.
    #[test]
    fn unpadded_rotation_score_accuracy_padded_dims() {
        let bits = TQBits::Bits4;

        for dim in [127, 513, 1025] {
            let mut rng = StdRng::seed_from_u64(42);

            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq_unpadded(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                for &similarity in &[0.2f32, 0.5, 0.8] {
                    let (a_raw, b_raw) =
                        generate_random_vector_pair_with_similarity(dim, similarity, &mut rng);
                    let (a, b) = match distance {
                        DistanceType::Cosine => {
                            (normalize_vector(&a_raw), normalize_vector(&b_raw))
                        }
                        DistanceType::Dot => (a_raw, b_raw),
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };

                    let true_score = dot_f32_impl(a.iter().copied(), b.iter().copied());

                    let a_q = tq.quantize(&a, &mut buf);
                    let b_q = tq.quantize(&b, &mut buf);

                    let sym = tq.score_symmetric(&a_q, &b_q);
                    let asym = asymmetric_score_helper(&tq, &a, &b_q);

                    let scale = match distance {
                        DistanceType::Cosine => 1.0,
                        DistanceType::Dot => (l2_norm(&a) * l2_norm(&b)) as f32,
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };
                    let tol = 0.05 * scale;

                    assert!(
                        (sym - true_score).abs() < tol,
                        "symmetric: dim={dim}, {distance:?}, similarity={similarity}: \
                         got {sym}, expected {true_score} (tol {tol})"
                    );
                    assert!(
                        (asym - true_score).abs() < tol,
                        "asymmetric: dim={dim}, {distance:?}, similarity={similarity}: \
                         got {asym}, expected {true_score} (tol {tol})"
                    );
                }
            }
        }
    }

    /// The motivating property for [`TQRotation::Unpadded`] (TQ-as-datatype):
    /// re-quantizing a dequantized read-back must reproduce the same centroid
    /// codes even for padded (odd) dims. With a padded rotation the truncated
    /// padding tail re-enters quantization and perturbs every coordinate; with
    /// an unpadded rotation the padding stays zero on both sides of the trip.
    #[test]
    fn unpadded_rotation_roundtrip_preserves_codes_for_padded_dims() {
        let bits = TQBits::Bits4;

        for dim in [7, 127, 513, 1025] {
            let mut rng = StdRng::seed_from_u64(42);

            for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
                let tq = make_tq_unpadded(dim, bits, distance);
                let mut buf = vec![0.0f64; tq.padded_dim];

                for _ in 0..8 {
                    let raw = random_vector(dim, &mut rng);
                    let v = match distance {
                        DistanceType::Cosine => normalize_vector(&raw),
                        DistanceType::Dot => raw,
                        DistanceType::L1 | DistanceType::L2 => unreachable!(),
                    };

                    let q1 = tq.quantize(&v, &mut buf);

                    // Read-back exactly like the TQ-datatype storages do:
                    // dequantize, rotate back, drop the padding tail.
                    let mut deq = tq.dequantize::<f64>(&q1);
                    tq.apply_inverse_rotation(&mut deq);
                    let readback: Vec<f32> = deq[..dim].iter().map(|&x| x as f32).collect();

                    let q2 = tq.quantize(&readback, &mut buf);

                    let (codes1, _) = tq.split_vector(&q1);
                    let (codes2, _) = tq.split_vector(&q2);
                    assert_eq!(
                        codes1, codes2,
                        "dim={dim}, {distance:?}: centroid codes changed on round-trip",
                    );
                }
            }
        }
    }

    /// TQ+ 1 bit for L2 with [`TQRotation::Unpadded`] at a dim that isn't a multiple of 8: a
    /// vector and its negation, with the shift at zero. The padding stays zero in both, so their
    /// signs agree there and differ in every rotated coordinate, which is the opposite direction.
    /// The score and the vectors PiPNN partitions by both give their exact distance, and those
    /// vectors are zero in the padding, like the vectors they stand for.
    #[test]
    fn unpadded_angle_counts_rotated_coordinates() {
        let dim = 100;
        let padded_dim = TurboQuantizer::padded_dim(dim, TQBits::Bits1);
        assert!(padded_dim > dim);
        let tq = TurboQuantizer::new(
            dim,
            TQBits::Bits1,
            TQMode::Plus,
            DistanceType::L2,
            TQRotation::Unpadded,
            Some(ErrorCorrection::new(
                vec![0.0; padded_dim],
                vec![1.0; padded_dim],
            )),
        );
        let v = random_vector(dim, &mut StdRng::seed_from_u64(42));
        let negated: Vec<f32> = v.iter().map(|&x| -x).collect();
        let mut buf = vec![0.0; padded_dim];
        let (a, b) = (tq.quantize(&v, &mut buf), tq.quantize(&negated, &mut buf));
        let distance = 4.0 * l2_norm(&v).powi(2);

        let score = f64::from(tq.score_symmetric(&a, &b));
        assert!(
            (score - distance).abs() < 1e-4 * distance,
            "score {score}, distance {distance}",
        );

        let vector_a: Vec<f32> = tq.symmetric_vector(&a).collect();
        let vector_b: Vec<f32> = tq.symmetric_vector(&b).collect();
        let of_vectors: f64 = (vector_a.iter().zip(&vector_b))
            .map(|(&x, &y)| (f64::from(x) - f64::from(y)).powi(2))
            .sum();
        let padding = &vector_a[dim..];
        assert!(
            (of_vectors - distance).abs() < 1e-4 * distance,
            "distance of the vectors {of_vectors}, distance {distance}, padding {padding:?}",
        );
        assert!(padding.iter().all(|&x| x == 0.0), "padding {padding:?}");
    }

    /// Sanity-check that [`TurboQuantizer::precompute_query`] +
    /// [`TurboQuantizer::score_precomputed`] dispatch works for every
    /// supported bit width.  The precision-oriented tests above lock
    /// `TQBits::Bits4`, so the `EncodedQueryTQData::Bits1`/`Bits2` dispatch
    /// arms (and the Query1bitSimd / Query2bitSimd wiring behind them) would
    /// otherwise only be exercised by each kernel's own module-level parity
    /// tests, never through the integrated `precompute_query` path.
    ///
    /// The checks here are deliberately loose — 1-bit scoring discards almost
    /// all amplitude info so tight `|got − truth| < ε` asserts would be
    /// meaningless.  We require: finite output, self-similarity positive,
    /// antipodal negative, and a non-trivial gap between the two.
    #[rstest::rstest]
    #[case::bits1(TQBits::Bits1)]
    #[case::bits1_5(TQBits::Bits1_5)]
    #[case::bits2(TQBits::Bits2)]
    #[case::bits4(TQBits::Bits4)]
    #[case::bits8(TQBits::Bits8)]
    #[case::bits16(TQBits::Bits16)]
    fn score_precomputed_dispatches_all_bit_widths(#[case] bits: TQBits) {
        let dim = 512;

        for &distance in &[DistanceType::Dot, DistanceType::Cosine] {
            let mut rng = StdRng::seed_from_u64(0xD15_DA7C4); // same across distances → stable
            let tq = make_tq(dim, bits, distance);
            let mut buf = vec![0.0f64; tq.padded_dim];

            let raw = random_vector(dim, &mut rng);
            let v = match distance {
                DistanceType::Cosine => normalize_vector(&raw),
                DistanceType::Dot => raw,
                DistanceType::L1 | DistanceType::L2 => unreachable!(),
            };
            let neg_v: Vec<f32> = v.iter().map(|&x| -x).collect();

            let v_q = tq.quantize(&v, &mut buf);
            let neg_q = tq.quantize(&neg_v, &mut buf);

            let self_score = asymmetric_score_helper(&tq, &v, &v_q);
            let anti_score = asymmetric_score_helper(&tq, &v, &neg_q);

            assert!(
                self_score.is_finite() && anti_score.is_finite(),
                "non-finite score for {bits:?}/{distance:?}: self={self_score}, anti={anti_score}",
            );
            assert!(
                self_score > 0.0,
                "self-similarity should be positive for {bits:?}/{distance:?}, got {self_score}",
            );
            assert!(
                anti_score < 0.0,
                "antipodal score should be negative for {bits:?}/{distance:?}, got {anti_score}",
            );
            // Gap must be large relative to the score magnitudes — guards
            // against a constant-output or sign-swapped dispatch bug.
            let gap = self_score - anti_score;
            let ref_mag = self_score.abs().max(anti_score.abs());
            assert!(
                gap > ref_mag,
                "score spread too small for {bits:?}/{distance:?}: self={self_score}, anti={anti_score}",
            );
        }
    }

    /// `score_precomputed_batch` must reproduce per-vector `score_precomputed`
    /// bit-exactly for every bit width, distance, and mode, across run sizes
    /// that hit every kernel path (single vector, partial group, full runs).
    #[rstest::rstest]
    #[case(TQBits::Bits1)]
    #[case(TQBits::Bits1_5)]
    #[case(TQBits::Bits2)]
    #[case(TQBits::Bits4)]
    #[case(TQBits::Bits8)]
    #[case(TQBits::Bits16)]
    fn score_precomputed_batch_matches_single(#[case] bits: TQBits) {
        // 200 dims: the 4-bit kernels see a partial trailing block.
        let dim = 200;
        let count = 100;

        for &distance in &[
            DistanceType::Dot,
            DistanceType::Cosine,
            DistanceType::L2,
            DistanceType::L1,
        ] {
            for &mode in &[TQMode::Normal, TQMode::Plus] {
                // The grid widths have no TQ+ mode.
                if mode == TQMode::Plus && bits.grid_max().is_some() {
                    continue;
                }
                let mut rng = StdRng::seed_from_u64(0xBA7C4);
                let padded_dim = TurboQuantizer::padded_dim(dim, bits);
                let error_correction = match mode {
                    TQMode::Normal => None,
                    TQMode::Plus => Some(ErrorCorrection::new(
                        (0..padded_dim)
                            .map(|_| rng.random_range(-0.1..0.1))
                            .collect(),
                        (0..padded_dim)
                            .map(|_| rng.random_range(0.9..1.1))
                            .collect(),
                    )),
                };
                let tq = TurboQuantizer::new(
                    dim,
                    bits,
                    mode,
                    distance,
                    TQRotation::Padded,
                    error_correction,
                );

                let mut buf = vec![0.0f64; tq.padded_dim];
                let mut data = Vec::new();
                for _ in 0..count {
                    let v = match distance {
                        DistanceType::Cosine => normalize_vector(&random_vector(dim, &mut rng)),
                        DistanceType::Dot | DistanceType::L1 | DistanceType::L2 => {
                            random_vector(dim, &mut rng)
                        }
                    };
                    data.extend_from_slice(&tq.quantize(&v, &mut buf));
                }

                // Every record `quantize` produced has the same length.
                let stride = data.len() / count;
                let query = tq.precompute_query(&random_vector(dim, &mut rng));

                let single: Vec<f32> = (0..count)
                    .map(|v| tq.score_precomputed(&query, &data[v * stride..(v + 1) * stride]))
                    .collect();

                for run_len in [1, 7, count] {
                    let mut batched = vec![0.0f32; count];
                    for (run_idx, scores) in batched.chunks_mut(run_len).enumerate() {
                        let start = run_idx * run_len * stride;
                        tq.score_precomputed_batch(
                            &query,
                            &data[start..start + scores.len() * stride],
                            stride,
                            scores,
                        );
                    }
                    assert_eq!(
                        single, batched,
                        "batch mismatch for {bits:?}/{distance:?}/{mode:?} at run_len {run_len}",
                    );
                }
            }
        }
    }
}
