//! How the f32 vectors of [`IndexBuildVectors::f32_reader`] combine into the pair scores of the
//! CPU, so that a dot product of those vectors, computed elsewhere (on the GPU), reproduces them.

use quantization::DistanceType;
use quantization::turboquant::TQBits;

use super::IndexBuildVectors;
use crate::types::Distance;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectorStorage, QuantizedVectors,
};
use crate::vector_storage::{TurboScoring as _, VectorStorageEnum, VectorStorageRead as _};

/// How a pair score is made of the dot product of two f32 vectors and their per-vector values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum F32Metric {
    /// `dot + offset`, no per-vector value.
    Dot,
    /// `dot * inv_a * inv_b`, where the value of a vector is the inverse of its norm.
    CosineInvNorms,
    /// `2 * dot - n_a - n_b`, where the value of a vector is its squared norm.
    Euclid,
}

/// The combine of the dot product of two f32 vectors into their pair score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct F32ScoreForm {
    pub metric: F32Metric,
    /// Added to the dot product by [`F32Metric::Dot`], ignored by the others.
    pub offset: f32,
}

impl F32ScoreForm {
    const fn new(metric: F32Metric) -> Self {
        Self {
            metric,
            offset: 0.0,
        }
    }

    /// The per-vector value: the squared norm, summed in f64, for Euclid, the inverse of the norm
    /// for CosineInvNorms (0 for the zero vector, which then scores 0 as
    /// `cosine_similarity_bytes` does), 0 for Dot. As the dense matrix operands compute their aux
    /// values.
    #[must_use]
    pub fn vector_value(&self, vector: &[f32]) -> f32 {
        match self.metric {
            F32Metric::Dot => 0.0,
            F32Metric::Euclid => squared_norm(vector),
            F32Metric::CosineInvNorms => match squared_norm(vector) {
                0.0 => 0.0,
                norm => 1.0 / norm.sqrt(),
            },
        }
    }

    /// The pair score of two vectors with dot product `dot` and per-vector values `value_a` and
    /// `value_b`, in the operation order of the CPU. The tests' reference for the kernels, which
    /// combine the same way.
    #[cfg(test)]
    #[must_use]
    pub fn score(&self, dot: f32, value_a: f32, value_b: f32) -> f32 {
        match self.metric {
            F32Metric::Dot => dot + self.offset,
            F32Metric::CosineInvNorms => dot * value_a * value_b,
            F32Metric::Euclid => 2.0 * dot - value_a - value_b,
        }
    }
}

/// Summed in f64, so it stays exact for byte vectors of any dimension.
fn squared_norm(vector: &[f32]) -> f32 {
    vector
        .iter()
        .map(|&x| f64::from(x) * f64::from(x))
        .sum::<f64>() as f32
}

impl IndexBuildVectors<'_> {
    /// How the vectors of [`Self::f32_reader`] score as the CPU scores these vectors. `None`
    /// where there is no matrix scorer: Manhattan except with binary quantization, product
    /// quantization, sparse vectors, and multivectors.
    ///
    /// Not every form is exact: TurboQuant datatype vectors at 4 bits, and TurboQuant
    /// quantization at 1 and 1.5 bits for Euclid and at 2 and 4 bits, score only approximately.
    /// So do f16 vectors on aarch64, whose CPU kernels round each product to f16.
    #[must_use]
    pub fn f32_score_form(self) -> Option<F32ScoreForm> {
        match self {
            Self::Original(storage) => original_form(storage),
            Self::Quantized(quantized) => quantized_form(quantized, self),
        }
    }
}

/// Vectors scored as they are stored: Dot and Euclid, and Cosine as Dot, since the vectors are
/// stored normalized for it (byte vectors aren't, see [`byte`]). `None` for Manhattan.
fn plain(distance: Distance) -> Option<F32ScoreForm> {
    match distance {
        Distance::Dot | Distance::Cosine => Some(F32ScoreForm::new(F32Metric::Dot)),
        Distance::Euclid => Some(F32ScoreForm::new(F32Metric::Euclid)),
        Distance::Manhattan => None,
    }
}

/// Byte vectors are stored as they are, so Cosine divides by both norms.
fn byte(distance: Distance) -> Option<F32ScoreForm> {
    match distance {
        Distance::Cosine => Some(F32ScoreForm::new(F32Metric::CosineInvNorms)),
        Distance::Dot | Distance::Euclid | Distance::Manhattan => plain(distance),
    }
}

/// A TurboQuant datatype storage. The reader gives the vectors the scorer decodes, except at 4
/// bits, where the score scales each by its stored length and the reader by the RMS of its
/// centroids: approximate for every distance. Cosine divides the scale out, but the CPU's score
/// still isn't the cosine of the decoded vectors (up to 5.5e-3 relative error at 36 dimensions).
fn turbo(distance: Distance, bits: TQBits) -> Option<F32ScoreForm> {
    match bits {
        TQBits::Bits8 | TQBits::Bits16 => plain(distance),
        TQBits::Bits4 => match distance {
            Distance::Cosine => Some(F32ScoreForm::new(F32Metric::CosineInvNorms)),
            Distance::Dot | Distance::Euclid | Distance::Manhattan => plain(distance),
        },
        // No datatype stores them
        TQBits::Bits2 | TQBits::Bits1_5 | TQBits::Bits1 => None,
    }
}

fn original_form(storage: &VectorStorageEnum) -> Option<F32ScoreForm> {
    match storage {
        VectorStorageEnum::DenseVolatile(vs) => plain(vs.distance()),
        #[cfg(test)]
        VectorStorageEnum::DenseVolatileByte(vs) => byte(vs.distance()),
        #[cfg(test)]
        VectorStorageEnum::DenseVolatileHalf(vs) => plain(vs.distance()),

        VectorStorageEnum::DenseMemmap(vs) => plain(vs.distance()),
        VectorStorageEnum::DenseMemmapByte(vs) => byte(vs.distance()),
        VectorStorageEnum::DenseMemmapHalf(vs) => plain(vs.distance()),
        VectorStorageEnum::DenseGraphInline(vs) => plain(vs.distance()),
        VectorStorageEnum::DenseGraphInlineByte(vs) => byte(vs.distance()),
        VectorStorageEnum::DenseGraphInlineHalf(vs) => plain(vs.distance()),

        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUring(vs) => plain(vs.distance()),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUringByte(vs) => byte(vs.distance()),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUringHalf(vs) => plain(vs.distance()),

        VectorStorageEnum::DenseAppendableMemmap(vs) => plain(vs.distance()),
        VectorStorageEnum::DenseAppendableMemmapByte(vs) => byte(vs.distance()),
        VectorStorageEnum::DenseAppendableMemmapHalf(vs) => plain(vs.distance()),

        VectorStorageEnum::DenseTurboMemmap(vs) => turbo(vs.distance(), vs.quantizer().bits()),
        VectorStorageEnum::DenseTurboGraphInline(vs) => turbo(vs.distance(), vs.quantizer().bits()),
        VectorStorageEnum::DenseTurboAppendableMemmap(vs) => {
            turbo(vs.distance(), vs.quantizer().bits())
        }
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseTurboUring(vs) => turbo(vs.distance(), vs.quantizer().bits()),

        VectorStorageEnum::SparseVolatile(_)
        | VectorStorageEnum::SparseMmap(_)
        | VectorStorageEnum::EmptySparse(_) => None,
        VectorStorageEnum::MultiDenseVolatile(_)
        | VectorStorageEnum::MultiDenseAppendableMemmap(_)
        | VectorStorageEnum::MultiDenseAppendableMemmapByte(_)
        | VectorStorageEnum::MultiDenseAppendableMemmapHalf(_)
        | VectorStorageEnum::MultiDenseTurbo(_) => None,
        #[cfg(test)]
        VectorStorageEnum::MultiDenseVolatileByte(_)
        | VectorStorageEnum::MultiDenseVolatileHalf(_) => None,
        VectorStorageEnum::EmptyDense(_) => None,
    }
}

fn quantized_form(
    quantized: &QuantizedVectors,
    source: IndexBuildVectors<'_>,
) -> Option<F32ScoreForm> {
    let parameters = &quantized.config().vector_parameters;
    match quantized.get_storage() {
        // The reader's vectors are signs in `{-1, +1}^n` over `n = symmetric_dim`, whose dot
        // product is `n - 2 * differing_bits` and squared norm is `n`.
        QuantizedVectorStorage::BinaryRam(_)
        | QuantizedVectorStorage::BinaryMmap(_)
        | QuantizedVectorStorage::BinaryChunkedMmap(_) => {
            let symmetric_dim = source.f32_reader()?.dim();
            match parameters.distance_type {
                // Dot/Cosine score is `dim - 2 * differing_bits = dot + (dim - n)`.
                DistanceType::Dot | DistanceType::Cosine => Some(F32ScoreForm {
                    metric: F32Metric::Dot,
                    offset: parameters.dim as f32 - symmetric_dim as f32,
                }),
                // Negated squared L2 score is `-4 * differing_bits = 2 * dot - n - n`.
                DistanceType::L2 => Some(F32ScoreForm::new(F32Metric::Euclid)),
                // Negated L1 score is `-2 * differing_bits = dot - n`.
                DistanceType::L1 => Some(F32ScoreForm {
                    metric: F32Metric::Dot,
                    offset: -(symmetric_dim as f32),
                }),
            }
        }
        QuantizedVectorStorage::ScalarRam(_)
        | QuantizedVectorStorage::ScalarMmap(_)
        | QuantizedVectorStorage::ScalarChunkedMmap(_)
        | QuantizedVectorStorage::TQRam(_)
        | QuantizedVectorStorage::TQMmap(_)
        | QuantizedVectorStorage::TQChunkedMmap(_) => match parameters.distance_type {
            // Scalar quantization stores Cosine as Dot; TurboQuant's Cosine vectors are unit
            DistanceType::Dot | DistanceType::Cosine => Some(F32ScoreForm::new(F32Metric::Dot)),
            DistanceType::L2 => Some(F32ScoreForm::new(F32Metric::Euclid)),
            DistanceType::L1 => None,
        },
        QuantizedVectorStorage::PQRam(_)
        | QuantizedVectorStorage::PQMmap(_)
        | QuantizedVectorStorage::PQChunkedMmap(_)
        | QuantizedVectorStorage::ScalarRamMulti(_)
        | QuantizedVectorStorage::ScalarMmapMulti(_)
        | QuantizedVectorStorage::ScalarChunkedMmapMulti(_)
        | QuantizedVectorStorage::PQRamMulti(_)
        | QuantizedVectorStorage::PQMmapMulti(_)
        | QuantizedVectorStorage::PQChunkedMmapMulti(_)
        | QuantizedVectorStorage::BinaryRamMulti(_)
        | QuantizedVectorStorage::BinaryMmapMulti(_)
        | QuantizedVectorStorage::BinaryChunkedMmapMulti(_)
        | QuantizedVectorStorage::TQRamMulti(_)
        | QuantizedVectorStorage::TQMmapMulti(_)
        | QuantizedVectorStorage::TQChunkedMmapMulti(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::types::PointOffsetType;
    use half::f16;
    use quantization::turboquant::TQBits;
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};
    use rand_distr::StandardNormal;
    use rstest::rstest;

    use super::super::test_fixture::{Fixture, binary, scalar, turbo};
    use super::*;
    use crate::data_types::vectors::{VectorElementType, VectorRef};
    use crate::types::{
        BinaryQuantizationEncoding as Encoding, QuantizationConfig, TurboQuantBitSize as Bits,
    };
    use crate::vector_storage::VectorStorage as _;
    use crate::vector_storage::dense::volatile_dense_vector_storage::{
        new_volatile_dense_byte_vector_storage, new_volatile_dense_half_vector_storage,
        new_volatile_dense_vector_storage,
    };
    use crate::vector_storage::turbo::open_appendable_turbo_vector_storage;

    const POINTS: usize = 60;

    /// The f32 vectors of the first [`POINTS`] points.
    fn read_all(source: IndexBuildVectors<'_>) -> Vec<Vec<f32>> {
        let reader = source.f32_reader().unwrap();
        let ids: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let mut vectors = vec![Vec::new(); POINTS];
        reader
            .for_each_in_batch(&ids, &mut |i, vector, _| vectors[i] = vector.to_vec())
            .unwrap();
        vectors
    }

    /// How the CPU's score may round beyond f32 arithmetic.
    #[derive(Clone, Copy, Debug)]
    enum CpuRounding {
        F32,
        /// Each product rounded to f16, and for Euclid each difference too, as the f16 kernels of
        /// aarch64 do (`spaces/metric_f16/cpp/neon.c`).
        F16,
    }

    /// The most that rounding each term to f16 can change the score of `a` and `b` by: f16 rounds
    /// to a relative error of at most `u = 2^-11`, so a product by `u |x y|`, and a squared
    /// rounded difference by `3u (x - y)^2`.
    fn f16_rounding_bound(metric: F32Metric, a: &[f32], b: &[f32]) -> f32 {
        let u = f16::EPSILON.to_f32() / 2.0;
        a.iter()
            .zip(b)
            .map(|(&x, &y)| match metric {
                F32Metric::Euclid => 3.0 * u * (x - y) * (x - y),
                F32Metric::Dot | F32Metric::CosineInvNorms => u * (x * y).abs(),
            })
            .sum()
    }

    /// The GPU's way to score all pairs of the first [`POINTS`] points against the CPU's.
    fn assert_scores_as_the_cpu(
        source: IndexBuildVectors<'_>,
        expected: F32Metric,
        rounding: CpuRounding,
    ) {
        let form = source.f32_score_form().unwrap();
        assert_eq!(form.metric, expected);
        let vectors = read_all(source);
        let values: Vec<f32> = vectors.iter().map(|v| form.vector_value(v)).collect();
        for a in 0..POINTS {
            let scorer = source.pair_scorer(a as PointOffsetType).unwrap();
            for b in 0..POINTS {
                let dot = vectors[a]
                    .iter()
                    .zip(&vectors[b])
                    .map(|(x, y)| x * y)
                    .sum::<f32>();
                let got = form.score(dot, values[a], values[b]);
                let want = scorer.score(a as PointOffsetType, b as PointOffsetType);
                let scale = match form.metric {
                    F32Metric::Euclid => values[a] + values[b],
                    F32Metric::Dot | F32Metric::CosineInvNorms => 0.0,
                };
                let rounding_error = match rounding {
                    CpuRounding::F32 => 0.0,
                    CpuRounding::F16 => f16_rounding_bound(form.metric, &vectors[a], &vectors[b]),
                };
                assert!(
                    (got - want).abs() <= 1e-4 * want.abs().max(scale).max(1.0) + rounding_error,
                    "{a} {b}: {got} vs {want}"
                );
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Kind {
        F32,
        F16,
        U8,
        Turbo(TQBits),
    }

    /// A storage filled with random vectors as a segment stores them: normalized for Cosine, bytes
    /// for u8.
    fn original(
        kind: Kind,
        distance: Distance,
        dim: usize,
    ) -> (VectorStorageEnum, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let mut rng = StdRng::seed_from_u64(7);
        let vectors: Vec<Vec<f32>> = (0..POINTS)
            .map(|_| match kind {
                Kind::U8 => (0..dim).map(|_| f32::from(rng.random::<u8>())).collect(),
                Kind::F32 | Kind::F16 | Kind::Turbo(_) => {
                    let vector = (0..dim).map(|_| rng.sample(StandardNormal)).collect();
                    distance.preprocess_vector::<VectorElementType>(vector)
                }
            })
            .collect();
        let mut storage = match kind {
            Kind::F32 => new_volatile_dense_vector_storage(dim, distance),
            Kind::F16 => new_volatile_dense_half_vector_storage(dim, distance),
            Kind::U8 => new_volatile_dense_byte_vector_storage(dim, distance),
            Kind::Turbo(bits) => VectorStorageEnum::DenseTurboAppendableMemmap(Box::new(
                open_appendable_turbo_vector_storage(dir.path(), dim, distance, bits, true)
                    .unwrap(),
            )),
        };
        for (id, vector) in vectors.iter().enumerate() {
            let id = id as PointOffsetType;
            storage.insert_vector(id, VectorRef::from(vector)).unwrap();
        }
        (storage, dir)
    }

    #[rstest]
    fn originals(
        #[values(
            Kind::F32,
            Kind::F16,
            Kind::U8,
            Kind::Turbo(TQBits::Bits8),
            Kind::Turbo(TQBits::Bits16)
        )]
        kind: Kind,
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
    ) {
        let _scope = ambient::test_guard();
        let (storage, _dir) = original(kind, distance, 37);
        let expected = match (kind, distance) {
            (Kind::U8, Distance::Cosine) => F32Metric::CosineInvNorms,
            (_, Distance::Euclid) => F32Metric::Euclid,
            (_, Distance::Dot | Distance::Cosine | Distance::Manhattan) => F32Metric::Dot,
        };
        let rounding = match kind {
            Kind::F16 => CpuRounding::F16,
            Kind::F32 | Kind::U8 | Kind::Turbo(_) => CpuRounding::F32,
        };
        assert_scores_as_the_cpu(IndexBuildVectors::Original(&storage), expected, rounding);
    }

    #[rstest]
    fn quantized_exact(
        #[values(
            scalar(),
            binary(Encoding::OneBit),
            binary(Encoding::OneAndHalfBits),
            binary(Encoding::TwoBits),
            turbo(Bits::Bits8)
        )]
        config: QuantizationConfig,
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid, Distance::Manhattan)]
        distance: Distance,
    ) {
        let is_binary = matches!(config, QuantizationConfig::Binary(_));
        // Measured approximate, see `approximate_formats_have_a_form`
        if matches!(config, QuantizationConfig::Scalar(_)) && distance == Distance::Dot {
            return;
        }
        // No matrix scorer: Manhattan exists for binary quantization only
        if distance == Distance::Manhattan && !is_binary {
            return;
        }
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(&config, distance, false);
        let expected = match distance {
            Distance::Euclid => F32Metric::Euclid,
            Distance::Dot | Distance::Cosine | Distance::Manhattan => F32Metric::Dot,
        };
        assert_scores_as_the_cpu(fixture.source(), expected, CpuRounding::F32);
    }

    #[rstest]
    fn quantized_turbo_plus_exact(
        #[values(Bits::Bits1, Bits::Bits1_5)] bits: Bits,
        #[values(Distance::Dot, Distance::Cosine)] distance: Distance,
    ) {
        let _scope = ambient::test_guard();
        let fixture = Fixture::new(&turbo(bits), distance, false);
        assert_scores_as_the_cpu(fixture.source(), F32Metric::Dot, CpuRounding::F32);
    }

    /// Formats that score only approximately, and so only have to have a form: TurboQuant TQ+
    /// at 1 and 1.5 bits for Euclid and at 2 and 4 bits, Turbo4 datatype storages, and scalar
    /// int8 Dot. Measured for two that look exact:
    /// - Turbo4 datatype Cosine at an even dimension: up to 5.5e-3 relative error (max over 60
    ///   points of 36 dimensions). The CPU score isn't the cosine of the decoded vectors: its
    ///   self-score is 0.9992, not 1.
    /// - Scalar int8 Dot: up to 1.2e-4 absolute error at scores near 1, above the 1e-4 of exact
    ///   cases. The form is algebraically right: it is the CPU's f32 score that is off by that
    ///   much from the f64 dot of the same vectors (the GPU-side combine is within 1e-7).
    #[test]
    fn approximate_formats_have_a_form() {
        let _scope = ambient::test_guard();
        let all = [Distance::Dot, Distance::Cosine, Distance::Euclid];
        let quantized = [Bits::Bits2, Bits::Bits4]
            .into_iter()
            .flat_map(|bits| all.map(|distance| (turbo(bits), distance)))
            .chain([Bits::Bits1, Bits::Bits1_5].map(|bits| (turbo(bits), Distance::Euclid)))
            .chain([(scalar(), Distance::Dot)]);
        for (config, distance) in quantized {
            let fixture = Fixture::new(&config, distance, false);
            let form = fixture.source().f32_score_form();
            assert!(form.is_some(), "{config:?} {distance:?}");
        }
        for distance in all {
            let (storage, _dir) = original(Kind::Turbo(TQBits::Bits4), distance, 36);
            let form = IndexBuildVectors::Original(&storage).f32_score_form();
            assert!(form.is_some(), "Turbo4 datatype {distance:?}");
        }
    }
}
