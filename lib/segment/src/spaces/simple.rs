use common::types::ScoreType;

use super::dot_batch::dot_similarity_batch;
use super::metric::{Metric, MetricPostProcessing, default_similarity_batch};
#[cfg(target_arch = "x86_64")]
use super::simple_avx::*;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
use super::simple_neon::*;
#[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
use super::simple_sse::*;
use super::tools::{is_length_zero_or_normalized, normalize_with_f64};
use crate::data_types::vectors::{DenseVector, VectorElementType};
use crate::types::Distance;

#[cfg(target_arch = "x86_64")]
pub(crate) const MIN_DIM_SIZE_AVX: usize = 32;

#[cfg(any(
    target_arch = "x86",
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_feature = "neon")
))]
pub(crate) const MIN_DIM_SIZE_SIMD: usize = 16;

#[derive(Clone)]
pub struct DotProductMetric;

#[derive(Clone)]
pub struct CosineMetric;

#[derive(Clone)]
pub struct EuclidMetric;

#[derive(Clone)]
pub struct ManhattanMetric;

impl Metric<VectorElementType> for EuclidMetric {
    fn distance() -> Distance {
        Distance::Euclid
    }

    fn similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx")
                && is_x86_feature_detected!("fma")
                && v1.len() >= MIN_DIM_SIZE_AVX
            {
                return unsafe { euclid_similarity_avx(v1, v2) };
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            if is_x86_feature_detected!("sse") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { euclid_similarity_sse(v1, v2) };
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            if std::arch::is_aarch64_feature_detected!("neon") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { euclid_similarity_neon(v1, v2) };
            }
        }

        euclid_similarity(v1, v2)
    }

    fn similarity_batch(
        query: &[VectorElementType],
        vectors: &[impl AsRef<[VectorElementType]>],
        scores: &mut [ScoreType],
    ) {
        default_similarity_batch::<_, Self>(query, vectors, scores);
    }

    fn preprocess(vector: DenseVector) -> DenseVector {
        vector
    }
}

impl MetricPostProcessing for EuclidMetric {
    fn postprocess(score: ScoreType) -> ScoreType {
        score.abs().sqrt()
    }
}

impl Metric<VectorElementType> for ManhattanMetric {
    fn distance() -> Distance {
        Distance::Manhattan
    }

    fn similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx")
                && is_x86_feature_detected!("fma")
                && v1.len() >= MIN_DIM_SIZE_AVX
            {
                return unsafe { manhattan_similarity_avx(v1, v2) };
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            if is_x86_feature_detected!("sse") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { manhattan_similarity_sse(v1, v2) };
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            if std::arch::is_aarch64_feature_detected!("neon") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { manhattan_similarity_neon(v1, v2) };
            }
        }

        manhattan_similarity(v1, v2)
    }

    fn similarity_batch(
        query: &[VectorElementType],
        vectors: &[impl AsRef<[VectorElementType]>],
        scores: &mut [ScoreType],
    ) {
        default_similarity_batch::<_, Self>(query, vectors, scores);
    }

    fn preprocess(vector: DenseVector) -> DenseVector {
        vector
    }
}

impl MetricPostProcessing for ManhattanMetric {
    fn postprocess(score: ScoreType) -> ScoreType {
        score.abs()
    }
}

impl Metric<VectorElementType> for DotProductMetric {
    fn distance() -> Distance {
        Distance::Dot
    }

    fn similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx")
                && is_x86_feature_detected!("fma")
                && v1.len() >= MIN_DIM_SIZE_AVX
            {
                return unsafe { dot_similarity_avx(v1, v2) };
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            if is_x86_feature_detected!("sse") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { dot_similarity_sse(v1, v2) };
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            if std::arch::is_aarch64_feature_detected!("neon") && v1.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { dot_similarity_neon(v1, v2) };
            }
        }

        dot_similarity(v1, v2)
    }

    fn similarity_batch(
        query: &[VectorElementType],
        vectors: &[impl AsRef<[VectorElementType]>],
        scores: &mut [ScoreType],
    ) {
        dot_similarity_batch(query, vectors, scores);
    }

    fn preprocess(vector: DenseVector) -> DenseVector {
        vector
    }
}

impl MetricPostProcessing for DotProductMetric {
    fn postprocess(score: ScoreType) -> ScoreType {
        score
    }
}

/// Equivalent to DotProductMetric with normalization of the vectors in preprocessing.
impl Metric<VectorElementType> for CosineMetric {
    fn distance() -> Distance {
        Distance::Cosine
    }

    fn similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
        DotProductMetric::similarity(v1, v2)
    }

    fn similarity_batch(
        query: &[VectorElementType],
        vectors: &[impl AsRef<[VectorElementType]>],
        scores: &mut [ScoreType],
    ) {
        DotProductMetric::similarity_batch(query, vectors, scores);
    }

    fn preprocess(vector: DenseVector) -> DenseVector {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx")
                && is_x86_feature_detected!("fma")
                && vector.len() >= MIN_DIM_SIZE_AVX
            {
                return unsafe { cosine_preprocess_avx(vector) };
            }
        }

        #[cfg(any(target_arch = "x86", target_arch = "x86_64"))]
        {
            if is_x86_feature_detected!("sse") && vector.len() >= MIN_DIM_SIZE_SIMD {
                return unsafe { cosine_preprocess_sse(vector) };
            }
        }

        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            if std::arch::is_aarch64_feature_detected!("neon") && vector.len() >= MIN_DIM_SIZE_SIMD
            {
                return unsafe { cosine_preprocess_neon(vector) };
            }
        }

        cosine_preprocess(vector)
    }
}

impl MetricPostProcessing for CosineMetric {
    fn postprocess(score: ScoreType) -> ScoreType {
        score
    }
}

pub fn euclid_similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
    -v1.iter()
        .zip(v2)
        .map(|(a, b)| (a - b).powi(2))
        .sum::<ScoreType>()
}

pub fn manhattan_similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
    -v1.iter()
        .zip(v2)
        .map(|(a, b)| (a - b).abs())
        .sum::<ScoreType>()
}

pub fn cosine_preprocess(vector: DenseVector) -> DenseVector {
    let mut length: f32 = vector.iter().map(|x| x * x).sum();
    if length.is_infinite() || length < f32::EPSILON {
        return normalize_with_f64(vector);
    }
    if is_length_zero_or_normalized(length) {
        return vector;
    }
    length = length.sqrt();
    vector.iter().map(|x| x / length).collect()
}

pub fn dot_similarity(v1: &[VectorElementType], v2: &[VectorElementType]) -> ScoreType {
    v1.iter().zip(v2).map(|(a, b)| a * b).sum()
}

#[cfg(test)]
mod tests {
    use rand::RngExt;

    use super::*;

    #[test]
    fn test_cosine_preprocessing() {
        let res = <CosineMetric as Metric<VectorElementType>>::preprocess(vec![0.0, 0.0, 0.0, 0.0]);
        assert_eq!(res, vec![0.0, 0.0, 0.0, 0.0]);
    }

    /// Cosine similarity is invariant to positive scaling of the query, but squaring the
    /// components of a very large vector can overflow `f32` and collapse the normalized
    /// vector to zero. Cover the scalar, SSE and AVX preprocessing paths.
    #[test]
    fn test_cosine_preprocessing_with_overflow() {
        for dim in [4, 16, 32] {
            let base = [1.0, -2.0, 3.0, -4.0].repeat(dim / 4);
            let scaled = base.iter().map(|x| x * 9.669_448e24).collect();
            let base = <CosineMetric as Metric<VectorElementType>>::preprocess(base);
            let scaled = <CosineMetric as Metric<VectorElementType>>::preprocess(scaled);
            let score = <CosineMetric as Metric<VectorElementType>>::similarity(&base, &scaled);
            assert!((score - 1.0).abs() < 1e-6, "dimension {dim}: {score}");
        }
    }

    /// Cosine similarity is invariant to positive scaling, including small norms whose squared
    /// norm falls below `f32::EPSILON`, becomes subnormal, or underflows to zero in `f32`.
    /// Cover the scalar, SSE and AVX preprocessing paths.
    #[test]
    fn test_cosine_preprocessing_with_small_norm() {
        for dim in [2, 4, 16, 32] {
            let mut query = vec![0.0; dim];
            query[0] = 1.0;

            let mut small = vec![0.0; dim];
            small[0] = 0.00001;

            let mut competitor = vec![0.0; dim];
            competitor[0] = 1.0;
            competitor[1] = 1.0;

            let zero = vec![0.0; dim];

            let query = <CosineMetric as Metric<VectorElementType>>::preprocess(query);
            let small = <CosineMetric as Metric<VectorElementType>>::preprocess(small);
            let competitor = <CosineMetric as Metric<VectorElementType>>::preprocess(competitor);
            let zero_res = <CosineMetric as Metric<VectorElementType>>::preprocess(zero.clone());

            assert!(
                (small[0] - 1.0).abs() < 1e-6,
                "dimension {dim}: {:?}",
                &small[..2]
            );
            assert!(small[1..].iter().all(|&x| x == 0.0), "dimension {dim}");

            let small_score =
                <CosineMetric as Metric<VectorElementType>>::similarity(&query, &small);
            let competitor_score =
                <CosineMetric as Metric<VectorElementType>>::similarity(&query, &competitor);
            assert!(
                small_score > competitor_score,
                "dimension {dim}: {small_score} <= {competitor_score}"
            );
            assert!(
                (small_score - 1.0).abs() < 1e-6,
                "dimension {dim}: {small_score}"
            );
            assert_eq!(zero_res, zero, "dimension {dim}");
        }
    }

    #[test]
    fn test_cosine_preprocessing_with_underflow() {
        for dim in [2, 4, 16, 32] {
            let base: DenseVector = (0..dim)
                .map(|i| match i % 4 {
                    0 => 1.0,
                    1 => -2.0,
                    2 => 3.0,
                    _ => -4.0,
                })
                .collect();
            let base_norm = <CosineMetric as Metric<VectorElementType>>::preprocess(base.clone());

            for scale in [1e-20_f32, 1e-25_f32] {
                let scaled = base.iter().map(|x| x * scale).collect();
                let scaled_norm = <CosineMetric as Metric<VectorElementType>>::preprocess(scaled);
                let score = <CosineMetric as Metric<VectorElementType>>::similarity(
                    &base_norm,
                    &scaled_norm,
                );
                assert!(
                    (score - 1.0).abs() < 1e-6,
                    "dimension {dim}, scale {scale:e}: {score}"
                );
            }
        }

        // Subnormal squared components whose sum exceeds `f32::MIN_POSITIVE` must still
        // normalize accurately and stay idempotent on repeated preprocessing.
        let subnormal_sum = vec![1e-20_f32; 128];
        let once = <CosineMetric as Metric<VectorElementType>>::preprocess(subnormal_sum);
        let twice = <CosineMetric as Metric<VectorElementType>>::preprocess(once.clone());
        assert_eq!(once, twice);
    }

    /// If we preprocess a vector multiple times, we expect the same result.
    /// Renormalization should not produce something different.
    #[test]
    fn test_cosine_stable_preprocessing() {
        const DIM: usize = 1500;
        const ATTEMPTS: usize = 100;

        let mut rng = rand::rng();

        for attempt in 0..ATTEMPTS {
            let range = rng.random_range(-2.5..=0.0)..=rng.random_range(0.0..2.5);
            let vector: Vec<_> = (0..DIM).map(|_| rng.random_range(range.clone())).collect();

            // Preprocess and re-preprocess
            let preprocess1 = <CosineMetric as Metric<VectorElementType>>::preprocess(vector);
            let preprocess2: DenseVector =
                <CosineMetric as Metric<VectorElementType>>::preprocess(preprocess1.clone());

            // All following preprocess attempts must be the same
            assert_eq!(
                preprocess1, preprocess2,
                "renormalization is not stable (vector #{attempt})"
            );
        }
    }
}
