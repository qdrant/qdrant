use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::*;

/// Query lengths below one block, at whole blocks, and with every kind of rest after the last
/// block: none, scalar only, whole steps of the one-vector kernels, and both.
const DIMS: [usize; 12] = [1, 31, 100, 255, 256, 257, 272, 290, 512, 600, 768, 1031];

fn random_vector(rng: &mut StdRng, dim: usize) -> Vec<VectorElementTypeByte> {
    (0..dim).map(|_| rng.random()).collect()
}

/// Random vectors, the first one all zeros (cosine 0).
fn random_vectors(rng: &mut StdRng, dim: usize, count: usize) -> Vec<Vec<VectorElementTypeByte>> {
    (0..count)
        .map(|i| {
            if i == 0 {
                vec![0; dim]
            } else {
                random_vector(rng, dim)
            }
        })
        .collect()
}

/// Asserts that each score is bit for bit `M::similarity` of `query` and its vector.
fn assert_similarities<M: Metric<VectorElementTypeByte>>(
    label: &str,
    query: &[VectorElementTypeByte],
    vectors: &[Vec<VectorElementTypeByte>],
    scores: &[ScoreType],
) {
    assert_eq!(vectors.len(), scores.len());
    for (i, (vector, &score)) in vectors.iter().zip(scores).enumerate() {
        let expected = M::similarity(query, vector);
        assert_eq!(
            score.to_bits(),
            expected.to_bits(),
            "{label}, dim {}, vector {i} of {}: {score} vs {expected}",
            query.len(),
            vectors.len(),
        );
    }
}

/// The pass kernels of `S` this CPU runs, with their names.
fn supported_kernels<S: BytesSimilarity>() -> Vec<(&'static str, PassKernel<VectorElementTypeByte>)>
{
    let mut kernels: Vec<(&'static str, PassKernel<VectorElementTypeByte>)> = Vec::new();
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx")
            && is_x86_feature_detected!("avx2")
            && is_x86_feature_detected!("fma")
        {
            kernels.push(("avx2", avx2::similarity_bytes_blocked_avx2::<S>));
            if is_x86_feature_detected!("avx512f") && is_x86_feature_detected!("avx512bw") {
                kernels.push(("avx512", avx512::similarity_bytes_blocked_avx512::<S>));
            }
        }
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        if std::arch::is_aarch64_feature_detected!("neon") {
            kernels.push(("neon", neon::similarity_bytes_blocked_neon::<S>));
        }
        if std::arch::is_aarch64_feature_detected!("dotprod") {
            kernels.push(("neon_udot", neon::similarity_bytes_blocked_neon_udot::<S>));
        }
    }
    kernels
}

fn check_pass_kernels<S: BytesSimilarity, M: Metric<VectorElementTypeByte>>() {
    let mut rng = StdRng::seed_from_u64(42);
    for (name, kernel) in supported_kernels::<S>() {
        for dim in DIMS.into_iter().filter(|&dim| dim >= BLOCK) {
            for count in 1..=crate::spaces::dot_batch::MAX_PASS {
                let query = random_vector(&mut rng, dim);
                let vectors = random_vectors(&mut rng, dim, count);
                let pass: Vec<&[VectorElementTypeByte]> =
                    vectors.iter().map(Vec::as_slice).collect();
                let mut scores = vec![ScoreType::NAN; count];
                // SAFETY: the kernel is supported, the query has at least one block, and the
                // pass has at most `MAX_PASS` vectors of the query's length.
                unsafe { kernel(&query, &pass, &mut scores) };
                assert_similarities::<M>(name, &query, &vectors, &scores);
            }
        }
    }
}

fn check_batch<M: Metric<VectorElementTypeByte>>(
    batch: fn(&[VectorElementTypeByte], &[Vec<VectorElementTypeByte>], &mut [ScoreType]),
) {
    let mut rng = StdRng::seed_from_u64(42);
    for dim in DIMS {
        // Single vectors, one pass, and several passes of equal size
        for count in [0, 1, 2, 16, 17, 33, 64] {
            let query = random_vector(&mut rng, dim);
            let vectors = random_vectors(&mut rng, dim, count);
            let mut scores = vec![ScoreType::NAN; count];
            batch(&query, &vectors, &mut scores);
            assert_similarities::<M>("batch", &query, &vectors, &scores);
        }
    }
}

#[test]
fn bytes_dot_pass_kernels_match_similarity() {
    check_pass_kernels::<Dot, DotProductMetric>();
}

#[test]
fn bytes_cosine_pass_kernels_match_similarity() {
    check_pass_kernels::<Cosine, CosineMetric>();
}

#[test]
fn dot_similarity_bytes_batch_matches_similarity() {
    check_batch::<DotProductMetric>(dot_similarity_bytes_batch);
}

#[test]
fn cosine_similarity_bytes_batch_matches_similarity() {
    check_batch::<CosineMetric>(cosine_similarity_bytes_batch);
}
