#![expect(clippy::wildcard_enum_match_arm, reason = "benchmarks")]

use std::hint::black_box;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::typelevel::True;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use quantization::encoded_storage::{EncodedStorageBuilder, TestEncodedStorageBuilder};
use quantization::encoded_vectors::{DistanceType, EncodedVectors, VectorParameters};
use quantization::encoded_vectors_binary::{
    self, BinaryParameters, BitsStoreType, EncodedQueryBQ, EncodedVectorsBin, Encoding,
    QueryEncoding,
};
use rand::{RngExt, SeedableRng};

fn generate_number(rng: &mut rand::rngs::SmallRng) -> f32 {
    let n = f32::signum(rng.random_range(-1.0..1.0));
    if n == 0.0 { 1.0 } else { n }
}

fn generate_vector(dim: usize, rng: &mut rand::rngs::SmallRng) -> Vec<f32> {
    (0..dim).map(|_| generate_number(rng)).collect()
}

fn binary_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("encode");

    let vectors_count = 100_000;
    let vector_dim = 1024;
    let mut rng = rand::rngs::SmallRng::seed_from_u64(42);
    let mut vectors: Vec<Vec<f32>> = (0..vectors_count)
        .map(|_| generate_vector(vector_dim, &mut rng))
        .collect();
    for _ in 0..vectors_count {
        let vector: Vec<f32> = (0..vector_dim).map(|_| rng.random()).collect();
        vectors.push(vector);
    }

    let quantized_vector_size = encoded_vectors_binary::get_quantized_vector_size_from_params::<u128>(
        vector_dim,
        Encoding::OneBit,
    );
    let encoded_u128 = EncodedVectorsBin::<u128, _>::encode(
        vectors.iter(),
        std::iter::repeat_n(true, vectors.len()),
        TestEncodedStorageBuilder::new(None, quantized_vector_size),
        &VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        },
        Encoding::OneBit,
        QueryEncoding::SameAsStorage,
        None,
        &AtomicBool::new(false),
    )
    .unwrap();

    let query = generate_vector(vector_dim, &mut rng);
    let encoded_query = encoded_u128.encode_query(&query);

    let _scope = ambient::test_guard();
    group.bench_function("score binary linear access u128", |b| {
        b.iter(|| {
            for i in 0..vectors_count as u32 {
                let s = encoded_u128.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u128.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });

    let permutation: Vec<u32> =
        rand::seq::index::sample(&mut rand::rng(), vectors_count, vectors_count)
            .into_iter()
            .map(|i| i as u32)
            .collect();

    group.bench_function("score binary random access u128", |b| {
        b.iter(|| {
            for &i in &permutation {
                let s = encoded_u128.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u128.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });

    let quantized_vector_size = encoded_vectors_binary::get_quantized_vector_size_from_params::<u8>(
        vector_dim,
        Encoding::OneBit,
    );
    let encoded_u8 = EncodedVectorsBin::<u8, _>::encode(
        vectors.iter(),
        std::iter::repeat_n(true, vectors.len()),
        TestEncodedStorageBuilder::new(None, quantized_vector_size),
        &VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        },
        Encoding::OneBit,
        QueryEncoding::SameAsStorage,
        None,
        &AtomicBool::new(false),
    )
    .unwrap();

    let query = generate_vector(vector_dim, &mut rng);
    let encoded_query = encoded_u8.encode_query(&query);

    group.bench_function("score binary linear access u8", |b| {
        b.iter(|| {
            for i in 0..vectors_count as u32 {
                let s = encoded_u8.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u8.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });

    let permutation: Vec<u32> =
        rand::seq::index::sample(&mut rand::rng(), vectors_count, vectors_count)
            .into_iter()
            .map(|i| i as u32)
            .collect();

    group.bench_function("score binary random access u8", |b| {
        b.iter(|| {
            for &i in &permutation {
                let s = encoded_u8.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u8.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });
}

fn binary_scalar_query_bench_impl(c: &mut Criterion) {
    let mut group = c.benchmark_group("binary_u128_scalar_query");

    let vectors_count = 100_000;
    let vector_dim = 1024;
    let mut rng = rand::rngs::SmallRng::seed_from_u64(42);
    let mut vectors: Vec<Vec<f32>> = (0..vectors_count)
        .map(|_| generate_vector(vector_dim, &mut rng))
        .collect();
    for _ in 0..vectors_count {
        let vector: Vec<f32> = (0..vector_dim).map(|_| rng.random()).collect();
        vectors.push(vector);
    }

    let quantized_vector_size = encoded_vectors_binary::get_quantized_vector_size_from_params::<u128>(
        vector_dim,
        Encoding::OneBit,
    );
    let encoded_u128 = EncodedVectorsBin::<u128, _>::encode(
        vectors.iter(),
        std::iter::repeat_n(true, vectors.len()),
        TestEncodedStorageBuilder::new(None, quantized_vector_size),
        &VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        },
        Encoding::OneBit,
        QueryEncoding::Scalar8bits,
        None,
        &AtomicBool::new(false),
    )
    .unwrap();

    let query = generate_vector(vector_dim, &mut rng);
    let encoded_query = encoded_u128.encode_query(&query);

    let _scope = ambient::test_guard();
    let permutation: Vec<u32> =
        rand::seq::index::sample(&mut rand::rng(), vectors_count, vectors_count)
            .into_iter()
            .map(|i| i as u32)
            .collect();

    group.bench_function("binary u128 scalar query", |b| {
        b.iter(|| {
            for &i in &permutation {
                let s = encoded_u128.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u128.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });

    let native_scorer = |query: &[u128], vector: &[u128]| {
        let mut result = 0;
        for (&b1, b2_chunk) in vector.iter().zip(query.as_chunks::<8>().0) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += (b1 ^ b2).count_ones() << i;
            }
        }
        result as usize
    };

    let query = match &encoded_query {
        EncodedQueryBQ::Scalar8bits(encoded) => &encoded.encoded_vector,
        _ => panic!("Expected Scalar8bits"),
    };

    group.bench_function("binary u128 scalar query native", |b| {
        b.iter(|| {
            for &i in &permutation {
                let vector = encoded_u128.get_quantized_vector(i);
                let vector = bytemuck::cast_slice::<u8, u128>(&vector);
                let s = native_scorer(query, vector);
                black_box(s);
            }
        });
    });

    let quantized_vector_size = encoded_vectors_binary::get_quantized_vector_size_from_params::<u8>(
        vector_dim,
        Encoding::OneBit,
    );
    let encoded_u8 = EncodedVectorsBin::<u8, _>::encode(
        vectors.iter(),
        std::iter::repeat_n(true, vectors.len()),
        TestEncodedStorageBuilder::new(None, quantized_vector_size),
        &VectorParameters {
            dim: vector_dim,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        },
        Encoding::OneBit,
        QueryEncoding::Scalar8bits,
        None,
        &AtomicBool::new(false),
    )
    .unwrap();

    let query = generate_vector(vector_dim, &mut rng);
    let encoded_query = encoded_u8.encode_query(&query);

    group.bench_function("binary u8 scalar query", |b| {
        b.iter(|| {
            for &i in &permutation {
                let s = encoded_u8.score_bytes(
                    True,
                    &encoded_query,
                    &encoded_u8.get_quantized_vector(i),
                );
                black_box(s);
            }
        });
    });

    let native_scorer = |query: &[u8], vector: &[u8]| {
        let mut result = 0;
        for (&b1, b2_chunk) in vector.iter().zip(query.as_chunks::<8>().0) {
            for (i, &b2) in b2_chunk.iter().enumerate() {
                result += (b1 ^ b2).count_ones() << i;
            }
        }
        result as usize
    };

    let query = match &encoded_query {
        EncodedQueryBQ::Scalar8bits(encoded) => &encoded.encoded_vector,
        _ => panic!("Expected Scalar8bits"),
    };

    group.bench_function("binary u8 scalar query native", |b| {
        b.iter(|| {
            for &i in &permutation {
                let vector = encoded_u8.get_quantized_vector(i);
                let s = native_scorer(query, &vector);
                black_box(s);
            }
        });
    });
}

fn bench_query_encode_for<T: BitsStoreType>(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    store_label: &str,
    dims: &[usize],
) {
    let mut rng = rand::rngs::SmallRng::seed_from_u64(42);
    for &dim in dims {
        let query: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
        let quantized_vector_size = encoded_vectors_binary::get_quantized_vector_size_from_params::<
            T,
        >(dim, Encoding::OneBit);
        for (enc_label, query_encoding) in [
            ("1bit", QueryEncoding::SameAsStorage),
            ("scalar4", QueryEncoding::Scalar4bits),
            ("scalar8", QueryEncoding::Scalar8bits),
        ] {
            let storage = TestEncodedStorageBuilder::new(None, quantized_vector_size)
                .build()
                .unwrap();
            let encoded = EncodedVectorsBin::<T, _>::from_parameters(
                storage,
                VectorParameters {
                    dim,
                    deprecated_count: None,
                    distance_type: DistanceType::Dot,
                    invert: false,
                },
                BinaryParameters {
                    encoding: Encoding::OneBit,
                    query_encoding,
                    vector_stats: None,
                },
            )
            .unwrap();

            group.bench_with_input(
                BenchmarkId::new(format!("{store_label}/{enc_label}"), dim),
                &query,
                |b, q| {
                    b.iter(|| black_box(encoded.encode_query(black_box(q))));
                },
            );
        }
    }
}

fn binary_query_encode_bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("binary_query_encode");
    let dims = [128, 384, 768, 1536, 3072];
    bench_query_encode_for::<u128>(&mut group, "u128", &dims);
    bench_query_encode_for::<u8>(&mut group, "u8", &[128, 1536]);
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(10);
    targets = binary_bench, binary_scalar_query_bench_impl, binary_query_encode_bench
}

criterion_main!(benches);
