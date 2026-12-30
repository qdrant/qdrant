//! Binary quantization encoding: every bit encoding, for both bit store types.
//!
//! - `build`: full `EncodedVectorsBin::encode` of a set of vectors, including the stats
//!   calibration pass of the 2-bit and 1.5-bit encodings.
//! - `vector`: encoding of single vectors only, through `encode_query` with
//!   `QueryEncoding::SameAsStorage`, which runs the same encoder as storage.

use std::hint::black_box;
use std::sync::atomic::AtomicBool;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use quantization::encoded_storage::{TestEncodedStorage, TestEncodedStorageBuilder};
use quantization::encoded_vectors::{DistanceType, EncodedVectors, VectorParameters};
use quantization::encoded_vectors_binary::{
    self, BitsStoreType, EncodedVectorsBin, Encoding, QueryEncoding,
};
use rand::{RngExt as _, SeedableRng as _};

const DIM: usize = 1536;
const BUILD_VECTORS: usize = 10_000;
const QUERY_VECTORS: usize = 1_000;

const ENCODINGS: [(Encoding, &str); 3] = [
    (Encoding::OneBit, "1bit"),
    (Encoding::TwoBits, "2bit"),
    (Encoding::OneAndHalfBits, "1.5bit"),
];

fn build<T: BitsStoreType>(
    vectors: &[Vec<f32>],
    encoding: Encoding,
) -> EncodedVectorsBin<T, TestEncodedStorage> {
    let quantized_vector_size =
        encoded_vectors_binary::get_quantized_vector_size_from_params::<T>(DIM, encoding);
    EncodedVectorsBin::<T, _>::encode(
        vectors.iter(),
        std::iter::repeat_n(true, vectors.len()),
        TestEncodedStorageBuilder::new(None, quantized_vector_size),
        &VectorParameters {
            dim: DIM,
            deprecated_count: None,
            distance_type: DistanceType::Dot,
            invert: false,
        },
        encoding,
        QueryEncoding::SameAsStorage,
        None,
        &AtomicBool::new(false),
    )
    .unwrap()
}

fn bench_store_type<T: BitsStoreType>(c: &mut Criterion, store_name: &str, vectors: &[Vec<f32>]) {
    let mut group = c.benchmark_group(format!("bq-encode-{store_name}"));
    group.sample_size(10);

    for (encoding, encoding_name) in ENCODINGS {
        group.throughput(Throughput::Elements(vectors.len() as u64));
        group.bench_function(format!("build {encoding_name}"), |b| {
            b.iter(|| black_box(build::<T>(black_box(vectors), encoding)));
        });

        let encoded = build::<T>(vectors, encoding);
        let queries = &vectors[..QUERY_VECTORS];
        group.throughput(Throughput::Elements(queries.len() as u64));
        group.bench_function(format!("vector {encoding_name}"), |b| {
            b.iter(|| {
                for query in queries {
                    black_box(encoded.encode_query(black_box(query)));
                }
            });
        });
    }

    group.finish();
}

fn binary_encode_bench(c: &mut Criterion) {
    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    let vectors: Vec<Vec<f32>> = (0..BUILD_VECTORS)
        .map(|_| (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect())
        .collect();

    bench_store_type::<u8>(c, "u8", &vectors);
    bench_store_type::<u128>(c, "u128", &vectors);
}

criterion_group!(benches, binary_encode_bench);
criterion_main!(benches);
