use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use quantization::DistanceType;
use quantization::encoded_vectors::VectorParameters;
use quantization::encoded_vectors_tq::{
    ErrorCorrectionMetadata, Metadata, new_turbo_quantizer_from_metadata,
};
use quantization::turboquant::quantization::TurboQuantizer;
use quantization::turboquant::{TQBits, TQMode, TQRotation};
use rand::prelude::SmallRng;
use rand::{RngExt, SeedableRng};

const DIMS: &[usize] = &[128, 384, 768, 1024, 1536, 4096];

fn make_tq(dim: usize, bits: TQBits) -> TurboQuantizer {
    let metadata = Metadata {
        vector_parameters: VectorParameters {
            dim,
            distance_type: DistanceType::Dot,
            invert: false,
            deprecated_count: None,
        },
        bits,
        mode: TQMode::Normal,
        error_correction: None,
        rotation: TQRotation::Padded,
    };
    new_turbo_quantizer_from_metadata(&metadata).expect("metadata is hand-constructed")
}

fn random_vector(dim: usize, rng: &mut SmallRng) -> Vec<f32> {
    (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect()
}

fn bench_quantize(c: &mut Criterion) {
    let bit_widths: &[(TQBits, &str)] = &[
        (TQBits::Bits1, "1bit"),
        (TQBits::Bits2, "2bit"),
        (TQBits::Bits4, "4bit"),
        (TQBits::Bits8, "8bit"),
        (TQBits::Bits16, "16bit"),
    ];

    for &(bits, bits_name) in bit_widths {
        let mut group = c.benchmark_group(format!("turboquant_{bits_name}"));

        for &dim in DIMS {
            let tq = make_tq(dim, bits);
            let mut rng = SmallRng::seed_from_u64(42);

            group.bench_with_input(BenchmarkId::from_parameter(dim), &dim, |b, _| {
                b.iter_batched(
                    || (random_vector(dim, &mut rng), vec![0.0f64; dim]),
                    |(vec, mut buf)| tq.quantize(black_box(&vec), &mut buf),
                    criterion::BatchSize::SmallInput,
                );
            });
        }

        group.finish();
    }
}

fn bench_dot(c: &mut Criterion) {
    let bit_widths: &[(TQBits, &str)] = &[
        (TQBits::Bits1, "1bit"),
        (TQBits::Bits2, "2bit"),
        (TQBits::Bits4, "4bit"),
        (TQBits::Bits8, "8bit"),
        (TQBits::Bits16, "16bit"),
    ];

    for &(bits, bits_name) in bit_widths {
        let mut group = c.benchmark_group(format!("turboquant_dot_{bits_name}"));

        for &dim in DIMS {
            let tq = make_tq(dim, bits);
            let mut rng = SmallRng::seed_from_u64(42);

            // Pre-quantize a vector so the bench measures only the dot path.
            let mut buf = vec![0.0f64; dim];
            let vec = random_vector(dim, &mut rng);
            let packed = tq.quantize(&vec, &mut buf);

            group.bench_with_input(BenchmarkId::from_parameter(dim), &dim, |b, _| {
                b.iter_batched(
                    || random_vector(dim, &mut rng),
                    |query| {
                        tq.score_precomputed(
                            black_box(&tq.precompute_query(&query)),
                            black_box(&packed),
                        )
                    },
                    criterion::BatchSize::SmallInput,
                );
            });
        }

        group.finish();
    }
}

fn bench_dot_precomputed(c: &mut Criterion) {
    let bit_widths: &[(TQBits, &str)] = &[
        (TQBits::Bits1, "1bit"),
        (TQBits::Bits2, "2bit"),
        (TQBits::Bits4, "4bit"),
        (TQBits::Bits8, "8bit"),
        (TQBits::Bits16, "16bit"),
    ];

    for &(bits, bits_name) in bit_widths {
        let mut group = c.benchmark_group(format!("turboquant_dot_precomputed_{bits_name}"));

        for &dim in DIMS {
            let tq = make_tq(dim, bits);
            let mut rng = SmallRng::seed_from_u64(42);

            // Pre-quantize a vector so the bench measures only the dot path.
            let mut buf = vec![0.0f64; dim];
            let vec = random_vector(dim, &mut rng);
            let packed = tq.quantize(&vec, &mut buf);

            group.bench_with_input(BenchmarkId::from_parameter(dim), &dim, |b, _| {
                b.iter_batched(
                    || tq.precompute_query(&random_vector(dim, &mut rng)),
                    |query| tq.score_precomputed(black_box(&query), black_box(&packed)),
                    criterion::BatchSize::SmallInput,
                );
            });
        }

        group.finish();
    }
}

fn bench_quantize_codebook(c: &mut Criterion) {
    let bit_widths: &[(TQBits, &str)] = &[
        (TQBits::Bits1, "1bit"),
        (TQBits::Bits1_5, "1_5bit"),
        (TQBits::Bits2, "2bit"),
        (TQBits::Bits4, "4bit"),
    ];
    let dims: &[usize] = &[128, 768, 1536, 4096];

    for &(bits, bits_name) in bit_widths {
        for &(mode, mode_name) in &[(TQMode::Normal, "normal"), (TQMode::Plus, "plus")] {
            let mut group =
                c.benchmark_group(format!("turboquant_codebook_{bits_name}_{mode_name}"));
            for &dim in dims {
                let mut rng = SmallRng::seed_from_u64(42);
                let padded_dim = match bits {
                    TQBits::Bits1 => dim.next_multiple_of(8),
                    TQBits::Bits1_5 => (dim * 3 / 2).next_multiple_of(8),
                    TQBits::Bits2 => dim.next_multiple_of(4),
                    TQBits::Bits4 => dim.next_multiple_of(2),
                    TQBits::Bits8 | TQBits::Bits16 => dim,
                };
                let error_correction = match mode {
                    TQMode::Normal => None,
                    TQMode::Plus => Some(ErrorCorrectionMetadata {
                        shift: (0..padded_dim)
                            .map(|_| rng.random_range(-0.1..0.1))
                            .collect(),
                        scale: (0..padded_dim)
                            .map(|_| rng.random_range(0.9..1.1))
                            .collect(),
                    }),
                };
                let metadata = Metadata {
                    vector_parameters: VectorParameters {
                        dim,
                        distance_type: DistanceType::Dot,
                        invert: false,
                        deprecated_count: None,
                    },
                    bits,
                    mode,
                    error_correction,
                    rotation: TQRotation::Padded,
                };
                let tq = new_turbo_quantizer_from_metadata(&metadata).expect("metadata is valid");
                let vec = random_vector(dim, &mut rng);
                let mut buf = vec![0.0f64; tq.get_padded_dim()];

                group.bench_with_input(BenchmarkId::from_parameter(dim), &dim, |b, _| {
                    b.iter(|| black_box(tq.quantize(black_box(&vec), &mut buf)));
                });
            }
            group.finish();
        }
    }
}

criterion_group!(
    benches,
    bench_quantize,
    bench_quantize_codebook,
    bench_dot,
    bench_dot_precomputed
);
criterion_main!(benches);
