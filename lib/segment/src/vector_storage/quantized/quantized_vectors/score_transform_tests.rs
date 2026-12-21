#![allow(deprecated)]

use std::sync::atomic::AtomicBool;

use common::ambient;
use common::types::PointOffsetType;
use rstest::rstest;

use super::{QuantizedVectors, QuantizedVectorsStorageType};
use crate::data_types::vectors::{QueryVector, VectorRef};
use crate::types::{BinaryQuantizationConfig, Distance, QuantizationConfig};
use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
use crate::vector_storage::vector_storage_base::VectorStorage;

const DIM: usize = 4;

const VECTORS: [[f32; DIM]; 4] = [
    [1.0, 1.0, 1.0, 1.0],
    [1.0, 1.0, -1.0, -1.0],
    [-1.0, -1.0, 1.0, 1.0],
    [-1.0, -1.0, -1.0, -1.0],
];

fn binary_config() -> QuantizationConfig {
    BinaryQuantizationConfig {
        memory: None,
        always_ram: Some(true),
        encoding: None,
        query_encoding: None,
    }
    .into()
}

/// For distance metrics (Euclid, Manhattan), binary-quantized scores must report an exact match as
/// distance 0 and closer points as smaller distances. Values are `2 * hamming_distance` before the
/// metric's postprocessing; they are not scaled to approximate the real metric.
#[rstest]
#[case::manhattan(Distance::Manhattan, [0.0, 4.0, 4.0, 8.0])]
#[case::euclid(Distance::Euclid, [0.0, 2.0, 2.0, 2.828427])]
fn binary_quantization_distance_direction(
    #[case] distance: Distance,
    #[case] expected: [f32; DIM],
) {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new()
        .prefix("binary-score")
        .tempdir()
        .unwrap();

    let mut storage = new_volatile_dense_vector_storage(DIM, distance);
    for (id, vector) in VECTORS.iter().enumerate() {
        storage
            .insert_vector(id as PointOffsetType, VectorRef::from(vector.as_slice()))
            .unwrap();
    }

    let quantized = QuantizedVectors::create(
        &storage,
        &binary_config(),
        QuantizedVectorsStorageType::Immutable,
        dir.path(),
        1,
        &AtomicBool::new(false),
    )
    .unwrap();

    let scorer = quantized
        .raw_scorer(QueryVector::Nearest(VECTORS[0].to_vec().into()))
        .unwrap();

    let scores: Vec<f32> = (0..VECTORS.len() as PointOffsetType)
        .map(|id| {
            let score = scorer.score_point(id).unwrap();
            distance.postprocess_score(score)
        })
        .collect();

    for (id, (score, expected)) in scores.iter().zip(expected).enumerate() {
        assert!(
            (score - expected).abs() < 1e-5,
            "{distance:?} point {id}: got {score}, expected {expected} (all scores: {scores:?})"
        );
    }
}
