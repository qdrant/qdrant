use std::sync::atomic::AtomicBool;

use common::ambient;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tempfile::Builder;

use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::{NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry};
use crate::payload_json;
use crate::segment::Segment;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, PointAtOffset, PointIdType,
    QuantizationConfig, QuantizationSearchParams, ScoredPoint, SearchParams, WithPayload,
    WithVector,
};
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};

const DIM: usize = 16;
const POINTS: u64 = 50;

/// Segment with binary quantized vectors, whose quantized scores differ from the original ones
fn quantized_segment(path: &std::path::Path) -> Segment {
    let mut segment = build_simple_segment(path, DIM, Distance::Dot).unwrap();
    let mut rng = StdRng::seed_from_u64(42);
    for id in 0..POINTS {
        let vector: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
        segment
            .upsert_point(id, id.into(), only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(id, id.into(), &payload_json! {"n": id})
            .unwrap();
    }

    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    let config = QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: None,
            memory: None,
            encoding: None,
            query_encoding: None,
        },
    });
    let quantized_dir = path.join("quantized");
    for vector_data in segment.vector_data.values() {
        let quantized = QuantizedVectors::create(
            &vector_data.vector_storage.borrow(),
            &config,
            QuantizedVectorsStorageType::Immutable,
            &quantized_dir,
            1,
            &AtomicBool::new(false),
        )
        .unwrap();
        *vector_data.quantized_vectors.borrow_mut() = Some(quantized);
    }
    segment
}

fn search(segment: &Segment, query: &QueryVector, params: &SearchParams) -> Vec<ScoredPoint> {
    let query_context = QueryContext::default();
    segment
        .search_batch(
            DEFAULT_VECTOR_NAME,
            &[query],
            &WithPayload::from(false),
            &WithVector::Bool(false),
            None,
            POINTS as usize,
            Some(params),
            &query_context.get_segment_query_context(),
        )
        .unwrap()
        .remove(0)
}

fn located(points: &[ScoredPoint]) -> Vec<PointAtOffset> {
    points
        .iter()
        .map(|point| PointAtOffset {
            id: point.id,
            offset: point.location.expect("search results are located").offset,
            version: point.version,
        })
        .collect()
}

fn id_scores(points: &[ScoredPoint]) -> Vec<(PointIdType, f32)> {
    points.iter().map(|point| (point.id, point.score)).collect()
}

/// `rescore_at` scores quantized search results with the original vectors, returns the best
/// `top`, best first, and reads their payload. A point deleted or rewritten since the search is left out.
#[test]
fn test_rescore_at_scores_located_points_with_original_vectors() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut segment = quantized_segment(dir.path());

    let query = QueryVector::from(vec![0.5; DIM]);
    let quantized_only = SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: Some(false),
            oversampling: None,
        }),
        ..SearchParams::default()
    };
    let exact = SearchParams {
        exact: true,
        ..SearchParams::default()
    };
    let candidates = search(&segment, &query, &quantized_only);
    let original = search(&segment, &query, &exact);
    assert_ne!(
        id_scores(&candidates),
        id_scores(&original),
        "binary quantization should change the scores",
    );

    let query_context = QueryContext::default();
    let rescored = segment
        .rescore_at(
            DEFAULT_VECTOR_NAME,
            &query,
            &located(&candidates),
            POINTS as usize,
            &WithPayload::from(true),
            &WithVector::Bool(false),
            &query_context.get_segment_query_context(),
        )
        .unwrap();
    assert_eq!(id_scores(&rescored), id_scores(&original));
    assert!(rescored.iter().all(|point| point.payload.is_some()));
    assert!(rescored.iter().all(|point| point.location.is_some()));

    // Only the best `top` are returned
    let top = 5;
    let rescored = segment
        .rescore_at(
            DEFAULT_VECTOR_NAME,
            &query,
            &located(&candidates),
            top,
            &WithPayload::from(true),
            &WithVector::Bool(false),
            &query_context.get_segment_query_context(),
        )
        .unwrap();
    assert_eq!(id_scores(&rescored), id_scores(&original[..top]));

    let deleted = original[0].id;
    let rewritten = original[1].id;
    segment.delete_point(100, deleted).unwrap();
    segment
        .upsert_point(101, rewritten, only_default_vector(&[1.0; DIM]))
        .unwrap();
    let rescored = segment
        .rescore_at(
            DEFAULT_VECTOR_NAME,
            &query,
            &located(&candidates),
            POINTS as usize,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &query_context.get_segment_query_context(),
        )
        .unwrap();
    assert_eq!(rescored.len(), POINTS as usize - 2);
    assert!(
        rescored
            .iter()
            .all(|point| point.id != deleted && point.id != rewritten)
    );
}
