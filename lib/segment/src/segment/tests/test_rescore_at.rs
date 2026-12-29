use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::ambient::hw::HwMetric;
use common::ambient::{AmbientContext, Handoff};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use tempfile::Builder;

use crate::data_types::query_context::QueryContext;
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, QueryVector, only_default_vector};
use crate::entry::entry_point::{NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry};
use crate::payload_json;
use crate::segment::Segment;
use crate::segment::read_view::rescore_at::RESCORE_CHUNK_SIZE;
use crate::segment_constructor::simple_segment_constructor::build_simple_segment;
use crate::types::{
    BinaryQuantization, BinaryQuantizationConfig, BinaryQuantizationEncoding,
    BinaryQuantizationQueryEncoding, Distance, PointAtOffset, PointIdType, QuantizationConfig,
    QuantizationSearchParams, ScoredPoint, SearchParams, WithPayload, WithVector,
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

/// A cancelled rescoring scores no vector, so a timed-out search stops before its reads.
#[test]
fn test_rescore_at_cancelled_scores_nothing() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let segment = quantized_segment(dir.path());
    let query = QueryVector::from(vec![0.5; DIM]);
    let exact = SearchParams {
        exact: true,
        ..SearchParams::default()
    };
    let points = located(&search(&segment, &query, &exact));

    let rescore = |stopped: bool| {
        let ctx = AmbientContext::new();
        let query_context = QueryContext::new(usize::MAX, Handoff::Measured(ctx.clone()))
            .with_is_stopped(Arc::new(AtomicBool::new(stopped)));
        let result = segment.rescore_at(
            DEFAULT_VECTOR_NAME,
            &query,
            &points,
            POINTS as usize,
            &WithPayload::from(true),
            &WithVector::Bool(false),
            &query_context.get_segment_query_context(),
        );
        // Scoring counts every vector it scores; test storages count no IO
        (result, ctx.hw_data()[HwMetric::Cpu])
    };

    let (result, scored) = rescore(false);
    assert_eq!(result.unwrap().len(), POINTS as usize);
    assert!(scored > 0);

    let (result, scored) = rescore(true);
    assert!(result.is_err());
    assert_eq!(scored, 0);
}

/// Candidates scored in several chunks give the same result as one exact search.
#[test]
fn test_rescore_at_in_several_chunks() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let count = (2 * RESCORE_CHUNK_SIZE + 5) as u64;
    let mut segment = build_simple_segment(dir.path(), DIM, Distance::Dot).unwrap();
    let mut rng = StdRng::seed_from_u64(42);
    for id in 0..count {
        let vector: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
        segment
            .upsert_point(id, id.into(), only_default_vector(&vector))
            .unwrap();
    }
    let query = QueryVector::from(vec![0.5; DIM]);
    let exact = SearchParams {
        exact: true,
        ..SearchParams::default()
    };
    let query_context = QueryContext::default();
    let all = segment
        .search_batch(
            DEFAULT_VECTOR_NAME,
            &[&query],
            &WithPayload::from(false),
            &WithVector::Bool(false),
            None,
            count as usize,
            Some(&exact),
            &query_context.get_segment_query_context(),
        )
        .unwrap()
        .remove(0);
    assert_eq!(all.len(), count as usize);

    // In reverse order, so that the chunks are not sorted
    let mut points = located(&all);
    points.reverse();
    let top = 20;
    let rescored = segment
        .rescore_at(
            DEFAULT_VECTOR_NAME,
            &query,
            &points,
            top,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &query_context.get_segment_query_context(),
        )
        .unwrap();
    assert_eq!(id_scores(&rescored), id_scores(&all[..top]));
}

/// Regression test for #12438: searching a binary-quantized segment with `Distance::Euclid` or
/// `Distance::Manhattan` and `rescore = false` must return non-negative postprocessed distances
/// ordered ascending (smallest distance first), not descending.
#[test]
fn test_binary_quantization_euclid_and_manhattan_rescore_false_ascending_scores() {
    let _scope = ambient::test_guard();
    let dim = 64;
    let query_vec = vec![1.0f32; dim];

    for distance in [Distance::Euclid, Distance::Manhattan] {
        for encoding in [
            BinaryQuantizationEncoding::OneBit,
            BinaryQuantizationEncoding::TwoBits,
        ] {
            for query_encoding in [
                BinaryQuantizationQueryEncoding::Binary,
                BinaryQuantizationQueryEncoding::Scalar8Bits,
            ] {
                let dir = Builder::new().prefix("segment_bq_dist").tempdir().unwrap();
                let mut segment = build_simple_segment(dir.path(), dim, distance).unwrap();
                let mut rng = StdRng::seed_from_u64(123);

                // Point 0 is identical to the query; point 1 is the opposite sign; others are random.
                segment
                    .upsert_point(0, 0.into(), only_default_vector(&query_vec))
                    .unwrap();
                let opposite = vec![-1.0f32; dim];
                segment
                    .upsert_point(1, 1.into(), only_default_vector(&opposite))
                    .unwrap();
                for id in 2..POINTS {
                    let vector: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..1.0)).collect();
                    segment
                        .upsert_point(id, id.into(), only_default_vector(&vector))
                        .unwrap();
                }

                #[expect(deprecated, reason = "the struct still has the deprecated field")]
                let config = QuantizationConfig::Binary(BinaryQuantization {
                    binary: BinaryQuantizationConfig {
                        always_ram: Some(true),
                        memory: None,
                        encoding: Some(encoding),
                        query_encoding: Some(query_encoding),
                    },
                });
                let quantized_dir = dir.path().join("quantized");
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

                let query = QueryVector::from(query_vec.clone());
                let params = SearchParams {
                    quantization: Some(QuantizationSearchParams {
                        ignore: false,
                        rescore: Some(false),
                        oversampling: None,
                    }),
                    ..SearchParams::default()
                };
                let results = search(&segment, &query, &params);
                assert_eq!(results.len(), POINTS as usize);

                // Closest match (identical vector) must have the smallest score and rank first,
                // and opposite vector must rank last with a strictly larger score.
                assert_eq!(
                    results[0].id,
                    0.into(),
                    "closest point must rank first for {distance:?} {encoding:?} {query_encoding:?}",
                );
                assert_eq!(
                    results.last().unwrap().id,
                    1.into(),
                    "farthest point must rank last for {distance:?} {encoding:?} {query_encoding:?}",
                );
                // Raw segment scores follow the internal large-is-better convention and must be
                // non-positive (<= 0.0) so `Distance::postprocess_score` (`|s|` or `sqrt(|s|)`)
                // produces monotonically ascending distances.
                assert!(
                    results.iter().all(|point| point.score <= 0.0),
                    "raw scores must be <= 0.0 for {distance:?} {encoding:?} {query_encoding:?}",
                );
                for window in results.windows(2) {
                    assert!(
                        window[0].score >= window[1].score,
                        "raw scores must be descending for {distance:?} {encoding:?} {query_encoding:?}: {} < {}",
                        window[0].score,
                        window[1].score,
                    );
                }

                let postprocessed: Vec<f32> = results
                    .iter()
                    .map(|point| distance.postprocess_score(point.score))
                    .collect();
                assert!(
                    postprocessed[0] < *postprocessed.last().unwrap(),
                    "postprocessed distances must increase from best to worst for {distance:?} {encoding:?} {query_encoding:?}: first={}, last={}",
                    postprocessed[0],
                    postprocessed.last().unwrap(),
                );
                for window in postprocessed.windows(2) {
                    assert!(
                        window[0] >= 0.0 && window[0] <= window[1],
                        "postprocessed scores must be non-negative and ascending for {distance:?} {encoding:?} {query_encoding:?}: {} > {}",
                        window[0],
                        window[1],
                    );
                }
            }
        }
    }
}
