//! `rescoring_strategy: by_shard`: candidates of all segments are merged, and only the best of
//! the shard are rescored.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ahash::AHashMap;
use common::ambient;
use common::ambient::hw::HwMetric;
use common::ambient::{AmbientContext, Handoff};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::query_context::QueryContext;
use segment::data_types::vectors::only_default_vector;
use segment::entry::entry_point::SegmentEntry;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, PointIdType, QuantizationConfig,
    QuantizationSearchParams, ScoredPoint, SearchParams, WithPayloadInterface, WithVector,
};
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use shard::optimizers::config::DEFAULT_INDEXING_THRESHOLD_KB;
use shard::search::CoreSearchRequestBatch;
use shard::segment_holder::locked::LockedSegmentHolder;
use tempfile::Builder;

use super::SegmentsSearcher;
use crate::collection_manager::fixtures::TEST_TIMEOUT;
use crate::collection_manager::holders::segment_holder::SegmentHolder;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::EffectiveRescoringStrategy;
use crate::operations::types::CoreSearchRequest;

const DIM: usize = 32;
const SEGMENT_POINTS: u64 = 200;

/// Segment with points `first_id..first_id + SEGMENT_POINTS`, binary quantized if
/// `quantized`. Binary quantization rescores by default.
fn segment(path: &Path, rng: &mut StdRng, first_id: u64, quantized: bool) -> Segment {
    let mut segment = build_simple_segment(path, DIM, Distance::Dot).unwrap();
    for id in first_id..first_id + SEGMENT_POINTS {
        let vector: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
        segment
            .upsert_point(id, id.into(), only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(id, id.into(), &payload_json! {"n": id})
            .unwrap();
    }
    if quantized {
        #[expect(deprecated, reason = "the struct still has the deprecated field")]
        let config = QuantizationConfig::Binary(BinaryQuantization {
            binary: BinaryQuantizationConfig {
                always_ram: None,
                memory: None,
                encoding: None,
                query_encoding: None,
            },
        });
        for vector_data in segment.vector_data.values() {
            let quantized = QuantizedVectors::create(
                &vector_data.vector_storage.borrow(),
                &config,
                QuantizedVectorsStorageType::Immutable,
                &path.join(format!("quantized-{first_id}")),
                1,
                &AtomicBool::new(false),
            )
            .unwrap();
            *vector_data.quantized_vectors.borrow_mut() = Some(quantized);
        }
        for vector_config in segment.segment_config.vector_data.values_mut() {
            vector_config.quantization_config = Some(config.clone());
        }
    }
    segment
}

/// `quantized` segments with binary quantization, then `plain` ones without.
fn holder(path: &Path, quantized: u64, plain: u64) -> (LockedSegmentHolder, usize) {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let mut holder = SegmentHolder::default();
    for i in 0..quantized + plain {
        holder.add_new(segment(path, &mut rng, i * SEGMENT_POINTS, i < quantized));
    }
    let points = ((quantized + plain) * SEGMENT_POINTS) as usize;
    (LockedSegmentHolder::new(holder), points)
}

fn request(seed: u64, limit: usize, params: SearchParams) -> CoreSearchRequest {
    let mut rng = StdRng::seed_from_u64(seed);
    let query: Vec<f32> = (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
    CoreSearchRequest {
        query: query.into(),
        filter: None,
        params: Some(params),
        limit,
        offset: 0,
        with_payload: Some(WithPayloadInterface::Bool(true)),
        with_vector: Some(WithVector::Bool(true)),
        score_threshold: None,
    }
}

fn rescoring(oversampling: Option<f64>) -> SearchParams {
    SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: None,
            oversampling,
        }),
        ..SearchParams::default()
    }
}

fn exact() -> SearchParams {
    SearchParams {
        exact: true,
        ..SearchParams::default()
    }
}

/// Searches the holder, with sampling as a local shard does, and returns the results with the
/// hardware usage.
async fn search(
    holder: &LockedSegmentHolder,
    points: usize,
    searches: Vec<CoreSearchRequest>,
    strategy: EffectiveRescoringStrategy,
) -> (Vec<Vec<ScoredPoint>>, AmbientContext) {
    let ctx = AmbientContext::new();
    let mut query_context = QueryContext::new(
        DEFAULT_INDEXING_THRESHOLD_KB,
        Handoff::Measured(AmbientContext::clone(&ctx)),
    );
    query_context.add_available_point_count(points);
    let result = SegmentsSearcher::search(
        holder.clone(),
        Arc::new(CoreSearchRequestBatch { searches }),
        &AdaptiveSearchHandle::current_for_tests(),
        true,
        strategy,
        query_context,
        TEST_TIMEOUT,
    )
    .await
    .unwrap();
    (result, ctx)
}

fn ids(points: &[ScoredPoint]) -> Vec<PointIdType> {
    points.iter().map(|point| point.id).collect()
}

/// Rescoring every point of the shard finds the exact top, with exact scores, payload and
/// vectors, from quantized and plain segments alike.
#[tokio::test]
async fn by_shard_with_all_candidates_finds_the_exact_top() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (holder, points) = holder(dir.path(), 4, 1);

    for seed in 0..10 {
        let limit = 10;
        let searches = vec![
            request(seed, limit, rescoring(Some(points as f64))),
            request(seed, limit, exact()),
        ];
        let (result, _) = search(
            &holder,
            points,
            searches,
            EffectiveRescoringStrategy::ByShard,
        )
        .await;
        let [by_shard, exact] = <[_; 2]>::try_from(result).unwrap();

        assert_eq!(by_shard.len(), limit);
        assert_eq!(ids(&by_shard), ids(&exact));
        for (rescored, exact) in by_shard.iter().zip(&exact) {
            assert_eq!(rescored.score, exact.score);
            assert_eq!(rescored.version, exact.version);
            assert_eq!(rescored.payload, exact.payload);
            assert!(rescored.payload.is_some());
            assert_eq!(rescored.vector, exact.vector);
            assert!(rescored.vector.is_some());
        }
    }
}

/// Without enough candidates, the top may differ from the exact one, but every score is the
/// exact score of its point, and the limit is filled.
#[tokio::test]
async fn by_shard_returns_original_scores() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (holder, points) = holder(dir.path(), 5, 1);

    for seed in 0..10 {
        for oversampling in [None, Some(2.0)] {
            let limit = 20;
            let searches = vec![
                request(seed, limit, rescoring(oversampling)),
                request(seed, points, exact()),
            ];
            let (result, _) = search(
                &holder,
                points,
                searches,
                EffectiveRescoringStrategy::ByShard,
            )
            .await;
            let [by_shard, exact] = <[_; 2]>::try_from(result).unwrap();
            let exact_scores: AHashMap<_, _> =
                exact.iter().map(|point| (point.id, point.score)).collect();

            assert_eq!(by_shard.len(), limit);
            for point in &by_shard {
                assert_eq!(point.score, exact_scores[&point.id], "{point:?}");
            }
            assert!(by_shard.is_sorted_by(|a, b| a.score >= b.score));
        }
    }
}

/// `by_shard` rescores `oversampling * limit` candidates of the shard, `by_segment` that many
/// in each segment.
#[tokio::test]
async fn by_shard_rescores_fewer_vectors() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (holder, points) = holder(dir.path(), 8, 0);

    let searches = || vec![request(0, 50, rescoring(Some(2.0)))];
    let (_, by_segment) = search(
        &holder,
        points,
        searches(),
        EffectiveRescoringStrategy::BySegment,
    )
    .await;
    let (_, by_shard) = search(
        &holder,
        points,
        searches(),
        EffectiveRescoringStrategy::ByShard,
    )
    .await;

    // In-memory test storages count no IO: count the scoring work instead, which is the same
    // for the quantized scans
    let by_segment = by_segment.hw_data()[HwMetric::Cpu];
    let by_shard = by_shard.hw_data()[HwMetric::Cpu];
    assert!(by_shard < by_segment, "{by_shard} >= {by_segment}");
}

/// Searches that don't rescore are not changed by the strategy.
#[tokio::test]
async fn by_shard_does_not_change_searches_without_rescoring() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (holder, points) = holder(dir.path(), 3, 1);

    let no_rescore = SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: Some(false),
            oversampling: Some(2.0),
        }),
        ..SearchParams::default()
    };
    for params in [no_rescore, exact()] {
        let searches = || vec![request(1, 10, params.clone())];
        let (by_segment, _) = search(
            &holder,
            points,
            searches(),
            EffectiveRescoringStrategy::BySegment,
        )
        .await;
        let (by_shard, _) = search(
            &holder,
            points,
            searches(),
            EffectiveRescoringStrategy::ByShard,
        )
        .await;
        assert_eq!(by_shard, by_segment);
    }
}
