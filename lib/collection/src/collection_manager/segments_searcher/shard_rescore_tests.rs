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
use segment::data_types::vectors::{VectorStructInternal, only_default_vector};
use segment::entry::NonAppendableSegmentEntry as _;
use segment::entry::entry_point::SegmentEntry;
use segment::payload_json;
use segment::segment::Segment;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::types::{
    BinaryQuantization, BinaryQuantizationConfig, Distance, PointAtOffset, PointIdType,
    QuantizationConfig, QuantizationSearchParams, ScalarQuantization, ScalarQuantizationConfig,
    ScalarType, ScoredPoint, SearchParams, WithPayloadInterface, WithVector,
};
use segment::vector_storage::quantized::quantized_vectors::{
    QuantizedVectors, QuantizedVectorsStorageType,
};
use shard::locked_segment::DropDataOutcome;
use shard::optimizers::config::DEFAULT_INDEXING_THRESHOLD_KB;
use shard::proxy_segment::ProxySegment;
use shard::search::CoreSearchRequestBatch;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::quantization::ShardQuantization;
use tempfile::Builder;

use super::SegmentsSearcher;
use super::search_plan::Sampling;
use super::segment_search::{SegmentResultKind, search_in_segment};
use super::shard_rescore::{RescoreJob, rescore_in_segment};
use crate::collection_manager::fixtures::TEST_TIMEOUT;
use crate::collection_manager::holders::segment_holder::{LockedSegment, SegmentHolder};
use crate::collection_manager::segment_read_order::LockPending;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::RescoringStrategy;
use crate::operations::types::CoreSearchRequest;

const DIM: usize = 32;
const SEGMENT_POINTS: u64 = 200;

/// Segment with points `first_id..first_id + SEGMENT_POINTS`, binary quantized if
/// `quantized`. Binary quantization rescores by default.
fn segment(path: &Path, rng: &mut StdRng, first_id: u64, quantized: bool) -> Segment {
    let random = || (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect();
    segment_of(path, first_id, quantized, random)
}

/// Binary quantization, which rescores by default.
fn binary() -> QuantizationConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    QuantizationConfig::Binary(BinaryQuantization {
        binary: BinaryQuantizationConfig {
            always_ram: None,
            memory: None,
            encoding: None,
            query_encoding: None,
        },
    })
}

/// Scalar quantization, which approximates the original score and does not rescore by default.
fn scalar() -> QuantizationConfig {
    #[expect(deprecated, reason = "the struct still has the deprecated field")]
    QuantizationConfig::Scalar(ScalarQuantization {
        scalar: ScalarQuantizationConfig {
            r#type: ScalarType::Int8,
            quantile: None,
            always_ram: None,
            memory: None,
        },
    })
}

/// Same, with the vectors that `vector` returns.
fn segment_of(
    path: &Path,
    first_id: u64,
    quantized: bool,
    vector: impl FnMut() -> Vec<f32>,
) -> Segment {
    let config = quantized.then(binary);
    segment_with(path, first_id, config.as_ref(), vector)
}

/// Same, quantized with `config` if any.
fn segment_with(
    path: &Path,
    first_id: u64,
    config: Option<&QuantizationConfig>,
    mut vector: impl FnMut() -> Vec<f32>,
) -> Segment {
    let mut segment = build_simple_segment(path, DIM, Distance::Dot).unwrap();
    for id in first_id..first_id + SEGMENT_POINTS {
        let vector = vector();
        segment
            .upsert_point(id, id.into(), only_default_vector(&vector))
            .unwrap();
        segment
            .set_full_payload(id, id.into(), &payload_json! {"n": id})
            .unwrap();
    }
    if let Some(config) = config {
        for vector_data in segment.vector_data.values() {
            let quantized = QuantizedVectors::create(
                &vector_data.vector_storage.borrow(),
                config,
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

fn query(seed: u64) -> Vec<f32> {
    let mut rng = StdRng::seed_from_u64(seed);
    (0..DIM).map(|_| rng.random_range(-1.0..1.0)).collect()
}

fn request(seed: u64, limit: usize, params: SearchParams) -> CoreSearchRequest {
    CoreSearchRequest {
        query: query(seed).into(),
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
    strategy: RescoringStrategy,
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
        let (result, _) = search(&holder, points, searches, RescoringStrategy::ByShard).await;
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
            let (result, _) = search(&holder, points, searches, RescoringStrategy::ByShard).await;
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
    let (_, by_segment) = search(&holder, points, searches(), RescoringStrategy::BySegment).await;
    let (_, by_shard) = search(&holder, points, searches(), RescoringStrategy::ByShard).await;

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
        let (by_segment, _) =
            search(&holder, points, searches(), RescoringStrategy::BySegment).await;
        let (by_shard, _) = search(&holder, points, searches(), RescoringStrategy::ByShard).await;
        assert_eq!(by_shard, by_segment);
    }
}

/// A segment that holds every point of the shard rescores by itself, in its search: it returns
/// final results. With points elsewhere in the shard, it returns candidates.
#[test]
fn by_shard_segment_holding_all_points_rescores_by_itself() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let segment = LockedSegment::new(segment(dir.path(), &mut rng, 0, true));
    let limit = 10;
    let searches = vec![request(0, limit, rescoring(Some(3.0)))];
    let batch = Arc::new(CoreSearchRequestBatch { searches });

    let search = |shard_points: u64, strategy| {
        let mut query_context = QueryContext::default();
        query_context.add_available_point_count(shard_points as usize);
        let mut results = search_in_segment(
            segment.clone(),
            batch.clone(),
            Sampling::Disabled,
            strategy,
            &ShardQuantization::default(),
            &query_context.get_segment_query_context(),
            TEST_TIMEOUT,
            LockPending::default(),
        )
        .unwrap();
        results.remove(0)
    };

    let by_segment = search(SEGMENT_POINTS, RescoringStrategy::BySegment);
    let whole_shard = search(SEGMENT_POINTS, RescoringStrategy::ByShard);
    assert_eq!(whole_shard.kind, SegmentResultKind::Scored);
    assert_eq!(whole_shard.points.len(), limit);
    assert_eq!(whole_shard.points, by_segment.points);
    assert!(whole_shard.points.iter().all(|p| p.payload.is_some()));

    let part_of_shard = search(2 * SEGMENT_POINTS, RescoringStrategy::ByShard);
    assert_eq!(part_of_shard.kind, SegmentResultKind::Candidates);
    assert_eq!(part_of_shard.points.len(), 3 * limit);
    assert!(part_of_shard.points.iter().all(|p| p.payload.is_none()));
}

/// 4 binary-quantized segments, then a plain one. The points of one segment, the first one or
/// the plain one, are near `query`, and the others opposite to it: that segment holds the top,
/// by quantized score too.
fn holder_with_top_in_one_segment(
    path: &Path,
    query: &[f32],
    top_is_quantized: bool,
) -> LockedSegmentHolder {
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let mut holder = SegmentHolder::default();
    for i in 0..5 {
        let quantized = i < 4;
        let holds_top = if top_is_quantized { i == 0 } else { !quantized };
        let sign = if holds_top { 1.0 } else { -1.0 };
        let vector = || {
            let coordinates = query.iter();
            coordinates
                .map(|x| sign * x + rng.random_range(-0.5..0.5))
                .collect()
        };
        holder.add_new(segment_of(path, i * SEGMENT_POINTS, quantized, vector));
    }
    LockedSegmentHolder::new(holder)
}

/// One segment holds every point of the top, so its sampled share misses most of them: it is
/// searched again without sampling, for candidates if it is quantized, and for final results
/// if it is not. Then the shard returns the exact top.
#[tokio::test]
async fn by_shard_searches_again_a_segment_that_sampling_cut_short() {
    for top_is_quantized in [true, false] {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let holder = holder_with_top_in_one_segment(dir.path(), &query(0), top_is_quantized);
        let points = 5 * SEGMENT_POINTS as usize;

        // `hnsw_ef` makes a search of these segments, which have no graph, sampled.
        // Every point of the top segment is a candidate, once it is searched without sampling.
        let limit = 20;
        let sampled = SearchParams {
            hnsw_ef: Some(1),
            ..rescoring(Some(SEGMENT_POINTS as f64 / limit as f64))
        };
        let searches = vec![request(0, limit, sampled), request(0, limit, exact())];
        let (result, _) = search(&holder, points, searches, RescoringStrategy::ByShard).await;
        let [by_shard, exact] = <[_; 2]>::try_from(result).unwrap();

        assert_eq!(by_shard.len(), limit);
        assert_eq!(ids(&by_shard), ids(&exact), "{top_is_quantized}");
        for (rescored, exact) in by_shard.iter().zip(&exact) {
            assert_eq!(rescored.score, exact.score);
            assert_eq!(rescored.payload, exact.payload);
        }
    }
}

/// While a quantization config change is applied, segments of both configs coexist. Here 4
/// binary-quantized segments hold tiny random vectors, and a scalar-quantized one holds every
/// point of the top. Binary scores count agreeing signs, on the scale of the dimension, and
/// outrank the scalar ones, which approximate the original score: cut together, the binary
/// candidates would push out the whole top. Each segment rescores by itself instead: these
/// segments have no HNSW index, so there is no share to rescore, and they search as
/// `by_segment` does.
#[tokio::test]
async fn by_shard_with_mixed_quantization_rescores_by_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let query = query(0);
    let holder = {
        let _scope = ambient::test_guard();
        let mut rng = StdRng::seed_from_u64(42);
        let mut holder = SegmentHolder::default();
        // Binary quantization keeps only the signs: tiny vectors score as high as any
        for i in 0..4 {
            let random = || (0..DIM).map(|_| rng.random_range(-0.01..0.01)).collect();
            holder.add_new(segment_with(
                dir.path(),
                i * SEGMENT_POINTS,
                Some(&binary()),
                random,
            ));
        }
        let near = || {
            query
                .iter()
                .map(|x| 0.1 * (x + rng.random_range(-0.5..0.5)))
                .collect()
        };
        holder.add_new(segment_with(
            dir.path(),
            4 * SEGMENT_POINTS,
            Some(&scalar()),
            near,
        ));
        LockedSegmentHolder::new(holder)
    };
    let points = 5 * SEGMENT_POINTS as usize;

    let limit = 10;
    // Scalar quantization rescores only if asked to
    let rescore = SearchParams {
        quantization: Some(QuantizationSearchParams {
            ignore: false,
            rescore: Some(true),
            oversampling: Some(2.0),
        }),
        ..SearchParams::default()
    };
    let searches = || vec![request(0, limit, rescore.clone())];
    let (by_segment, _) = search(&holder, points, searches(), RescoringStrategy::BySegment).await;
    for strategy in [RescoringStrategy::ByShard, RescoringStrategy::Auto] {
        let (result, _) = search(&holder, points, searches(), strategy).await;
        assert_eq!(result, by_segment, "{strategy:?}");
        // Every point found is one of the top segment, not a binary candidate
        let first_of_top = PointIdType::NumId(4 * SEGMENT_POINTS);
        assert_eq!(result[0].len(), limit);
        assert!(
            result[0].iter().all(|point| point.id >= first_of_top),
            "{strategy:?}: {:?}",
            ids(&result[0]),
        );
    }
}

/// Points of equal score come back the same way every time: the rescored candidates of the
/// segments are merged in the order of the segments, not in the order their rescoring
/// finishes. Here every point has the same vector, so every score is equal, and the
/// candidates come from several segments.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_shard_orders_equal_scores_the_same_way_every_time() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segments = 8;
    let holder = {
        let _scope = ambient::test_guard();
        let mut holder = SegmentHolder::default();
        for i in 0..segments {
            let same = || vec![0.5; DIM];
            holder.add_new(segment_of(dir.path(), i * SEGMENT_POINTS, true, same));
        }
        LockedSegmentHolder::new(holder)
    };
    let points = (segments * SEGMENT_POINTS) as usize;

    // `hnsw_ef` makes a search of these segments, which have no graph, sampled: each segment
    // returns its share of the candidates, so the shard's cut holds candidates of several
    // segments
    let limit = 10;
    let sampled = SearchParams {
        hnsw_ef: Some(1),
        ..rescoring(Some(8.0))
    };
    let searches = || vec![request(0, limit, sampled.clone())];

    let (first, _) = search(&holder, points, searches(), RescoringStrategy::ByShard).await;
    assert_eq!(first[0].len(), limit);
    for _ in 0..50 {
        let (result, _) = search(&holder, points, searches(), RescoringStrategy::ByShard).await;
        assert_eq!(ids(&result[0]), ids(&first[0]));
    }
}

/// Located candidates `points`, as the shard sends them back to their segment.
fn rescore_job(points: &[ScoredPoint]) -> RescoreJob {
    RescoreJob {
        batch_id: 0,
        points: points
            .iter()
            .map(|point| PointAtOffset {
                id: point.id,
                offset: point.location.expect("candidates are located").offset,
                version: point.version,
            })
            .collect(),
    }
}

/// An optimizer may finish between the two stages of a by-shard search: the segments that
/// returned candidates leave the shard before the shard rescores them. The search rescores
/// them in the segments it started with, which the optimizer can't drop meanwhile. One of
/// them is a proxy, as when the search starts during the optimization: a point deleted through
/// it between the stages is left out.
#[test]
fn by_shard_rescores_in_segments_swapped_out_between_stages() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut rng = StdRng::seed_from_u64(42);
    let wrapped = LockedSegment::new(segment(dir.path(), &mut rng, 0, true));
    let proxy = LockedSegment::from(ProxySegment::new(wrapped.clone()));
    let plain = LockedSegment::new(segment(dir.path(), &mut rng, SEGMENT_POINTS, true));
    let other = LockedSegment::new(segment(dir.path(), &mut rng, 2 * SEGMENT_POINTS, true));
    let holder = {
        let mut holder = SegmentHolder::default();
        let proxy_id = holder.add_new_locked(proxy.clone());
        let plain_id = holder.add_new_locked(plain.clone());
        holder.add_new_locked(other);
        (LockedSegmentHolder::new(holder), [proxy_id, plain_id])
    };
    let (holder, optimized_ids) = holder;

    let limit = 10;
    let searches = vec![request(0, limit, rescoring(Some(3.0)))];
    let batch = Arc::new(CoreSearchRequestBatch { searches });
    let mut query_context = QueryContext::default();
    query_context.add_available_point_count(3 * SEGMENT_POINTS as usize);
    let segment_query_context = query_context.get_segment_query_context();

    // First stage, on the segments the search lists at its start, as `SegmentsSearcher::search`
    let (segments, quantization) = {
        let holder = holder.read();
        let segments: Vec<_> = holder.non_appendable_then_appendable_segments().collect();
        (segments, holder.quantization())
    };
    let candidates: Vec<_> = segments
        .iter()
        .map(|segment| {
            let mut results = search_in_segment(
                segment.clone(),
                batch.clone(),
                Sampling::Disabled,
                RescoringStrategy::ByShard,
                &quantization,
                &segment_query_context,
                TEST_TIMEOUT,
                LockPending::default(),
            )
            .unwrap();
            let result = results.remove(0);
            assert_eq!(result.kind, SegmentResultKind::Candidates);
            assert_eq!(result.points.len(), 3 * limit);
            result
        })
        .collect();
    let rescore = |segment: &LockedSegment, points: &[ScoredPoint]| {
        let jobs = vec![rescore_job(points)];
        let mut rescored = rescore_in_segment(
            segment.clone(),
            &batch,
            jobs,
            &segment_query_context,
            TEST_TIMEOUT,
        )
        .unwrap();
        assert_eq!(rescored.len(), 1);
        rescored.remove(0).1
    };
    let position = |target: &LockedSegment| {
        let same = |segment: &&LockedSegment| match (segment, target) {
            (LockedSegment::Original(a), LockedSegment::Original(b)) => Arc::ptr_eq(a, b),
            (LockedSegment::Proxy(a), LockedSegment::Proxy(b)) => Arc::ptr_eq(a, b),
            (LockedSegment::Original(_), LockedSegment::Proxy(_))
            | (LockedSegment::Proxy(_), LockedSegment::Original(_)) => false,
        };
        segments.iter().position(|segment| same(&segment)).unwrap()
    };
    let (proxy_pos, plain_pos) = (position(&proxy), position(&plain));
    let plain_before = rescore(&plain, &candidates[plain_pos].points);
    assert_eq!(plain_before.len(), limit);

    // Between the stages: a candidate is deleted through the proxy, then the optimizer swaps
    // the proxy and the plain segment out for its result
    let deleted = candidates[proxy_pos].points[0].id;
    let LockedSegment::Proxy(proxy_segment) = &proxy else {
        unreachable!("built as a proxy");
    };
    assert!(proxy_segment.write().delete_point(1000, deleted).unwrap());
    let optimized = build_simple_segment(dir.path(), DIM, Distance::Dot).unwrap();
    let (_, removed) = holder.write().swap_new(optimized, &optimized_ids);
    assert_eq!(removed.len(), 2);
    // The search still holds them: the optimizer can't drop their data yet
    let removed: Vec<_> = removed
        .into_iter()
        .map(|segment| match segment.try_drop_data() {
            Err(DropDataOutcome::StillInUse(segment, _)) => segment,
            Err(DropDataOutcome::Failed(err)) => panic!("{err}"),
            Ok(()) => panic!("dropped a segment the search holds"),
        })
        .collect();

    // Second stage, in the segments that found the candidates
    let plain_after = rescore(&plain, &candidates[plain_pos].points);
    assert_eq!(plain_after, plain_before);

    let through_proxy = rescore(&proxy, &candidates[proxy_pos].points);
    assert_eq!(through_proxy.len(), limit);
    assert!(through_proxy.iter().all(|point| point.id != deleted));
    // The others as the wrapped segment rescores them, which still holds the deleted point
    let mut without_deleted = candidates[proxy_pos].points.clone();
    without_deleted.retain(|point| point.id != deleted);
    assert_eq!(rescore(&wrapped, &without_deleted), through_proxy);
    assert!(
        rescore(&wrapped, &candidates[proxy_pos].points)
            .iter()
            .any(|point| point.id == deleted)
    );

    // Original scores, with payload and vectors
    let query = query(0);
    for point in through_proxy.iter().chain(&plain_after) {
        let Some(VectorStructInternal::Single(vector)) = &point.vector else {
            panic!("the vector is read: {:?}", point.vector);
        };
        let exact: f32 = vector.iter().zip(&query).map(|(a, b)| a * b).sum();
        assert!(
            (point.score - exact).abs() < 1e-4,
            "{} vs {exact}",
            point.score
        );
        assert!(point.payload.is_some());
    }

    // Once the search is done, the optimizer drops them
    drop((segments, candidates, proxy, plain, wrapped));
    for segment in removed {
        segment.drop_data().unwrap();
    }
}
