//! Tests of `with_prefetch_scores`: the score of each point in every prefetch of a query.
//!
//! Points `1..=10` have the single-dimension vector `[id]` and the dot product distance,
//! so a nearest query `[q]` scores point `id` as `q * id`.

use ordered_float::OrderedFloat;
use segment::data_types::vectors::{NamedQuery, VectorInternal};
use segment::types::{ExtendedPointId, PrefetchResult, PrefetchResults, ScoredPoint};
use shard::query::query_enum::QueryEnum;
use shard::query::{FusionInternal, MmrInternal, ScoringQuery};

use crate::test_helpers::{VECTOR_NAME, point, test_config, upsert};
use crate::{EdgeShard, PrefetchBuilder, QueryRequest, QueryRequestBuilder};

fn shard_with_points(dir: &tempfile::TempDir) -> EdgeShard {
    let shard = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&shard, (1..=10).map(point).collect());
    shard
}

fn nearest(value: f32) -> ScoringQuery {
    ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
        VectorInternal::from(vec![value]),
        VECTOR_NAME.to_string(),
    )))
}

fn rrf() -> ScoringQuery {
    ScoringQuery::Fusion(FusionInternal::Rrf {
        k: 60,
        weights: None,
    })
}

/// The result of a point that came out of a prefetch with `score`.
fn scored(score: f32, prefetch: Option<PrefetchResults>) -> PrefetchResult {
    PrefetchResult {
        score: Some(score),
        prefetch,
    }
}

fn num_id(point: &ScoredPoint) -> u64 {
    match point.id {
        ExtendedPointId::NumId(id) => id,
        ExtendedPointId::Uuid(_) => panic!("unexpected uuid {}", point.id),
    }
}

/// Root fusion: each point gets its raw score in the prefetches it came out of, `None` in the
/// others.
fn rrf_request(with_prefetch_scores: bool) -> QueryRequest {
    QueryRequestBuilder::new(6)
        // ids 10, 9, 8
        .add_prefetch(PrefetchBuilder::new(3).query(nearest(1.0)).build())
        // ids 1, 2, 3
        .add_prefetch(PrefetchBuilder::new(3).query(nearest(-1.0)).build())
        .query(rrf())
        .with_prefetch_scores(with_prefetch_scores)
        .build()
}

#[test]
fn fusion_returns_score_of_each_prefetch() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let points = shard.query(rrf_request(true)).unwrap();
    assert_eq!(points.len(), 6);

    for point in &points {
        let id = num_id(point) as f32;
        let expected = if id >= 8.0 {
            vec![Some(scored(id, None)), None]
        } else {
            vec![None, Some(scored(-id, None))]
        };
        assert_eq!(point.prefetch, Some(expected), "point {id}");
    }
}

#[test]
fn fusion_with_offset_keeps_prefetch_scores() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let request = QueryRequest {
        offset: 2,
        limit: 2,
        ..rrf_request(true)
    };
    let points = shard.query(request).unwrap();
    assert_eq!(points.len(), 2);
    assert!(points.iter().all(|point| point.prefetch.is_some()));
}

#[test]
fn prefetch_scores_are_off_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let points = shard.query(rrf_request(false)).unwrap();
    assert_eq!(points.len(), 6);
    assert!(points.iter().all(|point| point.prefetch.is_none()));

    // A query without prefetches has no prefetch results, even if they are requested
    let request = QueryRequestBuilder::new(3)
        .query(nearest(1.0))
        .with_prefetch_scores(true)
        .build();
    let points = shard.query(request).unwrap();
    assert_eq!(points.len(), 3);
    assert!(points.iter().all(|point| point.prefetch.is_none()));
}

/// Nested prefetches: the results mirror the prefetch tree, and every level keeps the score
/// from before its parent rescored it.
#[test]
fn nested_rescoring_returns_tree_of_scores() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let request = QueryRequestBuilder::new(2)
        .add_prefetch(
            PrefetchBuilder::new(4)
                // ids 10..=5, scored `id`
                .prefetches(vec![PrefetchBuilder::new(6).query(nearest(1.0)).build()])
                // ids 5..=8, scored `-id`
                .query(nearest(-1.0))
                .build(),
        )
        // ids 8, 7, scored `2 * id`
        .query(nearest(2.0))
        .with_prefetch_scores(true)
        .build();

    let points = shard.query(request).unwrap();
    let ids: Vec<_> = points.iter().map(num_id).collect();
    assert_eq!(ids, vec![8, 7]);

    for point in &points {
        let id = num_id(point) as f32;
        assert_eq!(point.score, 2.0 * id);
        assert_eq!(
            point.prefetch,
            Some(vec![Some(scored(-id, Some(vec![Some(scored(id, None))])))]),
            "point {id}",
        );
    }
}

/// A prefetch without a query has no score, but the point still came out of it.
#[test]
fn unscored_prefetch_has_no_score() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let request = QueryRequestBuilder::new(10)
        // ids 10, 9
        .add_prefetch(PrefetchBuilder::new(2).query(nearest(1.0)).build())
        // all points, by id
        .add_prefetch(PrefetchBuilder::new(10).build())
        .query(rrf())
        .with_prefetch_scores(true)
        .build();

    let points = shard.query(request).unwrap();
    assert_eq!(points.len(), 10);

    let unscored = Some(PrefetchResult {
        score: None,
        prefetch: None,
    });
    for point in &points {
        let id = num_id(point) as f32;
        let first = if id >= 9.0 {
            Some(scored(id, None))
        } else {
            None
        };
        assert_eq!(
            point.prefetch,
            Some(vec![first, unscored.clone()]),
            "point {id}"
        );
    }
}

/// Root MMR runs a nearest stage over the prefetches before MMR itself: the prefetch scores
/// recorded before the nearest stage survive MMR.
#[test]
fn mmr_keeps_prefetch_scores() {
    let dir = tempfile::tempdir().unwrap();
    let shard = shard_with_points(&dir);

    let request = QueryRequestBuilder::new(3)
        // ids 1, 2, 3, 4, 5
        .add_prefetch(PrefetchBuilder::new(5).query(nearest(-1.0)).build())
        .query(ScoringQuery::Mmr(MmrInternal {
            vector: VectorInternal::from(vec![1.0]),
            using: VECTOR_NAME.to_string(),
            lambda: OrderedFloat(0.5),
            candidates_limit: 5,
        }))
        .with_prefetch_scores(true)
        .build();

    let points = shard.query(request).unwrap();
    assert_eq!(points.len(), 3);

    for point in &points {
        let id = num_id(point);
        assert!(id <= 5, "point {id} is not in the prefetch");
        assert_eq!(
            point.prefetch,
            Some(vec![Some(scored(-(id as f32), None))]),
            "point {id}",
        );
    }
}
