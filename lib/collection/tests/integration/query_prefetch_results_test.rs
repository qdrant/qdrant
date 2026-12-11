//! Tests for `with_prefetch_scores`: the score of each returned point in every prefetch of the query.

use std::collections::HashSet;

use collection::collection::Collection;
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use common::ambient::{AmbientContext, AmbientFutureExt};
use itertools::Itertools;
use segment::common::reciprocal_rank_fusion::DEFAULT_RRF_K;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{
    PointIdType, PrefetchResult, ScoredPoint, SearchParams, WithPayloadInterface, WithVector,
};
use shard::query::query_enum::QueryEnum;
use shard::query::{
    FusionInternal, SampleInternal, ScoringQuery, ShardPrefetch, ShardQueryRequest,
};
use tempfile::Builder;

use crate::common::{N_SHARDS, simple_collection_fixture};

const POINTS: [[f32; 4]; 10] = [
    [0.9, 0.1, 0.3, 0.05],
    [0.2, 0.8, 0.1, 0.4],
    [0.4, 0.35, 0.7, 0.1],
    [0.1, 0.2, 0.15, 0.95],
    [0.65, 0.6, 0.05, 0.2],
    [0.3, 0.05, 0.85, 0.55],
    [0.75, 0.45, 0.5, 0.25],
    [0.05, 0.7, 0.6, 0.3],
    [0.55, 0.15, 0.2, 0.7],
    [0.25, 0.5, 0.45, 0.65],
];

// Query vectors of the prefetches
const A: [f32; 4] = [1.0, 0.1, 0.0, 0.2];
const B: [f32; 4] = [0.1, 1.0, 0.2, 0.0];
const C: [f32; 4] = [0.0, 0.3, 1.0, 0.1];
const ROOT: [f32; 4] = [0.5, 0.5, 0.5, 0.5];

const A_LIMIT: usize = 3;
const B_LIMIT: usize = 3;
const C_LIMIT: usize = 6;

fn dot(a: &[f32; 4], b: &[f32; 4]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn score_of(id: PointIdType, query: &[f32; 4]) -> f32 {
    let PointIdType::NumId(idx) = id else {
        panic!("unexpected id {id}")
    };
    dot(&POINTS[idx as usize], query)
}

/// Ids of the top `limit` points by dot product with `query`, among `candidates`
fn top(query: &[f32; 4], limit: usize, candidates: &HashSet<u64>) -> HashSet<u64> {
    candidates
        .iter()
        .copied()
        .sorted_by(|a, b| {
            dot(&POINTS[*b as usize], query).total_cmp(&dot(&POINTS[*a as usize], query))
        })
        .take(limit)
        .collect()
}

fn nearest(vector: [f32; 4]) -> ScoringQuery {
    ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
        VectorInternal::from(vector.to_vec()),
        DEFAULT_VECTOR_NAME,
    )))
}

fn exact() -> SearchParams {
    SearchParams {
        exact: true,
        ..Default::default()
    }
}

fn leaf(query: ScoringQuery, limit: usize) -> ShardPrefetch {
    ShardPrefetch {
        prefetches: vec![],
        query: Some(query),
        limit,
        params: Some(exact()),
        filter: None,
        score_threshold: None,
    }
}

/// `[A, B[C]]`, optionally with a sample prefetch which returns all points without a score
fn prefetches(with_sample: bool) -> Vec<ShardPrefetch> {
    let mut prefetches = vec![
        leaf(nearest(A), A_LIMIT),
        ShardPrefetch {
            prefetches: vec![leaf(nearest(C), C_LIMIT)],
            query: Some(nearest(B)),
            limit: B_LIMIT,
            params: Some(exact()),
            filter: None,
            score_threshold: None,
        },
    ];
    if with_sample {
        prefetches.push(leaf(
            ScoringQuery::Sample(SampleInternal::Random),
            POINTS.len(),
        ));
    }
    prefetches
}

fn request(
    query: ScoringQuery,
    prefetches: Vec<ShardPrefetch>,
    with_prefetch_scores: bool,
) -> ShardQueryRequest {
    ShardQueryRequest {
        prefetches,
        query: Some(query),
        filter: None,
        score_threshold: None,
        limit: POINTS.len(),
        offset: 0,
        params: Some(exact()),
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        with_prefetch_scores: WithPrefetchScores::from(with_prefetch_scores),
        payload_from_index: false,
    }
}

async fn fixture(shard_number: u32) -> (tempfile::TempDir, Collection) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: (0..POINTS.len() as u64).map(PointIdType::from).collect(),
        vectors: BatchVectorStructPersisted::Single(POINTS.iter().map(|p| p.to_vec()).collect()),
        payloads: None,
    };
    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::new())
        .await
        .unwrap();

    (collection_dir, collection)
}

async fn query(collection: &Collection, request: ShardQueryRequest) -> Vec<ScoredPoint> {
    collection
        .query(request, None, None, ShardSelectorInternal::All, None)
        .measured(AmbientContext::new())
        .await
        .unwrap()
}

fn assert_score(result: &PrefetchResult, expected: f32) {
    let score = result.score.expect("prefetch result must have a score");
    assert!(
        (score - expected).abs() < 1e-4,
        "score {score} != expected {expected}",
    );
}

/// Where the root query of a request is resolved
#[derive(Clone, Copy, PartialEq)]
enum RootLevel {
    /// Fusion: root prefetches are merged over all shards before fusing
    Collection,
    /// Rescoring: root prefetches are resolved in each shard
    Shard,
}

/// Checks the prefetch results of the points returned by a query over [`prefetches`]
fn check_points(points: &[ScoredPoint], shard_number: u32, root: RootLevel, with_sample: bool) {
    assert!(!points.is_empty());

    let all: HashSet<u64> = (0..POINTS.len() as u64).collect();
    // Root level prefetches are merged over all shards
    let in_a = top(&A, A_LIMIT, &all);
    // Nested prefetches are resolved per shard, so their exact membership is only known for one shard
    let in_b = top(&B, B_LIMIT, &top(&C, C_LIMIT, &all));

    for point in points {
        let PointIdType::NumId(id) = point.id else {
            panic!("unexpected id")
        };
        let results = point
            .prefetch
            .as_ref()
            .expect("point must have prefetch results");
        assert_eq!(results.len(), if with_sample { 3 } else { 2 });

        // A: leaf prefetch, raw score
        match &results[0] {
            Some(result) => {
                if shard_number == 1 || root == RootLevel::Collection {
                    assert!(in_a.contains(&id), "point {id} is not in A");
                }
                assert_score(result, score_of(point.id, &A));
                assert_eq!(result.prefetch, None, "a leaf has no inner results");
            }
            None => {
                if shard_number == 1 || root == RootLevel::Collection {
                    assert!(!in_a.contains(&id), "point {id} must be in A");
                }
            }
        }

        // B: nested prefetch, the point came out of C
        match &results[1] {
            Some(result) => {
                if shard_number == 1 {
                    assert!(in_b.contains(&id), "point {id} is not in B");
                }
                assert_score(result, score_of(point.id, &B));
                let inner = result.prefetch.as_ref().expect("B has inner results");
                assert_eq!(inner.len(), 1);
                let c = inner[0].as_ref().expect("a point of B must come from C");
                assert_score(c, score_of(point.id, &C));
                assert_eq!(c.prefetch, None);
            }
            None => {
                if shard_number == 1 {
                    assert!(!in_b.contains(&id), "point {id} must be in B");
                }
            }
        }

        // Sample: every point is there, but without a score
        if with_sample {
            assert_eq!(
                results[2],
                Some(PrefetchResult {
                    score: None,
                    prefetch: None,
                }),
            );
        }

        // Every point comes from at least one prefetch
        assert!(results.iter().any(Option::is_some));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_query_with_prefetch_results() {
    for shard_number in [1, N_SHARDS] {
        let (_dir, collection) = fixture(shard_number).await;

        // Fusion: resolved at collection level
        let rrf = ScoringQuery::Fusion(FusionInternal::Rrf {
            k: DEFAULT_RRF_K,
            weights: None,
        });
        let points = query(&collection, request(rrf.clone(), prefetches(false), true)).await;
        check_points(&points, shard_number, RootLevel::Collection, false);
        // Points of both prefetches are returned
        assert_eq!(
            points.len(),
            points
                .iter()
                .filter(|p| p.prefetch.as_ref().unwrap().iter().any(Option::is_some))
                .count()
        );

        let points = query(&collection, request(rrf.clone(), prefetches(true), true)).await;
        check_points(&points, shard_number, RootLevel::Collection, true);

        // DBSF normalizes the scores, but the prefetch results keep the raw ones
        let dbsf = ScoringQuery::Fusion(FusionInternal::Dbsf { weights: None });
        let points = query(&collection, request(dbsf, prefetches(false), true)).await;
        check_points(&points, shard_number, RootLevel::Collection, false);

        // Vector rescoring: resolved at shard level
        let points = query(&collection, request(nearest(ROOT), prefetches(false), true)).await;
        check_points(&points, shard_number, RootLevel::Shard, false);
        for point in &points {
            assert!((point.score - score_of(point.id, &ROOT)).abs() < 1e-4);
        }

        let points = query(&collection, request(nearest(ROOT), prefetches(true), true)).await;
        check_points(&points, shard_number, RootLevel::Shard, true);

        // Disabled by default
        let points = query(&collection, request(rrf, prefetches(true), false)).await;
        assert!(!points.is_empty());
        assert!(points.iter().all(|p| p.prefetch.is_none()));

        // No prefetches, no prefetch results
        let points = query(&collection, request(nearest(ROOT), vec![], true)).await;
        assert!(!points.is_empty());
        assert!(points.iter().all(|p| p.prefetch.is_none()));
    }
}
