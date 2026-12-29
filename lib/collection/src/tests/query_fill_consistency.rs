//! A point can be updated between the search that scores it and the read of its payload and
//! vectors. See <https://github.com/qdrant/qdrant/issues/12448>.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use segment::data_types::vectors::{
    DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal, VectorStructInternal,
};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::json_path::JsonPath;
use segment::types::{
    Condition, Distance, FieldCondition, Filter, Range, ScoredPoint, WithPayloadInterface,
    WithVector,
};
use serde_json::json;
use shard::query::query_enum::QueryEnum;
use shard::search::{CoreSearchRequest, CoreSearchRequestBatch};
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::{Barrier, RwLock};

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted,
};
use crate::operations::types::VectorsConfig;
use crate::operations::universal_query::shard_query::{ScoringQuery, ShardQueryRequest};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::shards::local_shard::LocalShard;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::tests::fixtures::*;

const TIMEOUT: Duration = Duration::from_secs(30);
const NEAR: [f32; 2] = [3.0, 0.0];
const FAR: [f32; 2] = [3.0, 4.0];

/// A shard of points at `[x, 0]`, searched from the origin by Euclidean distance.
async fn build_shard() -> (LocalShard, TempDir) {
    let dir = Builder::new().prefix("test_query_fill").tempdir().unwrap();
    let mut config = create_collection_config_with_dim(2);
    config.params.vectors =
        VectorsConfig::Single(VectorParamsBuilder::new(2, Distance::Euclid).build());
    let schema_file = dir.path().join("payload-schema.json");
    let shard = LocalShard::build(
        0,
        "test".to_string(),
        dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        Arc::new(SaveOnDisk::load_or_init_default(schema_file).unwrap()),
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();
    (shard, dir)
}

/// The payload of a point repeats its vector, to tell which version it is of.
fn point(id: u64, vector: [f32; 2]) -> PointStructPersisted {
    PointStructPersisted {
        id: id.into(),
        vector: VectorStructInternal::from(vector.to_vec()).into(),
        payload: Some(serde_json::from_value(json!({ "x": vector[0], "y": vector[1] })).unwrap()),
    }
}

async fn update(shard: &LocalShard, operation: CollectionUpdateOperations) {
    shard
        .update(operation.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::new())
        .await
        .unwrap();
}

async fn upsert(shard: &LocalShard, points: Vec<PointStructPersisted>) {
    let operation = PointInsertOperationsInternal::from(points);
    let operation = PointOperations::UpsertPoints(operation);
    update(shard, CollectionUpdateOperations::PointOperation(operation)).await;
}

fn from_origin() -> QueryEnum {
    QueryEnum::Nearest(NamedQuery::new(
        VectorInternal::Dense(vec![0.0, 0.0]),
        DEFAULT_VECTOR_NAME,
    ))
}

fn filter() -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_range(
        JsonPath::new("x"),
        Range {
            lt: None,
            gt: None,
            gte: Some(1.0.into()),
            lte: None,
        },
    )))
}

#[track_caller]
fn assert_consistent(point: &ScoredPoint) {
    let Some(VectorStructInternal::Single(vector)) = &point.vector else {
        panic!("no vector in {point:?}");
    };
    assert_eq!(point.score, vector[0].hypot(vector[1]), "{point:?}");
    let payload = point.payload.as_ref().unwrap();
    let expected = serde_json::from_value(json!({ "x": vector[0], "y": vector[1] })).unwrap();
    assert_eq!(payload, &expected, "{point:?}");
}

/// Searches, applies `operation`, and only then reads payload and vectors.
///
/// Returns ids and scores of the result.
async fn search_with_update_before_fill(
    shard: &LocalShard,
    limit: usize,
    operation: impl AsyncFnOnce(),
) -> Vec<(u64, f32)> {
    let handle = AdaptiveSearchHandle::current_for_tests();
    let search = CoreSearchRequest {
        query: from_origin(),
        filter: Some(filter()),
        params: None,
        limit,
        offset: 0,
        with_payload: Some(WithPayloadInterface::Bool(false)),
        with_vector: Some(WithVector::Bool(false)),
        score_threshold: None,
    };
    let batch = Arc::new(CoreSearchRequestBatch {
        searches: vec![search.clone()],
    });
    let scored = shard
        .do_search(batch, &handle, TIMEOUT)
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(scored.len(), limit);

    operation().await;

    let filled = shard
        .fill_search_result(
            &search,
            scored,
            WithPayloadInterface::Bool(true),
            WithVector::Bool(true),
            &handle,
            TIMEOUT,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    filled.iter().for_each(assert_consistent);
    filled
        .iter()
        .map(|point| match point.id {
            segment::types::ExtendedPointId::NumId(id) => (id, point.score),
            segment::types::ExtendedPointId::Uuid(_) => unreachable!(),
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_update_between_search_and_fill() {
    let (shard, _dir) = build_shard().await;
    upsert(&shard, vec![point(1, NEAR), point(2, [10.0, 0.0])]).await;

    let unchanged = search_with_update_before_fill(&shard, 2, async || {}).await;
    assert_eq!(unchanged, [(1, 3.0), (2, 10.0)]);

    let farther = search_with_update_before_fill(&shard, 1, async || {
        upsert(&shard, vec![point(1, FAR)]).await
    })
    .await;
    assert_eq!(farther, [(1, 5.0)]);

    let nearer = search_with_update_before_fill(&shard, 1, async || {
        upsert(&shard, vec![point(1, NEAR)]).await
    })
    .await;
    assert_eq!(nearer, [(1, 3.0)]);
}

/// The new version of a point must not keep the place in the result that the old one had.
#[tokio::test(flavor = "multi_thread")]
async fn test_point_leaves_result_between_search_and_fill() {
    let (shard, _dir) = build_shard().await;
    let points = vec![point(1, NEAR), point(2, [10.0, 0.0]), point(3, [11.0, 0.0])];
    upsert(&shard, points).await;

    let moved_away = search_with_update_before_fill(&shard, 1, async || {
        upsert(&shard, vec![point(1, [20.0, 0.0])]).await
    })
    .await;
    assert_eq!(moved_away, [(2, 10.0)]);

    // `x` of the new version does not match the filter
    let filtered_out = search_with_update_before_fill(&shard, 1, async || {
        upsert(&shard, vec![point(2, [0.0, 1.0])]).await
    })
    .await;
    assert_eq!(filtered_out, [(3, 11.0)]);

    let deleted = search_with_update_before_fill(&shard, 1, async || {
        update(&shard, delete_point_operation(3)).await
    })
    .await;
    assert_eq!(deleted, [(1, 20.0)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_query_during_upserts() {
    const UPSERTS: usize = 300;
    const READERS: usize = 4;

    let (shard, _dir) = build_shard().await;
    let mut points: Vec<_> = (0..500)
        .map(|i| point(1000 + i, [10.0 + i as f32, 0.0]))
        .collect();
    points.push(point(1, NEAR));
    upsert(&shard, points).await;

    let shard = Arc::new(shard);
    let done = Arc::new(AtomicBool::new(false));
    let start = Arc::new(Barrier::new(READERS + 1));
    let reads_during_upserts = Arc::new(AtomicUsize::new(0));
    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let shard = shard.clone();
            let done = done.clone();
            let start = start.clone();
            let reads_during_upserts = reads_during_upserts.clone();
            tokio::spawn(async move {
                let handle = AdaptiveSearchHandle::current_for_tests();
                let request = Arc::new(vec![ShardQueryRequest {
                    prefetches: vec![],
                    query: Some(ScoringQuery::Vector(from_origin())),
                    filter: Some(filter()),
                    score_threshold: None,
                    limit: 1,
                    offset: 0,
                    params: None,
                    with_vector: WithVector::Bool(true),
                    with_payload: WithPayloadInterface::Bool(true),
                    with_prefetch_scores: WithPrefetchScores::DISABLED,
                }]);
                start.wait().await;
                while !done.load(Ordering::Relaxed) {
                    let mut responses = shard
                        .query_batch(request.clone(), &handle, None)
                        .measured(AmbientContext::new())
                        .await
                        .unwrap();
                    let result = responses.pop().unwrap().pop().unwrap();
                    assert_eq!(result.len(), 1);
                    assert_eq!(result[0].id, 1.into());
                    assert_consistent(&result[0]);
                    if !done.load(Ordering::Relaxed) {
                        reads_during_upserts.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();

    start.wait().await;
    for i in 0..UPSERTS {
        let vector = if i % 2 == 0 { FAR } else { NEAR };
        upsert(&shard, vec![point(1, vector)]).await;
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_ne!(reads_during_upserts.load(Ordering::Relaxed), 0);
}
