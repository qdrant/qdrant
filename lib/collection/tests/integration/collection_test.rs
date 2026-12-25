use std::collections::{HashMap, HashSet};
use std::io::{BufReader, BufWriter};

use ahash::AHashSet;
use api::rest::{BatchErrorMode, SearchRequestInternal};
use collection::operations::CollectionUpdateOperations;
use collection::operations::payload_ops::{PayloadOps, SetPayloadOp};
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    PointStructPersisted, VectorStructPersisted, WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::types::{
    CollectionError, CountRequestInternal, PointRequestInternal, RecommendRequestInternal,
    ScrollRequestInternal, ScrollResult, UpdateStatus,
};
use collection::operations::universal_query::collection_query::{
    CollectionPrefetch, CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use collection::recommendations::recommend_by;
use collection::shards::replica_set::replica_set_state::{ReplicaSetState, ReplicaState};
use common::ambient::{self, AmbientContext, AmbientFutureExt};
use fs_err::File;
use itertools::Itertools;
use ordered_float::OrderedFloat;
use segment::data_types::order_by::{Direction, OrderBy, OrderByInterface};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorInternal, VectorStructInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::types::{
    Condition, ExtendedPointId, FieldCondition, Filter, HasIdCondition, Payload,
    PayloadFieldSchema, PayloadSchemaType, PointIdType, WithPayloadInterface, WithVector,
};
use serde_json::Map;
use shard::query::{MmrInternal, SampleInternal, ScoringQuery, ShardQueryRequest};
use tempfile::Builder;

use crate::common::{N_SHARDS, load_local_collection, simple_collection_fixture};

#[tokio::test(flavor = "multi_thread")]
async fn test_collection_updater() {
    test_collection_updater_with_shards(1).await;
    test_collection_updater_with_shards(N_SHARDS).await;
}

async fn test_collection_updater_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4].into_iter().map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 1.0, 0.0],
            vec![1.0, 1.0, 1.0, 1.0],
            vec![1.0, 1.0, 0.0, 1.0],
            vec![1.0, 0.0, 0.0, 0.0],
        ]),
        payloads: None,
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    let insert_result = collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(ctx)
        .await;

    match insert_result {
        Ok(res) => {
            assert_eq!(res.status, UpdateStatus::Completed)
        }
        Err(err) => panic!("operation failed: {err:?}"),
    }

    let search_request = SearchRequestInternal {
        vector: vec![1.0, 1.0, 1.0, 1.0].into(),
        with_payload: None,
        with_vector: None,
        filter: None,
        params: None,
        limit: 3,
        offset: None,
        score_threshold: None,
    };

    let ctx = AmbientContext::new();
    let search_res = collection
        .search(
            search_request.into(),
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(ctx)
        .await;

    match search_res {
        Ok(res) => {
            assert_eq!(res.len(), 3);
            assert_eq!(res[0].id, 2.into());
            assert!(res[0].payload.is_none());
        }
        Err(err) => panic!("search failed: {err:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_collection_search_with_payload_and_vector() {
    test_collection_search_with_payload_and_vector_with_shards(1).await;
    test_collection_search_with_payload_and_vector_with_shards(N_SHARDS).await;
}

async fn test_collection_search_with_payload_and_vector_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0.into(), 1.into()],
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 1.0, 0.0],
        ]),
        payloads: serde_json::from_str(
            r#"[{ "k": { "type": "keyword", "value": "v1" } }, { "k": "v2" , "v": "v3"}]"#,
        )
        .unwrap(),
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    let insert_result = collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(ctx)
        .await;

    match insert_result {
        Ok(res) => {
            assert_eq!(res.status, UpdateStatus::Completed)
        }
        Err(err) => panic!("operation failed: {err:?}"),
    }

    let search_request = SearchRequestInternal {
        vector: vec![1.0, 0.0, 1.0, 1.0].into(),
        with_payload: Some(WithPayloadInterface::Bool(true)),
        with_vector: Some(true.into()),
        filter: None,
        params: None,
        limit: 3,
        offset: None,
        score_threshold: None,
    };

    let ctx = AmbientContext::new();
    let search_res = collection
        .search(
            search_request.into(),
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(ctx)
        .await;

    match search_res {
        Ok(res) => {
            assert_eq!(res.len(), 2);
            assert_eq!(res[0].id, 0.into());
            assert_eq!(res[0].payload.as_ref().unwrap().len(), 1);
            let vec = vec![1.0, 0.0, 1.0, 1.0];
            match &res[0].vector {
                Some(VectorStructInternal::Single(v)) => assert_eq!(v.clone(), vec),
                _ => panic!("vector is not returned"),
            }
        }
        Err(err) => panic!("search failed: {err:?}"),
    }

    let count_request = CountRequestInternal {
        filter: Some(Filter::new_must(Condition::Field(
            FieldCondition::new_match(
                "k".parse().unwrap(),
                serde_json::from_str(r#"{ "value": "v2" }"#).unwrap(),
            ),
        ))),
        exact: true,
    };

    let ctx = AmbientContext::new();
    let count_res = collection
        .count(count_request, None, None, &ShardSelectorInternal::All, None)
        .measured(ctx)
        .await
        .unwrap();
    assert_eq!(count_res.count, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_collection_loading() {
    let _scope = ambient::async_test_guard();
    test_collection_loading_with_shards(1).await;
    test_collection_loading_with_shards(N_SHARDS).await;
}

async fn test_collection_loading_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    {
        let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

        let batch = BatchPersisted {
            ids: vec![0, 1, 2, 3, 4].into_iter().map(u64::into).collect_vec(),
            vectors: BatchVectorStructPersisted::Single(vec![
                vec![1.0, 0.0, 1.0, 1.0],
                vec![1.0, 0.0, 1.0, 0.0],
                vec![1.0, 1.0, 1.0, 1.0],
                vec![1.0, 1.0, 0.0, 1.0],
                vec![1.0, 0.0, 0.0, 0.0],
            ]),
            payloads: None,
        };

        let insert_points = CollectionUpdateOperations::PointOperation(
            PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
        );

        let ctx = AmbientContext::new();
        collection
            .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
            .measured(ctx)
            .await
            .unwrap();

        let payload: Payload = serde_json::from_str(r#"{"color":"red"}"#).unwrap();

        let assign_payload =
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload,
                points: Some(vec![2.into(), 3.into()]),
                filter: None,
                key: None,
            }));

        let ctx = AmbientContext::new();
        collection
            .update_from_client_simple(assign_payload, true, None, WriteOrdering::default())
            .measured(ctx)
            .await
            .unwrap();

        collection.stop_gracefully().await;
    }

    let collection_path = collection_dir.path();
    let loaded_collection = load_local_collection(
        "test".to_string(),
        collection_path,
        &collection_path.join("snapshots"),
    )
    .await;
    let request = PointRequestInternal {
        ids: vec![1.into(), 2.into()],
        with_payload: Some(WithPayloadInterface::Bool(true)),
        with_vector: true.into(),
    };
    let retrieved = loaded_collection
        .retrieve(request, None, None, &ShardSelectorInternal::All, None)
        .measured(AmbientContext::new())
        .await
        .unwrap();

    assert_eq!(retrieved.len(), 2);

    for record in retrieved {
        if record.id == 2.into() {
            let non_empty_payload = record.payload.unwrap();

            assert_eq!(non_empty_payload.len(), 1)
        }
    }

    loaded_collection.stop_gracefully().await;
    println!("Function end");
}

#[test]
fn test_deserialization() {
    let batch = BatchPersisted {
        ids: vec![0.into(), 1.into()],
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 1.0, 0.0],
        ]),
        payloads: None,
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    let json_str = serde_json::to_string_pretty(&insert_points).unwrap();

    let _read_obj: CollectionUpdateOperations = serde_json::from_str(&json_str).unwrap();

    let crob_bytes = serde_cbor::to_vec(&insert_points).unwrap();

    let _read_obj2: CollectionUpdateOperations = serde_cbor::from_slice(&crob_bytes).unwrap();
}

#[test]
fn test_deserialization2() {
    let points = vec![
        PointStructPersisted {
            id: 0.into(),
            vector: VectorStructPersisted::from(vec![1.0, 0.0, 1.0, 1.0]),
            payload: None,
        },
        PointStructPersisted {
            id: 1.into(),
            vector: VectorStructPersisted::from(vec![1.0, 0.0, 1.0, 0.0]),
            payload: None,
        },
    ];

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(points),
    ));

    let json_str = serde_json::to_string_pretty(&insert_points).unwrap();

    let _read_obj: CollectionUpdateOperations = serde_json::from_str(&json_str).unwrap();

    let raw_bytes = serde_cbor::to_vec(&insert_points).unwrap();

    let _read_obj2: CollectionUpdateOperations = serde_cbor::from_slice(&raw_bytes).unwrap();
}

// Request to find points sent to all shards but they might not have a particular id, so they will return an error
#[tokio::test(flavor = "multi_thread")]
async fn test_recommendation_api() {
    test_recommendation_api_with_shards(1).await;
    test_recommendation_api_with_shards(N_SHARDS).await;
}

async fn test_recommendation_api_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4, 5, 6, 7, 8]
            .into_iter()
            .map(u64::into)
            .collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![0.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 0.0, 1.0],
            vec![0.0, 0.0, 0.0, 1.0],
        ]),
        payloads: None,
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();
    let result = recommend_by(
        RecommendRequestInternal {
            positive: vec![0.into()],
            negative: vec![8.into()],
            limit: 5,
            ..Default::default()
        },
        &collection,
        |_name| async { unreachable!("Should not be called in this test") },
        None,
        None,
        ShardSelectorInternal::All,
        None,
    )
    .measured(ctx)
    .await
    .unwrap();
    assert!(!result.is_empty());
    let top1 = &result[0];

    assert!(top1.id == 5.into() || top1.id == 6.into());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_api() {
    test_read_api_with_shards(1).await;
    test_read_api_with_shards(N_SHARDS).await;
}

async fn test_read_api_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4, 5, 6, 7, 8]
            .into_iter()
            .map(u64::into)
            .collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![0.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 0.0, 1.0],
            vec![0.0, 0.0, 0.0, 1.0],
        ]),
        payloads: None,
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(ctx)
        .await
        .unwrap();

    let result = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(2),
                filter: None,
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: false.into(),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    assert_eq!(result.next_page_offset, Some(2.into()));
    assert_eq!(result.points.len(), 2);
}

/// Scrolling without payload or vectors skips retrieval; the page must still match.
#[tokio::test(flavor = "multi_thread")]
async fn test_scroll_without_payload_or_vectors() {
    const KEY: &str = "price";

    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), 1).await;

    let batch = BatchPersisted {
        ids: (0..6).map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 0.0, 0.0]; 6]),
        payloads: Some(
            (0..6)
                .map(|i| Some(Payload(Map::from_iter([(KEY.to_string(), i.into())]))))
                .collect(),
        ),
    };
    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::new())
        .await
        .unwrap();
    collection
        .create_payload_index_with_wait(
            KEY.parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
            true,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let order_by = OrderByInterface::Struct(OrderBy {
        key: KEY.parse().unwrap(),
        direction: Some(Direction::Desc),
        start_from: None,
    });
    for order_by in [None, Some(order_by)] {
        let scroll = |with_payload| {
            collection
                .scroll_by(
                    ScrollRequestInternal {
                        offset: None,
                        limit: Some(4),
                        filter: None,
                        with_payload: Some(WithPayloadInterface::Bool(with_payload)),
                        with_vector: false.into(),
                        order_by: order_by.clone(),
                    },
                    None,
                    None,
                    &ShardSelectorInternal::All,
                    None,
                )
                .measured(AmbientContext::new())
        };
        let full = scroll(true).await.unwrap();
        let bare = scroll(false).await.unwrap();

        assert_eq!(full.points.len(), 4);
        assert!(full.points.iter().all(|point| point.payload.is_some()));
        assert!(
            bare.points
                .iter()
                .all(|point| point.payload.is_none() && point.vector.is_none())
        );
        assert_eq!(bare.next_page_offset, full.next_page_offset);
        let page = |result: &ScrollResult| {
            result
                .points
                .iter()
                .map(|point| (point.id, point.order_value))
                .collect_vec()
        };
        assert_eq!(page(&bare), page(&full));
    }
}

/// An `order_by` query returns one row per value, and all rows of a point must keep
/// their payload when it is retrieved after merging shard results (large offset).
#[tokio::test(flavor = "multi_thread")]
async fn test_query_order_by_repeated_point_with_payload() {
    const KEY: &str = "rank";

    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), 1).await;

    let ranks = (0..24).collect_vec();
    let batch = BatchPersisted {
        ids: vec![1.into()],
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 0.0, 0.0]]),
        payloads: Some(vec![Some(Payload(Map::from_iter([(
            KEY.to_string(),
            ranks.into(),
        )])))]),
    };
    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::new())
        .await
        .unwrap();
    collection
        .create_payload_index_with_wait(
            KEY.parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
            true,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    for with_payload in [false, true] {
        let points = collection
            .query(
                ShardQueryRequest {
                    prefetches: vec![],
                    query: Some(ScoringQuery::OrderBy(OrderBy {
                        key: KEY.parse().unwrap(),
                        direction: Some(Direction::Asc),
                        start_from: None,
                    })),
                    filter: None,
                    score_threshold: None,
                    limit: 2,
                    offset: 20,
                    params: None,
                    with_vector: WithVector::Bool(false),
                    with_payload: WithPayloadInterface::Bool(with_payload),
                    with_prefetch_scores: WithPrefetchScores::DISABLED,
                },
                None,
                None,
                ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        assert_eq!(points.len(), 2, "with_payload: {with_payload}");
        assert!(points.iter().all(|point| point.id == 1.into()));
        assert!(
            points
                .iter()
                .all(|point| point.payload.is_some() == with_payload)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ordered_read_api() {
    test_ordered_scroll_api_with_shards(1).await;
    test_ordered_scroll_api_with_shards(N_SHARDS).await;
}

async fn test_ordered_scroll_api_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    const PRICE_FLOAT_KEY: &str = "price_float";
    const PRICE_INT_KEY: &str = "price_int";
    const MULTI_VALUE_KEY: &str = "multi_value";

    let get_payload = |value: f64| -> Option<Payload> {
        let mut payload_map = Map::new();
        payload_map.insert(PRICE_FLOAT_KEY.to_string(), value.into());
        payload_map.insert(PRICE_INT_KEY.to_string(), (value as i64).into());
        payload_map.insert(
            MULTI_VALUE_KEY.to_string(),
            vec![value, value, value + 20.0].into(),
        );
        Some(Payload(payload_map))
    };

    let payloads: Vec<Option<Payload>> = vec![
        get_payload(11.0),
        get_payload(10.0),
        get_payload(9.0),
        get_payload(8.0),
        get_payload(7.0),
        get_payload(6.0),
        get_payload(5.0),
        get_payload(5.0),
        get_payload(5.0),
        get_payload(5.0),
        get_payload(4.0),
        get_payload(3.0),
        get_payload(2.0),
        get_payload(1.0),
    ];

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]
            .into_iter()
            .map(u64::into)
            .collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![0.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 0.0, 1.0],
            vec![0.0, 0.0, 0.0, 1.0],
            vec![0.0, 1.0, 1.0, 1.0],
            vec![0.0, 1.0, 1.0, 1.0],
            vec![0.0, 1.0, 1.0, 1.0],
            vec![0.0, 1.0, 1.0, 1.0],
            vec![1.0, 1.0, 1.0, 1.0],
        ]),
        payloads: Some(payloads),
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    collection
        .create_payload_index_with_wait(
            PRICE_FLOAT_KEY.parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Float),
            true,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    collection
        .create_payload_index_with_wait(
            PRICE_INT_KEY.parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
            true,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    collection
        .create_payload_index_with_wait(
            MULTI_VALUE_KEY.parse().unwrap(),
            PayloadFieldSchema::FieldType(PayloadSchemaType::Float),
            true,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    ///////// Test single-valued fields ///////////
    for key in [PRICE_FLOAT_KEY, PRICE_INT_KEY] {
        let result_asc = collection
            .scroll_by(
                ScrollRequestInternal {
                    offset: None,
                    limit: Some(3),
                    filter: None,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: false.into(),
                    order_by: Some(OrderByInterface::Struct(OrderBy {
                        key: key.parse().unwrap(),
                        direction: Some(Direction::Asc),
                        start_from: None,
                    })),
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        assert_eq!(result_asc.points.len(), 3);
        assert_eq!(result_asc.next_page_offset, None);
        assert!(result_asc.points.iter().tuple_windows().all(|(a, b)| {
            let a = a.payload.as_ref().unwrap();
            let b = b.payload.as_ref().unwrap();
            let a = a.0.get(key).unwrap().as_f64();
            let b = b.0.get(key).unwrap().as_f64();
            a <= b
        }));

        let result_desc = collection
            .scroll_by(
                ScrollRequestInternal {
                    offset: None,
                    limit: Some(5),
                    filter: None,
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: false.into(),
                    order_by: Some(OrderByInterface::Struct(OrderBy {
                        key: key.parse().unwrap(),
                        direction: Some(Direction::Desc),
                        start_from: None,
                    })),
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        assert_eq!(result_desc.points.len(), 5);
        assert_eq!(result_desc.next_page_offset, None);
        assert!(
            result_desc.points.iter().tuple_windows().all(|(a, b)| {
                let a = a.payload.as_ref().unwrap();
                let b = b.payload.as_ref().unwrap();
                let a = a.0.get(key).unwrap().as_f64();
                let b = b.0.get(key).unwrap().as_f64();
                a >= b
            }),
            "Expected descending order when using {key} key, got: {:#?}",
            result_desc.points
        );

        let asc_already_seen: AHashSet<_> = result_asc.points.iter().map(|x| x.id).collect();

        dbg!(&asc_already_seen);
        let asc_second_page = collection
            .scroll_by(
                ScrollRequestInternal {
                    offset: None,
                    limit: Some(5),
                    filter: Some(Filter::new_must_not(Condition::HasId(
                        HasIdCondition::from(asc_already_seen),
                    ))),
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: false.into(),
                    order_by: Some(OrderByInterface::Struct(OrderBy {
                        key: key.parse().unwrap(),
                        direction: Some(Direction::Asc),
                        start_from: None,
                    })),
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let asc_second_page_points = asc_second_page
            .points
            .iter()
            .map(|x| x.id)
            .collect::<HashSet<_>>();
        let valid_asc_second_page_points = [10, 9, 8, 7, 6]
            .into_iter()
            .map(u64::into)
            .collect::<HashSet<ExtendedPointId>>();
        assert_eq!(asc_second_page.points.len(), 5);
        assert!(asc_second_page_points.is_subset(&valid_asc_second_page_points));

        let desc_already_seen: AHashSet<_> = result_desc.points.iter().map(|x| x.id).collect();

        dbg!(&desc_already_seen);

        let desc_second_page = collection
            .scroll_by(
                ScrollRequestInternal {
                    offset: None,
                    limit: Some(4),
                    filter: Some(Filter::new_must_not(Condition::HasId(
                        HasIdCondition::from(desc_already_seen),
                    ))),
                    with_payload: Some(WithPayloadInterface::Bool(true)),
                    with_vector: false.into(),
                    order_by: Some(OrderByInterface::Struct(OrderBy {
                        key: key.parse().unwrap(),
                        direction: Some(Direction::Desc),
                        start_from: None,
                    })),
                },
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let desc_second_page_points = desc_second_page
            .points
            .iter()
            .map(|x| x.id)
            .collect::<HashSet<_>>();

        let valid_desc_second_page_points = [5, 6, 7, 8, 9]
            .into_iter()
            .map(u64::into)
            .collect::<HashSet<ExtendedPointId>>();

        assert_eq!(desc_second_page.points.len(), 4);
        assert!(
            desc_second_page_points.is_subset(&valid_desc_second_page_points),
            "expected: {valid_desc_second_page_points:?}, got: {desc_second_page_points:?}"
        );
    }

    ///////// Test multi-valued field ///////////
    let result_multi = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(100),
                filter: None,
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: false.into(),
                order_by: Some(OrderByInterface::Key(MULTI_VALUE_KEY.parse().unwrap())),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    assert!(
        result_multi
            .points
            .iter()
            .fold(HashMap::<PointIdType, usize, _>::new(), |mut acc, point| {
                acc.entry(point.id)
                    .and_modify(|x| {
                        *x += 1;
                    })
                    .or_insert(1);
                acc
            })
            .values()
            .all(|&x| x == 2),
    );

    // A selective filter reads the matches from the index: a point is listed once per distinct value
    let result_filtered = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(6),
                filter: Some(Filter::new_must(Condition::HasId(HasIdCondition::from(
                    AHashSet::from([0, 1, 2].map(PointIdType::from)),
                )))),
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: false.into(),
                order_by: Some(OrderByInterface::Key(MULTI_VALUE_KEY.parse().unwrap())),
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    let ids = result_filtered.points.iter().map(|x| x.id).collect_vec();
    assert_eq!(ids, [2, 1, 0, 2, 1, 0].map(u64::into));
}

#[tokio::test(flavor = "multi_thread")]
async fn test_collection_delete_points_by_filter() {
    test_collection_delete_points_by_filter_with_shards(1).await;
    test_collection_delete_points_by_filter_with_shards(N_SHARDS).await;
}

async fn test_collection_delete_points_by_filter_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4].into_iter().map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 1.0, 1.0],
            vec![1.0, 0.0, 1.0, 0.0],
            vec![1.0, 1.0, 1.0, 1.0],
            vec![1.0, 1.0, 0.0, 1.0],
            vec![1.0, 0.0, 0.0, 0.0],
        ]),
        payloads: None,
    };

    let insert_points = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    let ctx = AmbientContext::new();
    let insert_result = collection
        .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
        .measured(AmbientContext::clone(&ctx))
        .await;

    match insert_result {
        Ok(res) => {
            assert_eq!(res.status, UpdateStatus::Completed)
        }
        Err(err) => panic!("operation failed: {err:?}"),
    }

    // delete points with id (0, 3)
    let to_be_deleted: AHashSet<PointIdType> = vec![0.into(), 3.into()].into_iter().collect();
    let delete_filter =
        segment::types::Filter::new_must(Condition::HasId(HasIdCondition::from(to_be_deleted)));

    let delete_points = CollectionUpdateOperations::PointOperation(
        PointOperations::DeletePointsByFilter(delete_filter),
    );

    let delete_result = collection
        .update_from_client_simple(delete_points, true, None, WriteOrdering::default())
        .measured(ctx)
        .await;

    match delete_result {
        Ok(res) => {
            assert_eq!(res.status, UpdateStatus::Completed)
        }
        Err(err) => panic!("operation failed: {err:?}"),
    }

    let result = collection
        .scroll_by(
            ScrollRequestInternal {
                offset: None,
                limit: Some(10),
                filter: None,
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: false.into(),
                order_by: None,
            },
            None,
            None,
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    // check if we only have 3 out of 5 points left and that the point id were really deleted
    assert_eq!(result.points.len(), 3);
    assert_eq!(result.points.first().unwrap().id, 1.into());
    assert_eq!(result.points.get(1).unwrap().id, 2.into());
    assert_eq!(result.points.get(2).unwrap().id, 4.into());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_collection_local_load_initializing_not_stuck() {
    let _scope = ambient::async_test_guard();
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    // Create and unload collection
    simple_collection_fixture(collection_dir.path(), 1)
        .await
        .stop_gracefully()
        .await;

    // Modify replica state file on disk, set state to Initializing
    // This is to simulate a situation where a collection was not fully created, we cannot create
    // this situation through our collection interface
    {
        let replica_state_path = collection_dir.path().join("0/replica_state.json");
        let replica_state_file = BufReader::new(File::open(&replica_state_path).unwrap());
        let mut replica_set_state: ReplicaSetState =
            serde_json::from_reader(replica_state_file).unwrap();

        for peer_id in replica_set_state.peers().clone().into_keys() {
            replica_set_state.set_peer_state(peer_id, ReplicaState::Initializing);
        }

        let replica_state_file = BufWriter::new(File::create(&replica_state_path).unwrap());
        serde_json::to_writer(replica_state_file, &replica_set_state).unwrap();
    }

    // Reload collection
    let collection_path = collection_dir.path();
    let loaded_collection = load_local_collection(
        "test".to_string(),
        collection_path,
        &collection_path.join("snapshots"),
    )
    .await;

    // Local replica must be in Active state after loading (all replicas are local)
    let loaded_state = loaded_collection.state().await;
    for shard_info in loaded_state.shards.values() {
        for replica_state in shard_info.replicas.values() {
            assert_eq!(replica_state, &ReplicaState::Active);
        }
    }
}

/// Regression test for an unauthenticated allocator-abort (SIGABRT) in
/// `LocalShard::scroll_randomly`. The random-sample path pre-allocated
/// `HashSet::with_capacity(limit)` directly from the client-supplied `limit`,
/// which is unbounded by default. A huge `limit` made the up-front allocation
/// fail and abort the whole process. The pre-allocation is now bounded by the
/// number of points actually available, so the query returns those points.
#[tokio::test(flavor = "multi_thread")]
async fn test_random_sample_huge_limit_does_not_abort() {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();

    // Single shard: avoids cross-shard undersampling, so the raw `limit` reaches
    // `scroll_randomly` unchanged.
    let collection = simple_collection_fixture(collection_dir.path(), 1).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2].into_iter().map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
        ]),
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

    // Unbounded client limit: before the fix this aborted the process in
    // `HashSet::with_capacity(limit)`.
    let request = ShardQueryRequest {
        prefetches: vec![],
        query: Some(ScoringQuery::Sample(SampleInternal::Random)),
        filter: None,
        score_threshold: None,
        limit: 1_000_000_000_000,
        offset: 0,
        params: None,
        with_vector: false.into(),
        with_payload: false.into(),
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    };

    let result = collection
        .query(request, None, None, ShardSelectorInternal::All, None)
        .measured(AmbientContext::new())
        .await
        .unwrap();

    // Bounded by the points actually available; the request completes instead of
    // aborting.
    assert_eq!(result.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_mmr_pagination_applies_offset_after_rescoring() {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), 1).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4].into_iter().map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.9, 0.1, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![-1.0, 0.0, 0.0, 0.0],
            vec![0.0, -1.0, 0.0, 0.0],
        ]),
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

    let make_request = |limit, offset| ShardQueryRequest {
        prefetches: vec![],
        query: Some(ScoringQuery::Mmr(MmrInternal {
            vector: vec![1.0, 0.0, 0.0, 0.0].into(),
            using: "".into(),
            lambda: OrderedFloat(0.5),
            candidates_limit: 5,
        })),
        filter: None,
        score_threshold: None,
        limit,
        offset,
        params: None,
        with_vector: false.into(),
        with_payload: false.into(),
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    };

    let full = collection
        .query(
            make_request(5, 0),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    let page = collection
        .query(
            make_request(2, 1),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let expected = full[1..3].iter().map(|point| point.id).collect_vec();
    let actual = page.iter().map(|point| point.id).collect_vec();
    assert_eq!(actual, expected);

    let oversized_offset_page = collection
        .query(
            make_request(2, usize::MAX),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(oversized_offset_page.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn test_query_batch_error_mode() {
    test_query_batch_error_mode_with_shards(1).await;
    test_query_batch_error_mode_with_shards(N_SHARDS).await;
}

async fn test_query_batch_error_mode_with_shards(shard_number: u32) {
    let collection_dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(collection_dir.path(), shard_number).await;

    let batch = BatchPersisted {
        ids: vec![0, 1, 2, 3, 4].into_iter().map(u64::into).collect_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![
            vec![1.0, 0.0, 0.0, 0.0],
            vec![0.0, 1.0, 0.0, 0.0],
            vec![0.0, 0.0, 1.0, 0.0],
            vec![0.0, 0.0, 0.0, 1.0],
            // Closest to point 1, which is excluded from the results of a query by its id
            vec![0.1, 0.9, 0.0, 0.0],
        ]),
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

    let missing_id = PointIdType::from(100);

    let nearest = |input: VectorInputInternal| Query::Vector(VectorQuery::Nearest(input));
    let request = |query: Query, prefetch: Vec<CollectionPrefetch>| CollectionQueryRequest {
        prefetch,
        query: Some(query),
        using: DEFAULT_VECTOR_NAME.into(),
        filter: None,
        score_threshold: None,
        limit: 1,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        lookup_from: None,
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    };
    let by_vector =
        |vector: Vec<f32>| nearest(VectorInputInternal::Vector(VectorInternal::from(vector)));

    let make_batch = || {
        vec![
            // 0: by existing id (the point itself is excluded from results)
            request(nearest(VectorInputInternal::Id(1.into())), vec![]),
            // 1: by missing id in the root query
            request(nearest(VectorInputInternal::Id(missing_id)), vec![]),
            // 2: by raw vector
            request(by_vector(vec![0.0, 0.0, 1.0, 0.0]), vec![]),
            // 3: by missing id in a prefetch
            request(
                by_vector(vec![0.0, 0.0, 0.0, 1.0]),
                vec![CollectionPrefetch {
                    prefetch: vec![],
                    query: Some(nearest(VectorInputInternal::Id(missing_id))),
                    using: DEFAULT_VECTOR_NAME.into(),
                    filter: None,
                    score_threshold: None,
                    limit: 10,
                    params: None,
                    lookup_from: None,
                }],
            ),
            // 4: by raw vector, after failed queries
            request(by_vector(vec![1.0, 0.0, 0.0, 0.0]), vec![]),
        ]
        .into_iter()
        .map(|request| (request, ShardSelectorInternal::All))
        .collect_vec()
    };

    // Default behavior: whole batch fails
    let err = collection
        .query_batch(
            make_batch(),
            |_name| async { unreachable!("Should not be called in this test") },
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_err();
    assert_eq!(
        err,
        CollectionError::PointNotFound {
            missed_point_id: missing_id
        },
    );

    let err = collection
        .query_batch_with_error_mode(
            make_batch(),
            |_name| async { unreachable!("Should not be called in this test") },
            None,
            None,
            None,
            BatchErrorMode::FailBatch,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap_err();
    assert_eq!(
        err,
        CollectionError::PointNotFound {
            missed_point_id: missing_id
        },
    );

    // Per-query errors: failed queries get their own error, others are executed
    let results = collection
        .query_batch_with_error_mode(
            make_batch(),
            |_name| async { unreachable!("Should not be called in this test") },
            None,
            None,
            None,
            BatchErrorMode::FailQuery,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();

    assert_eq!(results.len(), 5);
    let top_id = |idx: usize| results[idx].as_ref().unwrap()[0].id;
    assert_eq!(top_id(0), 4.into());
    assert_eq!(top_id(2), 2.into());
    assert_eq!(top_id(4), 0.into());
    for idx in [1, 3] {
        assert_eq!(
            results[idx].as_ref().unwrap_err(),
            &CollectionError::PointNotFound {
                missed_point_id: missing_id
            },
        );
    }

    // All queries failed: still a successful batch with only errors
    let results = collection
        .query_batch_with_error_mode(
            vec![(
                request(nearest(VectorInputInternal::Id(missing_id)), vec![]),
                ShardSelectorInternal::All,
            )],
            |_name| async { unreachable!("Should not be called in this test") },
            None,
            None,
            None,
            BatchErrorMode::FailQuery,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert!(results[0].is_err());
}
