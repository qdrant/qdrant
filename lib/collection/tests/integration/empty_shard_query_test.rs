use std::sync::Arc;

use collection::collection::Collection;
use collection::collection::distance_matrix::CollectionSearchMatrixRequest;
use collection::grouping::GroupBy;
use collection::grouping::group_by::{GroupRequest, SourceRequest};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::universal_query::collection_query::{
    CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::json_path::JsonPath;
use segment::types::{WithPayloadInterface, WithVector};
use shard::query::query_enum::QueryEnum;
use shard::query::{ScoringQuery, ShardQueryRequest};
use tempfile::Builder;

use crate::common::custom_sharding_collection_fixture;

fn nearest_request() -> ShardQueryRequest {
    ShardQueryRequest {
        prefetches: vec![],
        query: Some(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
            VectorInternal::from(vec![1.0, 0.0, 0.0, 0.0]),
            DEFAULT_VECTOR_NAME,
        )))),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn query_on_collection_without_shards_returns_empty_results() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = custom_sharding_collection_fixture("empty_shards", dir.path()).await;

    let shard_selector = ShardSelectorInternal::All;
    let request = nearest_request();

    let result = collection
        .query(
            request.clone(),
            None,
            None,
            ShardSelectorInternal::ShardKeys(vec![]),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(result.is_empty());

    let result = collection
        .query(request.clone(), None, None, shard_selector.clone(), None)
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(result.is_empty());

    let collection_request = CollectionQueryRequest {
        prefetch: vec![],
        query: Some(Query::Vector(VectorQuery::Nearest(
            VectorInputInternal::Vector(VectorInternal::from(vec![1.0, 0.0, 0.0, 0.0])),
        ))),
        using: DEFAULT_VECTOR_NAME.into(),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        lookup_from: None,
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    };
    let results = collection
        .query_batch(
            vec![(collection_request.clone(), shard_selector.clone())],
            |_| async { unreachable!("lookup is not used") },
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(results, vec![Vec::new()]);

    let groups = GroupBy::new(
        GroupRequest::with_limit_from_request(
            SourceRequest::Query(collection_request),
            JsonPath::new("group"),
            3,
        ),
        &collection,
        |_| async { None::<Arc<Collection>> },
    )
    .set_shard_selection(shard_selector.clone())
    .execute()
    .measured(AmbientContext::new())
    .await
    .unwrap();
    assert!(groups.is_empty());

    let matrix = collection
        .search_points_matrix(
            CollectionSearchMatrixRequest {
                sample_size: 10,
                limit_per_sample: 3,
                filter: None,
                using: DEFAULT_VECTOR_NAME.into(),
            },
            shard_selector.clone(),
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(matrix.sample_ids.is_empty());
    assert!(matrix.nearests.is_empty());

    let merged = collection
        .query_batch_internal(vec![request], &shard_selector, None)
        .await
        .unwrap();
    assert_eq!(merged, vec![vec![Vec::new()]]);

    collection.stop_gracefully().await;
}
