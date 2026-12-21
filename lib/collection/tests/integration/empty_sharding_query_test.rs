use std::sync::Arc;

use api::rest::SearchRequestInternal;
use collection::collection::Collection;
use collection::collection::distance_matrix::CollectionSearchMatrixRequest;
use collection::grouping::GroupBy;
use collection::grouping::group_by::{GroupRequest, SourceRequest};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::universal_query::collection_query::{
    CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use collection::shards::replica_set::replica_set_state::ReplicaState;
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::json_path::JsonPath;
use segment::types::{ShardKey, WithPayloadInterface, WithVector};
use tempfile::Builder;

use crate::common::custom_sharding_collection_fixture;

fn query_request() -> CollectionQueryRequest {
    CollectionQueryRequest {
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
    }
}

fn shard_query_request() -> shard::query::ShardQueryRequest {
    shard::query::ShardQueryRequest::from(SearchRequestInternal {
        vector: vec![1.0, 0.0, 0.0, 0.0].into(),
        filter: None,
        params: None,
        limit: 5,
        offset: None,
        with_payload: None,
        with_vector: None,
        score_threshold: None,
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn test_query_returns_empty_results_without_selected_shards() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection =
        custom_sharding_collection_fixture("test_empty_sharding_query", dir.path()).await;

    let no_collections = |_: String| async { None::<Arc<Collection>> };

    // Custom sharding collection with no shard keys selects no shards.
    let points = collection
        .query(
            shard_query_request(),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());

    let results = collection
        .query_batch(
            vec![
                (query_request(), ShardSelectorInternal::All),
                (query_request(), ShardSelectorInternal::All),
            ],
            no_collections,
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(Vec::is_empty));

    let group_request = GroupRequest::with_limit_from_request(
        SourceRequest::Query(query_request()),
        JsonPath::new("tenant"),
        3,
    );
    let groups = GroupBy::new(group_request, &collection, no_collections)
        .execute()
        .await
        .unwrap();
    assert!(groups.is_empty());

    let matrix = collection
        .search_points_matrix(
            CollectionSearchMatrixRequest {
                sample_size: 10,
                limit_per_sample: 3,
                filter: None,
                using: DEFAULT_VECTOR_NAME.to_owned(),
            },
            ShardSelectorInternal::All,
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(matrix.sample_ids.is_empty());
    assert!(matrix.nearests.is_empty());

    let internal = collection
        .query_batch_internal(
            vec![shard_query_request()],
            &ShardSelectorInternal::All,
            None,
        )
        .await
        .unwrap();
    assert_eq!(internal.len(), 1);
    assert_eq!(internal[0].len(), 1);
    assert!(internal[0][0].is_empty());

    // An explicit empty shard key list also selects no shards, even when the
    // collection has shard keys.
    let shard_key = ShardKey::Keyword("acme".into());
    collection
        .create_shard_key(shard_key.clone(), vec![vec![0]], ReplicaState::Active)
        .await
        .unwrap();

    let empty_selection = ShardSelectorInternal::ShardKeys(vec![]);
    let points = collection
        .query(
            shard_query_request(),
            None,
            None,
            empty_selection.clone(),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());

    let results = collection
        .query_batch(
            vec![(query_request(), empty_selection)],
            no_collections,
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert!(results[0].is_empty());

    let points = collection
        .query(
            shard_query_request(),
            None,
            None,
            ShardSelectorInternal::ShardKey(shard_key.clone()),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());

    // Dropping the last shard key leaves no selectable shards again.
    collection.drop_shard_key(shard_key).await.unwrap();
    let points = collection
        .query(
            shard_query_request(),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());
}
