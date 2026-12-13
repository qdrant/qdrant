//! Start resharding registers the new shard before it sets the resharding state.
//! Searches in between must skip the new shard, which has no readable replica yet.

use api::rest::SearchRequestInternal;
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use common::ambient::{AmbientContext, AmbientFutureExt};
use segment::types::ShardKey;
use tempfile::Builder;

use crate::common::custom_sharding_collection_fixture;

#[tokio::test(flavor = "multi_thread")]
async fn test_search_skips_resharding_shard_registered_before_state() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection =
        custom_sharding_collection_fixture("test_resharding_start_search", dir.path()).await;
    let shard_key = ShardKey::Keyword("cats".into());

    collection
        .create_shard_key(shard_key.clone(), vec![vec![0]], ReplicaState::Active)
        .await
        .unwrap();
    let new_shard_id = collection.get_shard_ids(&shard_key).await.unwrap()[0] + 1;

    // First action of start resharding up, without the following SetReshardingState
    collection
        .create_and_register_shards(
            Some(shard_key.clone()),
            &[(new_shard_id, vec![0], ReplicaState::Resharding)],
        )
        .await
        .unwrap();
    assert_eq!(
        collection.state().await.shards[&new_shard_id].replicas[&0],
        ReplicaState::Resharding,
    );

    let request = SearchRequestInternal {
        vector: vec![1.0, 1.0, 1.0, 1.0].into(),
        with_payload: None,
        with_vector: None,
        filter: None,
        params: None,
        limit: 3,
        offset: None,
        score_threshold: None,
    };
    let result = collection
        .search(
            request.into(),
            None,
            None,
            &ShardSelectorInternal::ShardKey(shard_key),
            None,
        )
        .measured(AmbientContext::new())
        .await;
    assert!(result.is_ok(), "search failed: {result:?}");
}
