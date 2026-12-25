use std::sync::Arc;

use ahash::AHashSet;
use collection::collection::Collection;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
};
use collection::operations::types::CountRequestInternal;
use collection::operations::{CollectionUpdateOperations, OperationWithClockTag};
use collection::shards::replica_set::ShardReplicaSet;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::ReshardKey;
use collection::shards::shard::ShardId;
use collection::shards::shard_trait::WaitUntil;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::types::DeferredBehavior;
use segment::types::{Condition, Filter, HasIdCondition, PointIdType};
use tempfile::Builder;
use uuid::Uuid;

use crate::common::{NoopReshardingConsensus, load_local_collection, simple_collection_fixture};

const POINTS: u64 = 100;
const RECEIVER: ShardId = 0;
const REMOVED: ShardId = 1;

/// An upsert routed with the ring of an aborted scale-down reaches a receiver after the abort.
/// The receiver must drop the points that its ring now routes to the shard that stays.
#[tokio::test(flavor = "multi_thread")]
async fn test_late_upsert_after_aborted_scale_down_leaves_no_stray_points() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(dir.path(), 2).await;

    let key = ReshardKey {
        uuid: Uuid::new_v4(),
        direction: ReshardingDirection::Down,
        peer_id: 0,
        shard_id: REMOVED,
        shard_key: None,
    };
    collection
        .start_resharding(
            key.clone(),
            Box::new(NoopReshardingConsensus),
            std::future::ready(()),
            std::future::ready(()),
        )
        .await
        .unwrap();
    collection
        .set_shard_replica_state(
            REMOVED,
            0,
            ReplicaState::ReshardingScaleDown,
            Some(ReplicaState::Active),
        )
        .await
        .unwrap();

    // During the scale-down the receiver takes every point, all are routed to it
    let early_ids: Vec<PointIdType> = (0..POINTS).map(PointIdType::from).collect();
    upsert_into_receiver(&collection, &early_ids).await;
    assert_eq!(count(&collection, &early_ids).await, early_ids.len());

    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();

    // Same upsert, routed with the scale-down's ring, arrives after the abort
    let late_ids: Vec<PointIdType> = (POINTS..2 * POINTS).map(PointIdType::from).collect();
    let routed_ids = routed_to_receiver(&collection, &late_ids).await;
    assert!(!routed_ids.is_empty() && routed_ids.len() < late_ids.len());

    upsert_into_receiver(&collection, &late_ids).await;
    assert_eq!(count(&collection, &late_ids).await, routed_ids.len());
    assert_eq!(count(&collection, &routed_ids).await, routed_ids.len());

    // WAL replay on restart applies the same operation, with the ring that has no resharding
    collection.stop_gracefully().await;
    drop(collection);
    let collection = load_local_collection(
        "test".to_string(),
        dir.path(),
        &dir.path().join("snapshots"),
    )
    .measured(AmbientContext::new())
    .await;

    assert_eq!(count(&collection, &late_ids).await, routed_ids.len());
}

async fn upsert_into_receiver(collection: &Collection, ids: &[PointIdType]) {
    let batch = BatchPersisted {
        ids: ids.to_vec(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 0.0, 0.0]; ids.len()]),
        payloads: None,
    };
    let operation = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));

    receiver(collection)
        .await
        .update_local(
            OperationWithClockTag::from(operation),
            WaitUntil::Segment,
            None,
            false,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .unwrap();
}

async fn routed_to_receiver(collection: &Collection, ids: &[PointIdType]) -> Vec<PointIdType> {
    let shard_holder = collection.shards_holder();
    let shard_holder = shard_holder.read().await;
    let ring = shard_holder.hash_ring_router(RECEIVER).unwrap();
    assert!(!ring.is_resharding());

    ids.iter()
        .copied()
        .filter(|id| ring.is_in_shard(id, RECEIVER))
        .collect()
}

async fn receiver(collection: &Collection) -> Arc<ShardReplicaSet> {
    collection
        .shards_holder()
        .read()
        .await
        .get_shard(RECEIVER)
        .unwrap()
        .clone()
}

/// Number of the given points in the receiver
async fn count(collection: &Collection, ids: &[PointIdType]) -> usize {
    let has_id = HasIdCondition::from(ids.iter().copied().collect::<AHashSet<_>>());
    let filter = Filter::new_must(Condition::HasId(has_id));

    receiver(collection)
        .await
        .count_local(
            Arc::new(CountRequestInternal {
                filter: Some(filter),
                exact: true,
            }),
            None,
            DeferredBehavior::WithDeferred,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .unwrap()
        .count
}
