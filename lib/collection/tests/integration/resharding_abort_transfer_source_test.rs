use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use collection::collection::Collection;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::shared_storage_config::SharedStorageConfig;
use collection::operations::types::CountRequestInternal;
use collection::operations::{CollectionUpdateOperations, OperationWithClockTag};
use collection::shards::channel_service::ChannelService;
use collection::shards::remote_shard::RemoteShard;
use collection::shards::replica_set::ShardReplicaSet;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::ReshardKey;
use collection::shards::shard::ShardId;
use collection::shards::shard_trait::WaitUntil;
use collection::shards::transfer::transfer_tasks_pool::TransferTaskProgress;
use collection::shards::transfer::{ShardTransfer, ShardTransferMethod};
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::types::DeferredBehavior;
use parking_lot::Mutex;
use rstest::rstest;
use tempfile::{Builder, TempDir};
use uuid::Uuid;

use crate::common::{
    NoopReshardingConsensus, REST_PORT, dummy_abort_shard_transfer, dummy_on_replica_failure,
    dummy_request_shard_transfer, simple_collection_fixture,
};

const POINTS: usize = 100;
const RECEIVER: ShardId = 0;
const REMOVED: ShardId = 1;

#[rstest]
#[case::queue_proxy(false)]
#[case::forward_proxy(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_transfer_source(#[case] forward: bool) {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    let receiver = replica_set(&collection, RECEIVER).await;

    let queued_from = receiver.wal_version().await.unwrap();
    receiver
        .queue_proxify_local(
            RemoteShard::new(RECEIVER, "test".to_string(), 1, ChannelService::default()),
            None,
            Arc::new(Mutex::new(TransferTaskProgress::new())),
        )
        .await
        .unwrap();
    if forward {
        receiver.queue_proxy_into_forward_proxy().await.unwrap();
    }

    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();

    if forward {
        assert!(receiver.is_proxy().await);
        receiver.un_proxify_local().await.unwrap();
    } else {
        assert!(receiver.is_queue_proxy().await);
        receiver.revert_queue_proxy_local().await;
        assert!(
            receiver.wal_version().await.unwrap() > queued_from,
            "the delete must be in the WAL, so the queue proxy replays it to the target",
        );
    }
    wait_for_total(&collection, POINTS).await;
}

#[rstest]
#[case::last_transfer(false)]
#[case::another_transfer_pending(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_transfer_target_when_transfer_ends(
    #[case] another: bool,
) {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    let incoming = |from| ShardTransfer {
        shard_id: RECEIVER,
        to_shard_id: None,
        from,
        to: 0,
        sync: true,
        method: Some(ShardTransferMethod::WalDelta),
        filter: None,
    };
    let (transfer, other) = (incoming(1), incoming(2));
    let shard_holder = collection.shards_holder();
    shard_holder
        .read()
        .await
        .register_start_shard_transfer(transfer.clone())
        .unwrap();
    if another {
        shard_holder
            .read()
            .await
            .register_start_shard_transfer(other.clone())
            .unwrap();
    }

    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    wait_for_total(&collection, POINTS).await;

    bring_copies_back(&collection).await;

    shard_holder
        .read()
        .await
        .retry_scale_down_cleanup(Some(&transfer))
        .await;
    shard_holder
        .read()
        .await
        .register_finish_transfer(&transfer.key())
        .unwrap();

    if another {
        assert_eq!(
            count(&collection, RECEIVER).await,
            POINTS,
            "must wait for the other incoming transfer",
        );
        let shard_holder = shard_holder.read().await;
        shard_holder.register_finish_transfer(&other.key()).unwrap();
        shard_holder.retry_scale_down_cleanup(None).await;
    }
    wait_for_total(&collection, POINTS).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_transfer_target_after_snapshot_apply() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    let transfer = ShardTransfer {
        shard_id: RECEIVER,
        to_shard_id: None,
        from: 1,
        to: 0,
        sync: true,
        method: Some(ShardTransferMethod::WalDelta),
        filter: None,
    };
    collection
        .shards_holder()
        .read()
        .await
        .register_start_shard_transfer(transfer)
        .unwrap();
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    bring_copies_back(&collection).await;

    // Raft snapshot from a cluster where the transfer has ended
    let mut state = collection.state().await;
    state.transfers.clear();
    collection.apply_state(state, 0, |_| {}).await.unwrap();
    wait_for_total(&collection, POINTS).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_dummy_shard_once_loaded() {
    let (dir, collection, key) = resharding_down_with_copies().await;
    collection.stop_gracefully().await;
    drop(collection);

    // Recovery mode loads every local shard as a dummy, keeping its files
    let recovery_mode = SharedStorageConfig {
        recovery_mode: Some("test".to_string()),
        ..Default::default()
    };
    let collection = load_collection(dir.path(), recovery_mode).await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    collection.stop_gracefully().await;
    drop(collection);

    let collection = load_collection(dir.path(), SharedStorageConfig::default()).await;
    wait_for_total(&collection, POINTS).await;
}

async fn load_collection(path: &Path, storage_config: SharedStorageConfig) -> Collection {
    Collection::load(
        "test".to_string(),
        0,
        path,
        &path.join("snapshots"),
        Arc::new(storage_config),
        ChannelService::new(REST_PORT, false, None, None),
        dummy_on_replica_failure(),
        dummy_request_shard_transfer(),
        dummy_abort_shard_transfer(),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .measured(AmbientContext::new())
    .await
}

async fn resharding_down_with_copies() -> (TempDir, Collection, ReshardKey) {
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

    collection
        .update_from_client(
            upsert_all(),
            WaitUntil::Segment,
            None,
            WriteOrdering::default(),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(count(&collection, RECEIVER).await, POINTS);

    (dir, collection, key)
}

/// An incoming transfer writes the copies into the receiver again
async fn bring_copies_back(collection: &Collection) {
    replica_set(collection, RECEIVER)
        .await
        .update_local(
            OperationWithClockTag::from(upsert_all()),
            WaitUntil::Segment,
            None,
            true,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count(collection, RECEIVER).await, POINTS);
}

fn upsert_all() -> CollectionUpdateOperations {
    let batch = BatchPersisted {
        ids: (0..POINTS as u64).map(u64::into).collect(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 0.0, 0.0]; POINTS]),
        payloads: None,
    };
    CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ))
}

async fn wait_for_total(collection: &Collection, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let total = count(collection, RECEIVER).await + count(collection, REMOVED).await;
        if total == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "shard {RECEIVER} must drop the copies of shard {REMOVED}'s points, {total} points in total",
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn replica_set(collection: &Collection, shard_id: ShardId) -> Arc<ShardReplicaSet> {
    collection
        .shards_holder()
        .read()
        .await
        .get_shard(shard_id)
        .unwrap()
        .clone()
}

async fn count(collection: &Collection, shard_id: ShardId) -> usize {
    replica_set(collection, shard_id)
        .await
        .count_local(
            Arc::new(CountRequestInternal {
                filter: None,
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
