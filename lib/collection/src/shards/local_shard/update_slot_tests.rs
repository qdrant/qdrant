//! Updates waiting for a full update queue must not block updates by filter.

use std::sync::Arc;
use std::time::Duration;

use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use futures::future::join_all;
use futures::poll;
use segment::data_types::vectors::VectorStructInternal;
use segment::types::{Condition, Filter, HasIdCondition, PointIdType};
use shard::operations::CollectionUpdateOperations;
use shard::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted,
};
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::{RwLock, mpsc};

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::CollectionResult;
use crate::shards::local_shard::LocalShard;
use crate::shards::local_shard::filter_update_limit::FilterUpdateLimitCheck;
use crate::shards::local_shard::shard_ops::await_update_result;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::tests::fixtures::create_collection_config;
use crate::update_handler::UpdateSignal;

const TIMEOUT: Duration = Duration::from_secs(30);

async fn fixture(update_queue_size: usize) -> (LocalShard, TempDir) {
    let dir = Builder::new().prefix("update_slot").tempdir().unwrap();
    let shard_dir = dir.path().join("shard");
    fs_err::create_dir(&shard_dir).unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload-schema.json")).unwrap());
    let config = create_collection_config();

    let shard = LocalShard::build(
        0,
        "test".to_string(),
        &shard_dir,
        Arc::new(RwLock::new(config.clone())),
        Arc::new(SharedStorageConfig {
            update_queue_size,
            ..Default::default()
        }),
        schema,
        Handle::current(),
        AdaptiveSearchHandle::current_for_tests(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .measured(AmbientContext::new())
    .await
    .unwrap();
    (shard, dir)
}

fn upsert(id: u64) -> CollectionUpdateOperations {
    CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(vec![PointStructPersisted {
            id: id.into(),
            vector: VectorStructInternal::from(vec![1.0, 0.0, 0.5, 0.25]).into(),
            payload: None,
        }]),
    ))
}

fn delete_by_filter(id: u64) -> CollectionUpdateOperations {
    let ids: HasIdCondition = [PointIdType::from(id)].into_iter().collect();
    CollectionUpdateOperations::PointOperation(PointOperations::DeletePointsByFilter(
        Filter::new_must(Condition::HasId(ids)),
    ))
}

async fn update(shard: &LocalShard, operation: CollectionUpdateOperations) -> CollectionResult<()> {
    async {
        let outcome = shard
            .submit_update(
                operation.into(),
                WaitUntil::Visible,
                FilterUpdateLimitCheck::Skip,
            )
            .await?;
        await_update_result(outcome, None).await.map(|_| ())
    }
    .measured(AmbientContext::new())
    .await
}

fn points_count(shard: &LocalShard) -> usize {
    let segments = shard.segments.read();
    segments
        .iter()
        .map(|(_, segment)| segment.get().read().available_point_count())
        .sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn updates_waiting_for_queue_do_not_hold_update_lock() {
    let (shard, _dir) = fixture(8).await;

    // Full queue that nothing drains
    let (sender, mut receiver) = mpsc::channel(1);
    sender.try_send(UpdateSignal::Nop).unwrap();
    let original_sender = shard.update_sender.swap(Arc::new(sender));

    let mut updates = Box::pin(join_all((0..4).map(|id| update(&shard, upsert(id)))));
    // The disk space check before queueing up can take a few polls
    for _ in 0..20 {
        assert!(poll!(updates.as_mut()).is_pending());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // This is what an update by filter waits for
    let fence = tokio::time::timeout(TIMEOUT, shard.update_lock.write())
        .await
        .expect("updates waiting for the queue must not hold the update lock");

    // Give all updates a slot while they can't take the lock: they must return it, because the
    // holder of the lock needs it.
    assert!(matches!(receiver.recv().await, Some(UpdateSignal::Nop)));
    for _ in 0..20 {
        assert!(poll!(updates.as_mut()).is_pending());
    }
    shard
        .update_sender
        .load()
        .try_send(UpdateSignal::Nop)
        .expect("updates waiting for the update lock must not hold a slot");

    // Replace the queue. Updates that waited for the old one must go to the new one.
    shard.update_sender.store(original_sender);
    drop(fence);
    assert!(matches!(receiver.recv().await, Some(UpdateSignal::Nop)));

    let results = tokio::time::timeout(TIMEOUT, updates)
        .await
        .expect("updates must complete");
    results.into_iter().for_each(|result| result.unwrap());
    assert!(receiver.try_recv().is_err(), "update sent to the old queue");
    assert_eq!(points_count(&shard), 4);

    shard.stop_gracefully().await;
}

/// The smallest possible queue makes every update wait, and updates by filter compete with them for
/// both the lock and the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_updates_and_updates_by_filter_complete() {
    let (shard, _dir) = fixture(1).await;
    let shard = Arc::new(shard);

    const POINTS: u64 = 64;
    for id in 0..POINTS {
        update(&shard, upsert(id)).await.unwrap();
    }

    // Delete the first half by filter while inserting as many new points
    let tasks: Vec<_> = (0..POINTS / 2)
        .flat_map(|id| [delete_by_filter(id), upsert(POINTS + id)])
        .map(|operation| {
            let shard = shard.clone();
            tokio::spawn(async move { update(&shard, operation).await })
        })
        .collect();

    let results = tokio::time::timeout(TIMEOUT, join_all(tasks))
        .await
        .expect("updates must not deadlock or starve");
    for result in results {
        result.unwrap().unwrap();
    }
    assert_eq!(points_count(&shard), POINTS as usize);

    Arc::into_inner(shard).unwrap().stop_gracefully().await;
}
