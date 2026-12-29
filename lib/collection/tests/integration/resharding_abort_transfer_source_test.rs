use std::sync::Arc;
use std::time::Duration;

use collection::collection::Collection;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::types::{CountRequestInternal, UpdateStatus};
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
use collection::telemetry::ShardCleanStatusTelemetry;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::tar_unpack::tar_unpack_file;
use common::types::DeferredBehavior;
use parking_lot::Mutex;
use rstest::rstest;
use shard::snapshots::snapshot_data::SnapshotData;
use shard::snapshots::snapshot_manifest::RecoveryType;
use tempfile::{Builder, TempDir};
use uuid::Uuid;

use crate::common::{NoopReshardingConsensus, load_local_collection, simple_collection_fixture};

const POINTS: usize = 100;
const RECEIVER: ShardId = 0;
const REMOVED: ShardId = 1;
/// A triggered cleanup cleans an unblocked shard right away
const QUICK: Duration = Duration::from_secs(5);
/// Long enough for a cleanup to run, if something had started one
const NOTHING_RUNS: Duration = Duration::from_millis(500);

#[rstest]
#[case::queue_proxy(false)]
#[case::forward_proxy(true)]
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_transfer_source(#[case] forward: bool) {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    let receiver = replica_set(&collection, RECEIVER).await;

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
    assert!(is_marked(&collection, RECEIVER).await);

    // The cleanup skips a proxied shard
    collection.enable_marker_cleanup();
    wait_pass_end(&collection).await;
    assert_eq!(count(&collection, RECEIVER).await, POINTS);

    if forward {
        receiver.un_proxify_local().await.unwrap();
    } else {
        receiver.revert_queue_proxy_local().await;
    }
    // Nothing polls, the transfer end triggers the cleanup
    tokio::time::sleep(NOTHING_RUNS).await;
    assert_eq!(count(&collection, RECEIVER).await, POINTS);
    collection.trigger_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;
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
    assert!(is_marked(&collection, RECEIVER).await);
    collection.enable_marker_cleanup();

    // Transfer brings the copies back
    let receiver = replica_set(&collection, RECEIVER).await;
    receiver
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
    assert_eq!(count(&collection, RECEIVER).await, POINTS);

    shard_holder
        .read()
        .await
        .register_finish_transfer(&transfer.key())
        .unwrap();
    // Consensus triggers the cleanup when it unregisters a transfer
    collection.trigger_marker_cleanup();

    if another {
        tokio::time::sleep(NOTHING_RUNS).await;
        assert_eq!(
            count(&collection, RECEIVER).await,
            POINTS,
            "must wait for the other incoming transfer",
        );
        shard_holder
            .read()
            .await
            .register_finish_transfer(&other.key())
            .unwrap();
        collection.trigger_marker_cleanup();
    }
    wait_for_total(&collection, POINTS, QUICK).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_after_marking_during_resharding() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection.enable_marker_cleanup();

    // Consensus marks the receivers before it clears the resharding state, a cleanup triggered in
    // between is blocked and must run again once the resharding is gone
    collection
        .shards_holder()
        .read()
        .await
        .mark_scale_down_receivers(&key)
        .await
        .unwrap();
    collection.trigger_marker_cleanup();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(is_marked(&collection, RECEIVER).await);

    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();

    wait_for_total(&collection, POINTS, QUICK).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_drops_marker_of_removed_replica() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    replica_set(&collection, RECEIVER)
        .await
        .remove_peer(0)
        .await
        .unwrap();
    // Removing a replica only clears its data files, the cleanup drops the marker
    assert!(is_marked(&collection, RECEIVER).await);
    collection.enable_marker_cleanup();

    let deadline = tokio::time::Instant::now() + QUICK;
    while is_marked(&collection, RECEIVER).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the cleanup must drop the marker of a removed replica",
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleanup_request_cleans_marked_shard() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    let request = || collection.cleanup_local_shard(RECEIVER, true, Some(QUICK));

    // Before this peer caught up, its hash ring may be stale, a request must not clean yet
    let result = request().await.unwrap();
    assert_eq!(result.status, UpdateStatus::Acknowledged);
    assert_eq!(count(&collection, RECEIVER).await, POINTS);
    assert!(is_marked(&collection, RECEIVER).await);

    // The triggered cleanup fails on a dead replica, then it becomes active without a trigger
    replica_set(&collection, RECEIVER)
        .await
        .set_replica_state(0, ReplicaState::Dead)
        .await
        .unwrap();
    collection.enable_marker_cleanup();
    wait_pass_end(&collection).await;
    replica_set(&collection, RECEIVER)
        .await
        .set_replica_state(0, ReplicaState::Active)
        .await
        .unwrap();
    tokio::time::sleep(NOTHING_RUNS).await;
    assert!(is_marked(&collection, RECEIVER).await);
    assert_eq!(count(&collection, RECEIVER).await, POINTS);

    // Cluster manager requests a cleanup, it only completes once the marker is gone
    let result = request().await.unwrap();
    assert_eq!(result.status, UpdateStatus::Completed);
    assert!(!is_marked(&collection, RECEIVER).await);
    wait_for_total(&collection, POINTS, QUICK).await;

    // Clean now, so requesting again completes at once
    let result = request().await.unwrap();
    assert_eq!(result.status, UpdateStatus::Completed);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_listener_replica() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    // A listener only waits for the WAL, the cleanup must still clean it and drop the marker
    replica_set(&collection, RECEIVER)
        .await
        .set_replica_state(0, ReplicaState::Listener)
        .await
        .unwrap();
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_after_restart() {
    let (dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    // Restart before the cleanup ran
    collection.stop_gracefully().await;
    drop(collection);
    let collection = load_local_collection(
        "test".to_string(),
        dir.path(),
        &dir.path().join("snapshots"),
    )
    .measured(AmbientContext::new())
    .await;
    assert!(is_marked(&collection, RECEIVER).await);
    // Cluster manager must not take a marked shard for clean while no cleanup runs
    assert!(matches!(
        collection
            .clean_local_shards_statuses()
            .await
            .get(&RECEIVER),
        Some(ShardCleanStatusTelemetry::Started),
    ));

    // Catching up with consensus after the restart enables the cleanup, which cleans at once
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_collection_snapshot_keeps_marker() {
    let (dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    // The snapshot holds the copies, so the restored collection must clean them too
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();
    let snapshot = collection
        .create_snapshot(temp_dir.path(), 0)
        .await
        .unwrap();
    let snapshot_path = dir.path().join("snapshots").join(snapshot.name);

    let restore_dir = Builder::new().prefix("restored").tempdir().unwrap();
    Collection::restore_snapshot(
        SnapshotData::new_packed_persistent(snapshot_path),
        restore_dir.path(),
        0,
        false,
    )
    .unwrap();
    let restored = load_local_collection(
        "restored".to_string(),
        restore_dir.path(),
        &restore_dir.path().join("snapshots"),
    )
    .measured(AmbientContext::new())
    .await;
    assert!(is_marked(&restored, RECEIVER).await);
    assert!(!is_marked(&restored, REMOVED).await);
    assert_eq!(count(&restored, RECEIVER).await, POINTS);

    restored.enable_marker_cleanup();
    wait_for_total(&restored, POINTS, QUICK).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_shard_snapshot_marks_restored_shard() {
    let (dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    assert!(is_marked(&collection, RECEIVER).await);

    // Restore both shards into another collection, only the receiver's snapshot holds copies
    let other_dir = Builder::new().prefix("other").tempdir().unwrap();
    let other = simple_collection_fixture(other_dir.path(), 2).await;
    other.enable_marker_cleanup();
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();
    for shard_id in [RECEIVER, REMOVED] {
        let snapshot = collection
            .create_shard_snapshot(shard_id, temp_dir.path())
            .await
            .unwrap();
        let snapshot_path = dir
            .path()
            .join("snapshots/shards")
            .join(shard_id.to_string())
            .join(snapshot.name);
        async {
            other
                .restore_shard_snapshot(
                    shard_id,
                    SnapshotData::new_packed_persistent(snapshot_path),
                    RecoveryType::Full,
                    0,
                    false,
                    temp_dir.path(),
                    None,
                    cancel::CancellationToken::new(),
                )
                .await?
                .await
        }
        .measured(AmbientContext::new())
        .await
        .unwrap();
    }
    assert!(!is_marked(&other, REMOVED).await);

    // The restore triggers the cleanup of the restored shard
    wait_for_total(&other, POINTS, QUICK).await;

    // Once cleaned, a snapshot carries no marker anymore
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;
    let snapshot = collection
        .create_shard_snapshot(RECEIVER, temp_dir.path())
        .await
        .unwrap();
    let unpacked = Builder::new().prefix("unpacked").tempdir().unwrap();
    tar_unpack_file(
        &dir.path()
            .join("snapshots/shards")
            .join(RECEIVER.to_string())
            .join(snapshot.name),
        unpacked.path(),
    )
    .unwrap();
    assert!(!unpacked.path().join("cleanup_marker.json").exists());
}

/// A write routed with the resharding ring can reach the receiver after the abort's cleanup, from a
/// peer that applied the abort later or a request in flight
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleans_late_write() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;

    // A write routed with the current ring marks nothing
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
    assert!(!is_marked(&collection, RECEIVER).await);
    assert!(!is_marked(&collection, REMOVED).await);

    // A late write from a peer still on the resharding ring copies every point into the receiver
    collection
        .update_from_peer(
            OperationWithClockTag::from(upsert_all()),
            RECEIVER,
            WaitUntil::Segment,
            None,
            WriteOrdering::Weak,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    // Deleted in the background, without marking the shard and scanning it again
    wait_for_stray_point_check(&collection, RECEIVER).await;
    assert!(!is_marked(&collection, RECEIVER).await);
    wait_for_total(&collection, POINTS, QUICK).await;
}

/// A cleanup request must not report a shard clean while a late write's stray points may remain
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_cleanup_request_waits_for_stray_point_check() {
    let (_dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;
    let result = collection
        .cleanup_local_shard(RECEIVER, true, Some(QUICK))
        .await
        .unwrap();
    assert_eq!(result.status, UpdateStatus::Completed);

    // The earlier clean task finished, but a check is pending
    let write = collection.hold_pending_stray_write(RECEIVER).await.unwrap();
    let result = collection
        .cleanup_local_shard(RECEIVER, false, None)
        .await
        .unwrap();
    assert_eq!(result.status, UpdateStatus::Acknowledged);
    let result = collection
        .cleanup_local_shard(RECEIVER, true, Some(NOTHING_RUNS))
        .await
        .unwrap();
    assert_eq!(result.status, UpdateStatus::Acknowledged);
    assert!(matches!(
        collection
            .clean_local_shards_statuses()
            .await
            .get(&RECEIVER),
        Some(ShardCleanStatusTelemetry::Started),
    ));

    // Waiting without a timeout completes once the check ends
    let end_check = async {
        tokio::time::sleep(NOTHING_RUNS).await;
        drop(write);
    };
    let (result, ()) = tokio::join!(
        collection.cleanup_local_shard(RECEIVER, true, None),
        end_check
    );
    assert_eq!(result.unwrap().status, UpdateStatus::Completed);
    assert!(matches!(
        collection
            .clean_local_shards_statuses()
            .await
            .get(&RECEIVER),
        Some(ShardCleanStatusTelemetry::Done),
    ));
}

async fn wait_for_stray_point_check(collection: &Collection, shard_id: ShardId) {
    let deadline = tokio::time::Instant::now() + QUICK;
    while collection.has_pending_stray_writes(shard_id).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "stray point check of shard {shard_id} must end",
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A late write leaves points outside the hash ring until its check deletes them, a snapshot taken
/// in between may archive them
#[tokio::test(flavor = "multi_thread")]
async fn test_abort_resharding_down_shard_snapshot_marks_during_stray_point_check() {
    let (dir, collection, key) = resharding_down_with_copies().await;
    collection
        .abort_resharding(key, false, Default::default())
        .await
        .unwrap();
    collection.enable_marker_cleanup();
    wait_for_total(&collection, POINTS, QUICK).await;

    let write = collection.hold_pending_stray_write(RECEIVER).await.unwrap();
    assert!(shard_snapshot_has_marker(&dir, &collection, RECEIVER).await);

    // The shard is not marked, the snapshot only carries a marker while the write is pending
    drop(write);
    assert!(!is_marked(&collection, RECEIVER).await);
    assert!(!shard_snapshot_has_marker(&dir, &collection, RECEIVER).await);
}

async fn shard_snapshot_has_marker(
    dir: &TempDir,
    collection: &Collection,
    shard_id: ShardId,
) -> bool {
    let temp_dir = Builder::new().prefix("temp").tempdir().unwrap();
    let snapshot = collection
        .create_shard_snapshot(shard_id, temp_dir.path())
        .await
        .unwrap();

    let unpacked = Builder::new().prefix("unpacked").tempdir().unwrap();
    tar_unpack_file(
        &dir.path()
            .join("snapshots/shards")
            .join(shard_id.to_string())
            .join(snapshot.name),
        unpacked.path(),
    )
    .unwrap();

    unpacked.path().join("cleanup_marker.json").exists()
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

async fn wait_for_total(collection: &Collection, expected: usize, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let total = count(collection, RECEIVER).await + count(collection, REMOVED).await;
        // The cleanup removes the marker right after the deletes become visible
        let marked = is_marked(collection, RECEIVER).await;
        if total == expected && !marked {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "shard {RECEIVER} must drop the copies of shard {REMOVED}'s points, {total} points in total, marked: {marked}",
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

/// Waits until the marker cleanup pass ended, with a timeout
async fn wait_pass_end(collection: &Collection) {
    let deadline = tokio::time::Instant::now() + QUICK;
    while collection.is_marker_cleanup_running() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the cleanup pass must end",
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn is_marked(collection: &Collection, shard_id: ShardId) -> bool {
    collection
        .shards_holder()
        .read()
        .await
        .is_marked_for_cleanup(shard_id)
}
