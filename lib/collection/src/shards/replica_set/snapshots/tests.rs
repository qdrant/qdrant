use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use actix_web::Responder as _;
use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::{DeferredBehavior, DetailsLevel, TelemetryDetail};
use rstest::rstest;
use segment::types::{Distance, WithPayloadInterface, WithVector};
use shard::files::{SNAPSHOT_GENERATIONS_FILE, generations_path, segments_path};
use shard::generations::{Generation, ShardGenerations, ShardHistory, SyncKind};
use shard::snapshots::snapshot_manifest::max_version;
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::{RwLock, mpsc, oneshot};

use super::*;
use crate::collection::Collection;
use crate::collection::payload_index_schema::PayloadIndexSchema;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::{CollectionConfigInternal, CollectionParams, WalConfig};
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorStructPersisted,
};
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{CountRequestInternal, VectorsConfig};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
use crate::optimizers_builder::OptimizersConfig;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};
use crate::shards::shard::ShardId;
use crate::shards::shard_trait::WaitUntil;
use crate::tests::fixtures::create_collection_config;
use crate::update_handler::UpdateSignal;

const TEST_COLLECTION_ID: &str = "test_collection";
const TEST_TARGET_SHARD_ID: ShardId = 1;
const TEST_SOURCE_SHARD_ID: ShardId = 2;
const TEST_PEER_ID: PeerId = 1;

/// How long the abandoned recovery stalls before restoring, once it is clear the
/// retry is not going to finish because it is queued behind it.
const STALLED_RECOVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

#[rstest]
#[case::file(false)]
#[case::stream(true)]
#[tokio::test]
async fn test_snapshot_setup_releases_holder_while_update_queue_is_full(#[case] streaming: bool) {
    let collection_dir = tempfile::tempdir().unwrap();
    let snapshots_dir = tempfile::tempdir().unwrap();
    let temp_dir = tempfile::tempdir().unwrap();
    let config = create_collection_config();
    let distribution = CollectionShardDistribution::all_local(Some(1), TEST_PEER_ID);
    let collection = Collection::new(
        TEST_COLLECTION_ID.to_string(),
        TEST_PEER_ID,
        collection_dir.path(),
        snapshots_dir.path(),
        &config,
        Arc::new(Default::default()),
        distribution,
        None,
        ChannelService::default(),
        Arc::new(|_, _, _| {}),
        Arc::new(|_| {}),
        Arc::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap();
    let shard = collection
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .cloned()
        .unwrap();
    let local_read = shard.local.read().await;
    let Some(Shard::Local(local)) = local_read.as_ref() else {
        panic!("fixture must have a local shard");
    };

    // Replace the sender with a full queue whose receiver we control. Snapshot setup
    // must wait here until we make room for its plunger.
    let (sender, mut receiver) = mpsc::channel(1);
    sender.try_send(UpdateSignal::Nop).unwrap();
    let original_sender = local.update_sender.swap(Arc::new(sender));
    let mut snapshot = Box::pin(async {
        if streaming {
            let stream = collection
                .stream_shard_snapshot(0, None, temp_dir.path())
                .await?;
            let request = actix_web::test::TestRequest::default().to_http_request();
            let response = stream.respond_to(&request);
            let body = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            assert!(!body.is_empty());
        } else {
            let description = collection.create_shard_snapshot(0, temp_dir.path()).await?;
            let snapshot_path = snapshots_dir.path().join("shards/0").join(description.name);
            assert!(snapshot_path.is_file());
        }
        CollectionResult::Ok(())
    });

    assert!(futures::poll!(snapshot.as_mut()).is_pending());

    // Probe the holder directly: a strict-mode update also needs the local-shard
    // write lock, which waits for snapshot setup's local-shard read lock.
    let holder = collection.shards_holder();
    let writer = tokio::time::timeout(Duration::from_secs(10), holder.write())
        .await
        .expect("holder writer must complete while snapshot setup waits for queue capacity");
    drop(writer);
    tokio::time::timeout(Duration::from_secs(10), collection.state())
        .await
        .expect("collection reader must complete while snapshot setup waits for queue capacity");

    // Restore the worker's sender before completing setup. The pending send must
    // still use our full queue, proving setup reached that send before the writer ran.
    local.update_sender.store(original_sender);
    assert!(matches!(receiver.try_recv(), Ok(UpdateSignal::Nop)));
    let signal = tokio::select! {
        result = &mut snapshot => panic!("snapshot finished before sending its plunger: {result:?}"),
        signal = tokio::time::timeout(Duration::from_secs(10), receiver.recv()) => {
            signal.unwrap().unwrap()
        }
    };
    let UpdateSignal::Plunger(notify) = signal else {
        panic!("snapshot setup must send a plunger");
    };

    notify.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), snapshot)
        .await
        .unwrap()
        .unwrap();

    drop(local_read);
    collection.stop_gracefully().await;
}

/// Snapshotting proxies every segment and routes writes that arrive meanwhile into a temporary
/// segment. While all segments are proxied, the optimizer signal sent by such a write sees no
/// original segments in `plan_optimizations` and spawns nothing. Once the snapshot unproxies the
/// segments it must trigger the optimizers again, otherwise a leftover temporary segment keeps
/// the shard yellow until another write.
#[tokio::test(flavor = "multi_thread")]
async fn test_create_snapshot_triggers_optimizers_after_unproxying() {
    let collection_dir = tempfile::tempdir().unwrap();
    let snapshots_dir = tempfile::tempdir().unwrap();
    let temp_dir = tempfile::tempdir().unwrap();
    let config = create_collection_config();
    let distribution = CollectionShardDistribution::all_local(Some(1), TEST_PEER_ID);
    let collection = Collection::new(
        TEST_COLLECTION_ID.to_string(),
        TEST_PEER_ID,
        collection_dir.path(),
        snapshots_dir.path(),
        &config,
        Arc::new(Default::default()),
        distribution,
        None,
        ChannelService::default(),
        Arc::new(|_, _, _| {}),
        Arc::new(|_| {}),
        Arc::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap();

    let shard = collection
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .cloned()
        .unwrap();
    let local_read = shard.local.read().await;
    let Some(Shard::Local(local)) = local_read.as_ref() else {
        panic!("fixture must have a local shard");
    };

    // Stop the workers and keep hold of the update queue to observe the optimizer trigger.
    {
        let mut update_handler = local.update_handler.lock().await;
        update_handler.stop_flush_worker();
        update_handler.stop_update_worker();
    }
    let mut pending = local
        .wait_update_workers_stop()
        .await
        .unwrap()
        .expect("local shard must have an update worker");
    while pending.try_recv().is_ok() {}

    collection
        .create_snapshot(temp_dir.path(), TEST_PEER_ID)
        .await
        .unwrap();

    let signal = tokio::time::timeout(Duration::from_secs(2), pending.recv())
        .await
        .expect("snapshot must trigger optimizers after unproxying segments")
        .expect("update channel must stay open");
    assert!(
        matches!(signal, UpdateSignal::Nop),
        "snapshot must send an optimizer trigger, got {signal:?}",
    );

    drop(local_read);
    collection.stop_gracefully().await;
}

/// The update sender is replaced when the update workers restart (e.g. WAL truncation), and the
/// old receiver is dropped. A snapshot running meanwhile must trigger the optimizers through the
/// current sender, not the one it saw when it was set up.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_triggers_optimizers_through_replaced_sender() {
    let collection_dir = tempfile::tempdir().unwrap();
    let snapshots_dir = tempfile::tempdir().unwrap();
    let temp_dir = tempfile::tempdir().unwrap();
    let config = create_collection_config();
    let distribution = CollectionShardDistribution::all_local(Some(1), TEST_PEER_ID);
    let collection = Collection::new(
        TEST_COLLECTION_ID.to_string(),
        TEST_PEER_ID,
        collection_dir.path(),
        snapshots_dir.path(),
        &config,
        Arc::new(Default::default()),
        distribution,
        None,
        ChannelService::default(),
        Arc::new(|_, _, _| {}),
        Arc::new(|_| {}),
        Arc::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap();

    let shard = collection
        .shards_holder()
        .read()
        .await
        .get_shard(0)
        .cloned()
        .unwrap();
    let local_read = shard.local.read().await;
    let Some(Shard::Local(local)) = local_read.as_ref() else {
        panic!("fixture must have a local shard");
    };

    // Stop the workers and keep hold of the update queue
    {
        let mut update_handler = local.update_handler.lock().await;
        update_handler.stop_flush_worker();
        update_handler.stop_update_worker();
    }
    let old_receiver = local
        .wait_update_workers_stop()
        .await
        .unwrap()
        .expect("local shard must have an update worker");

    // Set up the snapshot with the WAL, which doesn't need a plunger on the stopped queue
    let tar_file = temp_dir.path().join("shard.tar");
    let tar =
        common::tar_ext::BuilderExt::new_seekable_owned(fs_err::File::create(&tar_file).unwrap());
    let snapshot = local
        .get_snapshot_creator(
            temp_dir.path(),
            &tar,
            segment::types::SnapshotFormat::Regular,
            None,
            true,
        )
        .await
        .unwrap();

    // Restart on a new channel like WAL truncation does, closing the old one
    let (sender, mut receiver) = mpsc::channel(8);
    let _old_sender = local.update_sender.swap(Arc::new(sender));
    drop(old_receiver);

    snapshot.await.unwrap();

    let signal = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
        .await
        .expect("snapshot must trigger optimizers through the current sender")
        .expect("update channel must stay open");
    assert!(
        matches!(signal, UpdateSignal::Nop),
        "snapshot must send an optimizer trigger, got {signal:?}",
    );

    drop(local_read);
    collection.stop_gracefully().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_cancel_snapshot_recovery_before_initializing_flag_does_not_mark_dirty() {
    let target_collection_dir = Builder::new()
        .prefix("snapshot-recovery-cancel-target")
        .tempdir()
        .unwrap();
    let source_collection_dir = Builder::new()
        .prefix("snapshot-recovery-cancel-source")
        .tempdir()
        .unwrap();

    let target_replica_set =
        new_shard_replica_set(&target_collection_dir, TEST_TARGET_SHARD_ID).await;
    let source_replica_set =
        new_shard_replica_set(&source_collection_dir, TEST_SOURCE_SHARD_ID).await;

    let source_shard_path = source_collection_dir
        .path()
        .join(TEST_SOURCE_SHARD_ID.to_string());
    assert!(
        LocalShard::check_data(&source_shard_path),
        "test fixture must create a valid source local shard"
    );

    let shard_flag =
        shard_initializing_flag_path(target_collection_dir.path(), TEST_TARGET_SHARD_ID);
    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    install_restore_local_replica_before_flag_hook(shard_flag.clone(), reached_tx, release_rx);

    let cancel = cancel::CancellationToken::new();
    let restore = target_replica_set.restore_local_replica_from(
        &source_shard_path,
        RecoveryType::Full,
        target_collection_dir.path(),
        cancel.clone(),
    );
    tokio::pin!(restore);

    tokio::select! {
        _ = reached_rx => {}
        result = &mut restore => {
            panic!("snapshot recovery completed before the cancellation window: {result:?}");
        }
    }

    cancel.cancel();
    let _ = release_tx.send(());

    let result = restore.await;
    assert!(
        matches!(result, Err(CollectionError::Cancelled { .. })),
        "recovery should observe cancellation before creating the initializing flag, got {result:?}"
    );
    assert!(
        !shard_flag.exists(),
        "cancellation before destructive restore starts must not leave a false dirty marker"
    );
    assert!(
        !target_replica_set.is_dummy().await,
        "cancellation before destructive restore starts must keep the old local shard installed"
    );

    let local = target_replica_set.local.read().await;
    assert!(
        matches!(local.as_ref(), Some(Shard::Local(_))),
        "the old local shard should remain installed"
    );
    drop(local);

    target_replica_set.stop_gracefully().await;
    source_replica_set.stop_gracefully().await;
}

/// An abandoned snapshot recovery must not roll back the one that replaced it.
///
/// Unserialized, two recoveries of one shard resolve as *last to finish wins*, and the
/// abandoned one wins: it is abandoned because it stalled, so it finishes after the
/// retry it was replaced by, and restores on top of it.
///
/// ```text
/// stalled: clear -> download ..........................-> restore -> rolls back retry
/// retry:      clear -> download -> restore -> Ok to caller -> caller writes
/// ```
#[tokio::test(flavor = "multi_thread")]
async fn test_abandoned_snapshot_recovery_does_not_roll_back_the_retry() {
    let _scope = ambient::async_test_guard();
    let target_collection_dir = Builder::new()
        .prefix("concurrent-recovery-target")
        .tempdir()
        .unwrap();

    let target_replica_set =
        Arc::new(new_shard_replica_set(&target_collection_dir, TEST_TARGET_SHARD_ID).await);

    // `clear_local_for_snapshot_recovery` refuses to run on a source-of-truth replica.
    // The receiving replica of a snapshot transfer sits in `PartialSnapshot`.
    target_replica_set
        .set_replica_state(TEST_PEER_ID, ReplicaState::PartialSnapshot)
        .await
        .unwrap();

    // One downloaded copy of the shard snapshot per recovery: `restore_local_replica_from`
    // moves the data out of the directory it is given, so they cannot share one.
    let (_stalled_snapshot_dir, stalled_snapshot) = new_shard_snapshot().await;
    let (_retry_snapshot_dir, retry_snapshot) = new_shard_snapshot().await;

    let (stalled_cleared_tx, stalled_cleared_rx) = oneshot::channel();
    let (retry_done_tx, retry_done_rx) = oneshot::channel();

    // The recovery that will be abandoned. It clears the shard, then stalls in its
    // download for as long as the retry needs.
    let stalled_recovery = {
        let replica_set = Arc::clone(&target_replica_set);
        let collection_path = target_collection_dir.path().to_path_buf();

        tokio::spawn(
            async move {
                let _recovery_lock = replica_set.take_snapshot_recovery_lock().await;

                replica_set
                    .clear_local_for_snapshot_recovery(&collection_path)
                    .await
                    .unwrap();

                let _ = stalled_cleared_tx.send(());

                // Stall until the retry is done - or, once recoveries are serialized, until
                // it is clear the retry cannot proceed because it is waiting on this lock.
                let _ = tokio::time::timeout(STALLED_RECOVERY_TIMEOUT, retry_done_rx).await;

                replica_set
                    .restore_local_replica_from(
                        &stalled_snapshot,
                        RecoveryType::Full,
                        &collection_path,
                        cancel::CancellationToken::new(),
                    )
                    .await
                    .unwrap()
            }
            .in_current_ambient(),
        )
    };

    // The retry lands while the stalled recovery is in flight.
    stalled_cleared_rx.await.unwrap();

    let retry_recovery = {
        let replica_set = Arc::clone(&target_replica_set);
        let collection_path = target_collection_dir.path().to_path_buf();

        tokio::spawn(
            async move {
                let _recovery_lock = replica_set.take_snapshot_recovery_lock().await;

                replica_set
                    .clear_local_for_snapshot_recovery(&collection_path)
                    .await
                    .unwrap();

                let restored = replica_set
                    .restore_local_replica_from(
                        &retry_snapshot,
                        RecoveryType::Full,
                        &collection_path,
                        cancel::CancellationToken::new(),
                    )
                    .await
                    .unwrap();

                // The retry reported success, so its caller acts on it: the sender switches
                // the transfer to `Partial` and flushes its queue proxy into the shard.
                replica_set
                    .set_replica_state(TEST_PEER_ID, ReplicaState::Partial)
                    .await
                    .unwrap();
                upsert_point(&replica_set, 42).await;

                let _ = retry_done_tx.send(());

                restored
            }
            .in_current_ambient(),
        )
    };

    assert!(
        retry_recovery.await.unwrap(),
        "the retry should have restored the shard"
    );
    assert!(
        stalled_recovery.await.unwrap(),
        "the stalled recovery should have restored the shard"
    );

    assert_eq!(
        count_points(&target_replica_set).await,
        1,
        "the abandoned recovery rolled back the retry that replaced it: the write \
         the caller made after the retry reported success was discarded",
    );

    target_replica_set.stop_gracefully().await;
}

/// A restored shard snapshot may hold deferred points. They must become visible without
/// further writes, so the restore has to trigger the optimizers.
#[tokio::test(flavor = "multi_thread")]
async fn test_restored_shard_makes_deferred_points_visible_without_writes() {
    let _scope = ambient::async_test_guard();
    const NUM_POINTS: u64 = 200;

    let deferred_optimizers = |max_optimization_threads| OptimizersConfig {
        prevent_unoptimized: Some(true),
        // One segment with a 1 KB threshold, so most of the points stay deferred
        default_segment_number: 1,
        indexing_threshold: Some(1),
        max_optimization_threads,
        ..OptimizersConfig::fixture()
    };

    // Source has optimizers disabled, so its points stay deferred
    let source_collection_dir = Builder::new()
        .prefix("deferred-restore-source")
        .tempdir()
        .unwrap();
    let source_replica_set = new_shard_replica_set_with_optimizers(
        &source_collection_dir,
        TEST_SOURCE_SHARD_ID,
        deferred_optimizers(Some(0)),
    )
    .await;
    for id in 0..NUM_POINTS {
        upsert_point_until(&source_replica_set, id, WaitUntil::Segment).await;
    }
    let source_visible = count_points(&source_replica_set).await;
    assert!(
        source_visible < NUM_POINTS as usize,
        "fixture must hold deferred points, but all {source_visible} are visible",
    );
    source_replica_set.force_flush_local_for_test().await;
    source_replica_set.stop_gracefully().await;
    let source_shard_path = source_collection_dir
        .path()
        .join(TEST_SOURCE_SHARD_ID.to_string());

    // Target has optimizers enabled and receives no writes after the restore
    let target_collection_dir = Builder::new()
        .prefix("deferred-restore-target")
        .tempdir()
        .unwrap();
    let target_replica_set = new_shard_replica_set_with_optimizers(
        &target_collection_dir,
        TEST_TARGET_SHARD_ID,
        deferred_optimizers(Some(1)),
    )
    .await;
    let restored = target_replica_set
        .restore_local_replica_from(
            &source_shard_path,
            RecoveryType::Full,
            target_collection_dir.path(),
            cancel::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(restored, "the shard snapshot should have been restored");

    let mut visible = count_points(&target_replica_set).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while visible < NUM_POINTS as usize && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
        visible = count_points(&target_replica_set).await;
    }
    assert_eq!(
        visible, NUM_POINTS as usize,
        "restored shard kept deferred points hidden (source showed {source_visible})",
    );

    target_replica_set.stop_gracefully().await;
}

/// Every recovery copies the source's generations and adds one of its own, starting at the
/// snapshot's version. Updates through the shard's own WAL keep the list.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_recovery_adds_generation() {
    let _scope = ambient::async_test_guard();

    let source_dir = Builder::new()
        .prefix("generations-source")
        .tempdir()
        .unwrap();
    let source = new_shard_replica_set(&source_dir, TEST_SOURCE_SHARD_ID).await;
    let source_generations = local_generations(&source).await;
    for id in 0..10 {
        upsert_point(&source, id).await;
    }
    // Updates keep the list
    assert_eq!(local_generations(&source).await, source_generations);

    // Full snapshot of the source
    let (_snapshot_dir, snapshot_path) = take_snapshot(&source, None).await;
    let snapshot_generations = read_snapshot_history(&snapshot_path);
    assert!(snapshot_generations.version > 0);
    assert_eq!(snapshot_generations.generations, source_generations);

    let target_dir = Builder::new()
        .prefix("generations-target")
        .tempdir()
        .unwrap();
    let target = new_shard_replica_set(&target_dir, TEST_TARGET_SHARD_ID).await;
    let target_built = local_generations(&target).await;
    recover(&target, &target_dir, &snapshot_path, RecoveryType::Full).await;

    let target_generations = local_generations(&target).await;
    assert_recovered_from(&target_generations, &snapshot_generations);
    assert!(!contains_id(
        &target_built,
        target_generations.as_slice().last().unwrap()
    ));

    // The manifests carry the visible generations: the target's own is empty, so both replicas
    // show the same history
    let source_manifest = local_manifest(&source).await;
    assert_eq!(source_manifest.generations(), &source_generations);
    let target_manifest = local_manifest(&target).await;
    assert_eq!(target_manifest.generations(), &source_generations);

    // So do cluster info and telemetry, with the version they are judged against
    let reported = ShardHistory {
        version: snapshot_generations.version,
        generations: source_generations.clone(),
    };
    assert_eq!(reported_history(&source).await, reported);
    assert_eq!(reported_history(&target).await, reported);

    // Partial snapshot of the source, after more updates, recovered by the target
    for id in 10..20 {
        upsert_point(&source, id).await;
    }
    let (_partial_dir, partial_path) = take_snapshot(&source, Some(target_manifest)).await;
    let partial_generations = read_snapshot_history(&partial_path);
    assert!(partial_generations.version > snapshot_generations.version);
    assert_eq!(partial_generations.generations, source_generations);

    recover(&target, &target_dir, &partial_path, RecoveryType::Partial).await;
    let partial_recovered = local_generations(&target).await;
    assert_recovered_from(&partial_recovered, &partial_generations);
    assert!(!contains_id(
        &target_generations,
        partial_recovered.as_slice().last().unwrap()
    ));
    assert_eq!(count_points(&target).await, 20);

    // A snapshot of the target, which has no updates of its own: its empty generation is left
    // out, so a shard recovered from it doesn't write under the target's id
    let (_chain_dir, chain_path) = take_snapshot(&target, None).await;
    let chain_generations = read_snapshot_history(&chain_path);
    assert_eq!(chain_generations.generations, source_generations);

    let chain_dir = Builder::new()
        .prefix("generations-chain")
        .tempdir()
        .unwrap();
    let chain = new_shard_replica_set(&chain_dir, TEST_TARGET_SHARD_ID).await;
    recover(&chain, &chain_dir, &chain_path, RecoveryType::Full).await;
    let chain_recovered = local_generations(&chain).await;
    assert_recovered_from(&chain_recovered, &chain_generations);
    assert!(!contains_id(
        &partial_recovered,
        chain_recovered.as_slice().last().unwrap()
    ));

    source.stop_gracefully().await;
    target.stop_gracefully().await;
    chain.stop_gracefully().await;
}

/// A snapshot without generations, from an older version, starts a fresh list, in both full and
/// partial recovery.
#[tokio::test(flavor = "multi_thread")]
async fn test_snapshot_recovery_without_generations_starts_fresh() {
    let _scope = ambient::async_test_guard();

    let source_dir = Builder::new()
        .prefix("generations-source")
        .tempdir()
        .unwrap();
    let source = new_shard_replica_set(&source_dir, TEST_SOURCE_SHARD_ID).await;
    for id in 0..10 {
        upsert_point(&source, id).await;
    }
    let source_generations = local_generations(&source).await;

    let target_dir = Builder::new()
        .prefix("generations-target")
        .tempdir()
        .unwrap();
    let target = new_shard_replica_set(&target_dir, TEST_TARGET_SHARD_ID).await;

    for recovery_type in [RecoveryType::Full, RecoveryType::Partial] {
        let before = local_generations(&target).await;

        let manifest = match recovery_type {
            RecoveryType::Full => None,
            RecoveryType::Partial => Some(local_manifest(&target).await),
        };
        let (_snapshot_dir, snapshot_path) = take_snapshot(&source, manifest).await;
        fs_err::remove_file(snapshot_path.join(SNAPSHOT_GENERATIONS_FILE)).unwrap();

        recover(&target, &target_dir, &snapshot_path, recovery_type).await;

        let recovered = local_generations(&target).await;
        assert_eq!(recovered.as_slice().len(), 1, "{recovery_type:?}");
        let generation = recovered.as_slice().last().unwrap();
        assert_eq!(generation.start, 0, "{recovery_type:?}");
        assert!(
            !contains_id(&source_generations, generation),
            "{recovery_type:?}"
        );
        assert!(!contains_id(&before, generation), "{recovery_type:?}");
    }

    source.stop_gracefully().await;
    target.stop_gracefully().await;
}

/// Two writers diverge: W2 is created from a snapshot of W1, and both apply different updates.
/// A reader that followed W1 past the fork then syncs from W2 with a partial snapshot, and must
/// end up with W2's data, not a mix of both.
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_snapshot_from_diverged_source() {
    let _scope = ambient::async_test_guard();

    let w1_dir = Builder::new().prefix("generations-w1").tempdir().unwrap();
    let w1 = new_shard_replica_set(&w1_dir, TEST_SOURCE_SHARD_ID).await;
    for id in 0..10 {
        upsert_vector(&w1, id, 1.0).await;
    }

    // W2 and the reader both start from a full snapshot of W1
    let (_fork_dir, fork_path) = take_snapshot(&w1, None).await;
    let fork_point = read_snapshot_history(&fork_path).version;
    let (_reader_fork_dir, reader_fork_path) = take_snapshot(&w1, None).await;

    let w2_dir = Builder::new().prefix("generations-w2").tempdir().unwrap();
    let w2 = new_shard_replica_set(&w2_dir, TEST_SOURCE_SHARD_ID).await;
    recover(&w2, &w2_dir, &fork_path, RecoveryType::Full).await;

    let reader_dir = Builder::new()
        .prefix("generations-reader")
        .tempdir()
        .unwrap();
    let reader = new_shard_replica_set(&reader_dir, TEST_TARGET_SHARD_ID).await;
    recover(&reader, &reader_dir, &reader_fork_path, RecoveryType::Full).await;

    // The writers diverge. W1 applies more updates, so its versions are higher than W2's: a
    // plain version comparison would take the reader's files from W1 as newer than W2's.
    for id in 0..3 {
        upsert_vector(&w2, id, 2.0).await;
    }
    for id in 200..203 {
        upsert_vector(&w2, id, 2.0).await;
    }
    for id in 0..5 {
        upsert_vector(&w1, id, 3.0).await;
    }
    for id in 100..110 {
        upsert_vector(&w1, id, 3.0).await;
    }
    assert_ne!(points(&w1).await, points(&w2).await);

    // The reader follows W1 past the fork: forward
    let manifest = local_manifest(&reader).await;
    let w1_source = local_manifest(&w1).await.history();
    assert!(matches!(
        manifest.clone().for_partial_snapshot(&w1_source).0,
        Some(SyncKind::Forward { .. }),
    ));
    let (_w1_partial_dir, w1_partial_path) = take_snapshot(&w1, Some(manifest)).await;
    recover(
        &reader,
        &reader_dir,
        &w1_partial_path,
        RecoveryType::Partial,
    )
    .await;
    assert_eq!(points(&reader).await, points(&w1).await);

    // Then it switches to W2: the reader is past W2's fork point, so it rewinds to it
    let manifest = local_manifest(&reader).await;
    let w2_manifest = local_manifest(&w2).await;
    assert!(max_version(manifest.segments()) > max_version(w2_manifest.segments()));
    let (sync_kind, _) = manifest
        .clone()
        .for_partial_snapshot(&w2_manifest.history());
    assert_eq!(sync_kind, Some(SyncKind::Rewind { fork_point }));

    let (_w2_partial_dir, w2_partial_path) = take_snapshot(&w2, Some(manifest)).await;
    recover(
        &reader,
        &reader_dir,
        &w2_partial_path,
        RecoveryType::Partial,
    )
    .await;
    assert_eq!(points(&reader).await, points(&w2).await);

    // The reader now shares W2's history, so its next sync from W2 is forward again
    for id in 300..303 {
        upsert_vector(&w2, id, 4.0).await;
    }
    let manifest = local_manifest(&reader).await;
    assert_eq!(manifest.generations(), w2_manifest.generations());
    let w2_source = local_manifest(&w2).await.history();
    assert!(matches!(
        manifest.clone().for_partial_snapshot(&w2_source).0,
        Some(SyncKind::Forward { .. }),
    ));
    let (_next_dir, next_path) = take_snapshot(&w2, Some(manifest)).await;
    recover(&reader, &reader_dir, &next_path, RecoveryType::Partial).await;
    assert_eq!(points(&reader).await, points(&w2).await);

    w1.stop_gracefully().await;
    w2.stop_gracefully().await;
    reader.stop_gracefully().await;
}

/// The optimizer of a reader replaces its segments after the reader sent its manifest, so the
/// reader no longer has the files that the source left out of the partial snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn test_partial_snapshot_rejected_after_optimization() {
    let _scope = ambient::async_test_guard();

    let source_dir = Builder::new().prefix("missing-source").tempdir().unwrap();
    // Enough segments for the optimizer to merge, regardless of the number of CPUs
    let source = new_shard_replica_set_with_optimizers(
        &source_dir,
        TEST_SOURCE_SHARD_ID,
        OptimizersConfig {
            default_segment_number: 5,
            ..OptimizersConfig::fixture()
        },
    )
    .await;
    for id in 0..10 {
        upsert_vector(&source, id, 1.0).await;
    }

    // The reader merges all segments into one once its optimizers are triggered
    let reader_dir = Builder::new().prefix("missing-reader").tempdir().unwrap();
    let reader = new_shard_replica_set_with_optimizers(
        &reader_dir,
        TEST_TARGET_SHARD_ID,
        OptimizersConfig {
            default_segment_number: 1,
            max_optimization_threads: Some(1),
            ..OptimizersConfig::fixture()
        },
    )
    .await;

    // Partial recovery doesn't trigger the optimizers
    sync(&reader, &reader_dir, &source).await;
    let base = local_manifest(&reader).await;

    upsert_vector(&source, 0, 2.0).await;
    let (_snapshot_dir, snapshot_path) = take_snapshot(&source, Some(base.clone())).await;

    // Optimize, and flush so that the files of the replaced segments are deleted.
    // One of the segments may be kept as the appendable one.
    trigger_local_optimizers(&reader).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while base
        .iter()
        .filter(|(segment_id, _)| reader_segment_path(&reader_dir, segment_id).exists())
        .count()
        > 1
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "segments of the reader must be optimized",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        reader.force_flush_local_for_test().await;
    }

    assert_rejected(&reader, &reader_dir, &snapshot_path).await;

    // The next sync sends the current manifest
    sync(&reader, &reader_dir, &source).await;
    assert_eq!(points(&reader).await, points(&source).await);

    source.stop_gracefully().await;
    reader.stop_gracefully().await;
}

/// Syncs `reader` from `source` with a partial snapshot.
async fn sync(reader: &ShardReplicaSet, reader_dir: &TempDir, source: &ShardReplicaSet) {
    let base = local_manifest(reader).await;
    let (_snapshot_dir, snapshot_path) = take_snapshot(source, Some(base)).await;
    recover(reader, reader_dir, &snapshot_path, RecoveryType::Partial).await;
}

/// Recovers `replica_set` from a partial snapshot, which must be rejected and leave the local shard
/// in place.
async fn assert_rejected(
    replica_set: &ShardReplicaSet,
    collection_dir: &TempDir,
    snapshot_path: &Path,
) {
    ShardReplicaSet::restore_snapshot(snapshot_path, TEST_PEER_ID, false).unwrap();
    let before = points(replica_set).await;

    let result = replica_set
        .restore_local_replica_from(
            snapshot_path,
            RecoveryType::Partial,
            collection_dir.path(),
            cancel::CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(result, Err(CollectionError::BadInput { .. })),
        "the partial snapshot must be rejected, got {result:?}",
    );

    assert!(!replica_set.is_locally_disabled(TEST_PEER_ID));
    assert!(!shard_initializing_flag_path(collection_dir.path(), replica_set.shard_id).exists());

    assert!(!replica_set.is_dummy().await);
    assert_eq!(points(replica_set).await, before);
}

async fn trigger_local_optimizers(replica_set: &ShardReplicaSet) {
    match replica_set.local.read().await.as_ref() {
        Some(Shard::Local(local)) => local.trigger_optimizers(),
        Some(other) => panic!("expected a local shard, got {}", other.variant_name()),
        None => panic!("expected a local shard, got none"),
    }
}

fn reader_segment_path(collection_dir: &TempDir, segment_id: &str) -> std::path::PathBuf {
    segments_path(&collection_dir.path().join(TEST_TARGET_SHARD_ID.to_string())).join(segment_id)
}

/// Takes a snapshot of the local shard of `replica_set`, partial if `manifest` is given, and
/// unpacks it.
///
/// Returns the temp dir - which the caller must keep alive - and the unpacked snapshot path.
async fn take_snapshot(
    replica_set: &ShardReplicaSet,
    manifest: Option<SnapshotManifest>,
) -> (TempDir, std::path::PathBuf) {
    let dir = Builder::new()
        .prefix("generations-snapshot")
        .tempdir()
        .unwrap();
    let temp_path = dir.path().join("temp");
    let tar_path = dir.path().join("snapshot.tar");
    let unpacked_path = dir.path().join("unpacked");
    fs_err::create_dir_all(&temp_path).unwrap();

    let tar = tar_ext::BuilderExt::new_seekable_owned(fs_err::File::create(&tar_path).unwrap());
    replica_set
        .create_snapshot(
            &temp_path,
            tar.clone(),
            SnapshotFormat::Streamable,
            manifest,
            false,
            true,
        )
        .await
        .unwrap()
        .await
        .unwrap();
    tar.finish().await.unwrap();

    common::tar_unpack::tar_unpack_file(&tar_path, &unpacked_path).unwrap();

    (dir, unpacked_path)
}

/// Reads the generations of an unpacked snapshot, before it's restored.
fn read_snapshot_history(snapshot_path: &Path) -> ShardHistory {
    assert!(
        !generations_path(snapshot_path).exists(),
        "a snapshot carries no shard generations file",
    );
    common::fs::read_json(&snapshot_path.join(SNAPSHOT_GENERATIONS_FILE))
        .expect("snapshot must have generations")
}

/// Recovers `replica_set` from an unpacked snapshot, the way snapshot recovery does.
async fn recover(
    replica_set: &ShardReplicaSet,
    collection_dir: &TempDir,
    snapshot_path: &Path,
    recovery_type: RecoveryType,
) {
    ShardReplicaSet::restore_snapshot(snapshot_path, TEST_PEER_ID, false).unwrap();

    let restored = replica_set
        .restore_local_replica_from(
            snapshot_path,
            recovery_type,
            collection_dir.path(),
            cancel::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(restored, "the shard snapshot should have been restored");
}

/// `recovered` is the list of a shard recovered from a snapshot with `snapshot` generations.
fn assert_recovered_from(recovered: &ShardGenerations, snapshot: &ShardHistory) {
    let (last, previous) = recovered.as_slice().split_last().unwrap();
    assert_eq!(previous, snapshot.generations.as_slice());
    assert_eq!(last.start, snapshot.version);
    assert!(!contains_id(&snapshot.generations, last));
}

fn contains_id(generations: &ShardGenerations, generation: &Generation) -> bool {
    generations
        .as_slice()
        .iter()
        .any(|other| other.id == generation.id)
}

async fn local_generations(replica_set: &ShardReplicaSet) -> ShardGenerations {
    match replica_set.local.read().await.as_ref() {
        Some(Shard::Local(local)) => local.generations().clone(),
        Some(other) => panic!("expected a local shard, got {}", other.variant_name()),
        None => panic!("expected a local shard, got none"),
    }
}

/// Generations of the local shard of `replica_set`, checking that the shard and telemetry agree.
async fn reported_history(replica_set: &ShardReplicaSet) -> ShardHistory {
    let info = match replica_set.local.read().await.as_ref() {
        Some(Shard::Local(local)) => local.history(Duration::from_secs(10)).await.unwrap(),
        Some(other) => panic!("expected a local shard, got {}", other.variant_name()),
        None => panic!("expected a local shard, got none"),
    };

    let telemetry = replica_set
        .get_telemetry_data(
            TelemetryDetail::new(DetailsLevel::Level0, false),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!(telemetry.local.unwrap().history, Some(info.clone()));

    info
}

async fn local_manifest(replica_set: &ShardReplicaSet) -> SnapshotManifest {
    match replica_set.local.read().await.as_ref() {
        Some(Shard::Local(local)) => local.snapshot_manifest().await.unwrap(),
        Some(other) => panic!("expected a local shard, got {}", other.variant_name()),
        None => panic!("expected a local shard, got none"),
    }
}

/// Build a valid unpacked shard snapshot to recover from.
///
/// Returns the temp dir - which the caller must keep alive - and the replica path
/// inside it, in the shape `restore_local_replica_from` expects.
async fn new_shard_snapshot() -> (TempDir, std::path::PathBuf) {
    let collection_dir = Builder::new()
        .prefix("concurrent-recovery-snapshot")
        .tempdir()
        .unwrap();

    let replica_set = new_shard_replica_set(&collection_dir, TEST_SOURCE_SHARD_ID).await;
    replica_set.force_flush_local_for_test().await;
    replica_set.stop_gracefully().await;

    let replica_path = collection_dir.path().join(TEST_SOURCE_SHARD_ID.to_string());
    assert!(
        LocalShard::check_data(&replica_path),
        "test fixture must produce a valid shard snapshot"
    );

    (collection_dir, replica_path)
}

async fn upsert_point(replica_set: &ShardReplicaSet, id: u64) {
    upsert_point_until(replica_set, id, WaitUntil::Visible).await;
}

async fn upsert_point_until(replica_set: &ShardReplicaSet, id: u64, wait: WaitUntil) {
    upsert(replica_set, id, 0.1, wait).await;
}

/// Upserts a point whose vector starts with `value`, so that its data tells replicas apart.
async fn upsert_vector(replica_set: &ShardReplicaSet, id: u64, value: f32) {
    upsert(replica_set, id, value, WaitUntil::Visible).await;
}

async fn upsert(replica_set: &ShardReplicaSet, id: u64, value: f32, wait: WaitUntil) {
    let operation = OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
        PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(vec![
            PointStructPersisted {
                id: id.into(),
                vector: VectorStructPersisted::Single(vec![value, 0.2, 0.3, 0.4]),
                payload: None,
            },
        ])),
    ));

    replica_set
        .update_local(operation, wait, None, false)
        .measured(AmbientContext::new())
        .await
        .expect("failed to upsert point")
        .expect("local shard must be present");
}

/// Ids and vectors of all points of the local shard, ordered by id.
async fn points(replica_set: &ShardReplicaSet) -> Vec<(String, String)> {
    let mut points: Vec<_> = replica_set
        .local_scroll_by_id(
            None,
            usize::MAX,
            &WithPayloadInterface::Bool(false),
            &WithVector::Bool(true),
            None,
            None,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::new())
        .await
        .expect("failed to scroll points")
        .into_iter()
        .map(|record| (record.id.to_string(), format!("{:?}", record.vector)))
        .collect();
    points.sort();
    points
}

async fn count_points(replica_set: &ShardReplicaSet) -> usize {
    replica_set
        .count_local(
            Arc::new(CountRequestInternal {
                filter: None,
                exact: true,
            }),
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::new())
        .await
        .expect("failed to count points")
        .expect("local shard must be present")
        .count
}

fn install_restore_local_replica_before_flag_hook(
    shard_flag: std::path::PathBuf,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
) {
    let mut hook = RESTORE_LOCAL_REPLICA_BEFORE_FLAG_HOOK.lock().unwrap();
    assert!(
        hook.is_none(),
        "restore-local-replica test hook is already installed"
    );
    *hook = Some((shard_flag, reached, release));
}

async fn new_shard_replica_set(collection_dir: &TempDir, shard_id: ShardId) -> ShardReplicaSet {
    new_shard_replica_set_with_optimizers(collection_dir, shard_id, OptimizersConfig::fixture())
        .await
}

async fn new_shard_replica_set_with_optimizers(
    collection_dir: &TempDir,
    shard_id: ShardId,
    optimizers_config: OptimizersConfig,
) -> ShardReplicaSet {
    let update_runtime = Handle::current();
    let search_runtime = AdaptiveSearchHandle::current_for_tests();

    let wal_config = WalConfig {
        wal_capacity_mb: 1,
        wal_segments_ahead: 0,
        wal_retain_closed: 1,
    };

    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
        shard_number: NonZeroU32::new(1).unwrap(),
        replication_factor: NonZeroU32::new(1).unwrap(),
        write_consistency_factor: NonZeroU32::new(1).unwrap(),
        ..CollectionParams::empty()
    };

    let config = CollectionConfigInternal {
        params: collection_params,
        optimizer_config: optimizers_config.clone(),
        wal_config,
        hnsw_config: Default::default(),
        quantization_config: None,
        strict_mode_config: None,
        uuid: None,
        metadata: None,
        created_at: None,
        rescoring_strategy: crate::config::RescoringStrategy::Auto,
    };

    let payload_index_schema_file = collection_dir.path().join("payload-schema.json");
    let payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>> =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());
    let shared_config = Arc::new(RwLock::new(config));

    ShardReplicaSet::build(
        shard_id,
        None,
        TEST_COLLECTION_ID.to_string(),
        TEST_PEER_ID,
        true,
        HashSet::new(),
        dummy_on_replica_failure(),
        dummy_abort_shard_transfer(),
        collection_dir.path(),
        shared_config,
        optimizers_config.clone(),
        Arc::new(SharedStorageConfig::default()),
        payload_index_schema,
        ChannelService::default(),
        update_runtime,
        search_runtime,
        ResourceBudget::default(),
        Some(ReplicaState::Active),
    )
    .await
    .unwrap()
}

fn dummy_on_replica_failure() -> ChangePeerFromState {
    Arc::new(move |_peer_id, _shard_id, _from_state| {})
}

fn dummy_abort_shard_transfer() -> AbortShardTransfer {
    Arc::new(|_shard_transfer, _reason| {})
}
