use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::DeferredBehavior;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorStructInternal};
use segment::pending_changes::PersistedProxyChanges;
use segment::types::{
    Distance, MultiVectorConfig, PayloadFieldSchema, PayloadSchemaType, PointIdType, RawPayload,
    WithPayload, WithVector,
};
use shard::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, PointStructRawPersisted,
    VectorPersisted, VectorStructPersisted,
};
use shard::operations::{CollectionUpdateOperations, OperationWithClockTag};
use shard::segment_holder::FlushMode;
use shard::wal::{SerdeWal, WalRawRecord};
use sparse::common::sparse_vector::SparseVector;
use tempfile::Builder;
use tokio::runtime::Handle;
use tokio::sync::RwLock;

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::config::{CollectionConfigInternal, CollectionParams};
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{
    CollectionError, Datatype, PointRequestInternal, SparseVectorParams, VectorsConfig,
};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::shards::local_shard::LocalShard;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::tests::fixtures::*;
use crate::update_workers::applied_seq::{APPLIED_SEQ_SAVE_INTERVAL, AppliedSeqHandler};

/// Collection config with `prevent_unoptimized`.
///
/// `load_from_wal` honors the persisted `applied_seq` — and therefore splits the replay, handing
/// the unapplied WAL tail to the update worker — only under that flag. Any test that needs that
/// tail to exist must build its config through here, otherwise the replay is exhaustive and the
/// test silently stops exercising the path it was written for.
fn create_collection_config_with_prevent_unoptimized() -> CollectionConfigInternal {
    let mut config = create_collection_config();
    config.optimizer_config.prevent_unoptimized = Some(true);
    config
}

#[tokio::test(flavor = "multi_thread")]
async fn test_delete_from_indexed_payload() {
    let _scope = ambient::async_test_guard();
    //  Init the logger
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let upsert_ops = upsert_operation();

    let ctx = AmbientContext::new();

    shard
        .update(upsert_ops.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let index_op = create_payload_index_operation();

    payload_index_schema
        .write(|schema| {
            schema.schema.insert(
                "location".parse().unwrap(),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Geo),
            );
        })
        .unwrap();
    shard
        .update(index_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let delete_point_op = delete_point_operation(4);
    shard
        .update(delete_point_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let info = shard.info().await.unwrap();
    eprintln!("info = {:#?}", info.payload_schema);
    let number_of_indexed_points = info
        .payload_schema
        .get(&"location".parse().unwrap())
        .unwrap()
        .points;

    shard.stop_gracefully().await;

    let shard = LocalShard::load(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        true,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    eprintln!("dropping point 5");
    let delete_point_op = delete_point_operation(5);
    shard
        .update(delete_point_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    shard.stop_gracefully().await;

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime,
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let info = shard.info().await.unwrap();
    eprintln!("info = {:#?}", info.payload_schema);

    let number_of_indexed_points_after_load = info
        .payload_schema
        .get(&"location".parse().unwrap())
        .unwrap()
        .points;

    assert_eq!(number_of_indexed_points, 4);
    assert_eq!(number_of_indexed_points_after_load, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_partial_flush_recovery() {
    let _scope = ambient::async_test_guard();
    //  Init the logger
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let upsert_ops = upsert_operation();

    let ctx = AmbientContext::new();

    shard
        .update(upsert_ops.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let index_op = create_payload_index_operation();

    payload_index_schema
        .write(|schema| {
            schema.schema.insert(
                "location".parse().unwrap(),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Geo),
            );
        })
        .unwrap();

    shard
        .update(index_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    shard.stop_flush_worker().await;

    shard.full_flush();

    let delete_point_op = delete_point_operation(4);
    shard
        .update(delete_point_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // This only flushed id-tracker-mapping, but not the storage change
    shard.partial_flush();

    shard.stop_gracefully().await;

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime,
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let info = shard.info().await.unwrap();
    eprintln!("info = {:#?}", info.payload_schema);

    let number_of_indexed_points_after_load = info
        .payload_schema
        .get(&"location".parse().unwrap())
        .unwrap()
        .points;

    assert_eq!(number_of_indexed_points_after_load, 4);
}

/// Test that truncate_unapplied_wal correctly drops unapplied records from a non-empty WAL
/// and that new writes still work after the truncation.
#[tokio::test(flavor = "multi_thread")]
async fn test_truncate_unapplied_wal() {
    // Init the logger
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Try to truncate a fresh WAL with last_index = 0.
    let removed_records = shard.truncate_unapplied_wal().await.unwrap();
    assert_eq!(
        removed_records, 0,
        "Expected 0 records removed on an empty WAL"
    );

    let ctx = AmbientContext::new();

    // Insert many individual points with wait=false to fill up the WAL.
    // We need more than APPLIED_SEQ_SAVE_INTERVAL + 1 updates to potentially have something to truncate.
    // Use a large number to increase chances of having unapplied records when truncate is called.
    let num_points = (APPLIED_SEQ_SAVE_INTERVAL + 10) * 5;

    // Collect all futures and execute them concurrently to maximize WAL fill-up speed
    let mut update_futures = Vec::with_capacity(num_points as usize);
    for i in 0..num_points {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![i as f32, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));

        // Use wait=false so updates queue up faster than they're processed
        update_futures.push(
            shard
                .update(op.into(), WaitUntil::Wal, None)
                .measured(AmbientContext::clone(&ctx)),
        );
    }

    // Send all updates as fast as possible
    for future in update_futures {
        future.await.unwrap();
    }

    // Call truncate_unapplied_wal immediately - this will skip any pending updates and truncate
    let removed_records = shard.truncate_unapplied_wal().await.unwrap();
    eprintln!("Removed {removed_records} records from WAL");

    // We expect some records to be truncated since we sent many updates with wait=false.
    // If the update worker was very fast and processed everything, we might get 0 records removed,
    // but this is acceptable behavior - it just means all updates were applied before truncation.
    // The important test is that the function works correctly and writing still works afterward.
    if removed_records == 0 {
        eprintln!("Note: All updates were applied before truncation (update worker was fast)");
    }

    // Count how many points were actually applied by trying to retrieve each point ID
    let all_point_ids: Vec<_> = (0..num_points).map(u64::into).collect();
    let request = Arc::new(PointRequestInternal {
        ids: all_point_ids,
        with_payload: None,
        with_vector: WithVector::Bool(false),
    });

    let retrieved = shard
        .retrieve(
            request,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &current_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let applied_count = retrieved.len();
    let truncated_count = removed_records;
    let total_pushed = num_points as usize;
    let missing_count = total_pushed.saturating_sub(applied_count + truncated_count);

    eprintln!(
        "Applied points: {applied_count}, Truncated points: {truncated_count}, \
         Total pushed: {total_pushed}, Missing: {missing_count}"
    );

    // Verify that the sum of applied + truncated equals total pushed
    // This assertion may fail due to an open issue - we want to reproduce it
    assert_eq!(
        applied_count + truncated_count,
        total_pushed,
        "Sum of applied ({applied_count}) and truncated ({truncated_count}) operations \
         should equal total pushed ({total_pushed}). Missing {missing_count} operations!"
    );

    // Try truncate WAL with nothing to truncate
    let removed_records = shard.truncate_unapplied_wal().await.unwrap();
    eprintln!("Removed {removed_records} records from WAL on second truncate");
    assert_eq!(
        removed_records, 0,
        "Expected 0 records removed on second truncate"
    );

    // Now verify that we can still write to the shard after truncation
    let new_point = PointStructPersisted {
        id: 99999.into(),
        vector: VectorStructInternal::from(vec![99.0, 99.0, 99.0, 99.0]).into(),
        payload: None,
    };
    let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(vec![new_point]),
    ));

    // Use wait=true to ensure the update is fully applied
    let update_result = shard
        .update(op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    eprintln!("Update after truncate succeeded: {update_result:?}");

    // Verify the shard is still functional
    let info = shard.info().await.unwrap();
    assert_eq!(
        info.points_count.unwrap_or(0),
        applied_count + 1,
        "Shard should have applied_count + 1 points after update"
    );

    shard.stop_gracefully().await;
}

/// Test that verifies the WAL recovery process correctly loads pending updates into the update queue.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_loads_pending_to_queue() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config_with_prevent_unoptimized();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shared_storage_config = Arc::new(SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    });

    // We need WAL length > applied_seq + 65 to trigger the queue loading path
    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        shared_storage_config.clone(),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker to prevent automatic WAL truncation.
    shard.stop_flush_worker().await;

    // Insert all operations
    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    // Stop the shard without flush to preserve WAL.
    shard.stop_gracefully().await;

    // Use AppliedSeqHandler to read and manipulate the applied_seq file.
    // This simulates a scenario where applied_seq is lower than the actual WAL length.
    // We need to ensure: WAL first_index <= applied_seq < WAL last_index - 65
    // The WAL might be truncated, so it's important to be careful with the replaced value.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    eprintln!("Applied seq path: {:?}", applied_seq_handler.path());

    // Read the current applied_seq value
    let current_applied_seq = applied_seq_handler.op_num().unwrap_or(0);
    eprintln!("Current applied_seq: {current_applied_seq}");

    // Calculate the target low value:
    // - upper_bound = (total_ops - 100) + 64 = total_ops - 36
    // - At least 36 entries should go to update queue.
    // It's ok if they are applied already, segment will skip them.
    // We only need to ensure they are in the update queue.
    let low_applied_seq = total_ops.saturating_sub(100);

    // Only modify if the current value is too large
    if current_applied_seq > low_applied_seq {
        applied_seq_handler
            .force_set_and_persist(low_applied_seq)
            .unwrap();
        eprintln!(
            "Reduced applied_seq from {current_applied_seq} to {low_applied_seq}, total_ops: {total_ops}"
        );
    } else {
        eprintln!(
            "Applied_seq {current_applied_seq} is already <= target {low_applied_seq}, total_ops: {total_ops}"
        );
    }

    // Reload the shard
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        shared_storage_config,
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    // Check update queue info after load.
    let post_load_info = shard.local_update_queue_info().await;
    eprintln!("Post-load update queue info: {post_load_info:?}");

    // The applied_seq should be the value we set
    assert!(
        post_load_info.op_num.is_some(),
        "applied_seq should be tracked"
    );

    // Length should be not zero, as there should be pending ops loaded into the queue.
    // This check may be potentially flaky if the update worker can process
    // all pending operations between WAL load and `local_update_queue_info`.
    assert!(
        post_load_info.length > 0,
        "update queue should have pending operations after WAL replay"
    );

    // Wait for update worker to process all queued operations with a timeout
    let timeout = std::time::Duration::from_secs(2);
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(10);

    while shard.local_update_queue_info().await.length > 0 {
        assert!(
            start.elapsed() <= timeout,
            "Timeout waiting for update queue to empty"
        );
        tokio::time::sleep(poll_interval).await;
    }

    // Channel length reaching zero only means the last operation was received,
    // not that it finished applying; wait for the worker to go idle.
    shard.plunge_async().await.unwrap().await.unwrap();

    // Verify all points are present after processing
    let info = shard.info().await.unwrap();
    let points_count = info.points_count.unwrap_or(0);
    assert_eq!(
        points_count, total_ops as usize,
        "All {total_ops} points should be present after WAL replay and update queue processing",
    );

    shard.stop_gracefully().await;
}

/// Without `prevent_unoptimized`, WAL replay must be exhaustive before `LocalShard::load` returns.
///
/// `applied_seq` splits the replay in two: everything past it is handed to the update worker and
/// applied in the background, *after* `load` returns and the shard starts answering reads. Only
/// `prevent_unoptimized` needs that routing, and doing it anywhere else is observable as data
/// loss — an operation already acknowledged to a client is missing from reads until the worker
/// catches up, then reappears.
///
/// Force `applied_seq` far below the WAL end and reload: every point must be visible immediately,
/// with no plunger, no queue drain and no polling.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_is_synchronous_without_prevent_unoptimized() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    // Plain config: no `prevent_unoptimized`, so `applied_seq` must not be honored.
    let config = create_collection_config();
    assert!(
        !config
            .optimizer_config
            .prevent_unoptimized
            .unwrap_or_default(),
        "this test requires a collection without prevent_unoptimized",
    );

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shared_storage_config = Arc::new(SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    });

    // Enough operations that a stale applied_seq would leave a large tail behind.
    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        shared_storage_config.clone(),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker to prevent automatic WAL truncation.
    shard.stop_flush_worker().await;

    // Every one of these is acknowledged with `WaitUntil::Visible`, so a client has been told
    // they are durable *and* readable.
    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    // Stop the shard without flush to preserve WAL.
    shard.stop_gracefully().await;

    // Push applied_seq well below the WAL end. Under `prevent_unoptimized` this would send
    // everything past `applied_seq + APPLIED_SEQ_SAVE_INTERVAL` to the update queue.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    let low_applied_seq = total_ops.saturating_sub(100);
    if applied_seq_handler.op_num().unwrap_or(0) > low_applied_seq {
        applied_seq_handler
            .force_set_and_persist(low_applied_seq)
            .unwrap();
    }

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        shared_storage_config,
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    // Read first, exactly as a client would the moment the shard starts serving: no plunger, no
    // drain, no polling. Both samples are taken before asserting, so the visible count is the
    // earliest observation possible rather than one taken after the queue check gave the worker
    // time to catch up.
    let visible_points = shard.info().await.unwrap().points_count.unwrap_or(0);
    let pending_updates = shard.local_update_queue_info().await.length;

    // The symptom: every one of these was acknowledged as visible before the restart.
    assert_eq!(
        visible_points, total_ops as usize,
        "all {total_ops} acknowledged points must be visible as soon as load returns",
    );

    // The cause: nothing may be left for the update worker to apply in the background.
    assert_eq!(
        pending_updates, 0,
        "no WAL entry may be deferred to the update queue without prevent_unoptimized",
    );

    shard.stop_gracefully().await;
}

/// A deferred-tail WAL entry that fails deserialization must not fail shard load.
///
/// `load_from_wal` reads the tail past `applied_seq` to advance the newest clocks before
/// queueing it to the update worker. That pass must log-and-skip an unreadable entry (the
/// worker tolerates the same failure when it re-reads the entry), not propagate it: failing
/// there turns one bad tail record into a shard, and by default a node, that cannot start.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_tolerates_corrupt_tail_entry() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config_with_prevent_unoptimized();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shared_storage_config = Arc::new(SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    });

    // We need WAL length > applied_seq + 65 to trigger the queue loading path
    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        shared_storage_config.clone(),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker to prevent automatic WAL truncation.
    shard.stop_flush_worker().await;

    // Insert all operations
    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    // Stop the shard without flush to preserve WAL.
    shard.stop_gracefully().await;

    // Lower applied_seq (as in `test_wal_replay_loads_pending_to_queue`) so the entries past it
    // are deferred to the update queue instead of replayed synchronously.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    let current_applied_seq = applied_seq_handler.op_num().unwrap_or(0);
    let low_applied_seq = total_ops.saturating_sub(100);
    if current_applied_seq > low_applied_seq {
        applied_seq_handler
            .force_set_and_persist(low_applied_seq)
            .unwrap();
    }

    // Append a record that fails `OperationWithClockTag` deserialization into the deferred tail:
    // a CBOR-encoded string gets valid WAL framing, but decodes as neither of the record codecs.
    {
        let wal_path = LocalShard::wal_path(collection_dir.path());
        let mut raw_wal: SerdeWal<String> =
            SerdeWal::new(&wal_path, (&config.wal_config).into()).unwrap();
        raw_wal
            .write(&WalRawRecord::new(&"not an operation".to_string()).unwrap())
            .unwrap();
    }

    // Shard load must survive the corrupt tail entry.
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        shared_storage_config,
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .expect("shard load must tolerate a corrupt WAL entry in the deferred tail");

    // The update worker must drain the queued tail past the corrupt entry (it skips it the same
    // way: log and continue).
    let timeout = std::time::Duration::from_secs(2);
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(10);

    while shard.local_update_queue_info().await.length > 0 {
        assert!(
            start.elapsed() <= timeout,
            "Timeout waiting for update queue to empty"
        );
        tokio::time::sleep(poll_interval).await;
    }

    // Channel length reaching zero only means the last operation was received,
    // not that it finished applying; wait for the worker to go idle.
    shard.plunge_async().await.unwrap().await.unwrap();

    // Every readable operation around the corrupt entry is applied.
    let info = shard.info().await.unwrap();
    let points_count = info.points_count.unwrap_or(0);
    assert_eq!(
        points_count, total_ops as usize,
        "All {total_ops} points should be present after WAL replay with a corrupt tail entry",
    );

    shard.stop_gracefully().await;
}

/// A WAL truncated past the persisted applied_seq upper bound must not fail shard load.
///
/// The flush worker acks the WAL up to the segments' confirmed flush version, while the
/// applied_seq file is persisted only every `APPLIED_SEQ_SAVE_INTERVAL` update-worker calls
/// (from a counter that restarts at zero each process start, and synchronous WAL replay is
/// not counted at all). After a restart the persisted applied_seq can therefore lag the WAL
/// `first_index` by more than one save interval, putting the replay target computed from it
/// before `first_index`. Load must clamp the target instead of trying to replay truncated
/// entries: everything before `first_index` is already durably flushed.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_truncated_past_applied_seq() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config_with_prevent_unoptimized();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shared_storage_config = Arc::new(SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    });

    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        shared_storage_config.clone(),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker so the WAL truncation below is under the test's control.
    shard.stop_flush_worker().await;

    // Insert all operations
    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    // Flush segments so acking the whole WAL below matches what the flush worker is
    // allowed to do: truncation must only pass durably applied operations.
    shard
        .segments()
        .read()
        .flush_all(FlushMode::Sync, true)
        .unwrap();

    shard.stop_gracefully().await;

    // Persist an applied_seq lagging the WAL head by well over one save interval, as left
    // behind by a run that restarted (uncounted synchronous replay) and then applied fewer
    // ops than the save interval before stopping.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    let low_applied_seq = total_ops - 2 * APPLIED_SEQ_SAVE_INTERVAL;
    applied_seq_handler
        .force_set_and_persist(low_applied_seq)
        .unwrap();

    // Ack the WAL up to its head, as the flush worker does after the segment flush above.
    // WAL indices: fake operation at 0, then one entry per upsert (1..=total_ops).
    {
        let wal_path = LocalShard::wal_path(collection_dir.path());
        let mut raw_wal: SerdeWal<String> =
            SerdeWal::new(&wal_path, (&config.wal_config).into()).unwrap();
        raw_wal.ack(total_ops).unwrap();
        assert!(
            raw_wal.first_index() > low_applied_seq + APPLIED_SEQ_SAVE_INTERVAL + 1,
            "test setup must put the WAL first_index past the applied_seq upper bound"
        );
    }

    // Shard load must clamp the replay target to the truncated prefix and succeed.
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        shared_storage_config,
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .expect("shard load must tolerate a WAL truncated past the applied_seq upper bound");

    // Wait for the update worker to drain the queued tail.
    let timeout = std::time::Duration::from_secs(2);
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(10);

    while shard.local_update_queue_info().await.length > 0 {
        assert!(
            start.elapsed() <= timeout,
            "Timeout waiting for update queue to empty"
        );
        tokio::time::sleep(poll_interval).await;
    }

    // Channel length reaching zero only means the last operation was received,
    // not that it finished applying; wait for the worker to go idle.
    shard.plunge_async().await.unwrap().await.unwrap();

    // All points are present: everything before the truncated prefix was durably flushed.
    let info = shard.info().await.unwrap();
    let points_count = info.points_count.unwrap_or(0);
    assert_eq!(
        points_count, total_ops as usize,
        "All {total_ops} points should be present after loading with a truncated WAL",
    );

    shard.stop_gracefully().await;
}

/// Test that verifies the WAL recovery process correctly loads pending updates into the update queue.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_with_smaller_queue_size() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config_with_prevent_unoptimized();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let mut shared_storage_config = SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    };

    // We need WAL length > applied_seq + 65 to trigger the queue loading path
    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(shared_storage_config.clone()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker to prevent automatic WAL truncation.
    shard.stop_flush_worker().await;

    // Insert all operations
    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    // Stop the shard without flush to preserve WAL.
    shard.stop_gracefully().await;

    // Use AppliedSeqHandler to read and manipulate the applied_seq file.
    // This simulates a scenario where applied_seq is lower than the actual WAL length.
    // We need to ensure: WAL first_index <= applied_seq < WAL last_index - 65
    // The WAL might be truncated, so it's important to be careful with the replaced value.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    eprintln!("Applied seq path: {:?}", applied_seq_handler.path());

    // Read the current applied_seq value
    let current_applied_seq = applied_seq_handler.op_num().unwrap_or(0);
    eprintln!("Current applied_seq: {current_applied_seq}");

    // Calculate the target low value:
    // - upper_bound = (total_ops - 100) + 64 = total_ops - 36
    // - At least 36 entries should go to update queue.
    // It's ok if they are applied already, segment will skip them.
    // We only need to ensure they are in the update queue.
    let low_applied_seq = total_ops.saturating_sub(100);

    // Only modify if the current value is too large
    if current_applied_seq > low_applied_seq {
        applied_seq_handler
            .force_set_and_persist(low_applied_seq)
            .unwrap();
        eprintln!(
            "Reduced applied_seq from {current_applied_seq} to {low_applied_seq}, total_ops: {total_ops}"
        );
    } else {
        eprintln!(
            "Applied_seq {current_applied_seq} is already <= target {low_applied_seq}, total_ops: {total_ops}"
        );
    }

    // Set smaller queue size to force loading into the queue in batches
    shared_storage_config.update_queue_size = 5;

    // Reload the shard
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(shared_storage_config),
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    // Wait for update worker to process all queued operations with a timeout
    let timeout = std::time::Duration::from_secs(2);
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(10);

    while shard.local_update_queue_info().await.length > 0 {
        assert!(
            start.elapsed() <= timeout,
            "Timeout waiting for update queue to empty"
        );
        tokio::time::sleep(poll_interval).await;
    }

    // Channel length reaching zero only means the last operation was received,
    // not that it finished applying; wait for the worker to go idle.
    shard.plunge_async().await.unwrap().await.unwrap();

    // Verify all points are present after processing
    let info = shard.info().await.unwrap();
    let points_count = info.points_count.unwrap_or(0);
    assert_eq!(
        points_count, total_ops as usize,
        "All {total_ops} points should be present after WAL replay and update queue processing",
    );

    shard.stop_gracefully().await;
}

/// Filter-resolving operations must be rewritten to id-based operations
/// before they are written to the WAL, so WAL replay applies exactly the same
/// point set as the original run (issue #9575).
#[tokio::test(flavor = "multi_thread")]
async fn test_filter_ops_resolved_to_ids_in_wal() {
    let _scope = ambient::async_test_guard();
    use ahash::AHashSet;
    use segment::types::{Condition, Filter};
    use shard::operations::point_ops::{ConditionalInsertOperationInternal, UpdateMode};
    use shard::operations::{ClockTag, OperationWithClockTag};

    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    // This test inspects live WAL contents after applied updates. The default
    // fixture uses `flush_interval_sec = 0`, so the flush worker can ack and
    // truncate earlier records before we read them (issue #10423).
    let mut config = create_collection_config();
    config.optimizer_config.flush_interval_sec = 3600;
    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();

    // Points 1..=5
    shard
        .update(upsert_operation().into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // A conditional insert-only upsert touching an existing point (1) and a
    // new point (6): only the new point may reach the WAL.
    let conditional = CollectionUpdateOperations::PointOperation(
        PointOperations::UpsertPointsConditional(ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructInternal::from(vec![9.0, 9.0, 9.0, 9.0]).into(),
                    payload: None,
                },
                PointStructPersisted {
                    id: 6.into(),
                    vector: VectorStructInternal::from(vec![6.0, 6.0, 6.0, 6.0]).into(),
                    payload: None,
                },
            ]),
            condition: filter_single_id(1),
            update_mode: Some(UpdateMode::InsertOnly),
        }),
    );
    shard
        .update(conditional.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // Delete-by-filter matching points 2 and 3, submitted with a clock tag:
    // the rewritten record must reuse it (one tag covers exactly one record,
    // and WAL-delta recovery relies on the tag surviving the rewrite).
    let delete_clock_tag = ClockTag::new_with_token(1, 0, 1, 42);
    let delete_by_filter = CollectionUpdateOperations::PointOperation(
        PointOperations::DeletePointsByFilter(Filter::new_must(Condition::HasId(
            AHashSet::from([2.into(), 3.into()]).into(),
        ))),
    );
    shard
        .update(
            OperationWithClockTag::new(delete_by_filter, Some(delete_clock_tag)),
            WaitUntil::Visible,
            None,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // The WAL must contain only id-based operations: the conditional upsert
    // reduced to the surviving point, the filter delete to the matched ids.
    let wal_records = shard.read_all_wal_operations().await;
    let mut saw_resolved_upsert = false;
    let mut saw_resolved_delete = false;
    for (_op_num, record) in &wal_records {
        assert!(
            !shard::resolve::is_filter_resolving(&record.operation),
            "filter-resolving operation reached the WAL: {:?}",
            record.operation,
        );
        if let CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(op)) =
            &record.operation
            && op.point_ids() == vec![6.into()]
        {
            saw_resolved_upsert = true;
        }
        if let CollectionUpdateOperations::PointOperation(PointOperations::DeletePoints { ids }) =
            &record.operation
            && *ids == vec![2.into(), 3.into()]
        {
            saw_resolved_delete = true;
            assert_eq!(
                record.clock_tag,
                Some(delete_clock_tag),
                "rewritten record must reuse the incoming operation's clock tag",
            );
        }
    }
    assert!(
        saw_resolved_upsert,
        "conditional upsert was not rewritten to a plain upsert of the new point: {wal_records:?}",
    );
    assert!(
        saw_resolved_delete,
        "delete-by-filter was not rewritten to a delete of the matched ids: {wal_records:?}",
    );

    shard.stop_gracefully().await;

    // Reload: replay applies the recorded ids; state must match the original run.
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let request = Arc::new(PointRequestInternal {
        ids: (1..=6u64).map(Into::into).collect(),
        with_payload: None,
        with_vector: WithVector::Bool(false),
    });
    let retrieved = shard
        .retrieve(
            request,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &current_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let present: Vec<_> = retrieved.iter().map(|record| record.id).collect();
    assert_eq!(
        present,
        vec![1.into(), 4.into(), 5.into(), 6.into()],
        "replayed state diverged from the original run",
    );

    shard.stop_gracefully().await;
}

/// A WAL written before filter operations were resolved at submit time may
/// still contain filter-carrying records after an upgrade. The by-filter
/// apply paths are kept so such records replay one final time with the old
/// apply semantics.
#[tokio::test(flavor = "multi_thread")]
async fn test_old_wal_filter_op_replays_with_apply_semantics() {
    let _scope = ambient::async_test_guard();
    use ahash::AHashSet;
    use segment::types::{Condition, Filter};
    use shard::operations::OperationWithClockTag;

    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();
    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();

    // Points 1..=5, applied in this run.
    shard
        .update(upsert_operation().into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    // Emulate an old-version WAL: append a raw DeletePointsByFilter record
    // directly, bypassing submit-time resolution. It is never applied in
    // this run, like a filter op fsynced right before a crash on the old
    // version.
    let delete_by_filter = CollectionUpdateOperations::PointOperation(
        PointOperations::DeletePointsByFilter(Filter::new_must(Condition::HasId(
            AHashSet::from([2.into(), 3.into()]).into(),
        ))),
    );
    shard
        .append_raw_wal_operation(&OperationWithClockTag::new(delete_by_filter, None))
        .await;

    // The WAL genuinely contains an unresolved filter record.
    let wal_records = shard.read_all_wal_operations().await;
    assert!(
        wal_records
            .iter()
            .any(|(_, record)| shard::resolve::is_filter_resolving(&record.operation)),
        "old-style filter record missing from the WAL: {wal_records:?}",
    );

    shard.stop_gracefully().await;

    // Reload: replay must apply the filter record through the kept by-filter
    // apply path.
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    // Barrier: replayed records past the synchronous window are enqueued to
    // the update worker; a wait-visible no-op serializes behind them.
    let barrier = CollectionUpdateOperations::PointOperation(PointOperations::DeletePoints {
        ids: vec![999.into()],
    });
    shard
        .update(barrier.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let request = Arc::new(PointRequestInternal {
        ids: (1..=5u64).map(Into::into).collect(),
        with_payload: None,
        with_vector: WithVector::Bool(false),
    });
    let retrieved = shard
        .retrieve(
            request,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &current_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();

    let present: Vec<_> = retrieved.iter().map(|record| record.id).collect();
    assert_eq!(
        present,
        vec![1.into(), 4.into(), 5.into()],
        "old-style filter record was not replayed with the by-filter apply semantics",
    );

    shard.stop_gracefully().await;
}

/// Shared driver for the bad-op WAL-replay reproducers: apply `valid_op`
/// (point 1) and `bad_op` (point 2, must be rejected), then reload the shard
/// so both ops replay from the WAL. `submit_update` writes to the WAL *before*
/// applying, so the bad op survives its own failed apply — recovery must skip
/// it and complete (a replay-aborting `ServiceError` fails this reload on
/// every start: a crash loop), and only the valid point may survive.
///
/// Returns the bad op's rejection error for extra assertions.
async fn assert_bad_op_skipped_on_wal_replay(
    config: CollectionConfigInternal,
    valid_op: CollectionUpdateOperations,
    bad_op: CollectionUpdateOperations,
) -> CollectionError {
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    let ctx = AmbientContext::new();

    shard
        .update(valid_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect("valid op should succeed");

    let err = shard
        .update(bad_op.into(), WaitUntil::Visible, None)
        .measured(AmbientContext::clone(&ctx))
        .await
        .expect_err("bad op must be rejected");

    shard.stop_gracefully().await;

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        true,
        PersistedProxyChanges::Replay,
        update_runtime,
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .expect("shard must recover: the bad op is skipped, not crash-looped");

    let request = Arc::new(PointRequestInternal {
        ids: vec![1.into(), 2.into()],
        with_payload: None,
        with_vector: WithVector::Bool(false),
    });
    let retrieved = shard
        .retrieve(
            request,
            &WithPayload::from(false),
            &WithVector::Bool(false),
            &current_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(ctx)
        .await
        .unwrap();

    let present: Vec<_> = retrieved.iter().map(|record| record.id).collect();
    assert_eq!(
        present,
        vec![1.into()],
        "only the valid point should survive; the bad op must be skipped on replay",
    );

    shard.stop_gracefully().await;

    err
}

#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_raw_upsert_is_skipped_on_wal_replay() {
    let _scope = ambient::async_test_guard();
    let raw_upsert = |id: u64, bytes: Vec<u8>| {
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsRaw(vec![
            PointStructRawPersisted {
                id: id.into(),
                vectors: std::iter::once((DEFAULT_VECTOR_NAME.to_owned(), bytes)).collect(),
                payload: None,
                payload_raw: None,
            },
        ]))
    };

    // A dim-4 dense f32 vector is exactly 16 storage-native bytes; 12 bytes
    // (3 floats) is a dimension mismatch the storage must reject.
    let good_bytes: Vec<u8> = [1.0f32, 2.0, 3.0, 4.0]
        .iter()
        .flat_map(|f| f.to_ne_bytes())
        .collect();
    let bad_bytes: Vec<u8> = [1.0f32, 2.0, 3.0]
        .iter()
        .flat_map(|f| f.to_ne_bytes())
        .collect();

    // Single dense vector, dim 4, Distance::Dot (no cosine preprocessing, so
    // the storage-native form is just the packed f32 bytes).
    let err = assert_bad_op_skipped_on_wal_replay(
        create_collection_config(),
        raw_upsert(1, good_bytes),
        raw_upsert(2, bad_bytes),
    )
    .await;

    // The apply must fail as a user error (`BadInput`), not a `ServiceError` —
    // that is exactly what makes replay skip it.
    assert!(
        matches!(err, CollectionError::BadInput { .. }),
        "malformed raw blob must be a BadInput user error (skipped on replay), got {err:?}",
    );
}

/// Payload counterpart of [`test_malformed_raw_upsert_is_skipped_on_wal_replay`]: a blob
/// reaches the WAL unparsed, so a bad one is only found on apply and must be skipped.
#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_raw_payload_upsert_is_skipped_on_wal_replay() {
    let _scope = ambient::async_test_guard();
    let vector_bytes: Vec<u8> = [1.0f32, 2.0, 3.0, 4.0]
        .iter()
        .flat_map(|f| f.to_ne_bytes())
        .collect();

    let raw_upsert = |id: u64, payload_bytes: &[u8]| {
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsRaw(vec![
            PointStructRawPersisted {
                id: PointIdType::from(id),
                vectors: std::iter::once((DEFAULT_VECTOR_NAME.to_owned(), vector_bytes.clone()))
                    .collect(),
                payload: None,
                payload_raw: Some(RawPayload::from_storage_bytes(payload_bytes.to_vec())),
            },
        ]))
    };

    let err = assert_bad_op_skipped_on_wal_replay(
        create_collection_config(),
        raw_upsert(1, br#"{"city": "Berlin"}"#),
        raw_upsert(2, b"not json"),
    )
    .await;

    assert!(
        matches!(err, CollectionError::BadInput { .. }),
        "malformed payload blob must be a BadInput user error (skipped on replay), got {err:?}",
    );
}

/// Sparse counterpart of [`test_malformed_raw_upsert_is_skipped_on_wal_replay`]:
/// a raw sparse blob that doesn't decode as a stored sparse vector.
#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_sparse_raw_upsert_is_skipped_on_wal_replay() {
    let _scope = ambient::async_test_guard();
    let sparse_name = "sparse";

    // Sparse-only collection: one sparse vector, default index parameters.
    let mut config = create_collection_config();
    config.params = CollectionParams {
        sparse_vectors: Some(BTreeMap::from([(
            sparse_name.to_owned(),
            SparseVectorParams {
                index: None,
                modifier: None,
            },
        )])),
        ..CollectionParams::empty()
    };

    // A valid sparse point via the plain upsert path.
    let valid_upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(vec![PointStructPersisted {
            id: 1.into(),
            vector: VectorStructPersisted::Named(HashMap::from([(
                sparse_name.to_owned(),
                VectorPersisted::Sparse(
                    SparseVector::new(vec![0, 2, 5], vec![0.5, 0.7, 0.9]).unwrap(),
                ),
            )])),
            payload: None,
        }]),
    ));

    // A raw upsert whose blob is not a decodable stored sparse vector.
    let malformed_raw_upsert =
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsRaw(vec![
            PointStructRawPersisted {
                id: 2.into(),
                vectors: std::iter::once((sparse_name.to_owned(), vec![0_u8, 1, 2])).collect(),
                payload: None,
                payload_raw: None,
            },
        ]));

    assert_bad_op_skipped_on_wal_replay(config, valid_upsert, malformed_raw_upsert).await;
}

/// Multivector counterpart of [`test_malformed_raw_upsert_is_skipped_on_wal_replay`]:
/// a raw blob that is not a whole number of TurboQuant records. Only the apply
/// path rejects it, after the WAL write.
#[tokio::test(flavor = "multi_thread")]
async fn test_malformed_multivector_raw_upsert_is_skipped_on_wal_replay() {
    let _scope = ambient::async_test_guard();
    const DIM: usize = 128;

    // Single multivector with TurboQuant (Turbo4) storage.
    let mut vector_params = VectorParamsBuilder::new(DIM as u64, Distance::Dot)
        .with_datatype(Datatype::Turbo4)
        .build();
    vector_params.multivector_config = Some(MultiVectorConfig::default());

    let mut config = create_collection_config();
    config.params = CollectionParams {
        vectors: VectorsConfig::Single(vector_params),
        ..CollectionParams::empty()
    };

    // A valid multivector point via the plain upsert path.
    let valid_upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(vec![PointStructPersisted {
            id: 1.into(),
            vector: VectorStructPersisted::MultiDense(vec![vec![1.0; DIM]; 2]),
            payload: None,
        }]),
    ));

    // A quantized record of a dim-128 subvector is at least 64 bytes, so three
    // bytes are never a whole number of them.
    let malformed_raw_upsert =
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsRaw(vec![
            PointStructRawPersisted {
                id: 2.into(),
                vectors: std::iter::once((DEFAULT_VECTOR_NAME.to_owned(), vec![0_u8, 1, 2]))
                    .collect(),
                payload: None,
                payload_raw: None,
            },
        ]));

    assert_bad_op_skipped_on_wal_replay(config, valid_upsert, malformed_raw_upsert).await;
}

/// End-to-end crash recovery through the persisted pending changes of proxy segments.
///
/// A delete buffered in a proxy segment used to hold back acknowledging the WAL: the buffer was
/// in memory only, so the delete had to stay replayable. With the pending changes log the flush
/// persists the buffer, the WAL is acknowledged past the delete, and a restart recovers the
/// delete from the log instead of the WAL.
///
/// This simulates the crash: buffer a delete in proxies, flush, acknowledge the WAL up to the
/// flushed version, then drop the shard without ever propagating the proxies. On load the delete
/// must come back through pending changes recovery — the WAL no longer holds it.
#[tokio::test(flavor = "multi_thread")]
async fn test_proxy_pending_changes_crash_recovery() {
    let _scope = ambient::async_test_guard();
    use shard::proxy_segment::UnsyncedProxySegment;

    init_test_feature_flags();

    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();
    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Keep flushing and WAL acknowledging under the test's control
    shard.stop_flush_worker().await;

    let ctx = AmbientContext::new();

    // Insert points; WAL indices: fake operation at 0, then one entry per upsert (1..=total)
    let total_points = 10u64;
    for i in 0..total_points {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::clone(&ctx))
            .await
            .unwrap();
    }

    // Wrap every segment in a proxy, as the optimizer and snapshots do
    {
        let segments = shard.segments();
        let segments_read = segments.upgradable_read();
        let segment_ids = segments_read.segment_ids();
        let mut proxies = Vec::new();
        for segment_id in segment_ids {
            let locked_segment = segments_read.get(segment_id).unwrap().clone();
            proxies.push((
                segment_id,
                UnsyncedProxySegment::new(locked_segment).unwrap(),
            ));
        }
        let mut segments_write = parking_lot::RwLockUpgradableReadGuard::upgrade(segments_read);
        for (segment_id, proxy) in proxies {
            segments_write
                .replace(segment_id, proxy.finalize())
                .unwrap();
        }
    }

    // Delete two points; all segments are proxies, so the deletes are only buffered in memory.
    // The second delete exists because the WAL acknowledge never passes the very last entry, so
    // the last operation is always replayed; the delete under test must not be the last one for
    // this test to prove it is recovered from the pending changes log rather than the WAL.
    let delete_op_num = total_points + 1;
    for point_id in [3, 5] {
        shard
            .update(
                delete_point_operation(point_id).into(),
                WaitUntil::Visible,
                None,
            )
            .measured(AmbientContext::clone(&ctx))
            .await
            .unwrap();
    }

    // Flushing persists the buffered deletes into the pending changes logs, so the full version
    // including the deletes can be acknowledged in the WAL
    let flushed_version = shard
        .segments()
        .read()
        .flush_all(FlushMode::Sync, true)
        .unwrap();
    assert_eq!(
        flushed_version,
        delete_op_num + 1,
        "proxy segments must not hold back the WAL acknowledge once flushed",
    );

    // A pending changes log must exist in at least one segment directory
    let has_pending_changes_log = |segments_path: &std::path::Path| {
        fs_err::read_dir(segments_path)
            .unwrap()
            .flatten()
            .filter(|entry| entry.path().is_dir())
            .any(|entry| {
                !segment::pending_changes::list_pending_changes_log_files(&entry.path()).is_empty()
            })
    };
    let segments_path = LocalShard::segments_path(collection_dir.path());
    assert!(has_pending_changes_log(&segments_path));

    // "Crash": stop the shard while the proxies still hold the delete; they are never
    // propagated into their wrapped segments
    shard.stop_gracefully().await;

    // Acknowledge the WAL up to the flushed version, as the flush worker does
    {
        let wal_path = LocalShard::wal_path(collection_dir.path());
        let mut raw_wal: SerdeWal<String> =
            SerdeWal::new(&wal_path, (&config.wal_config).into()).unwrap();
        raw_wal.ack(flushed_version).unwrap();
        assert!(
            raw_wal.first_index() > delete_op_num,
            "test setup must acknowledge the WAL past the first delete operation",
        );
    }

    // Loading while ignoring persisted proxy changes, as partial snapshot recovery does, must
    // leave the segments and the logs untouched: the first delete is not replayed (and no longer
    // in the WAL), only the second one comes back through the always replayed last WAL entry
    let shard = LocalShard::load(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        false,
        PersistedProxyChanges::Ignore,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();
    let points_count = shard.info().await.unwrap().points_count.unwrap_or(0);
    assert_eq!(
        points_count as u64,
        total_points - 1,
        "ignored persisted proxy changes must not be replayed",
    );
    assert!(
        has_pending_changes_log(&segments_path),
        "ignored pending changes logs must stay in place",
    );
    shard.stop_gracefully().await;

    // "Restart": the delete is not in the WAL anymore, it must be recovered from the pending
    // changes logs
    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let retrieved = shard
        .retrieve(
            Arc::new(PointRequestInternal {
                ids: (0..total_points).map(PointIdType::from).collect(),
                with_payload: None,
                with_vector: WithVector::Bool(false),
            }),
            &WithPayload::default(),
            &WithVector::Bool(false),
            &current_runtime,
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::clone(&ctx))
        .await
        .unwrap();
    let retrieved_ids: Vec<_> = retrieved.iter().map(|point| point.id).collect();
    assert!(
        !retrieved_ids.contains(&3.into()),
        "deleted point must stay deleted after restart: {retrieved_ids:?}",
    );
    assert!(!retrieved_ids.contains(&5.into()));
    assert_eq!(retrieved_ids.len() as u64, total_points - 2);

    // Recovery replayed and removed the pending changes logs
    assert!(!has_pending_changes_log(&segments_path));
}

/// Load a shard whose WAL ends with a `CreateIndex` on `location` that was never applied, as
/// after a node died while building that index. Building indexes from the payload index schema
/// on segment load is off, so only WAL replay can create the index.
///
/// Returns whether the shard has the index after the load.
async fn has_index_after_replaying_unapplied_create_index(field_in_schema: bool) -> bool {
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        Arc::new(Default::default()),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    shard
        .update(upsert_operation().into(), WaitUntil::Visible, None)
        .measured(AmbientContext::new())
        .await
        .unwrap();

    shard.stop_gracefully().await;

    // Write the `CreateIndex` to the WAL without applying it
    {
        let wal_path = LocalShard::wal_path(collection_dir.path());
        let mut wal: SerdeWal<OperationWithClockTag> =
            SerdeWal::new(&wal_path, (&config.wal_config).into()).unwrap();
        let operation = OperationWithClockTag::from(create_payload_index_operation());
        wal.write(&WalRawRecord::new(&operation).unwrap()).unwrap();
    }

    if field_in_schema {
        payload_index_schema
            .write(|schema| {
                schema.schema.insert(
                    "location".parse().unwrap(),
                    PayloadFieldSchema::FieldType(PayloadSchemaType::Geo),
                );
            })
            .unwrap();
    }

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        Arc::new(Default::default()),
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime,
        current_runtime,
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    let has_index = shard
        .info()
        .await
        .unwrap()
        .payload_schema
        .contains_key(&"location".parse().unwrap());

    shard.stop_gracefully().await;

    has_index
}

/// A replayed `CreateIndex` for a field in the payload index schema builds the index.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_creates_index_in_schema() {
    let _scope = ambient::async_test_guard();
    assert!(
        has_index_after_replaying_unapplied_create_index(true).await,
        "replaying a CreateIndex for a field in the schema must build the index",
    );
}

/// A replayed `CreateIndex` for a field that is no longer in the payload index schema is
/// skipped. Dropping an index in recovery mode only removes it from the schema, and building it
/// again on every start keeps a node that runs out of memory on the build in a crash loop.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_replay_skips_create_index_not_in_schema() {
    let _scope = ambient::async_test_guard();
    assert!(
        !has_index_after_replaying_unapplied_create_index(false).await,
        "replaying a CreateIndex for a field not in the schema must not build the index",
    );
}

/// Like `test_wal_replay_skips_create_index_not_in_schema`, but the `CreateIndex` lands in the
/// WAL tail that `load_from_wal` hands to the update worker under `prevent_unoptimized`. The
/// worker must skip it too.
#[tokio::test(flavor = "multi_thread")]
async fn test_wal_tail_skips_create_index_not_in_schema() {
    let _scope = ambient::async_test_guard();
    let _ = env_logger::builder().is_test(true).try_init();
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();

    let config = create_collection_config_with_prevent_unoptimized();

    let collection_name = "test".to_string();

    let update_runtime = Handle::current();
    let current_runtime: AdaptiveSearchHandle = AdaptiveSearchHandle::current_for_tests();

    let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
    let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
    let payload_index_schema =
        Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

    let shared_storage_config = Arc::new(SharedStorageConfig {
        update_queue_size: 10_000,
        ..Default::default()
    });

    // We need WAL length > applied_seq + 65 to trigger the queue loading path
    let total_ops = 500u64;

    let shard = LocalShard::build(
        0,
        collection_name.clone(),
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        shared_storage_config.clone(),
        payload_index_schema.clone(),
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
        config.optimizer_config.clone(),
    )
    .await
    .unwrap();

    // Stop flush worker to prevent automatic WAL truncation.
    shard.stop_flush_worker().await;

    for i in 0..total_ops {
        let point = PointStructPersisted {
            id: i.into(),
            vector: VectorStructInternal::from(vec![1.0, 2.0, 3.0, 4.0]).into(),
            payload: None,
        };
        let op = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![point]),
        ));
        shard
            .update(op.into(), WaitUntil::Visible, None)
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    shard.stop_gracefully().await;

    // Lower applied_seq (as in `test_wal_replay_loads_pending_to_queue`) so the last entries are
    // deferred to the update queue instead of replayed synchronously.
    let applied_seq_handler = AppliedSeqHandler::load_or_init(collection_dir.path(), total_ops);
    let current_applied_seq = applied_seq_handler.op_num().unwrap_or(0);
    let low_applied_seq = total_ops.saturating_sub(100);
    if current_applied_seq > low_applied_seq {
        applied_seq_handler
            .force_set_and_persist(low_applied_seq)
            .unwrap();
    }

    // Write the `CreateIndex` to the end of the WAL without applying it. The field is not in the
    // payload index schema.
    {
        let wal_path = LocalShard::wal_path(collection_dir.path());
        let mut wal: SerdeWal<OperationWithClockTag> =
            SerdeWal::new(&wal_path, (&config.wal_config).into()).unwrap();
        let operation = OperationWithClockTag::from(create_payload_index_operation());
        wal.write(&WalRawRecord::new(&operation).unwrap()).unwrap();
    }

    let shard = LocalShard::load(
        0,
        collection_name,
        collection_dir.path(),
        Arc::new(RwLock::new(config.clone())),
        config.optimizer_config.clone(),
        shared_storage_config,
        payload_index_schema,
        false,
        PersistedProxyChanges::Replay,
        update_runtime.clone(),
        current_runtime.clone(),
        ResourceBudget::default(),
    )
    .await
    .unwrap();

    assert!(
        shard.local_update_queue_info().await.length > 0,
        "update queue should have pending operations after WAL replay",
    );

    let timeout = std::time::Duration::from_secs(2);
    let start = std::time::Instant::now();
    let poll_interval = std::time::Duration::from_millis(10);

    while shard.local_update_queue_info().await.length > 0 {
        assert!(
            start.elapsed() <= timeout,
            "Timeout waiting for update queue to empty"
        );
        tokio::time::sleep(poll_interval).await;
    }

    // Channel length reaching zero only means the last operation was received,
    // not that it finished applying; wait for the worker to go idle.
    shard.plunge_async().await.unwrap().await.unwrap();

    let info = shard.info().await.unwrap();
    assert_eq!(info.points_count.unwrap_or(0), total_ops as usize);
    assert!(
        !info
            .payload_schema
            .contains_key(&"location".parse().unwrap()),
        "the update worker must not build an index for a field not in the schema",
    );

    shard.stop_gracefully().await;
}
