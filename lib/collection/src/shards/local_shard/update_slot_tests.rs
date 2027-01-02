//! Updates waiting for a full update queue must not block updates by filter, and updates by filter
//! must stay consistent with them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::DeferredBehavior;
use futures::future::join_all;
use futures::poll;
use segment::data_types::vectors::VectorStructInternal;
use segment::payload_json;
use segment::types::{
    Condition, FieldCondition, Filter, HasIdCondition, Match, Payload, PointIdType, ValueVariants,
    WithPayload, WithVector,
};
use shard::operations::CollectionUpdateOperations;
use shard::operations::payload_ops::{PayloadOps, SetPayloadOp};
use shard::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted,
};
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::{RwLock, mpsc};

use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::{CollectionResult, PointRequestInternal};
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
    upsert_with_payload(id, None)
}

fn upsert_with_payload(id: u64, payload: Option<Payload>) -> CollectionUpdateOperations {
    CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(vec![PointStructPersisted {
            id: id.into(),
            vector: VectorStructInternal::from(vec![1.0, 0.0, 0.5, 0.25]).into(),
            payload,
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
    update_and_wait(shard, operation, WaitUntil::Visible).await
}

async fn update_and_wait(
    shard: &LocalShard,
    operation: CollectionUpdateOperations,
    wait: WaitUntil,
) -> CollectionResult<()> {
    async {
        let outcome = shard
            .submit_update(operation.into(), wait, FilterUpdateLimitCheck::Skip)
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

const STATE: &str = "state";
const NEW: &str = "new";
const PROCESSED: &str = "processed";

fn has_state(state: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        STATE.parse().unwrap(),
        Match::new_value(ValueVariants::String(state.into())),
    )))
}

/// Upsert a point that [`process_new`] matches. The version tells apart upserts of the same point.
fn upsert_new(id: u64, version: u64) -> CollectionUpdateOperations {
    upsert_with_payload(id, Some(payload_json! {STATE: NEW, "version": version}))
}

/// Matches upserted points
fn process_new() -> CollectionUpdateOperations {
    CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
        payload: payload_json! {STATE: PROCESSED},
        points: None,
        filter: Some(has_state(NEW)),
        key: None,
    }))
}

/// Matches what [`process_new`] updated, unless the point was upserted again
fn delete_processed() -> CollectionUpdateOperations {
    CollectionUpdateOperations::PointOperation(PointOperations::DeletePointsByFilter(has_state(
        PROCESSED,
    )))
}

/// Applies WAL records to a map of points, independently of the shard.
///
/// Updates by filter are in the WAL with the points they were resolved to, so the final state alone
/// can't show that a filter missed a point. Check the points of each one against the state at its
/// position in the WAL.
#[derive(Default)]
struct WalModel {
    points: BTreeMap<PointIdType, Payload>,
    /// Versions of the points that updates by filter changed the state of
    processed_versions: Vec<u64>,
    deleted: usize,
}

impl WalModel {
    #[expect(clippy::wildcard_enum_match_arm, reason = "test code")]
    fn apply(&mut self, op_num: u64, operation: CollectionUpdateOperations) {
        match operation {
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
                PointInsertOperationsInternal::PointsList(points),
            )) => {
                for point in points {
                    self.points.insert(point.id, point.payload.unwrap());
                }
            }
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(operation)) => {
                assert_eq!(operation.filter, None, "filter in the WAL, record {op_num}");
                let ids = operation.points.unwrap();
                assert_eq!(ids, self.ids_with_state(NEW), "record {op_num}");
                for id in ids {
                    let payload = self.points.get_mut(&id).unwrap();
                    payload.merge(&operation.payload);
                    let version = payload.0["version"].as_u64().unwrap();
                    self.processed_versions.push(version);
                }
            }
            CollectionUpdateOperations::PointOperation(PointOperations::DeletePoints { ids }) => {
                assert_eq!(ids, self.ids_with_state(PROCESSED), "record {op_num}");
                self.deleted += ids.len();
                for id in ids {
                    self.points.remove(&id);
                }
            }
            operation => panic!("unexpected operation in the WAL, record {op_num}: {operation:?}"),
        }
    }

    /// Sorted, like the points of a resolved operation
    fn ids_with_state(&self, state: &str) -> Vec<PointIdType> {
        self.points
            .iter()
            .filter(|(_, payload)| payload.0[STATE] == state)
            .map(|(id, _)| *id)
            .collect()
    }
}

/// With a full queue, an update by filter can overtake upserts that wait for a slot. It must still
/// match exactly the points written by the operations before it in the WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updates_by_filter_are_consistent_with_concurrent_upserts() {
    const WRITERS: u64 = 8;
    const UPSERTS_PER_WRITER: u64 = 32;
    const FILTER_TASKS: u64 = 2;
    const ROUNDS_PER_FILTER_TASK: u64 = 8;
    /// Less than upserts, so that points are upserted again after they are processed or deleted
    const POINTS: u64 = 24;
    /// Concurrent upserts don't touch this one
    const SEED_POINT: u64 = POINTS;
    /// Versions of concurrent upserts start from 1
    const SEED_VERSION: u64 = 0;
    const STALL: Duration = Duration::from_millis(2);

    // An update by filter drains the queue and then takes one slot. With a second one, upserts can
    // get in between updates by filter, and a slot held by an upsert doesn't block the drain.
    let (shard, _dir) = fixture(2).await;
    // Flushes truncate the WAL
    shard.stop_flush_worker().await;
    // A new shard can already have a record that creates nothing
    let initial_records = shard.read_all_wal_operations().await.len();
    let shard = Arc::new(shard);

    // Block the update worker, then fill the queue: the worker takes the first operation
    let mut worker_block = shard.update_operation_lock.clone().read_owned().await;
    for id in [SEED_POINT, 0, 1] {
        update_and_wait(&shard, upsert_new(id, SEED_VERSION), WaitUntil::Wal)
            .await
            .unwrap();
    }
    wait_until("the queue is full", || {
        shard.update_sender.load().capacity() == 0
    })
    .await;

    // Don't wait for operations to be applied, so that updates by filter find unapplied ones
    let writers = (0..WRITERS).map(|writer| {
        let shard = shard.clone();
        tokio::spawn(async move {
            for i in 0..UPSERTS_PER_WRITER {
                let n = i * WRITERS + writer;
                let operation = upsert_new(n % POINTS, SEED_VERSION + 1 + n);
                update_and_wait(&shard, operation, WaitUntil::Wal)
                    .await
                    .unwrap();
            }
        })
    });
    let filter_tasks = (0..FILTER_TASKS).map(|_| {
        let shard = shard.clone();
        tokio::spawn(async move {
            for _ in 0..ROUNDS_PER_FILTER_TASK {
                for operation in [process_new(), delete_processed()] {
                    update_and_wait(&shard, operation, WaitUntil::Wal)
                        .await
                        .unwrap();
                }
            }
        })
    });
    let tasks: Vec<_> = writers.chain(filter_tasks).collect();

    // Upserts can't be submitted, so only an update by filter can keep holding the lock
    wait_until("an update by filter gets the update lock", || {
        shard.update_lock.try_read().is_err()
    })
    .await;

    // Alternate between two stalls until all tasks are done
    let stalls = async {
        loop {
            // Nothing is appended to the WAL, but the worker frees slots. An upsert that gets a slot
            // without the lock would be appended after a filter is resolved without it.
            let wal_block = shard.wal.wal.lock().await;
            drop(worker_block);
            tokio::time::sleep(STALL).await;
            drop(wal_block);

            // The worker frees no slots, so the queue fills up
            worker_block = shard.update_operation_lock.clone().read_owned().await;
            tokio::time::sleep(STALL).await;
        }
    };
    let results = tokio::time::timeout(TIMEOUT, async {
        tokio::select! {
            results = join_all(tasks) => results,
            () = stalls => unreachable!(),
        }
    })
    .await
    .expect("updates must complete");
    for result in results {
        result.unwrap();
    }

    // Everything is applied once the last operation is
    update(&shard, upsert_new(0, u64::MAX)).await.unwrap();

    let records = shard.read_all_wal_operations().await;
    let submitted =
        3 + WRITERS * UPSERTS_PER_WRITER + FILTER_TASKS * ROUNDS_PER_FILTER_TASK * 2 + 1;
    assert_eq!((records.len() - initial_records) as u64, submitted);
    let mut model = WalModel::default();
    for (op_num, record) in records {
        model.apply(op_num, record.operation);
    }

    // Otherwise the test checks nothing
    assert!(
        model.processed_versions.iter().any(|v| *v > SEED_VERSION),
        "updates by filter must match points of concurrent upserts",
    );
    assert!(model.deleted > 0);

    assert_eq!(payloads(&shard, 0..=SEED_POINT).await, model.points);

    Arc::into_inner(shard).unwrap().stop_gracefully().await;
}

async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(TIMEOUT, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

async fn payloads(
    shard: &LocalShard,
    ids: impl IntoIterator<Item = u64>,
) -> BTreeMap<PointIdType, Payload> {
    let request = PointRequestInternal {
        ids: ids.into_iter().map(PointIdType::from).collect(),
        with_payload: None,
        with_vector: WithVector::Bool(false),
    };
    shard
        .retrieve(
            Arc::new(request),
            &WithPayload::from(true),
            &WithVector::Bool(false),
            &AdaptiveSearchHandle::current_for_tests(),
            None,
            DeferredBehavior::VisibleOnly,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap()
        .into_iter()
        .map(|record| (record.id, record.payload.unwrap()))
        .collect()
}
