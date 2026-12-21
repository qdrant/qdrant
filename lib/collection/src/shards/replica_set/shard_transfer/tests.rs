use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use api::grpc::qdrant as grpc;
use api::grpc::qdrant::points_internal_server::{PointsInternal, PointsInternalServer};
use api::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};
use api::grpc::update_operation::Update;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use common::save_on_disk::SaveOnDisk;
use common::types::DeferredBehavior;
use rstest::rstest;
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::types::{Condition, Distance, FieldCondition, Filter};
use tempfile::{Builder, TempDir};
use tokio::runtime::Handle;
use tokio::sync::RwLock;
use tokio_util::task::AbortOnDropHandle;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::*;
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
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_trait::WaitUntil;
use crate::wal_delta::LockedWal;

const TEST_COLLECTION_ID: &str = "test_collection";
const TEST_SHARD_ID: ShardId = 1;
const TEST_PEER_ID: PeerId = 1;
const TEST_REMOTE_PEER_ID: PeerId = 2;

/// How long to let queue proxification run before cancelling it. It must be blocked on the WAL
/// lock by then.
const CANCEL_AFTER: Duration = Duration::from_millis(100);

/// Cancelling queue proxification while it waits for the WAL lock must keep the local shard.
///
/// Before the fix, the local shard was taken out of the replica set before waiting for the WAL
/// lock, so cancelling at that point dropped it and left the replica set without a local shard.
#[rstest]
#[case::latest_version(false)]
#[case::from_version(true)]
#[tokio::test]
async fn test_cancel_queue_proxify_local_keeps_local_shard(#[case] with_version: bool) {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = new_shard_replica_set(&collection_dir).await;

    upsert_point(&replica_set, 1).await;

    let from_version = if with_version {
        let version = replica_set.wal_version().await.unwrap();
        assert!(version.is_some(), "WAL must have an operation");
        version
    } else {
        None
    };

    // Hold the WAL lock, so queue proxification has to wait for it
    let wal = local_wal(&replica_set).await;
    let wal_lock = wal.lock().await;

    // Cancel queue proxification while it waits for the WAL lock
    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
    let result = tokio::time::timeout(
        CANCEL_AFTER,
        replica_set.queue_proxify_local(remote_shard(), from_version, progress.clone()),
    )
    .await;
    assert!(result.is_err(), "queue proxify must wait for the WAL lock");

    drop(wal_lock);

    assert!(
        matches!(*replica_set.local.read().await, Some(Shard::Local(_))),
        "local shard must still be in the replica set after cancelling queue proxification",
    );

    // Local shard keeps working
    upsert_point(&replica_set, 2).await;
    assert_eq!(count_points(&replica_set).await, 2);

    // And can be queue proxified again
    replica_set
        .queue_proxify_local(remote_shard(), from_version, progress)
        .await
        .unwrap();
    assert!(replica_set.is_queue_proxy().await);

    replica_set.revert_queue_proxy_local().await;
    assert!(matches!(
        *replica_set.local.read().await,
        Some(Shard::Local(_)),
    ));
    assert_eq!(count_points(&replica_set).await, 2);

    replica_set.stop_gracefully().await;
}

/// Queue proxification waits for a held WAL lock, and completes once it is released.
#[rstest]
#[case::latest_version(false)]
#[case::from_version(true)]
#[tokio::test]
async fn test_queue_proxify_local_waits_for_wal_lock(#[case] with_version: bool) {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = Arc::new(new_shard_replica_set(&collection_dir).await);

    upsert_point(&replica_set, 1).await;

    let from_version = if with_version {
        replica_set.wal_version().await.unwrap()
    } else {
        None
    };

    // Hold the WAL lock, so queue proxification has to wait for it
    let wal = local_wal(&replica_set).await;
    let wal_lock = wal.lock().await;

    let queue_proxify = tokio::spawn({
        let replica_set = Arc::clone(&replica_set);
        let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
        async move {
            replica_set
                .queue_proxify_local(remote_shard(), from_version, progress)
                .await
        }
    });

    tokio::time::sleep(CANCEL_AFTER).await;
    assert!(
        !queue_proxify.is_finished(),
        "queue proxify must wait for the WAL lock",
    );

    drop(wal_lock);

    queue_proxify.await.unwrap().unwrap();
    assert!(replica_set.is_queue_proxy().await);

    replica_set.revert_queue_proxy_local().await;
    assert!(matches!(
        *replica_set.local.read().await,
        Some(Shard::Local(_)),
    ));
    assert_eq!(count_points(&replica_set).await, 1);

    replica_set.stop_gracefully().await;
}

/// Queue proxification from a version outside of WAL bounds fails, and keeps the local shard.
#[tokio::test]
async fn test_queue_proxify_local_out_of_wal_bounds_keeps_local_shard() {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = new_shard_replica_set(&collection_dir).await;

    upsert_point(&replica_set, 1).await;

    let version = replica_set.wal_version().await.unwrap().unwrap();

    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
    let result = replica_set
        .queue_proxify_local(remote_shard(), Some(version + 2), progress)
        .await;
    assert!(result.is_err(), "version past WAL bounds must be rejected");

    assert!(matches!(
        *replica_set.local.read().await,
        Some(Shard::Local(_)),
    ));
    assert_eq!(count_points(&replica_set).await, 1);

    replica_set.stop_gracefully().await;
}

/// Waiting for an update through the queue proxy must not block reverting the queue proxy
#[tokio::test]
async fn test_queue_proxy_waits_for_update_outside_locks() {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = Arc::new(new_shard_replica_set(&collection_dir).await);
    let segments = match replica_set.local.read().await.deref() {
        Some(Shard::Local(local)) => local.segments(),
        _ => panic!("replica set must have a plain local shard"),
    };
    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
    replica_set
        .queue_proxify_local(remote_shard(), None, progress)
        .await
        .unwrap();

    // Block applying updates, so an update waits after it's written to the WAL
    let _updates_guard = segments.acquire_updates_lock();
    tokio::spawn({
        let replica_set = Arc::clone(&replica_set);
        async move { upsert_point(&replica_set, 1).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::timeout(
        Duration::from_secs(5),
        replica_set.revert_queue_proxy_local(),
    )
    .await
    .expect("reverting the queue proxy must not wait for an update to be applied");
}

/// How long a write during a waited request may take before we consider it blocked
const WRITE_BLOCKED_AFTER: Duration = Duration::from_secs(1);

/// A remote that records the wait level of each operation in every update batch it receives
#[derive(Clone, Default)]
struct RecordingRemote {
    batches: Arc<Mutex<Vec<Vec<Option<i32>>>>>,
    /// On every waited request, write this many points to the replica set
    write_on_wait: Option<(Arc<ShardReplicaSet>, usize)>,
    /// For every waited request, whether the writes went through or were blocked
    writes_done: Arc<Mutex<Vec<bool>>>,
    /// Point IDs of every delete request it receives
    deletes: Arc<Mutex<Vec<Vec<grpc::PointId>>>>,
}

fn completed_response() -> Response<grpc::PointsOperationResponseInternal> {
    Response::new(grpc::PointsOperationResponseInternal {
        result: Some(grpc::UpdateResultInternal {
            operation_id: Some(0),
            status: grpc::UpdateStatus::Completed as i32,
            clock_tag: None,
        }),
        time: 0.0,
        hardware_usage: None,
        inference_usage: None,
    })
}

#[tonic::async_trait]
impl PointsInternal for RecordingRemote {
    async fn update_batch(
        &self,
        request: Request<grpc::UpdateBatchInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        let waits = request
            .into_inner()
            .operations
            .into_iter()
            .map(|operation| match operation.update {
                Some(Update::Upsert(upsert)) => upsert.wait_override,
                other => panic!("unexpected update: {other:?}"),
            })
            .collect::<Vec<_>>();
        let waited = waits.contains(&Some(grpc::WaitUntil::Segment as i32));
        self.batches.lock().push(waits);

        // Writes are blocked if the transfer holds `update_lock` while it waits on us.
        //
        // Only the first write is timed, it tells whether writes are blocked. If it goes through,
        // `update_lock` is free and stays free until we respond, so the rest are written without
        // a timeout. On a slow runner, `count` writes may take longer than `WRITE_BLOCKED_AFTER`
        // even if they are not blocked.
        if waited && let Some((replica_set, count)) = &self.write_on_wait {
            let done = tokio::time::timeout(WRITE_BLOCKED_AFTER, upsert_point(replica_set, 1000))
                .await
                .is_ok();
            if done {
                for _ in 1..*count {
                    upsert_point(replica_set, 1000).await;
                }
            }
            self.writes_done.lock().push(done);
        }

        Ok(Response::new(grpc::PointsOperationResponseInternal {
            result: Some(grpc::UpdateResultInternal {
                operation_id: Some(0),
                status: grpc::UpdateStatus::Completed as i32,
                clock_tag: None,
            }),
            time: 0.0,
            hardware_usage: None,
            inference_usage: None,
        }))
    }

    async fn upsert(
        &self,
        _request: Request<grpc::UpsertPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Ok(completed_response())
    }
    async fn sync(
        &self,
        _request: Request<grpc::SyncPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn delete(
        &self,
        request: Request<grpc::DeletePointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        let selector = request
            .into_inner()
            .delete_points
            .and_then(|delete| delete.points)
            .and_then(|points| points.points_selector_one_of);
        let ids = match selector {
            Some(grpc::points_selector::PointsSelectorOneOf::Points(list)) => list.ids,
            other => panic!("unexpected delete: {other:?}"),
        };
        self.deletes.lock().push(ids);
        Ok(completed_response())
    }
    async fn update_vectors(
        &self,
        _request: Request<grpc::UpdateVectorsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn delete_vectors(
        &self,
        _request: Request<grpc::DeleteVectorsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn set_payload(
        &self,
        _request: Request<grpc::SetPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn overwrite_payload(
        &self,
        _request: Request<grpc::SetPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn delete_payload(
        &self,
        _request: Request<grpc::DeletePayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn clear_payload(
        &self,
        _request: Request<grpc::ClearPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn create_field_index(
        &self,
        _request: Request<grpc::CreateFieldIndexCollectionInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn delete_field_index(
        &self,
        _request: Request<grpc::DeleteFieldIndexCollectionInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn create_vector_name(
        &self,
        _request: Request<grpc::CreateVectorNameInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn delete_vector_name(
        &self,
        _request: Request<grpc::DeleteVectorNameInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn core_search_batch(
        &self,
        _request: Request<grpc::CoreSearchBatchPointsInternal>,
    ) -> Result<Response<grpc::SearchBatchResponse>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn recommend(
        &self,
        _request: Request<grpc::RecommendPointsInternal>,
    ) -> Result<Response<grpc::RecommendResponse>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn query_batch(
        &self,
        _request: Request<grpc::QueryBatchPointsInternal>,
    ) -> Result<Response<grpc::QueryBatchResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
    async fn facet(
        &self,
        _request: Request<grpc::FacetCountsInternal>,
    ) -> Result<Response<grpc::FacetResponseInternal>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }

    async fn scroll(
        &self,
        _request: Request<grpc::ScrollPointsInternal>,
    ) -> Result<Response<grpc::ScrollResponse>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }

    async fn count(
        &self,
        _request: Request<grpc::CountPointsInternal>,
    ) -> Result<Response<grpc::CountResponse>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }

    async fn get(
        &self,
        _request: Request<grpc::GetPointsInternal>,
    ) -> Result<Response<grpc::GetResponse>, Status> {
        Err(Status::unimplemented("not used by this test"))
    }
}

/// The client health checks a remote that hasn't responded within a second, and retries the request
/// if the health check fails. Answer it, so slow requests are not retried.
#[tonic::async_trait]
impl Qdrant for RecordingRemote {
    async fn health_check(
        &self,
        _request: Request<grpc::HealthCheckRequest>,
    ) -> Result<Response<grpc::HealthCheckReply>, Status> {
        Ok(Response::new(grpc::HealthCheckReply {
            title: "test".to_string(),
            version: "test".to_string(),
            commit: None,
        }))
    }
}

/// The last batch is sent without waiting, except for its last operation, which is sent on its
/// own and waited for
#[tokio::test]
async fn test_queue_proxy_waits_on_last_operation_only() {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = new_shard_replica_set(&collection_dir).await;

    upsert_point(&replica_set, 1).await;
    let from_version = replica_set.wal_version().await.unwrap();
    upsert_point(&replica_set, 2).await;
    upsert_point(&replica_set, 3).await;

    let remote = RecordingRemote::default();
    let (remote_shard, _server) = serve_recording_remote(&remote).await;

    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
    replica_set
        .queue_proxify_local(remote_shard, from_version, progress)
        .await
        .unwrap();
    replica_set.queue_proxy_flush().await.unwrap();

    let wal = Some(grpc::WaitUntil::Wal as i32);
    let segment = Some(grpc::WaitUntil::Segment as i32);
    assert_eq!(*remote.batches.lock(), vec![vec![wal, wal], vec![segment]]);

    replica_set.revert_queue_proxy_local().await;
    replica_set.stop_gracefully().await;
}

/// A large tail of the WAL is sent without `update_lock`, at most `MAX_UNLOCKED_TAIL_ROUNDS`
/// times, so writes go through meanwhile. The last tail is always sent under `update_lock`.
#[tokio::test]
async fn test_queue_proxy_sends_large_tail_unlocked() {
    use crate::shards::queue_proxy_shard::{MAX_LOCKED_TAIL_OPS, MAX_UNLOCKED_TAIL_ROUNDS};

    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = Arc::new(new_shard_replica_set(&collection_dir).await);

    // Start with, and write on every waited request, a tail too large to send under the lock
    let tail_ops = MAX_LOCKED_TAIL_OPS + 1;
    upsert_point(&replica_set, 0).await;
    let from_version = replica_set.wal_version().await.unwrap();
    for id in 1..tail_ops as u64 {
        upsert_point(&replica_set, id).await;
    }
    let remote = RecordingRemote {
        write_on_wait: Some((Arc::clone(&replica_set), tail_ops)),
        ..RecordingRemote::default()
    };
    let (remote_shard, _server) = serve_recording_remote(&remote).await;

    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));
    replica_set
        .queue_proxify_local(remote_shard, from_version, progress)
        .await
        .unwrap();
    replica_set.queue_proxy_flush().await.unwrap();

    // Writes go through during the unlocked rounds, and are blocked during the locked one
    let mut expected_writes = vec![true; MAX_UNLOCKED_TAIL_ROUNDS];
    expected_writes.push(false);
    assert_eq!(*remote.writes_done.lock(), expected_writes);

    replica_set.revert_queue_proxy_local().await;
}

/// During filtered point replication, a point updated so it no longer matches the filter must be
/// deleted on the remote, which may already hold its old matching copy. Points that never matched
/// must not be deleted.
#[tokio::test]
async fn test_forward_proxy_deletes_points_no_longer_matching_filter() {
    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let replica_set = new_shard_replica_set(&collection_dir).await;

    upsert_point_with_payload(&replica_set, 1, true).await;

    let remote = RecordingRemote::default();
    let (remote_shard, _server) = serve_recording_remote(&remote).await;
    let remote_shard = RemoteShard::new(
        TEST_SHARD_ID + 1,
        TEST_COLLECTION_ID.to_string(),
        TEST_REMOTE_PEER_ID,
        remote_shard.channel_service.clone(),
    );

    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        JsonPath::new("matches"),
        true.into(),
    )));
    replica_set
        .proxify_local(remote_shard, None, Some(filter))
        .await
        .unwrap();

    // Point 2 never matched the filter, so it was never transferred and must not be deleted
    upsert_point_with_payload(&replica_set, 2, false).await;

    // Point 1 may have been transferred already, then stops matching the filter
    upsert_point_with_payload(&replica_set, 1, false).await;

    assert_eq!(
        *remote.deletes.lock(),
        vec![vec![grpc::PointId::from(PointIdType::NumId(1))]],
    );

    replica_set.un_proxify_local().await.unwrap();
    replica_set.stop_gracefully().await;
}

async fn upsert_point_with_payload(replica_set: &ShardReplicaSet, id: u64, matches: bool) {
    let operation = OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
        PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(vec![
            PointStructPersisted {
                id: id.into(),
                vector: VectorStructPersisted::Single(vec![0.1, 0.2, 0.3, 0.4]),
                payload: Some(payload_json! { "matches": matches }),
            },
        ])),
    ));

    replica_set
        .update_local(operation, WaitUntil::Visible, None, false)
        .measured(AmbientContext::new())
        .await
        .expect("failed to upsert point")
        .expect("local shard must be present");
}

/// Serve `remote` on a local port, and return a remote shard that sends to it
async fn serve_recording_remote(
    remote: &RecordingRemote,
) -> (
    RemoteShard,
    AbortOnDropHandle<Result<(), tonic::transport::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote_address = listener.local_addr().unwrap();
    let server = tonic::transport::Server::builder()
        .add_service(QdrantServer::new(remote.clone()))
        .add_service(PointsInternalServer::new(remote.clone()))
        .serve_with_incoming(TcpIncoming::from(listener));
    let server = AbortOnDropHandle::new(tokio::spawn(server));

    let remote_shard = remote_shard();
    remote_shard.channel_service.id_to_address.write().insert(
        TEST_REMOTE_PEER_ID,
        format!("http://{remote_address}").parse().unwrap(),
    );

    (remote_shard, server)
}

async fn local_wal(replica_set: &ShardReplicaSet) -> LockedWal {
    match replica_set.local.read().await.deref() {
        Some(Shard::Local(local)) => Arc::clone(&local.wal.wal),
        _ => panic!("replica set must have a plain local shard"),
    }
}

fn remote_shard() -> RemoteShard {
    RemoteShard::new(
        TEST_SHARD_ID,
        TEST_COLLECTION_ID.to_string(),
        TEST_REMOTE_PEER_ID,
        ChannelService::default(),
    )
}

async fn upsert_point(replica_set: &ShardReplicaSet, id: u64) {
    let operation = OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
        PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(vec![
            PointStructPersisted {
                id: id.into(),
                vector: VectorStructPersisted::Single(vec![0.1, 0.2, 0.3, 0.4]),
                payload: None,
            },
        ])),
    ));

    replica_set
        .update_local(operation, WaitUntil::Visible, None, false)
        .measured(AmbientContext::new())
        .await
        .expect("failed to upsert point")
        .expect("local shard must be present");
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

async fn new_shard_replica_set(collection_dir: &TempDir) -> ShardReplicaSet {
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

    let optimizers_config = OptimizersConfig::fixture();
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
        TEST_SHARD_ID,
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
