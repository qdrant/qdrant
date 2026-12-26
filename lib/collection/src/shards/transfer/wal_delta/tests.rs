use std::time::Duration;

use api::grpc::qdrant as grpc;
use api::grpc::qdrant::collections_internal_server::{
    CollectionsInternal, CollectionsInternalServer,
};
use api::grpc::qdrant::points_internal_server::{PointsInternal, PointsInternalServer};
use api::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};
use common::ambient::{self, AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use tokio::sync::mpsc;
use tokio_util::task::AbortOnDropHandle;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::*;
use crate::collection::Collection;
use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, PointStructRawPersisted,
    VectorStructPersisted, WriteOrdering,
};
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::resharding::ReshardKey;
use crate::shards::shard::{PeerId, Shard};
use crate::shards::transfer::{ShardTransferKey, ShardTransferMethod};
use crate::tests::fixtures::create_collection_config;
use crate::update_handler::UpdateSignal;

const TEST_COLLECTION_ID: &str = "test_collection";
const THIS_PEER: PeerId = 1;
const REMOTE_PEER: PeerId = 2;
const SHARD: ShardId = 0;
const POINT_ID: u64 = 1;
const TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Points changed by orphan operations on the remote are overwritten with our latest version of
/// them, including updates that are in our WAL but not applied to our segments yet.
#[tokio::test(flavor = "multi_thread")]
async fn test_overwrite_orphan_points_sends_updates_pending_in_queue() {
    let _scope = ambient::async_test_guard();

    let collection_dir = tempfile::tempdir().unwrap();
    let snapshots_dir = tempfile::tempdir().unwrap();
    let config = create_collection_config();
    let distribution = CollectionShardDistribution::all_local(Some(1), THIS_PEER);
    let collection = Collection::new(
        TEST_COLLECTION_ID.to_string(),
        THIS_PEER,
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
    collection
        .set_shard_replica_state(SHARD, THIS_PEER, ReplicaState::Active, None)
        .await
        .unwrap();
    let replica_set = collection
        .shards_holder()
        .read()
        .await
        .get_shard(SHARD)
        .cloned()
        .unwrap();

    // Version 1 of the point is applied
    upsert_version(&collection, 1, true).await;

    // Hold back the update queue of the local shard, until someone plunges it
    let (sender, mut receiver) = mpsc::channel(16);
    let original_sender = {
        let local = replica_set.lock_local_for_test().await;
        let Some(Shard::Local(local)) = local.as_ref() else {
            panic!("replica set must have a plain local shard");
        };
        local.update_sender.swap(Arc::new(sender))
    };
    let forwarder = AbortOnDropHandle::new(tokio::spawn({
        let original_sender = Arc::clone(&original_sender);
        async move {
            let mut held = Vec::new();
            while let Some(signal) = receiver.recv().await {
                let is_plunger = matches!(signal, UpdateSignal::Plunger(_));
                held.push(signal);
                if is_plunger {
                    break;
                }
            }
            for signal in held {
                if original_sender.send(signal).await.is_err() {
                    return;
                }
            }
            while let Some(signal) = receiver.recv().await {
                if original_sender.send(signal).await.is_err() {
                    return;
                }
            }
        }
        .in_current_ambient()
    }));

    // Version 2 of the point is in our WAL, but not applied to our segments yet
    upsert_version(&collection, 2, false).await;

    // The remote has all our operations, and is ahead on its own clock with an orphan operation
    // that changed the point
    let local_recovery_point = replica_set.shard_recovery_point().await.unwrap();
    assert!(!local_recovery_point.is_empty());
    let mut recovery_point = grpc::RecoveryPoint::from(local_recovery_point);
    recovery_point.clocks.push(grpc::RecoveryPointClockTag {
        peer_id: REMOTE_PEER,
        clock_id: 0,
        clock_tick: 5,
        token: 0,
    });
    let remote = MockRemote {
        recovery_point,
        overwrites: Arc::default(),
    };
    let (remote_shard, _server) = serve_mock_remote(&remote).await;

    let transfer = ShardTransfer {
        shard_id: SHARD,
        to_shard_id: None,
        from: THIS_PEER,
        to: REMOTE_PEER,
        sync: true,
        method: Some(ShardTransferMethod::WalDelta),
        filter: None,
    };
    let consensus = TestConsensus {
        replica_set: Arc::clone(&replica_set),
    };
    let progress = Arc::new(Mutex::new(TransferTaskProgress::new()));

    tokio::time::timeout(
        TEST_TIMEOUT,
        transfer_wal_delta(
            transfer,
            collection.shards_holder(),
            progress,
            SHARD,
            remote_shard,
            &consensus,
            &TEST_COLLECTION_ID.to_string(),
        ),
    )
    .await
    .expect("transfer must finish")
    .unwrap();

    assert_eq!(
        *remote.overwrites.lock(),
        vec![Some(2)],
        "the orphan point must be overwritten with our latest version of it",
    );

    replica_set.un_proxify_local().await.unwrap();
    {
        let local = replica_set.lock_local_for_test().await;
        if let Some(Shard::Local(local)) = local.as_ref() {
            local.update_sender.store(original_sender);
        }
    }
    drop(forwarder);
    collection.stop_gracefully().await;
}

async fn upsert_version(collection: &Collection, version: i64, wait: bool) {
    let point = PointStructPersisted {
        id: POINT_ID.into(),
        vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
        payload: Some(serde_json::from_value(serde_json::json!({ "version": version })).unwrap()),
    };
    let operation = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(vec![point]),
    ));
    collection
        .update_from_client_simple(operation, wait, None, WriteOrdering::default())
        .measured(AmbientContext::new())
        .await
        .unwrap();
}

/// Serve `remote` on a local port, and return a remote shard that sends to it
async fn serve_mock_remote(
    remote: &MockRemote,
) -> (
    RemoteShard,
    AbortOnDropHandle<Result<(), tonic::transport::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote_address = listener.local_addr().unwrap();
    let server = tonic::transport::Server::builder()
        .add_service(QdrantServer::new(remote.clone()))
        .add_service(CollectionsInternalServer::new(remote.clone()))
        .add_service(PointsInternalServer::new(remote.clone()))
        .serve_with_incoming(TcpIncoming::from(listener));
    let server = AbortOnDropHandle::new(tokio::spawn(server));

    let channel_service = ChannelService::default();
    channel_service.id_to_address.write().insert(
        REMOTE_PEER,
        format!("http://{remote_address}").parse().unwrap(),
    );
    let remote_shard = RemoteShard::new(
        SHARD,
        TEST_COLLECTION_ID.to_string(),
        REMOTE_PEER,
        channel_service,
    );

    (remote_shard, server)
}

/// A remote that is ahead on its own clock, and records the version of each point it receives
/// through an upsert
#[derive(Clone)]
struct MockRemote {
    recovery_point: grpc::RecoveryPoint,
    overwrites: Arc<Mutex<Vec<Option<i64>>>>,
}

fn not_used<T>() -> Result<Response<T>, Status> {
    Err(Status::unimplemented("not used by this test"))
}

fn completed() -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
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

#[tonic::async_trait]
impl Qdrant for MockRemote {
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

#[tonic::async_trait]
impl CollectionsInternal for MockRemote {
    async fn get_shard_recovery_point(
        &self,
        _request: Request<grpc::GetShardRecoveryPointRequest>,
    ) -> Result<Response<grpc::GetShardRecoveryPointResponse>, Status> {
        Ok(Response::new(grpc::GetShardRecoveryPointResponse {
            recovery_point: Some(self.recovery_point.clone()),
            time: 0.0,
            tagged_records: None,
        }))
    }

    async fn get_shard_orphan_points(
        &self,
        _request: Request<grpc::GetShardOrphanPointsRequest>,
    ) -> Result<Response<grpc::GetShardOrphanPointsResponse>, Status> {
        Ok(Response::new(grpc::GetShardOrphanPointsResponse {
            orphan_points: Some(grpc::OrphanPoints {
                point_ids: vec![grpc::PointId::from(PointIdType::NumId(POINT_ID))],
                clocks: vec![],
            }),
            time: 0.0,
        }))
    }

    async fn initiate(
        &self,
        _request: Request<grpc::InitiateShardTransferRequest>,
    ) -> Result<Response<grpc::CollectionOperationResponse>, Status> {
        not_used()
    }
    async fn get(
        &self,
        _request: Request<grpc::GetCollectionInfoRequestInternal>,
    ) -> Result<Response<grpc::GetCollectionInfoResponse>, Status> {
        not_used()
    }
    async fn wait_for_shard_state(
        &self,
        _request: Request<grpc::WaitForShardStateRequest>,
    ) -> Result<Response<grpc::CollectionOperationResponse>, Status> {
        not_used()
    }
    async fn update_shard_cutoff_point(
        &self,
        _request: Request<grpc::UpdateShardCutoffPointRequest>,
    ) -> Result<Response<grpc::CollectionOperationResponse>, Status> {
        not_used()
    }
    async fn get_shard_optimizations(
        &self,
        _request: Request<grpc::GetShardOptimizationsRequest>,
    ) -> Result<Response<grpc::GetShardOptimizationsResponse>, Status> {
        not_used()
    }
    async fn get_shard_memory_report(
        &self,
        _request: Request<grpc::GetShardMemoryReportRequest>,
    ) -> Result<Response<grpc::GetShardMemoryReportResponse>, Status> {
        not_used()
    }
}

#[tonic::async_trait]
impl PointsInternal for MockRemote {
    async fn upsert(
        &self,
        request: Request<grpc::UpsertPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        let request = request.into_inner();
        let points = request.upsert_points.map(|upsert| upsert.points);
        for point in points.into_iter().flatten() {
            let version = match point
                .payload
                .get("version")
                .and_then(|value| value.kind.as_ref())
            {
                Some(grpc::value::Kind::IntegerValue(version)) => Some(*version),
                _ => None,
            };
            self.overwrites.lock().push(version);
        }
        // Raw points may carry their payload as an encoded blob
        for point in request.raw_points {
            let mut point = PointStructRawPersisted::try_from(point)?;
            point
                .decode_payload_raw()
                .map_err(|err| Status::invalid_argument(err.to_string()))?;
            let version = point
                .payload
                .as_ref()
                .and_then(|payload| payload.0.get("version"))
                .and_then(|value| value.as_i64());
            self.overwrites.lock().push(version);
        }
        completed()
    }

    async fn update_batch(
        &self,
        _request: Request<grpc::UpdateBatchInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        completed()
    }

    async fn sync(
        &self,
        _request: Request<grpc::SyncPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn delete(
        &self,
        _request: Request<grpc::DeletePointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn update_vectors(
        &self,
        _request: Request<grpc::UpdateVectorsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn delete_vectors(
        &self,
        _request: Request<grpc::DeleteVectorsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn set_payload(
        &self,
        _request: Request<grpc::SetPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn overwrite_payload(
        &self,
        _request: Request<grpc::SetPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn delete_payload(
        &self,
        _request: Request<grpc::DeletePayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn clear_payload(
        &self,
        _request: Request<grpc::ClearPayloadPointsInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn create_field_index(
        &self,
        _request: Request<grpc::CreateFieldIndexCollectionInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn delete_field_index(
        &self,
        _request: Request<grpc::DeleteFieldIndexCollectionInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn create_vector_name(
        &self,
        _request: Request<grpc::CreateVectorNameInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn delete_vector_name(
        &self,
        _request: Request<grpc::DeleteVectorNameInternal>,
    ) -> Result<Response<grpc::PointsOperationResponseInternal>, Status> {
        not_used()
    }
    async fn core_search_batch(
        &self,
        _request: Request<grpc::CoreSearchBatchPointsInternal>,
    ) -> Result<Response<grpc::SearchBatchResponse>, Status> {
        not_used()
    }
    async fn recommend(
        &self,
        _request: Request<grpc::RecommendPointsInternal>,
    ) -> Result<Response<grpc::RecommendResponse>, Status> {
        not_used()
    }
    async fn query_batch(
        &self,
        _request: Request<grpc::QueryBatchPointsInternal>,
    ) -> Result<Response<grpc::QueryBatchResponseInternal>, Status> {
        not_used()
    }
    async fn facet(
        &self,
        _request: Request<grpc::FacetCountsInternal>,
    ) -> Result<Response<grpc::FacetResponseInternal>, Status> {
        not_used()
    }
    async fn scroll(
        &self,
        _request: Request<grpc::ScrollPointsInternal>,
    ) -> Result<Response<grpc::ScrollResponse>, Status> {
        not_used()
    }
    async fn count(
        &self,
        _request: Request<grpc::CountPointsInternal>,
    ) -> Result<Response<grpc::CountResponse>, Status> {
        not_used()
    }
    async fn get(
        &self,
        _request: Request<grpc::GetPointsInternal>,
    ) -> Result<Response<grpc::GetResponse>, Status> {
        not_used()
    }
}

/// Consensus that confirms the remote reached `Partial`, and applies it to our replica set
struct TestConsensus {
    replica_set: Arc<ShardReplicaSet>,
}

#[async_trait::async_trait]
impl ShardTransferConsensus for TestConsensus {
    fn this_peer_id(&self) -> PeerId {
        THIS_PEER
    }
    fn peers(&self) -> Vec<PeerId> {
        vec![THIS_PEER, REMOTE_PEER]
    }
    fn consensus_commit_term(&self) -> (u64, u64) {
        (1, 1)
    }
    fn is_leader_established(&self) -> bool {
        true
    }

    async fn recovered_switch_to_partial_confirm_remote(
        &self,
        _transfer_config: &ShardTransfer,
        _collection_id: &CollectionId,
        _remote_shard: &RemoteShard,
    ) -> CollectionResult<()> {
        self.replica_set
            .set_replica_state(REMOTE_PEER, ReplicaState::Partial)
            .await
    }

    fn recovered_switch_to_partial(
        &self,
        _transfer_config: &ShardTransfer,
        _collection_id: CollectionId,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn start_shard_transfer(
        &self,
        _transfer_config: ShardTransfer,
        _collection_id: CollectionId,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn restart_shard_transfer(
        &self,
        _transfer_config: ShardTransfer,
        _collection_id: CollectionId,
        _default_method: ShardTransferMethod,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn abort_shard_transfer(
        &self,
        _transfer: ShardTransferKey,
        _collection_id: CollectionId,
        _reason: &str,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn set_shard_replica_set_state(
        &self,
        _peer_id: Option<PeerId>,
        _collection_id: CollectionId,
        _shard_id: ShardId,
        _state: ReplicaState,
        _from_state: Option<ReplicaState>,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn commit_read_hashring(
        &self,
        _collection_id: CollectionId,
        _reshard_key: ReshardKey,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }

    async fn commit_write_hashring(
        &self,
        _collection_id: CollectionId,
        _reshard_key: ReshardKey,
    ) -> CollectionResult<()> {
        unimplemented!("not used by this test")
    }
}
