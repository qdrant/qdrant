use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::grpc::pre_encoded::{PreEncodedMessage, update_batch_pre_encoded};
use api::grpc::qdrant::collections_internal_client::CollectionsInternalClient;
use api::grpc::qdrant::points_internal_client::PointsInternalClient;
use api::grpc::qdrant::qdrant_client::QdrantClient;
use api::grpc::qdrant::shard_snapshot_location::Location;
use api::grpc::qdrant::shard_snapshots_client::ShardSnapshotsClient;
use api::grpc::qdrant::{
    CollectIdfStatisticsInternal, CollectIdfStatisticsResponseInternal,
    CollectionOperationResponse, CoreSearchBatchPointsInternal, CountPoints, CountPointsInternal,
    CountResponse, FacetCountsInternal, GetCollectionInfoRequest, GetCollectionInfoRequestInternal,
    GetPoints, GetPointsInternal, GetShardOptimizationsRequest, GetShardOrphanPointsRequest,
    GetShardRecoveryPointRequest, GetShardRecoveryPointResponse, HealthCheckRequest,
    InitiateShardTransferRequest, QueryBatchPointsInternal, QueryBatchResponseInternal,
    QueryShardPoints, RecoverShardSnapshotRequest, RecoverSnapshotResponse, ScrollPoints,
    ScrollPointsInternal, SearchBatchResponse, ShardSnapshotLocation,
    UpdateShardCutoffPointRequest, WaitForShardStateRequest,
};
use api::grpc::transport_channel_pool::{MAX_GRPC_CHANNEL_TIMEOUT, PoolInterceptor};
use api::grpc::update_operation::Update;
use api::grpc::{UpdateBatchInternal, UpdateOperation, WithPayloadSelector};
use async_trait::async_trait;
use common::ambient::hw::{self, HardwareData};
use common::types::{DeferredBehavior, TelemetryDetail};
use itertools::Itertools;
use parking_lot::Mutex;
use segment::common::operation_time_statistics::{
    OperationDurationsAggregator, ScopeDurationMeasurer,
};
use segment::data_types::facets::{FacetParams, FacetResponse, FacetValueHit};
use segment::data_types::order_by::OrderBy;
use segment::data_types::query_context::QueryIdfStats;
use segment::types::{
    ExtendedPointId, Filter, ScoredPoint, WithPayload, WithPayloadInterface, WithVector,
};
use shard::count::CountRequestInternal;
use shard::operations::optimization::{OptimizationsRequestOptions, OptimizationsResponse};
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;
use tokio_util::task::AbortOnDropHandle;
use tonic::Status;
use tonic::client::Grpc;
use tonic::codegen::InterceptedService;
use tonic::transport::{Channel, Uri};
use url::Url;

use super::conversions::{
    internal_conditional_upsert_points, internal_delete_vectors, internal_delete_vectors_by_filter,
    internal_update_vectors,
};
use super::local_shard::clock_map::RecoveryPoint;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::conversions::{
    query_idf_stats_from_proto, query_idf_stats_to_proto, try_record_from_grpc,
};
use crate::operations::payload_ops::PayloadOps;
use crate::operations::point_ops::{PointOperations, WriteOrdering};
use crate::operations::snapshot_ops::SnapshotPriority;
use crate::operations::types::{
    CollectionError, CollectionInfo, CollectionResult, CoreSearchRequest, CountResult,
    PointRequestInternal, UpdateResult,
};
use crate::operations::universal_query::shard_query::{ShardQueryRequest, ShardQueryResponse};
use crate::operations::vector_ops::VectorOperations;
use crate::operations::{
    CollectionUpdateOperations, FieldIndexOperations, OperationWithClockTag, VectorNameOperations,
};
use crate::orphan_points::OrphanPoints;
use crate::shards::CollectionId;
use crate::shards::channel_service::ChannelService;
use crate::shards::conversions::{
    internal_clear_payload, internal_clear_payload_by_filter, internal_create_index,
    internal_create_vector_name, internal_delete_index, internal_delete_payload,
    internal_delete_points, internal_delete_points_by_filter, internal_delete_vector_name,
    internal_set_payload, internal_sync_points, internal_sync_points_raw, internal_upsert_points,
    internal_upsert_points_raw, try_scored_point_from_grpc, wait_override_to_proto,
};
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_holder::cleanup_marker::TransferCleanup;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::shards::telemetry::RemoteShardTelemetry;

/// Timeout for transferring and recovering a shard snapshot on a remote peer.
const SHARD_SNAPSHOT_TRANSFER_RECOVER_TIMEOUT: Duration = MAX_GRPC_CHANNEL_TIMEOUT;

/// Recovery point of a remote shard, see [`RemoteShard::shard_recovery_point_with_tagged_records`]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRecoveryPoint {
    pub recovery_point: RecoveryPoint,

    /// How many records a WAL delta scan can read backwards from the end of the remote shard's WAL
    ///
    /// `None` if the remote peer doesn't report it, on an older version.
    pub tagged_records: Option<u64>,
}

/// RemoteShard
///
/// Remote Shard is a representation of a shard that is located on a remote peer.
#[derive(Clone)]
pub struct RemoteShard {
    pub(crate) id: ShardId,
    pub(crate) collection_id: CollectionId,
    pub peer_id: PeerId,
    pub channel_service: ChannelService,
    telemetry_search_durations: Arc<Mutex<OperationDurationsAggregator>>,
    telemetry_update_durations: Arc<Mutex<OperationDurationsAggregator>>,
}

impl RemoteShard {
    /// Instantiate a new remote shard in memory
    pub fn new(
        id: ShardId,
        collection_id: CollectionId,
        peer_id: PeerId,
        channel_service: ChannelService,
    ) -> Self {
        Self {
            id,
            collection_id,
            peer_id,
            channel_service,
            telemetry_search_durations: OperationDurationsAggregator::new(),
            telemetry_update_durations: OperationDurationsAggregator::new(),
        }
    }

    pub fn restore_snapshot(_snapshot_path: &Path) {
        // NO extra actions needed for remote shards
    }

    fn current_address(&self) -> CollectionResult<Uri> {
        let guard_peer_address = self.channel_service.id_to_address.read();
        let peer_address = guard_peer_address.get(&self.peer_id).cloned();
        match peer_address {
            None => Err(CollectionError::service_error(format!(
                "no address found for peer {}",
                self.peer_id
            ))),
            Some(peer_address) => Ok(peer_address),
        }
    }

    async fn with_points_client<T, O: Future<Output = Result<T, Status>>>(
        &self,
        f: impl Fn(PointsInternalClient<InterceptedService<Channel, PoolInterceptor>>) -> O,
    ) -> CollectionResult<T> {
        let current_address = self.current_address()?;
        self.channel_service
            .channel_pool
            .with_channel(&current_address, |channel| {
                let client = PointsInternalClient::new(channel);
                let client = client.max_decoding_message_size(usize::MAX);
                f(client)
            })
            .await
            .map_err(|err| err.into())
    }

    /// Like [`Self::with_points_client`], but hands out the [`Grpc`] the generated clients wrap,
    /// for calls they cannot express. See [`update_batch_pre_encoded`].
    async fn with_grpc<T, O: Future<Output = Result<T, Status>>>(
        &self,
        f: impl Fn(Grpc<InterceptedService<Channel, PoolInterceptor>>) -> O,
    ) -> CollectionResult<T> {
        let current_address = self.current_address()?;
        self.channel_service
            .channel_pool
            .with_channel(&current_address, |channel| {
                let grpc = Grpc::new(channel).max_decoding_message_size(usize::MAX);
                f(grpc)
            })
            .await
            .map_err(|err| err.into())
    }

    async fn with_collections_client<T, O: Future<Output = Result<T, Status>>>(
        &self,
        f: impl Fn(CollectionsInternalClient<InterceptedService<Channel, PoolInterceptor>>) -> O,
    ) -> CollectionResult<T> {
        let current_address = self.current_address()?;
        self.channel_service
            .channel_pool
            .with_channel(&current_address, |channel| {
                let client = CollectionsInternalClient::new(channel);
                let client = client.max_decoding_message_size(usize::MAX);
                f(client)
            })
            .await
            .map_err(|err| err.into())
    }

    async fn with_shard_snapshots_client_timeout<T, O: Future<Output = Result<T, Status>>>(
        &self,
        f: impl Fn(ShardSnapshotsClient<InterceptedService<Channel, PoolInterceptor>>) -> O,
        timeout: Option<Duration>,
        retries: usize,
    ) -> CollectionResult<T> {
        let current_address = self.current_address()?;
        self.channel_service
            .channel_pool
            .with_channel_timeout(
                &current_address,
                |channel| {
                    let client = ShardSnapshotsClient::new(channel);
                    let client = client.max_decoding_message_size(usize::MAX);
                    f(client)
                },
                timeout,
                retries,
            )
            .await
            .map_err(|err| err.into())
    }

    async fn with_qdrant_client<T, Fut: Future<Output = Result<T, Status>>>(
        &self,
        f: impl Fn(QdrantClient<InterceptedService<Channel, PoolInterceptor>>) -> Fut,
    ) -> CollectionResult<T> {
        let current_address = self.current_address()?;
        self.channel_service
            .channel_pool
            .with_channel(&current_address, |channel| {
                let client = QdrantClient::new(channel);
                f(client)
            })
            .await
            .map_err(|err| err.into())
    }

    pub fn get_telemetry_data(&self, detail: TelemetryDetail) -> RemoteShardTelemetry {
        RemoteShardTelemetry {
            shard_id: self.id,
            peer_id: self.peer_id,
            searches: Some(
                self.telemetry_search_durations
                    .lock()
                    .get_statistics(detail),
            ),
            updates: Some(
                self.telemetry_update_durations
                    .lock()
                    .get_statistics(detail),
            ),
        }
    }

    pub async fn initiate_transfer(
        &self,
        from_peer_id: PeerId,
        cleanup: TransferCleanup,
    ) -> CollectionResult<CollectionOperationResponse> {
        let res = self
            .with_collections_client(|mut client| async move {
                client
                    .initiate(InitiateShardTransferRequest {
                        collection_name: self.collection_id.clone(),
                        shard_id: self.id,
                        from_peer_id: Some(from_peer_id),
                        cleanup_required: Some(cleanup.as_flag()),
                    })
                    .await
            })
            .await?
            .into_inner();
        Ok(res)
    }

    /// Build the gRPC request for a batch of operations.
    ///
    /// One full pass over the batch, up to `MAX_BATCH_BYTES` of point data.
    /// Split out of `forward_update_batch` so it can run on the blocking pool.
    fn build_update_batch_request(
        shard_id: Option<ShardId>,
        collection_name: String,
        operations: Vec<OperationWithClockTag>,
        wait: WaitUntil,
        timeout: Option<u64>,
        ordering: Option<WriteOrdering>,
    ) -> CollectionResult<UpdateBatchInternal> {
        let mut updates = Vec::with_capacity(operations.len());
        let collection_name = &collection_name;

        for operation in operations {
            let update_op = match operation.operation {
                CollectionUpdateOperations::PointOperation(point_ops) => match point_ops {
                    PointOperations::UpsertPoints(point_insert_operations) => {
                        let request = internal_upsert_points(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            point_insert_operations,
                            wait,
                            timeout,
                            ordering,
                        )?;

                        Update::Upsert(request)
                    }
                    PointOperations::UpsertPointsConditional(conditional_upsert) => {
                        let request = internal_conditional_upsert_points(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            conditional_upsert,
                            wait,
                            timeout,
                            ordering,
                        )?;
                        Update::Upsert(request)
                    }
                    PointOperations::DeletePoints { ids } => {
                        let request = internal_delete_points(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            ids,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::Delete(request)
                    }
                    PointOperations::DeletePointsByFilter(filter) => {
                        let request = internal_delete_points_by_filter(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            filter,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::Delete(request)
                    }
                    PointOperations::SyncPoints(operation) => {
                        let request = internal_sync_points(
                            shard_id,
                            None, // TODO!?
                            collection_name.clone(),
                            operation,
                            wait,
                            timeout,
                            ordering,
                        )?;
                        Update::Sync(request)
                    }
                    PointOperations::UpsertPointsRaw(points) => {
                        let request = internal_upsert_points_raw(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            points,
                            wait,
                            timeout,
                            ordering,
                        )?;
                        Update::Upsert(request)
                    }
                    PointOperations::SyncPointsRaw(sync_operation) => {
                        let request = internal_sync_points_raw(
                            shard_id,
                            None,
                            collection_name.clone(),
                            sync_operation,
                            wait,
                            timeout,
                            ordering,
                        )?;
                        Update::Sync(request)
                    }
                },
                CollectionUpdateOperations::VectorOperation(vector_ops) => match vector_ops {
                    VectorOperations::UpdateVectors(update_operation) => {
                        let request = internal_update_vectors(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            update_operation,
                            wait,
                            timeout,
                            ordering,
                        )?;
                        Update::UpdateVectors(request)
                    }
                    VectorOperations::DeleteVectors(ids, vector_names) => {
                        let request = internal_delete_vectors(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            ids.points,
                            vector_names.clone(),
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::DeleteVectors(request)
                    }
                    VectorOperations::DeleteVectorsByFilter(filter, vector_names) => {
                        let request = internal_delete_vectors_by_filter(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            filter,
                            vector_names.clone(),
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::DeleteVectors(request)
                    }
                },
                CollectionUpdateOperations::PayloadOperation(payload_ops) => match payload_ops {
                    PayloadOps::SetPayload(set_payload) => {
                        let request = internal_set_payload(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            set_payload,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::SetPayload(request)
                    }
                    PayloadOps::DeletePayload(delete_payload) => {
                        let request = internal_delete_payload(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            delete_payload,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::DeletePayload(request)
                    }
                    PayloadOps::ClearPayload { points } => {
                        let request = internal_clear_payload(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            points,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::ClearPayload(request)
                    }
                    PayloadOps::ClearPayloadByFilter(filter) => {
                        let request = internal_clear_payload_by_filter(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            filter,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::ClearPayload(request)
                    }
                    PayloadOps::OverwritePayload(set_payload) => {
                        let request = internal_set_payload(
                            shard_id,
                            operation.clock_tag,
                            collection_name.clone(),
                            set_payload,
                            wait,
                            timeout,
                            ordering,
                        );
                        Update::OverwritePayload(request)
                    }
                },
                CollectionUpdateOperations::FieldIndexOperation(field_index_op) => {
                    match field_index_op {
                        FieldIndexOperations::CreateIndex(create_index) => {
                            let request = internal_create_index(
                                shard_id,
                                operation.clock_tag,
                                collection_name.clone(),
                                create_index,
                                wait,
                                timeout,
                                ordering,
                            );
                            Update::CreateFieldIndex(request)
                        }
                        FieldIndexOperations::DeleteIndex(delete_index) => {
                            let request = internal_delete_index(
                                shard_id,
                                operation.clock_tag,
                                collection_name.clone(),
                                delete_index,
                                wait,
                                timeout,
                                ordering,
                            );
                            Update::DeleteFieldIndex(request)
                        }
                    }
                }
                CollectionUpdateOperations::VectorNameOperation(vector_name_op) => {
                    match vector_name_op {
                        VectorNameOperations::CreateVectorName(create) => {
                            let request = internal_create_vector_name(
                                shard_id,
                                operation.clock_tag,
                                collection_name.clone(),
                                create,
                                wait,
                                timeout,
                                ordering,
                            );
                            Update::CreateVectorName(request)
                        }
                        VectorNameOperations::DeleteVectorName(delete) => {
                            let request = internal_delete_vector_name(
                                shard_id,
                                operation.clock_tag,
                                collection_name.clone(),
                                delete,
                                wait,
                                timeout,
                                ordering,
                            );
                            Update::DeleteVectorName(request)
                        }
                    }
                }
                #[cfg(feature = "staging")]
                CollectionUpdateOperations::StagingOperation(_) => {
                    // Staging operations should not be forwarded to remote shards
                    continue;
                }
            };
            updates.push(UpdateOperation {
                update: Some(update_op),
            });
        }

        Ok(UpdateBatchInternal {
            operations: updates,
            wait_override: wait_override_to_proto(wait),
        })
    }

    /// Build a request for a batch of update operations.
    ///
    /// The operations are moved into the request, so a built request can be sent repeatedly
    /// without copying the operation data again.
    ///
    /// Built on the blocking pool, it may be expensive on a large batch.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe. Nothing is transmitted or mutated.
    pub async fn build_update_batch(
        &self,
        operations: Vec<OperationWithClockTag>,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> CollectionResult<UpdateBatchInternal> {
        let shard_id = Some(self.id);
        let collection_name = self.collection_id.clone();
        let ordering = Some(ordering);
        let timeout = timeout.map(|t| t.as_secs());

        AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            Self::build_update_batch_request(
                shard_id,
                collection_name,
                operations,
                wait,
                timeout,
                ordering,
            )
        }))
        .await
        .map_err(|err| {
            CollectionError::service_error(format!("Failed to join update batch build task: {err}"))
        })?
    }

    /// Forward a prebuilt batch of operations
    ///
    /// The batch is encoded once, on the blocking pool. The attempts the channel pool makes share
    /// the encoded bytes instead of copying and encoding the batch again on the async runtime.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If cancelled - either none or all operations of the batch may be forwarded to the remote.
    pub async fn forward_update_batch(
        &self,
        batch_request: Arc<UpdateBatchInternal>,
    ) -> CollectionResult<UpdateResult> {
        let encoded = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            PreEncodedMessage::encode(&*batch_request)
        }))
        .await
        .map_err(|err| {
            CollectionError::service_error(format!(
                "Failed to join update batch encode task: {err}"
            ))
        })?;

        let point_operation_response = self
            .with_grpc(|grpc| update_batch_pre_encoded(grpc, encoded.clone()))
            .await?
            .into_inner();

        if let Some(hw_usage) = point_operation_response.hardware_usage {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        match point_operation_response.result {
            None => Err(CollectionError::service_error(
                "Malformed UpdateResult type".to_string(),
            )),
            Some(update_result) => update_result.try_into().map_err(|e: Status| e.into()),
        }
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn forward_update(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> CollectionResult<UpdateResult> {
        // `RemoteShard::execute_update_operation` is cancel safe, so this method is cancel safe.

        self.execute_update_operation(
            Some(self.id),
            self.collection_id.clone(),
            operation,
            wait,
            timeout,
            Some(ordering),
        )
        .await
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_update_operation(
        &self,
        shard_id: Option<ShardId>,
        collection_name: String,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: Option<WriteOrdering>,
    ) -> CollectionResult<UpdateResult> {
        // Cancelling remote request should always be safe on the client side and update API
        // *should be* cancel safe on the server side, so this method is cancel safe.

        let mut timer = ScopeDurationMeasurer::new(&self.telemetry_update_durations);
        timer.set_success(false);

        let default_timeout = self.channel_service.request_timeout();

        // We want to know if operation wrote into WAL before re break connection on client side
        // So, we always want to propagate explicit timeout to the remote side
        let timeout = Some(timeout.unwrap_or(default_timeout).as_secs());

        let point_operation_response = match operation.operation {
            CollectionUpdateOperations::PointOperation(point_ops) => match point_ops {
                PointOperations::UpsertPoints(point_insert_operations) => {
                    let request = &internal_upsert_points(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        point_insert_operations,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client.upsert(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::UpsertPointsConditional(conditional_upsert) => {
                    let request = &internal_conditional_upsert_points(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        conditional_upsert,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client.upsert(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::DeletePoints { ids } => {
                    let request = &internal_delete_points(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        ids,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client.delete(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::DeletePointsByFilter(filter) => {
                    let request = &internal_delete_points_by_filter(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        filter,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client.delete(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::SyncPoints(operation) => {
                    let request = &internal_sync_points(
                        shard_id,
                        None, // TODO!?
                        collection_name,
                        operation,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client.sync(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::UpsertPointsRaw(points) => {
                    let request = &internal_upsert_points_raw(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        points,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client.upsert(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
                PointOperations::SyncPointsRaw(operation) => {
                    let request = &internal_sync_points_raw(
                        shard_id,
                        None,
                        collection_name,
                        operation,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client.sync(tonic::Request::new(request.clone())).await
                    })
                    .await?
                    .into_inner()
                }
            },
            CollectionUpdateOperations::VectorOperation(vector_ops) => match vector_ops {
                VectorOperations::UpdateVectors(update_operation) => {
                    let request = &internal_update_vectors(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        update_operation,
                        wait,
                        timeout,
                        ordering,
                    )?;
                    self.with_points_client(|mut client| async move {
                        client
                            .update_vectors(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                VectorOperations::DeleteVectors(ids, vector_names) => {
                    let request = &internal_delete_vectors(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        ids.points,
                        vector_names.clone(),
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .delete_vectors(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                VectorOperations::DeleteVectorsByFilter(filter, vector_names) => {
                    let request = &internal_delete_vectors_by_filter(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        filter,
                        vector_names.clone(),
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .delete_vectors(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
            },
            CollectionUpdateOperations::PayloadOperation(payload_ops) => match payload_ops {
                PayloadOps::SetPayload(set_payload) => {
                    let request = &internal_set_payload(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        set_payload,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .set_payload(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                PayloadOps::DeletePayload(delete_payload) => {
                    let request = &internal_delete_payload(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        delete_payload,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .delete_payload(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                PayloadOps::ClearPayload { points } => {
                    let request = &internal_clear_payload(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        points,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .clear_payload(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                PayloadOps::ClearPayloadByFilter(filter) => {
                    let request = &internal_clear_payload_by_filter(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        filter,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .clear_payload(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                PayloadOps::OverwritePayload(set_payload) => {
                    let request = &internal_set_payload(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        set_payload,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .overwrite_payload(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
            },
            CollectionUpdateOperations::FieldIndexOperation(field_index_op) => match field_index_op
            {
                FieldIndexOperations::CreateIndex(create_index) => {
                    let request = &internal_create_index(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        create_index,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .create_field_index(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                FieldIndexOperations::DeleteIndex(delete_index) => {
                    let request = &internal_delete_index(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        delete_index,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .delete_field_index(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
            },
            CollectionUpdateOperations::VectorNameOperation(vector_name_op) => match vector_name_op
            {
                VectorNameOperations::CreateVectorName(create) => {
                    let request = &internal_create_vector_name(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        create,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .create_vector_name(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
                VectorNameOperations::DeleteVectorName(delete) => {
                    let request = &internal_delete_vector_name(
                        shard_id,
                        operation.clock_tag,
                        collection_name,
                        delete,
                        wait,
                        timeout,
                        ordering,
                    );
                    self.with_points_client(|mut client| async move {
                        client
                            .delete_vector_name(tonic::Request::new(request.clone()))
                            .await
                    })
                    .await?
                    .into_inner()
                }
            },
            #[cfg(feature = "staging")]
            CollectionUpdateOperations::StagingOperation(staging_op) => {
                // TODO: Add gRPC support to forward staging operations to remote shards
                // For now, staging operations only execute on local shards
                match staging_op {
                    shard::operations::staging::StagingOperations::Delay(delay_op) => {
                        let delay =
                            std::time::Duration::from_secs_f64(delay_op.duration_sec.into_inner());
                        log::debug!(
                            "StagingOperation::Delay: skipping remote shard {} (duration: {delay:?})",
                            self.id
                        );
                    }
                    shard::operations::staging::StagingOperations::UntaggedUpdate(_) => {
                        log::debug!(
                            "StagingOperation::UntaggedUpdate: skipping remote shard {}",
                            self.id
                        );
                    }
                }
                timer.set_success(true);
                return Ok(UpdateResult {
                    operation_id: None,
                    status: crate::operations::types::UpdateStatus::Completed,
                    clock_tag: operation.clock_tag,
                });
            }
        };

        if let Some(hw_usage) = point_operation_response.hardware_usage {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        match point_operation_response.result {
            None => Err(CollectionError::service_error(
                "Malformed UpdateResult type".to_string(),
            )),
            Some(update_result) => update_result.try_into().map_err(|e: Status| e.into()),
        }
    }

    /// Recover a shard at the remote from the given public `url`.
    ///
    /// # Warning
    ///
    /// This method specifies a timeout of 24 hours.
    ///
    /// Setting an API key may leak when requesting a snapshot file from a malicious server.
    /// This is potentially dangerous if a user has control over what URL is accessed.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn recover_shard_snapshot_from_url(
        &self,
        collection_name: &str,
        shard_id: ShardId,
        url: &Url,
        snapshot_priority: SnapshotPriority,
        api_key: Option<&str>,
        from_peer_id: PeerId,
    ) -> CollectionResult<RecoverSnapshotResponse> {
        let res = self
            .with_shard_snapshots_client_timeout(
                |mut client| async move {
                    client
                        .recover(RecoverShardSnapshotRequest {
                            collection_name: collection_name.into(),
                            shard_id,
                            snapshot_location: Some(ShardSnapshotLocation {
                                location: Some(Location::Url(url.to_string())),
                            }),
                            snapshot_priority: api::grpc::qdrant::ShardSnapshotPriority::from(
                                snapshot_priority,
                            ) as i32,
                            checksum: None,
                            api_key: api_key.map(Into::into),
                            from_peer_id: Some(from_peer_id),
                        })
                        .await
                },
                Some(SHARD_SNAPSHOT_TRANSFER_RECOVER_TIMEOUT),
                api::grpc::transport_channel_pool::DEFAULT_RETRIES,
            )
            .await?
            .into_inner();
        Ok(res)
    }

    /// Wait for a local shard on the remote to get into a certain state
    pub async fn wait_for_shard_state(
        &self,
        collection_name: &str,
        shard_id: ShardId,
        state: ReplicaState,
        timeout: Duration,
    ) -> CollectionResult<CollectionOperationResponse> {
        let res = self
            .with_collections_client(|mut client| async move {
                let mut wait_for_shard_request = tonic::Request::new(WaitForShardStateRequest {
                    collection_name: collection_name.into(),
                    shard_id,
                    state: api::grpc::qdrant::ReplicaState::from(state) as i32,
                    timeout: timeout.as_secs_f32().ceil() as u64,
                });
                wait_for_shard_request.set_timeout(timeout);
                client.wait_for_shard_state(wait_for_shard_request).await
            })
            .await?
            .into_inner();
        Ok(res)
    }

    /// Request the recovery point on the remote shard
    pub async fn shard_recovery_point(
        &self,
        collection_name: &str,
        shard_id: ShardId,
    ) -> CollectionResult<RecoveryPoint> {
        let RemoteRecoveryPoint {
            recovery_point,
            tagged_records: _,
        } = self
            .shard_recovery_point_with_tagged_records(collection_name, shard_id)
            .await?;

        Ok(recovery_point)
    }

    /// Request the recovery point on the remote shard, with how many records its WAL delta scan can
    /// read
    pub async fn shard_recovery_point_with_tagged_records(
        &self,
        collection_name: &str,
        shard_id: ShardId,
    ) -> CollectionResult<RemoteRecoveryPoint> {
        let res = self
            .with_collections_client(|mut client| async move {
                client
                    .get_shard_recovery_point(GetShardRecoveryPointRequest {
                        collection_name: collection_name.into(),
                        shard_id,
                    })
                    .await
            })
            .await?
            .into_inner();

        let GetShardRecoveryPointResponse {
            recovery_point,
            time: _,
            tagged_records,
        } = res;

        let Some(recovery_point) = recovery_point else {
            return Err(CollectionError::service_error(
                "Recovery point data is missing in recovery point response",
            ));
        };

        let recovery_point = RecoveryPoint::try_from(recovery_point)?;

        Ok(RemoteRecoveryPoint {
            recovery_point,
            tagged_records,
        })
    }

    /// Request the points changed by orphan operations on the remote shard
    ///
    /// See [`crate::orphan_points::find_orphan_points`] for `source_clocks`.
    pub async fn shard_orphan_points(
        &self,
        collection_name: &str,
        shard_id: ShardId,
        source_clocks: &RecoveryPoint,
    ) -> CollectionResult<OrphanPoints> {
        let res = self
            .with_collections_client(|mut client| async move {
                client
                    .get_shard_orphan_points(GetShardOrphanPointsRequest {
                        collection_name: collection_name.into(),
                        shard_id,
                        source_clocks: Some(source_clocks.into()),
                    })
                    .await
            })
            .await?
            .into_inner();

        let Some(orphan_points) = res.orphan_points else {
            return Err(CollectionError::service_error(
                "Orphan points data is missing in orphan points response",
            ));
        };

        Ok(orphan_points.try_into()?)
    }

    /// Update the shard cutoff point on the remote shard
    pub async fn update_shard_cutoff_point(
        &self,
        collection_name: &str,
        shard_id: ShardId,
        cutoff: &RecoveryPoint,
    ) -> CollectionResult<()> {
        self.with_collections_client(|mut client| async move {
            client
                .update_shard_cutoff_point(UpdateShardCutoffPointRequest {
                    collection_name: collection_name.into(),
                    shard_id,
                    cutoff: Some(cutoff.into()),
                })
                .await
        })
        .await?;
        Ok(())
    }

    /// Get optimizations info from the remote shard via gRPC.
    pub async fn optimizations(
        &self,
        options: OptimizationsRequestOptions,
    ) -> CollectionResult<OptimizationsResponse> {
        let res = self
            .with_collections_client(|mut client| async move {
                client
                    .get_shard_optimizations(GetShardOptimizationsRequest {
                        collection_name: self.collection_id.clone(),
                        shard_id: self.id,
                        with_queued: options.queued,
                        completed_limit: options.completed_limit.map(|l| l as u32),
                        with_idle_segments: options.idle_segments,
                    })
                    .await
            })
            .await?
            .into_inner();

        let response: OptimizationsResponse = serde_json::from_slice(&res.optimizations_json)
            .map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to deserialize optimizations response from remote shard: {err}"
                ))
            })?;

        Ok(response)
    }

    pub async fn memory_report(
        &self,
    ) -> CollectionResult<crate::common::memory_reporter::CollectionMemoryReport> {
        let res = self
            .with_collections_client(|mut client| async move {
                client
                    .get_shard_memory_report(api::grpc::qdrant::GetShardMemoryReportRequest {
                        collection_name: self.collection_id.clone(),
                        shard_id: self.id,
                    })
                    .await
            })
            .await?
            .into_inner();

        let report: crate::common::memory_reporter::CollectionMemoryReport =
            serde_json::from_slice(&res.memory_report_json).map_err(|err| {
                CollectionError::service_error(format!(
                    "Failed to deserialize memory report from remote shard: {err}"
                ))
            })?;

        Ok(report)
    }

    pub async fn health_check(&self) -> CollectionResult<()> {
        let _ = self
            .with_qdrant_client(|mut client| async move {
                client.health_check(HealthCheckRequest {}).await
            })
            .await?
            .into_inner();

        Ok(())
    }

    /// Validate timeout before making a read operation.
    /// - detect elapsed timeouts early to avoid unnecessary traffic
    /// - round up to the nearest second to well with our internal timeout handling
    ///
    /// Returns a new timeout value if the input is valid, otherwise an error.
    pub fn process_read_timeout(
        timeout: Option<Duration>,
        operation: &str,
    ) -> CollectionResult<Option<Duration>> {
        match timeout {
            None => Ok(timeout),
            Some(t) if t.is_zero() => Err(CollectionError::timeout(Duration::ZERO, operation)),
            Some(t) => {
                // round up to avoid losing completely timeouts that are under 1 second
                let timeout_secs = t.as_secs_f32().ceil() as u64;
                Ok(Some(Duration::from_secs(timeout_secs)))
            }
        }
    }
}

// New-type to own the type in the crate for conversions via From
pub struct CollectionCoreSearchRequest<'a>(pub(crate) (CollectionId, &'a CoreSearchRequest));

#[async_trait]
impl ShardOperation for RemoteShard {
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn update(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateResult> {
        // `RemoteShard::execute_update_operation` is cancel safe, so this method is cancel safe.

        // targets the shard explicitly
        let shard_id = Some(self.id);
        self.execute_update_operation(
            shard_id,
            self.collection_id.clone(),
            operation,
            wait,
            timeout,
            None,
        )
        .await
    }

    async fn scroll_by(
        &self,
        request: Arc<ScrollRequestInternal>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let processed_timeout = Self::process_read_timeout(timeout, "scroll")?;
        let ScrollRequestInternal {
            filter,
            offset,
            limit,
            with_payload,
            with_vector,
            order_by,
        } = request.as_ref();

        let with_payload = with_payload
            .as_ref()
            .cloned()
            .unwrap_or_else(ScrollRequestInternal::default_with_payload);

        let is_payload_required = with_payload.is_required();
        let order_by = order_by.clone().map(OrderBy::from);
        let filter = filter.clone();

        let scroll_points = ScrollPoints {
            collection_name: self.collection_id.clone(),
            filter: filter.map(api::grpc::qdrant::Filter::from),
            offset: offset.map(ExtendedPointId::into),
            limit: limit.map(|x| x as u32),
            with_payload: Some(WithPayloadSelector::from(with_payload)),
            with_vectors: Some(with_vector.clone().into()),
            read_consistency: None,
            shard_key_selector: None,
            order_by: order_by.map(api::grpc::qdrant::OrderBy::from),
            timeout: processed_timeout.map(|t| t.as_secs()),
        };
        let scroll_request = &ScrollPointsInternal {
            scroll_points: Some(scroll_points),
            shard_id: Some(self.id),
        };

        let scroll_response = self
            .with_points_client(|mut client| async move {
                let mut request = tonic::Request::new(scroll_request.clone());
                if let Some(timeout) = processed_timeout {
                    request.set_timeout(timeout);
                }
                client.scroll(request).await
            })
            .await?
            .into_inner();

        if let Some(hw_usage) = scroll_response.usage.unwrap_or_default().hardware {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        let result: Result<Vec<RecordInternal>, Status> = scroll_response
            .result
            .into_iter()
            .map(|point| try_record_from_grpc(point, is_payload_required))
            .collect();

        result.map_err(|e| e.into())
    }

    async fn local_scroll_by_id(
        &self,
        _offset: Option<ExtendedPointId>,
        _limit: usize,
        _with_payload_interface: &WithPayloadInterface,
        _with_vector: &WithVector,
        _filter: Option<&Filter>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        _timeout: Option<Duration>,
        _overwrite_deferred: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        debug_assert!(false, "RemoteShard does not support local_scroll_by_id");
        Err(CollectionError::service_error(
            "RemoteShard does not support local_scroll_by_id".to_string(),
        ))
    }

    async fn info(&self) -> CollectionResult<CollectionInfo> {
        let get_collection_info_request = GetCollectionInfoRequest {
            collection_name: self.collection_id.clone(),
        };
        let request = &GetCollectionInfoRequestInternal {
            get_collection_info_request: Some(get_collection_info_request),
            shard_id: self.id,
        };
        let get_collection_response = self
            .with_collections_client(|mut client| async move {
                client.get(tonic::Request::new(request.clone())).await
            })
            .await?
            .into_inner();

        let result: Result<CollectionInfo, Status> = get_collection_response.try_into();
        result.map_err(|e| e.into())
    }

    async fn core_search(
        &self,
        batch_request: Arc<CoreSearchRequestBatch>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        idf_stats: Option<Arc<QueryIdfStats>>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let processed_timeout = Self::process_read_timeout(timeout, "search")?;
        let mut timer = ScopeDurationMeasurer::new(&self.telemetry_search_durations);
        timer.set_success(false);

        let search_points = batch_request
            .searches
            .iter()
            .map(|s| CollectionCoreSearchRequest((self.collection_id.clone(), s)).into())
            .collect();

        let request = &CoreSearchBatchPointsInternal {
            collection_name: self.collection_id.clone(),
            search_points,
            shard_id: Some(self.id),
            timeout: processed_timeout.map(|t| t.as_secs()),
            idf_stats: idf_stats.as_deref().map(query_idf_stats_to_proto),
        };
        let search_batch_response = self
            .with_points_client(|mut client| async move {
                let mut request = tonic::Request::new(request.clone());

                if let Some(timeout) = processed_timeout {
                    request.set_timeout(timeout);
                }

                client.core_search_batch(request).await
            })
            .await?
            .into_inner();

        let SearchBatchResponse {
            result,
            time: _,
            usage,
        } = search_batch_response;

        if let Some(hw_usage) = usage.unwrap_or_default().hardware {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        let result: Result<Vec<Vec<ScoredPoint>>, Status> = result
            .into_iter()
            .zip(batch_request.searches.iter())
            .map(|(batch_result, request)| {
                let is_payload_required = request
                    .with_payload
                    .as_ref()
                    .is_some_and(|with_payload| with_payload.is_required());

                batch_result
                    .result
                    .into_iter()
                    .map(|point| try_scored_point_from_grpc(point, is_payload_required))
                    .collect()
            })
            .collect();
        let result = result.map_err(|e| e.into());
        if result.is_ok() {
            timer.set_success(true);
        }
        result
    }

    async fn count(
        &self,
        request: Arc<CountRequestInternal>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        // TODO(deferred): Find a solution for this parameter, and don't` simply ignore it. E.g. we might call `count` directly and remove the parameter from the trait signature.
        _deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<CountResult> {
        let processed_timeout = Self::process_read_timeout(timeout, "count")?;
        let count_points = CountPoints {
            collection_name: self.collection_id.clone(),
            filter: request.filter.clone().map(Filter::into),
            exact: Some(request.exact),
            read_consistency: None,
            shard_key_selector: None,
            timeout: processed_timeout.map(|t| t.as_secs()),
        };

        let count_request = &CountPointsInternal {
            count_points: Some(count_points),
            shard_id: Some(self.id),
        };
        let count_response = self
            .with_points_client(|mut client| async move {
                let mut request = tonic::Request::new(count_request.clone());
                if let Some(timeout) = processed_timeout {
                    request.set_timeout(timeout);
                }
                client.count(request).await
            })
            .await?
            .into_inner();

        let CountResponse {
            result,
            time: _,
            usage,
        } = count_response;

        if let Some(hw_usage) = usage.unwrap_or_default().hardware {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        result.map_or_else(
            || {
                Err(CollectionError::service_error(
                    "Unexpected empty CountResult".to_string(),
                ))
            },
            |count_result| Ok(count_result.into()),
        )
    }

    async fn retrieve(
        &self,
        request: Arc<PointRequestInternal>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        // TODO(deferred): Find a solution for this parameter, and don't simply ignore it.
        _deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let processed_timeout = Self::process_read_timeout(timeout, "retrieve")?;
        let get_points = GetPoints {
            collection_name: self.collection_id.clone(),
            ids: request
                .ids
                .iter()
                .copied()
                .map(ExtendedPointId::into)
                .collect(),
            with_payload: request.with_payload.clone().map(WithPayloadInterface::into),
            with_vectors: Some(with_vector.clone().into()),
            read_consistency: None,
            shard_key_selector: None,
            timeout: processed_timeout.map(|t| t.as_secs()),
        };
        let get_request = &GetPointsInternal {
            get_points: Some(get_points),
            shard_id: Some(self.id),
        };

        let get_response = self
            .with_points_client(|mut client| async move {
                let mut request = tonic::Request::new(get_request.clone());
                if let Some(timeout) = processed_timeout {
                    request.set_timeout(timeout);
                }
                client.get(request).await
            })
            .await?
            .into_inner();

        if let Some(hw_usage) = get_response.usage.unwrap_or_default().hardware {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        let result: Result<Vec<RecordInternal>, Status> = get_response
            .result
            .into_iter()
            .map(|point| try_record_from_grpc(point, with_payload.enable))
            .collect();

        result.map_err(|e| e.into())
    }

    async fn query_batch(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        idf_stats: Option<Arc<QueryIdfStats>>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        let processed_timeout = Self::process_read_timeout(timeout, "query_batch")?;
        let mut timer = ScopeDurationMeasurer::new(&self.telemetry_search_durations);
        timer.set_success(false);

        let requests = requests.as_ref();
        let idf_stats_proto = idf_stats.as_deref().map(query_idf_stats_to_proto);

        let batch_response = self
            .with_points_client(|mut client| {
                let idf_stats_proto = idf_stats_proto.clone();
                async move {
                    let query_points = requests
                        .iter()
                        .map(|request| QueryShardPoints::from(request.clone()))
                        .collect();

                    let request = QueryBatchPointsInternal {
                        collection_name: self.collection_id.clone(),
                        query_points,
                        shard_id: Some(self.id),
                        timeout: processed_timeout.map(|t| t.as_secs()),
                        idf_stats: idf_stats_proto,
                    };

                    let mut request = tonic::Request::new(request);

                    if let Some(timeout) = processed_timeout {
                        request.set_timeout(timeout);
                    }

                    client.query_batch(request).await
                }
            })
            .await?
            .into_inner();

        let QueryBatchResponseInternal {
            results,
            time: _,
            hardware_usage,
            inference_usage: _, // Remote shards don't have inference usage, so we can ignore it
        } = batch_response;

        if let Some(hw_usage) = hardware_usage {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        let result = results
            .into_iter()
            .zip(requests.iter())
            .map(|(query_result, request)| {
                let is_payload_required = request.with_payload.is_required();

                query_result
                    .intermediate_results
                    .into_iter()
                    .map(|intermediate| {
                        intermediate
                            .result
                            .into_iter()
                            .map(|point| try_scored_point_from_grpc(point, is_payload_required))
                            .collect()
                    })
                    .collect()
            })
            .try_collect()?;

        timer.set_success(true);

        Ok(result)
    }

    async fn collect_idf_statistics(
        &self,
        query_idf: Arc<QueryIdfStats>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Option<QueryIdfStats>> {
        let processed_timeout = Self::process_read_timeout(timeout, "collect_idf_statistics")?;
        let idf_proto = query_idf_stats_to_proto(query_idf.as_ref());

        let response = self
            .with_points_client(|mut client| {
                let idf_proto = idf_proto.clone();
                async move {
                    let request = CollectIdfStatisticsInternal {
                        collection_name: self.collection_id.clone(),
                        shard_id: Some(self.id),
                        idf_stats: Some(idf_proto),
                        timeout: processed_timeout.map(|t| t.as_secs()),
                    };
                    let mut request = tonic::Request::new(request);
                    if let Some(timeout) = processed_timeout {
                        request.set_timeout(timeout);
                    }
                    match client.collect_idf_statistics(request).await {
                        Ok(response) => Ok(Some(response.into_inner())),
                        // Rolling-upgrade compatibility: older peers don't serve this RPC.
                        Err(status) if status.code() == tonic::Code::Unimplemented => Ok(None),
                        Err(status) => Err(status),
                    }
                }
            })
            .await?;

        let Some(CollectIdfStatisticsResponseInternal {
            idf_stats,
            hardware_usage,
            time: _,
        }) = response
        else {
            return Ok(None);
        };
        if let Some(hw_usage) = hardware_usage {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }
        let Some(idf_stats) = idf_stats else {
            return Err(CollectionError::service_error(
                "Missing idf_stats in CollectIdfStatisticsResponseInternal",
            ));
        };
        let stats = query_idf_stats_from_proto(idf_stats)?;
        Ok(Some(stats))
    }

    async fn facet(
        &self,
        request: Arc<FacetParams>,
        _search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        let processed_timeout = Self::process_read_timeout(timeout, "facet")?;
        let mut timer = ScopeDurationMeasurer::new(&self.telemetry_search_durations);
        timer.set_success(false);

        let FacetParams {
            key,
            limit,
            filter,
            exact,
        } = request.as_ref();

        let response = self
            .with_points_client(|mut client| async move {
                let request = &FacetCountsInternal {
                    collection_name: self.collection_id.clone(),
                    key: key.to_string(),
                    filter: filter.clone().map(api::grpc::qdrant::Filter::from),
                    limit: *limit as u64,
                    exact: *exact,
                    shard_id: self.id,
                    timeout: processed_timeout.map(|t| t.as_secs()),
                };

                let mut request = tonic::Request::new(request.clone());

                if let Some(timeout) = timeout {
                    request.set_timeout(timeout);
                }

                client.facet(request).await
            })
            .await?
            .into_inner();

        if let Some(hw_usage) = response.usage {
            hw::accumulate_request(HardwareData::from(hw_usage));
        }

        let hits = response
            .hits
            .into_iter()
            .map(FacetValueHit::try_from)
            .try_collect()?;

        let result = FacetResponse { hits };

        timer.set_success(true);

        Ok(result)
    }

    async fn stop_gracefully(self) {
        // No background operations to stop on RemoteShard
    }
}
