use std::sync::Arc;
use std::time::{Duration, Instant};

use api::grpc::qdrant::collections_internal_server::CollectionsInternal;
use api::grpc::qdrant::{
    CollectionOperationResponse, GetCollectionInfoRequestInternal, GetCollectionInfoResponse,
    GetShardMemoryReportRequest, GetShardMemoryReportResponse, GetShardOptimizationsRequest,
    GetShardOptimizationsResponse, GetShardOrphanPointsRequest, GetShardOrphanPointsResponse,
    GetShardRecoveryPointRequest, GetShardRecoveryPointResponse, InitiateShardTransferRequest,
    UpdateShardCutoffPointRequest, WaitForShardStateRequest,
};
use collection::shards::shard_holder::cleanup_marker::TransferCleanup;
use shard::operations::optimization::OptimizationsRequestOptions;
use storage::content_manager::toc::TableOfContent;
use storage::rbac::{AccessRequirements, Auth, CollectionPass};
use tonic::{Request, Response, Status};

use super::validate_and_log;
use crate::tonic::api::collections_common::get;
use crate::tonic::auth::extract_auth;

fn access_pass<'a>(auth: &'a Auth, collection_name: &'a str) -> Result<CollectionPass<'a>, Status> {
    auth.check_collection_access(
        collection_name,
        AccessRequirements::new().write().manage().extras(),
        "internal_collection_access",
    )
    .map_err(Status::from)
}

pub struct CollectionsInternalService {
    toc: Arc<TableOfContent>,
}

impl CollectionsInternalService {
    pub fn new(toc: Arc<TableOfContent>) -> Self {
        Self { toc }
    }
}

#[tonic::async_trait]
impl CollectionsInternal for CollectionsInternalService {
    async fn get(
        &self,
        mut request: Request<GetCollectionInfoRequestInternal>,
    ) -> Result<Response<GetCollectionInfoResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);
        let GetCollectionInfoRequestInternal {
            get_collection_info_request,
            shard_id,
        } = request.into_inner();

        let get_collection_info_request = get_collection_info_request
            .ok_or_else(|| Status::invalid_argument("GetCollectionInfoRequest is missing"))?;

        get(
            self.toc.as_ref(),
            get_collection_info_request,
            &auth,
            Some(shard_id),
        )
        .await
    }

    async fn initiate(
        &self,
        request: Request<InitiateShardTransferRequest>,
    ) -> Result<Response<CollectionOperationResponse>, Status> {
        // TODO: Ensure cancel safety!

        validate_and_log(request.get_ref());
        let timing = Instant::now();
        let InitiateShardTransferRequest {
            collection_name,
            shard_id,
            from_peer_id,
            cleanup_required,
        } = request.into_inner();

        // TODO: Ensure cancel safety!
        self.toc
            .initiate_receiving_shard(
                collection_name,
                shard_id,
                from_peer_id,
                TransferCleanup::from_flag(cleanup_required),
            )
            .await?;

        let response = CollectionOperationResponse {
            result: true,
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }

    async fn wait_for_shard_state(
        &self,
        mut request: Request<WaitForShardStateRequest>,
    ) -> Result<Response<CollectionOperationResponse>, Status> {
        let auth = extract_auth(&mut request);
        let request = request.into_inner();
        validate_and_log(&request);

        let timing = Instant::now();
        let WaitForShardStateRequest {
            collection_name,
            shard_id,
            state,
            timeout,
        } = request;
        let state = state.try_into()?;
        let timeout = Duration::from_secs(timeout);

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        // Wait for replica state
        collection_read
            .wait_local_shard_replica_state(shard_id, state, timeout)
            .await
            .map_err(|err| {
                Status::aborted(format!(
                    "Failed to wait for shard {shard_id} to get into {state:?} state: {err}"
                ))
            })?;

        let response = CollectionOperationResponse {
            result: true,
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }

    async fn get_shard_recovery_point(
        &self,
        mut request: Request<GetShardRecoveryPointRequest>,
    ) -> Result<Response<GetShardRecoveryPointResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);

        let timing = Instant::now();
        let GetShardRecoveryPointRequest {
            collection_name,
            shard_id,
        } = request.into_inner();

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        // Get shard recovery point
        let recovery_point = collection_read
            .shard_recovery_point(shard_id)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to get recovery point for shard {shard_id}: {err}"
                ))
            })?;

        let tagged_records = collection_read
            .shard_tagged_records(shard_id)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to get tagged records for shard {shard_id}: {err}"
                ))
            })?;

        let response = GetShardRecoveryPointResponse {
            recovery_point: Some(recovery_point.into()),
            time: timing.elapsed().as_secs_f64(),
            tagged_records: Some(tagged_records),
        };
        Ok(Response::new(response))
    }

    async fn update_shard_cutoff_point(
        &self,
        mut request: Request<UpdateShardCutoffPointRequest>,
    ) -> Result<Response<CollectionOperationResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);

        let timing = Instant::now();
        let UpdateShardCutoffPointRequest {
            collection_name,
            shard_id,
            cutoff,
        } = request.into_inner();

        let cutoff = cutoff.ok_or_else(|| Status::invalid_argument("Missing cutoff point"))?;

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        // Set the shard cutoff point
        collection_read
            .update_shard_cutoff_point(shard_id, &cutoff.try_into()?)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to set shard cutoff point for shard {shard_id}: {err}"
                ))
            })?;

        let response = CollectionOperationResponse {
            result: true,
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }

    async fn get_shard_orphan_points(
        &self,
        mut request: Request<GetShardOrphanPointsRequest>,
    ) -> Result<Response<GetShardOrphanPointsResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);

        let timing = Instant::now();
        let GetShardOrphanPointsRequest {
            collection_name,
            shard_id,
            source_clocks,
        } = request.into_inner();

        let source_clocks =
            source_clocks.ok_or_else(|| Status::invalid_argument("Missing source clocks"))?;

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        // Find the points changed by orphan operations
        let orphan_points = collection_read
            .find_orphan_points(shard_id, &source_clocks.try_into()?)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to find orphan points for shard {shard_id}: {err}"
                ))
            })?;

        let response = GetShardOrphanPointsResponse {
            orphan_points: Some(orphan_points.into()),
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }

    async fn get_shard_optimizations(
        &self,
        mut request: Request<GetShardOptimizationsRequest>,
    ) -> Result<Response<GetShardOptimizationsResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);

        let timing = Instant::now();
        let GetShardOptimizationsRequest {
            collection_name,
            shard_id,
            with_queued,
            completed_limit,
            with_idle_segments,
        } = request.into_inner();

        let options = OptimizationsRequestOptions {
            queued: with_queued,
            completed_limit: completed_limit.map(|l| l as usize),
            idle_segments: with_idle_segments,
        };

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        let optimizations_response = collection_read
            .local_shard_optimizations(shard_id, options)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to get optimizations for shard {shard_id}: {err}"
                ))
            })?;

        let optimizations_json = serde_json::to_vec(&optimizations_response).map_err(|err| {
            Status::internal(format!("Failed to serialize optimizations response: {err}"))
        })?;

        let response = GetShardOptimizationsResponse {
            optimizations_json,
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }

    async fn get_shard_memory_report(
        &self,
        mut request: Request<GetShardMemoryReportRequest>,
    ) -> Result<Response<GetShardMemoryReportResponse>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);

        let timing = Instant::now();
        let GetShardMemoryReportRequest {
            collection_name,
            shard_id,
        } = request.into_inner();

        let collection_read = self
            .toc
            .get_collection(&access_pass(&auth, &collection_name)?)
            .await
            .map_err(|err| {
                Status::not_found(format!(
                    "Collection {collection_name} could not be found: {err}"
                ))
            })?;

        let memory_report = collection_read
            .local_shard_memory_report(shard_id)
            .await
            .map_err(|err| {
                Status::internal(format!(
                    "Failed to get memory report for shard {shard_id}: {err}"
                ))
            })?;

        let memory_report_json = serde_json::to_vec(&memory_report)
            .map_err(|err| Status::internal(format!("Failed to serialize memory report: {err}")))?;

        let response = GetShardMemoryReportResponse {
            memory_report_json,
            time: timing.elapsed().as_secs_f64(),
        };
        Ok(Response::new(response))
    }
}
