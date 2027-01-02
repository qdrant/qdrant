use std::any;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use api::grpc::HardwareUsage;
use api::grpc::qdrant::points_internal_server::PointsInternal;
use api::grpc::qdrant::{
    ClearPayloadPointsInternal, CollectIdfStatisticsInternal, CollectIdfStatisticsResponseInternal,
    CoreSearchBatchPointsInternal, CountPointsInternal, CountResponse,
    CreateFieldIndexCollectionInternal, CreateVectorNameInternal,
    DeleteFieldIndexCollectionInternal, DeletePayloadPointsInternal, DeletePointsInternal,
    DeleteVectorNameInternal, DeleteVectorsInternal, FacetCountsInternal, FacetResponseInternal,
    GetPointsInternal, GetResponse, IntermediateResult, PointsOperationResponseInternal,
    QueryBatchPointsInternal, QueryBatchResponseInternal, QueryResultInternal, QueryShardPoints,
    RecommendPointsInternal, RecommendResponse, ScrollPointsInternal, ScrollResponse,
    SearchBatchResponse, SetPayloadPointsInternal, SyncPointsInternal, UpdateBatchInternal,
    UpdateVectorsInternal, UpsertPointsInternal,
};
use api::grpc::update_operation::Update;
use collection::operations::conversions::{query_idf_stats_from_proto, query_idf_stats_to_proto};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::universal_query::shard_query::ShardQueryRequest;
use collection::shards::shard::ShardId;
use common::ambient::{AmbientContext, AmbientFutureExt};
use itertools::Itertools;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::data_types::query_context::QueryIdfStats;
use segment::json_path::JsonPath;
use segment::types::Filter;
use storage::content_manager::toc::TableOfContent;
use storage::content_manager::toc::request_hw_counter::RequestHwCounter;
use storage::rbac::Auth;
use tonic::{Request, Response, Status};

use super::query_common::*;
use super::update_common::*;
use super::validate_and_log;
use crate::common::inference::api_keys::extract_inference_auth;
use crate::common::inference::params::InferenceParams;
use crate::common::strict_mode::*;
use crate::common::update::InternalUpdateParams;
use crate::settings::ServiceConfig;
use crate::tonic::auth::extract_auth;

/// This API is intended for P2P communication within a distributed deployment.
///
/// Note: unlike the public `PointsService`, this service does NOT attach
/// `CollectionName` to gRPC responses. Internal endpoints
/// (`/qdrant.PointsInternal/…`) are not in `GRPC_ENDPOINT_WHITELIST`, so
/// attaching a collection name would have no effect on `/metrics` output.
pub struct PointsInternalService {
    toc: Arc<TableOfContent>,
    service_config: ServiceConfig,
}

impl PointsInternalService {
    pub fn new(toc: Arc<TableOfContent>, service_config: ServiceConfig) -> Self {
        Self {
            toc,
            service_config,
        }
    }

    async fn sync_internal(
        &self,
        sync_points_internal: SyncPointsInternal,
        auth: Auth,
        inference_params: InferenceParams,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let SyncPointsInternal {
            sync_points,
            shard_id,
            clock_tag,
            wait_override,
        } = sync_points_internal;

        let sync_points = extract_internal_request(sync_points)?;

        // Exclude the `inference_usage` for internal call
        let (response, _inference_usage) = sync(
            self.toc.clone(),
            sync_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            inference_params,
        )
        .await?
        .into_inner();

        Ok(Response::new(response))
    }

    async fn upsert_internal(
        &self,
        upsert_points_internal: UpsertPointsInternal,
        auth: Auth,
        inference_params: InferenceParams,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let UpsertPointsInternal {
            upsert_points,
            shard_id,
            clock_tag,
            wait_override,
            raw_points,
        } = upsert_points_internal;

        let upsert_points = extract_internal_request(upsert_points)?;

        if !raw_points.is_empty() {
            if !upsert_points.points.is_empty() {
                return Err(Status::invalid_argument(
                    "An upsert request must carry either `points` or `raw_points`, never both",
                ));
            }

            let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
                upsert_points.collection_name.clone(),
            );

            return upsert_raw(
                self.toc.clone(),
                upsert_points.collection_name,
                raw_points,
                upsert_points.wait,
                upsert_points.ordering,
                upsert_points.timeout,
                InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
                auth,
                hw_metrics,
            )
            .await;
        }

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            upsert_points.collection_name.clone(),
        );

        upsert(
            StrictModeCheckedInternalTocProvider::new(&self.toc),
            upsert_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            inference_params.clone(),
            hw_metrics,
        )
        .await
    }

    async fn delete_internal(
        &self,
        delete_points_internal: DeletePointsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let DeletePointsInternal {
            delete_points,
            shard_id,
            clock_tag,
            wait_override,
        } = delete_points_internal;

        let delete_points = extract_internal_request(delete_points)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            delete_points.collection_name.clone(),
        );

        delete(
            UncheckedTocProvider::new_unchecked(&self.toc),
            delete_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn update_vectors_internal(
        &self,
        update_vectors_internal: UpdateVectorsInternal,
        auth: Auth,
        inference_params: InferenceParams,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let UpdateVectorsInternal {
            update_vectors,
            shard_id,
            clock_tag,
            wait_override,
        } = update_vectors_internal;

        let update_point_vectors = extract_internal_request(update_vectors)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            update_point_vectors.collection_name.clone(),
        );

        crate::tonic::api::update_common::update_vectors(
            StrictModeCheckedInternalTocProvider::new(&self.toc),
            update_point_vectors,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            inference_params.clone(),
            hw_metrics,
        )
        .await
    }

    async fn delete_vectors_internal(
        &self,
        delete_vectors_internal: DeleteVectorsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let DeleteVectorsInternal {
            delete_vectors,
            shard_id,
            clock_tag,
            wait_override,
        } = delete_vectors_internal;

        let delete_point_vectors = extract_internal_request(delete_vectors)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            delete_point_vectors.collection_name.clone(),
        );

        crate::tonic::api::update_common::delete_vectors(
            UncheckedTocProvider::new_unchecked(&self.toc),
            delete_point_vectors,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn set_payload_internal(
        &self,
        set_payload_internal: SetPayloadPointsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let SetPayloadPointsInternal {
            set_payload_points,
            shard_id,
            clock_tag,
            wait_override,
        } = set_payload_internal;

        let set_payload_points = extract_internal_request(set_payload_points)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            set_payload_points.collection_name.clone(),
        );

        set_payload(
            StrictModeCheckedInternalTocProvider::new(&self.toc),
            set_payload_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn overwrite_payload_internal(
        &self,
        overwrite_payload_internal: SetPayloadPointsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let SetPayloadPointsInternal {
            set_payload_points,
            shard_id,
            clock_tag,
            wait_override,
        } = overwrite_payload_internal;

        let set_payload_points = extract_internal_request(set_payload_points)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            set_payload_points.collection_name.clone(),
        );

        overwrite_payload(
            StrictModeCheckedInternalTocProvider::new(&self.toc),
            set_payload_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn delete_payload_internal(
        &self,
        delete_payload_internal: DeletePayloadPointsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let DeletePayloadPointsInternal {
            delete_payload_points,
            shard_id,
            clock_tag,
            wait_override,
        } = delete_payload_internal;

        let delete_payload_points = extract_internal_request(delete_payload_points)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            delete_payload_points.collection_name.clone(),
        );

        delete_payload(
            UncheckedTocProvider::new_unchecked(&self.toc),
            delete_payload_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn clear_payload_internal(
        &self,
        clear_payload_internal: ClearPayloadPointsInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let ClearPayloadPointsInternal {
            clear_payload_points,
            shard_id,
            clock_tag,
            wait_override,
        } = clear_payload_internal;

        let clear_payload_points = extract_internal_request(clear_payload_points)?;

        let hw_metrics = self.get_request_collection_hw_usage_counter_for_internal(
            clear_payload_points.collection_name.clone(),
        );

        clear_payload(
            UncheckedTocProvider::new_unchecked(&self.toc),
            clear_payload_points,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
            hw_metrics,
        )
        .await
    }

    async fn create_field_index_internal(
        &self,
        create_field_index_collection: CreateFieldIndexCollectionInternal,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let CreateFieldIndexCollectionInternal {
            create_field_index_collection,
            shard_id,
            clock_tag,
            wait_override,
        } = create_field_index_collection;

        create_field_index_internal(
            self.toc.clone(),
            extract_internal_request(create_field_index_collection)?,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
        )
        .await
    }

    async fn delete_field_index_internal(
        &self,
        delete_field_index_collection: DeleteFieldIndexCollectionInternal,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let DeleteFieldIndexCollectionInternal {
            delete_field_index_collection,
            shard_id,
            clock_tag,
            wait_override,
        } = delete_field_index_collection;

        delete_field_index_internal(
            self.toc.clone(),
            extract_internal_request(delete_field_index_collection)?,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
        )
        .await
    }

    async fn create_vector_name_internal(
        &self,
        request: CreateVectorNameInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let CreateVectorNameInternal {
            create_vector_name,
            shard_id,
            clock_tag,
            wait_override,
        } = request;

        create_vector_name_internal(
            self.toc.clone(),
            extract_internal_request(create_vector_name)?,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
        )
        .await
    }

    async fn delete_vector_name_internal(
        &self,
        request: DeleteVectorNameInternal,
        auth: Auth,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        let DeleteVectorNameInternal {
            delete_vector_name,
            shard_id,
            clock_tag,
            wait_override,
        } = request;

        delete_vector_name_internal(
            self.toc.clone(),
            extract_internal_request(delete_vector_name)?,
            InternalUpdateParams::from_grpc(shard_id, clock_tag, wait_override),
            auth,
        )
        .await
    }
}

pub async fn query_batch_internal(
    toc: &TableOfContent,
    collection_name: String,
    query_points: Vec<QueryShardPoints>,
    shard_selection: Option<ShardId>,
    timeout: Option<Duration>,
    request_hw_data: RequestHwCounter,
    idf_stats: Option<Arc<QueryIdfStats>>,
) -> Result<Response<QueryBatchResponseInternal>, Status> {
    let batch_requests: Vec<_> = query_points
        .into_iter()
        .map(ShardQueryRequest::try_from)
        .try_collect()?;

    let timing = Instant::now();

    // As this function is handling an internal request,
    // we can assume that shard_key is already resolved
    let shard_selection = match shard_selection {
        None => {
            debug_assert!(false, "Shard selection is expected for internal request");
            ShardSelectorInternal::All
        }
        Some(shard_id) => ShardSelectorInternal::ShardId(shard_id),
    };

    let batch_response = toc
        .query_batch_internal(
            &collection_name,
            batch_requests,
            shard_selection,
            timeout,
            idf_stats,
        )
        .measured(request_hw_data.get_counter())
        .await?;

    let response = QueryBatchResponseInternal {
        results: batch_response
            .into_iter()
            .map(|response| QueryResultInternal {
                intermediate_results: response
                    .into_iter()
                    .map(|intermediate| IntermediateResult {
                        result: intermediate.into_iter().map(From::from).collect_vec(),
                    })
                    .collect_vec(),
            })
            .collect(),
        time: timing.elapsed().as_secs_f64(),
        hardware_usage: request_hw_data.to_grpc_api(),
        inference_usage: None, // No inference in internal API
    };

    Ok(Response::new(response))
}

async fn facet_counts_internal(
    toc: &TableOfContent,
    request: FacetCountsInternal,
    request_hw_data: RequestHwCounter,
) -> Result<Response<FacetResponseInternal>, Status> {
    let timing = Instant::now();

    let FacetCountsInternal {
        collection_name,
        key,
        filter,
        limit,
        exact,
        shard_id,
        timeout,
    } = request;

    let shard_selection = ShardSelectorInternal::ShardId(shard_id);

    let request = FacetParams {
        key: JsonPath::from_str(&key)
            .map_err(|_| Status::invalid_argument("Failed to parse facet key"))?,
        limit: limit as usize,
        filter: filter.map(Filter::try_from).transpose()?,
        exact,
    };

    let response = toc
        .facet_internal(
            &collection_name,
            request,
            shard_selection,
            timeout.map(Duration::from_secs),
        )
        .measured(request_hw_data.get_counter())
        .await?;

    let FacetResponse { hits } = response;

    let response = FacetResponseInternal {
        hits: hits.into_iter().map(From::from).collect_vec(),
        time: timing.elapsed().as_secs_f64(),
        usage: request_hw_data.to_grpc_api(),
    };

    Ok(Response::new(response))
}

impl PointsInternalService {
    /// Generates a new `RequestHwCounter` for the request.
    /// This counter is indented to be used for internal requests.
    fn get_request_collection_hw_usage_counter_for_internal(
        &self,
        collection_name: String,
    ) -> RequestHwCounter {
        let counter = AmbientContext::request(
            &collection_name,
            self.toc.get_collection_hw_metrics(collection_name.clone()),
        );

        RequestHwCounter::new(counter, self.service_config.hardware_reporting())
    }
}

#[tonic::async_trait]
impl PointsInternal for PointsInternalService {
    async fn upsert(
        &self,
        mut request: Request<UpsertPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let api_keys = extract_inference_auth(&request);
        let inference_params = InferenceParams::new(api_keys, None);

        self.upsert_internal(request.into_inner(), auth, inference_params)
            .await
    }

    async fn delete(
        &self,
        mut request: Request<DeletePointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.delete_internal(request.into_inner(), auth).await
    }

    async fn update_vectors(
        &self,
        mut request: Request<UpdateVectorsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let api_keys = extract_inference_auth(&request);
        let inference_params = InferenceParams::new(api_keys, None);

        self.update_vectors_internal(request.into_inner(), auth, inference_params)
            .await
    }

    async fn delete_vectors(
        &self,
        mut request: Request<DeleteVectorsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.delete_vectors_internal(request.into_inner(), auth)
            .await
    }

    async fn set_payload(
        &self,
        mut request: Request<SetPayloadPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.set_payload_internal(request.into_inner(), auth).await
    }

    async fn overwrite_payload(
        &self,
        mut request: Request<SetPayloadPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.overwrite_payload_internal(request.into_inner(), auth)
            .await
    }

    async fn delete_payload(
        &self,
        mut request: Request<DeletePayloadPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.delete_payload_internal(request.into_inner(), auth)
            .await
    }

    async fn clear_payload(
        &self,
        mut request: Request<ClearPayloadPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.clear_payload_internal(request.into_inner(), auth)
            .await
    }

    async fn create_field_index(
        &self,
        request: Request<CreateFieldIndexCollectionInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        self.create_field_index_internal(request.into_inner()).await
    }

    async fn delete_field_index(
        &self,
        request: Request<DeleteFieldIndexCollectionInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        self.delete_field_index_internal(request.into_inner()).await
    }

    async fn create_vector_name(
        &self,
        mut request: Request<CreateVectorNameInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.create_vector_name_internal(request.into_inner(), auth)
            .await
    }

    async fn delete_vector_name(
        &self,
        mut request: Request<DeleteVectorNameInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        self.delete_vector_name_internal(request.into_inner(), auth)
            .await
    }

    async fn update_batch(
        &self,
        mut request: Request<UpdateBatchInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let api_keys = extract_inference_auth(&request);

        // Update operation doesn't specify explicit timeout yet
        let inference_params = InferenceParams::new(api_keys, None);

        let request_inner = request.into_inner();
        let batch_wait_override = request_inner.wait_override;

        let mut total_usage = HardwareUsage::default();

        let mut last_result = None;
        // This API:
        // - Sequentially applies all operations
        // - If one operation fails, it will report the error immediately
        // - If no operations are present, it will return an empty response
        // - If all operations are successful, it will return the last operation result
        for mut update in request_inner.operations {
            // Propagate batch-level wait_override to individual operations if not already set
            if let Some(batch_wo) = batch_wait_override
                && let Some(ref mut op) = update.update
            {
                match op {
                    Update::Sync(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::Upsert(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::Delete(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::UpdateVectors(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::DeleteVectors(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::SetPayload(inner) | Update::OverwritePayload(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::DeletePayload(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::ClearPayload(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::CreateFieldIndex(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::DeleteFieldIndex(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::CreateVectorName(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                    Update::DeleteVectorName(inner) => {
                        inner.wait_override.get_or_insert(batch_wo);
                    }
                }
            }

            let result = match update.update {
                None => {
                    return Err(Status::invalid_argument("Update is missing"));
                }
                Some(update) => match update {
                    Update::Sync(sync) => {
                        self.sync_internal(sync, auth.clone(), inference_params.clone())
                            .await?
                    }
                    Update::Upsert(upsert) => {
                        self.upsert_internal(upsert, auth.clone(), inference_params.clone())
                            .await?
                    }
                    Update::Delete(delete) => self.delete_internal(delete, auth.clone()).await?,
                    Update::UpdateVectors(update_vectors) => {
                        self.update_vectors_internal(
                            update_vectors,
                            auth.clone(),
                            inference_params.clone(),
                        )
                        .await?
                    }
                    Update::DeleteVectors(delete_vectors) => {
                        self.delete_vectors_internal(delete_vectors, auth.clone())
                            .await?
                    }
                    Update::SetPayload(set_payload) => {
                        self.set_payload_internal(set_payload, auth.clone()).await?
                    }
                    Update::OverwritePayload(overwrite_payload) => {
                        self.overwrite_payload_internal(overwrite_payload, auth.clone())
                            .await?
                    }
                    Update::DeletePayload(delete_payload) => {
                        self.delete_payload_internal(delete_payload, auth.clone())
                            .await?
                    }
                    Update::ClearPayload(clear_payload) => {
                        self.clear_payload_internal(clear_payload, auth.clone())
                            .await?
                    }
                    Update::CreateFieldIndex(create_field_index) => {
                        self.create_field_index_internal(create_field_index).await?
                    }
                    Update::DeleteFieldIndex(delete_field_index) => {
                        self.delete_field_index_internal(delete_field_index).await?
                    }
                    Update::CreateVectorName(op) => {
                        self.create_vector_name_internal(op, auth.clone()).await?
                    }
                    Update::DeleteVectorName(op) => {
                        self.delete_vector_name_internal(op, auth.clone()).await?
                    }
                },
            };
            let mut response = result.into_inner();

            if let Some(usage) = response.hardware_usage.take() {
                total_usage.add(usage);
            }

            last_result = Some(response)
        }

        if let Some(mut last_result) = last_result.take() {
            last_result.hardware_usage = Some(total_usage);
            Ok(Response::new(last_result))
        } else {
            // This response is possible if there are no operations in the request
            Ok(Response::new(PointsOperationResponseInternal {
                result: None,
                time: 0.0,
                hardware_usage: None,
                inference_usage: None, // No inference in internal API
            }))
        }
    }

    async fn core_search_batch(
        &self,
        mut request: Request<CoreSearchBatchPointsInternal>,
    ) -> Result<Response<SearchBatchResponse>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let CoreSearchBatchPointsInternal {
            collection_name,
            search_points,
            shard_id,
            timeout,
            idf_stats,
        } = request.into_inner();

        let idf_stats = idf_stats
            .map(query_idf_stats_from_proto)
            .transpose()?
            .map(Arc::new);
        let timeout = timeout.map(Duration::from_secs);

        // Individual `read_consistency` values are ignored by `core_search_batch`...
        //
        // search_points
        //     .iter_mut()
        //     .for_each(|search_points| search_points.read_consistency = None);

        let hw_data =
            self.get_request_collection_hw_usage_counter_for_internal(collection_name.clone());
        let res = core_search_list(
            self.toc.as_ref(),
            collection_name,
            search_points,
            None, // *Has* to be `None`!
            shard_id,
            auth,
            // Internal node-to-node call: routing is resolved by the coordinator.
            None,
            timeout,
            hw_data,
            idf_stats,
        )
        .await?;

        Ok(res)
    }

    async fn recommend(
        &self,
        mut request: Request<RecommendPointsInternal>,
    ) -> Result<Response<RecommendResponse>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let RecommendPointsInternal {
            recommend_points,
            ..  // shard_id - is not used in internal API,
            // because it is transformed into regular search requests on the first node
        } = request.into_inner();

        let mut recommend_points = recommend_points
            .ok_or_else(|| Status::invalid_argument("RecommendPoints is missing"))?;

        recommend_points.read_consistency = None; // *Have* to be `None`!

        let collection_name = recommend_points.collection_name.clone();

        let hw_data = self.get_request_collection_hw_usage_counter_for_internal(collection_name);
        let res = recommend(
            UncheckedTocProvider::new_unchecked(&self.toc),
            recommend_points,
            auth,
            // Internal node-to-node call: routing is resolved by the coordinator.
            None,
            hw_data,
        )
        .await?;

        Ok(res)
    }

    async fn scroll(
        &self,
        mut request: Request<ScrollPointsInternal>,
    ) -> Result<Response<ScrollResponse>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let ScrollPointsInternal {
            scroll_points,
            shard_id,
        } = request.into_inner();

        let mut scroll_points =
            scroll_points.ok_or_else(|| Status::invalid_argument("ScrollPoints is missing"))?;

        scroll_points.read_consistency = None; // *Have* to be `None`!

        let hw_data = self.get_request_collection_hw_usage_counter_for_internal(
            scroll_points.collection_name.clone(),
        );

        scroll(
            UncheckedTocProvider::new_unchecked(&self.toc),
            scroll_points,
            shard_id,
            auth,
            // Internal node-to-node call: routing is resolved by the coordinator.
            None,
            hw_data,
        )
        .await
    }

    async fn get(
        &self,
        mut request: Request<GetPointsInternal>,
    ) -> Result<Response<GetResponse>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let GetPointsInternal {
            get_points,
            shard_id,
        } = request.into_inner();

        let mut get_points =
            get_points.ok_or_else(|| Status::invalid_argument("GetPoints is missing"))?;

        get_points.read_consistency = None; // *Have* to be `None`!

        let hw_data = self.get_request_collection_hw_usage_counter_for_internal(
            get_points.collection_name.clone(),
        );

        get(
            UncheckedTocProvider::new_unchecked(&self.toc),
            get_points,
            shard_id,
            auth,
            // Internal node-to-node call: routing is resolved by the coordinator.
            None,
            hw_data,
        )
        .await
    }

    async fn count(
        &self,
        mut request: Request<CountPointsInternal>,
    ) -> Result<Response<CountResponse>, Status> {
        validate_and_log(request.get_ref());

        let auth = extract_auth(&mut request);
        let CountPointsInternal {
            count_points,
            shard_id,
        } = request.into_inner();

        let count_points =
            count_points.ok_or_else(|| Status::invalid_argument("CountPoints is missing"))?;
        let hw_data = self.get_request_collection_hw_usage_counter_for_internal(
            count_points.collection_name.clone(),
        );
        let res = count(
            UncheckedTocProvider::new_unchecked(&self.toc),
            count_points,
            shard_id,
            auth,
            // Internal node-to-node call: routing is resolved by the coordinator.
            None,
            hw_data,
        )
        .await?;
        Ok(res)
    }

    async fn sync(
        &self,
        mut request: Request<SyncPointsInternal>,
    ) -> Result<Response<PointsOperationResponseInternal>, Status> {
        validate_and_log(request.get_ref());
        let auth = extract_auth(&mut request);
        let api_keys = extract_inference_auth(&request);

        // Internal operation, we don't expect timeout here
        let inference_params = InferenceParams::new(api_keys, None);

        self.sync_internal(request.into_inner(), auth, inference_params)
            .await
    }

    async fn query_batch(
        &self,
        request: Request<QueryBatchPointsInternal>,
    ) -> Result<Response<QueryBatchResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let QueryBatchPointsInternal {
            collection_name,
            shard_id,
            query_points,
            timeout,
            idf_stats,
        } = request.into_inner();

        let idf_stats = idf_stats
            .map(query_idf_stats_from_proto)
            .transpose()?
            .map(Arc::new);
        let timeout = timeout.map(Duration::from_secs);

        let hw_data =
            self.get_request_collection_hw_usage_counter_for_internal(collection_name.clone());

        query_batch_internal(
            self.toc.as_ref(),
            collection_name,
            query_points,
            shard_id,
            timeout,
            hw_data,
            idf_stats,
        )
        .await
    }

    async fn collect_idf_statistics(
        &self,
        request: Request<CollectIdfStatisticsInternal>,
    ) -> Result<Response<CollectIdfStatisticsResponseInternal>, Status> {
        validate_and_log(request.get_ref());
        let timing = Instant::now();

        let CollectIdfStatisticsInternal {
            collection_name,
            shard_id,
            idf_stats,
            timeout,
        } = request.into_inner();

        let query_idf = idf_stats
            .map(query_idf_stats_from_proto)
            .transpose()?
            .unwrap_or_default();

        let shard_id = shard_id.ok_or_else(|| {
            Status::invalid_argument("Missing shard_id in CollectIdfStatisticsInternal")
        })?;
        let shard_selection = ShardSelectorInternal::ShardId(shard_id);

        let hw_data =
            self.get_request_collection_hw_usage_counter_for_internal(collection_name.clone());

        let stats = self
            .toc
            .collect_idf_statistics_internal(
                &collection_name,
                query_idf,
                shard_selection,
                timeout.map(Duration::from_secs),
            )
            .measured(hw_data.get_counter())
            .await?;

        Ok(Response::new(CollectIdfStatisticsResponseInternal {
            idf_stats: Some(query_idf_stats_to_proto(&stats)),
            time: timing.elapsed().as_secs_f64(),
            hardware_usage: hw_data.to_grpc_api(),
        }))
    }

    async fn facet(
        &self,
        request: Request<FacetCountsInternal>,
    ) -> Result<Response<FacetResponseInternal>, Status> {
        validate_and_log(request.get_ref());

        let request_inner = request.into_inner();
        let hw_data = self.get_request_collection_hw_usage_counter_for_internal(
            request_inner.collection_name.clone(),
        );
        facet_counts_internal(self.toc.as_ref(), request_inner, hw_data).await
    }
}

fn extract_internal_request<T>(request: Option<T>) -> Result<T, tonic::Status> {
    request.ok_or_else(|| {
        tonic::Status::invalid_argument(format!("{} is missing", any::type_name::<T>()))
    })
}
