use actix_web::{Responder, post, web};
use actix_web_validator::{Json, Path, Query};
use api::rest::models::InferenceUsage;
use api::rest::{QueryGroupsRequest, QueryRequest, QueryRequestBatch, QueryResponse};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use common::ambient::AmbientFutureExt;
use itertools::Itertools;
use storage::content_manager::collection_verification::{
    check_collection_read_access, check_strict_mode, check_strict_mode_batch,
};
use storage::content_manager::errors::StorageError;
use storage::dispatcher::Dispatcher;
use tokio::time::Instant;

use super::CollectionPath;
use super::read_params::ReadParams;
use super::routing_token::ActixRoutingToken;
use crate::actix::auth::ActixAuth;
use crate::actix::helpers::{self, get_request_hardware_counter};
use crate::common::inference::api_keys::InferenceApiKeys;
use crate::common::inference::params::InferenceParams;
use crate::common::inference::query_requests_rest::{
    CollectionQueryGroupsRequestWithUsage, CollectionQueryRequestWithUsage,
    convert_query_groups_request_from_rest, convert_query_request_from_rest,
};
use crate::common::query::do_query_point_groups;
use crate::settings::ServiceConfig;

#[cfg(test)]
pub const THIS_FILE: &str = file!();

#[post("/collections/{collection_name}/points/query")]
#[allow(clippy::too_many_arguments)]
async fn query_points(
    dispatcher: web::Data<Dispatcher>,
    collection: Path<CollectionPath>,
    request: Json<QueryRequest>,
    params: Query<ReadParams>,
    service_config: web::Data<ServiceConfig>,
    ActixAuth(auth): ActixAuth,
    ActixRoutingToken(routing_token): ActixRoutingToken,
    api_keys: InferenceApiKeys,
) -> impl Responder {
    let QueryRequest {
        internal: query_request,
        shard_key,
    } = request.into_inner();

    let request_hw_counter = get_request_hardware_counter(
        &dispatcher,
        collection.collection_name.clone(),
        service_config.hardware_reporting(),
        None,
    );
    let timing = Instant::now();

    let shard_selection = match shard_key {
        None => ShardSelectorInternal::All,
        Some(shard_keys) => shard_keys.into(),
    };
    let mut inference_usage = InferenceUsage::default();

    let inference_params = InferenceParams::new(api_keys, params.timeout());

    let result = async {
        check_collection_read_access(&collection.collection_name, &auth)?;

        let CollectionQueryRequestWithUsage { request, usage } =
            convert_query_request_from_rest(query_request, &inference_params).await?;

        inference_usage.merge_opt(usage);

        let pass = check_strict_mode(
            &request,
            params.timeout_as_secs(),
            &collection.collection_name,
            &dispatcher,
            &auth,
        )
        .await?;

        let points = dispatcher
            .toc(&auth, &pass)
            .query_batch(
                &collection.collection_name,
                vec![(request, shard_selection)],
                params.consistency,
                routing_token,
                auth,
                params.timeout(),
            )
            .await?
            .pop()
            .ok_or_else(|| {
                StorageError::service_error("Expected at least one response for one query")
            })?
            .into_iter()
            .map(api::rest::ScoredPoint::from)
            .collect_vec();

        Ok(QueryResponse {
            points,
            error: None,
        })
    }
    .measured(request_hw_counter.get_counter())
    .await;

    helpers::process_response_with_inference_usage(
        result,
        timing,
        request_hw_counter.to_rest_api(),
        inference_usage.into_non_empty(),
    )
}

#[post("/collections/{collection_name}/points/query/batch")]
#[allow(clippy::too_many_arguments)]
async fn query_points_batch(
    dispatcher: web::Data<Dispatcher>,
    collection: Path<CollectionPath>,
    request: Json<QueryRequestBatch>,
    params: Query<ReadParams>,
    service_config: web::Data<ServiceConfig>,
    ActixAuth(auth): ActixAuth,
    ActixRoutingToken(routing_token): ActixRoutingToken,
    api_keys: InferenceApiKeys,
) -> impl Responder {
    let QueryRequestBatch { searches, on_error } = request.into_inner();
    let error_mode = on_error.unwrap_or_default();

    let request_hw_counter = get_request_hardware_counter(
        &dispatcher,
        collection.collection_name.clone(),
        service_config.hardware_reporting(),
        None,
    );
    let timing = Instant::now();

    let mut all_usages: InferenceUsage = InferenceUsage::default();

    let inference_params = InferenceParams::new(api_keys, params.timeout());

    let result = async {
        check_collection_read_access(&collection.collection_name, &auth)?;

        let mut batch = Vec::with_capacity(searches.len());

        for request_item in searches {
            let QueryRequest {
                internal,
                shard_key,
            } = request_item;

            let CollectionQueryRequestWithUsage { request, usage } =
                convert_query_request_from_rest(internal, &inference_params).await?;

            all_usages.merge_opt(usage);

            let shard_selection = match shard_key {
                None => ShardSelectorInternal::All,
                Some(shard_keys) => shard_keys.into(),
            };

            batch.push((request, shard_selection));
        }

        let pass = check_strict_mode_batch(
            batch.iter().map(|i| &i.0),
            params.timeout_as_secs(),
            Some(batch.len()),
            &collection.collection_name,
            &dispatcher,
            &auth,
        )
        .await?;

        let res = dispatcher
            .toc(&auth, &pass)
            .query_batch_with_error_mode(
                &collection.collection_name,
                batch,
                params.consistency,
                routing_token,
                auth,
                params.timeout(),
                error_mode,
            )
            .await?
            .into_iter()
            .map(|response| match response {
                Ok(points) => QueryResponse {
                    points: points
                        .into_iter()
                        .map(api::rest::ScoredPoint::from)
                        .collect_vec(),
                    error: None,
                },
                Err(err) => QueryResponse {
                    points: vec![],
                    error: Some(api::rest::QueryBatchError::from(err)),
                },
            })
            .collect_vec();
        Ok(res)
    }
    .measured(request_hw_counter.get_counter())
    .await;

    helpers::process_response_with_inference_usage(
        result,
        timing,
        request_hw_counter.to_rest_api(),
        all_usages.into_non_empty(),
    )
}

#[post("/collections/{collection_name}/points/query/groups")]
#[allow(clippy::too_many_arguments)]
async fn query_points_groups(
    dispatcher: web::Data<Dispatcher>,
    collection: Path<CollectionPath>,
    request: Json<QueryGroupsRequest>,
    params: Query<ReadParams>,
    service_config: web::Data<ServiceConfig>,
    ActixAuth(auth): ActixAuth,
    ActixRoutingToken(routing_token): ActixRoutingToken,
    api_keys: InferenceApiKeys,
) -> impl Responder {
    let QueryGroupsRequest {
        search_group_request,
        shard_key,
    } = request.into_inner();

    let request_hw_counter = get_request_hardware_counter(
        &dispatcher,
        collection.collection_name.clone(),
        service_config.hardware_reporting(),
        None,
    );
    let timing = Instant::now();
    let mut inference_usage = InferenceUsage::default();

    let inference_params = InferenceParams::new(api_keys, params.timeout());

    let result = async {
        check_collection_read_access(&collection.collection_name, &auth)?;

        let shard_selection = match shard_key {
            None => ShardSelectorInternal::All,
            Some(shard_keys) => shard_keys.into(),
        };
        let CollectionQueryGroupsRequestWithUsage { request, usage } =
            convert_query_groups_request_from_rest(search_group_request, inference_params).await?;

        inference_usage.merge_opt(usage);

        let pass = check_strict_mode(
            &request,
            params.timeout_as_secs(),
            &collection.collection_name,
            &dispatcher,
            &auth,
        )
        .await?;

        let query_result = do_query_point_groups(
            dispatcher.toc(&auth, &pass),
            &collection.collection_name,
            request,
            params.consistency,
            routing_token,
            shard_selection,
            auth,
            params.timeout(),
        )
        .await?;
        Ok(query_result)
    }
    .measured(request_hw_counter.get_counter())
    .await;

    helpers::process_response_with_inference_usage(
        result,
        timing,
        request_hw_counter.to_rest_api(),
        inference_usage.into_non_empty(),
    )
}

pub fn config_query_api(cfg: &mut web::ServiceConfig) {
    cfg.service(query_points);
    cfg.service(query_points_batch);
    cfg.service(query_points_groups);
}
