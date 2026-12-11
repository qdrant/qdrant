use std::sync::Arc;
use std::time::Duration;

use api::rest::models::InferenceUsage;
use api::rest::*;
use collection::collection::Collection;
use collection::operations::conversions::write_ordering_from_proto;
use collection::operations::point_ops::*;
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::types::{CollectionError, CollectionResult, UpdateResult};
use collection::operations::vector_ops::*;
use collection::operations::verification::*;
use collection::shards::shard::ShardId;
use common::validation::validate_range_generic;
use schemars::JsonSchema;
use segment::json_path::JsonPath;
use segment::types::{Filter, PayloadFieldSchema, PayloadKeyType, StrictModeConfig};
use serde::{Deserialize, Serialize};
use serde_with::DurationSeconds;
use shard::operations::payload_ops::*;
use shard::operations::*;
use storage::content_manager::collection_meta_ops::*;
use storage::content_manager::collection_verification::check_strict_mode;
use storage::content_manager::errors::StorageError;
use storage::content_manager::toc::TableOfContent;
use storage::dispatcher::Dispatcher;
use storage::rbac::{Access, AccessRequirements, Auth};
use validator::{Validate, ValidationError};

use crate::common::inference::params::InferenceParams;
use crate::common::inference::service::InferenceType;
use crate::common::inference::update_requests::*;
use crate::common::strict_mode::*;
use crate::common::validate_vectors::validate_vector_dimensions;

fn validate_timeout(duration: &Duration) -> Result<(), ValidationError> {
    validate_range_generic(duration.as_secs(), Some(1), None)
}

#[serde_with::serde_as]
#[derive(Copy, Clone, Debug, Deserialize, Serialize, Validate)]
pub struct UpdateParams {
    #[serde(default)]
    pub wait: bool,
    #[serde(default)]
    pub ordering: WriteOrdering,
    #[serde_as(as = "Option<DurationSeconds<String>>")]
    #[validate(custom(function = "validate_timeout"))]
    pub timeout: Option<Duration>,
}

impl UpdateParams {
    pub fn from_grpc(
        wait: Option<bool>,
        ordering: Option<api::grpc::qdrant::WriteOrdering>,
        timeout: Option<u64>,
    ) -> tonic::Result<Self> {
        let params = Self {
            wait: wait.unwrap_or(false),
            ordering: write_ordering_from_proto(ordering)?,
            timeout: timeout.map(Duration::from_secs),
        };

        Ok(params)
    }

    pub(crate) fn timeout_as_secs(&self) -> Option<usize> {
        self.timeout.map(|timeout| timeout.as_secs() as usize)
    }
}

#[derive(Copy, Clone, Debug, Default)]
pub struct InternalUpdateParams {
    pub shard_id: Option<ShardId>,
    pub clock_tag: Option<ClockTag>,
    /// When present, fully overrides the `wait` boolean from the public API message.
    /// When absent, falls back to the `wait` boolean (backward compatible with older nodes).
    pub wait_override: Option<collection::shards::shard_trait::WaitUntil>,
}

impl InternalUpdateParams {
    pub fn from_grpc(
        shard_id: Option<ShardId>,
        clock_tag: Option<api::grpc::qdrant::ClockTag>,
        wait_override: Option<i32>,
    ) -> Self {
        Self {
            shard_id,
            clock_tag: clock_tag.map(ClockTag::from),
            wait_override: wait_override
                .and_then(|v| api::grpc::qdrant::WaitUntil::try_from(v).ok())
                .map(collection::shards::shard_trait::WaitUntil::from),
        }
    }
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct UpdateOperations {
    #[validate(nested)]
    pub operations: Vec<UpdateOperation>,
}

#[derive(Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[serde(untagged)]
pub enum UpdateOperation {
    Upsert(UpsertOperation),
    Delete(DeleteOperation),
    SetPayload(SetPayloadOperation),
    OverwritePayload(OverwritePayloadOperation),
    DeletePayload(DeletePayloadOperation),
    ClearPayload(ClearPayloadOperation),
    UpdateVectors(UpdateVectorsOperation),
    DeleteVectors(DeleteVectorsOperation),
}

impl Validate for UpdateOperation {
    fn validate(&self) -> Result<(), validator::ValidationErrors> {
        match self {
            UpdateOperation::Upsert(op) => op.validate(),
            UpdateOperation::Delete(op) => op.validate(),
            UpdateOperation::SetPayload(op) => op.validate(),
            UpdateOperation::OverwritePayload(op) => op.validate(),
            UpdateOperation::DeletePayload(op) => op.validate(),
            UpdateOperation::ClearPayload(op) => op.validate(),
            UpdateOperation::UpdateVectors(op) => op.validate(),
            UpdateOperation::DeleteVectors(op) => op.validate(),
        }
    }
}

impl StrictModeVerification for UpdateOperation {
    fn consumes_memory(&self) -> bool {
        match self {
            UpdateOperation::Upsert(op) => op.upsert.consumes_memory(),
            UpdateOperation::Delete(op) => op.delete.consumes_memory(),
            UpdateOperation::SetPayload(op) => op.set_payload.consumes_memory(),
            UpdateOperation::OverwritePayload(op) => op.overwrite_payload.consumes_memory(),
            UpdateOperation::DeletePayload(op) => op.delete_payload.consumes_memory(),
            UpdateOperation::ClearPayload(op) => op.clear_payload.consumes_memory(),
            UpdateOperation::UpdateVectors(op) => op.update_vectors.consumes_memory(),
            UpdateOperation::DeleteVectors(op) => op.delete_vectors.consumes_memory(),
        }
    }

    fn query_limit(&self) -> Option<usize> {
        None
    }

    fn indexed_filter_read(&self) -> Option<&segment::types::Filter> {
        None
    }

    fn indexed_filter_write(&self) -> Option<&segment::types::Filter> {
        None
    }

    fn read_scope(&self) -> ReadScope<'_> {
        ReadScope::NotApplicable
    }

    fn request_exact(&self) -> Option<bool> {
        None
    }

    fn request_search_params(&self) -> Option<&segment::types::SearchParams> {
        None
    }

    async fn check_strict_mode(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        match self {
            UpdateOperation::Upsert(op) => {
                op.upsert
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::Delete(op) => {
                op.delete
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::SetPayload(op) => {
                op.set_payload
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::OverwritePayload(op) => {
                op.overwrite_payload
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::DeletePayload(op) => {
                op.delete_payload
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::ClearPayload(op) => {
                op.clear_payload
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::UpdateVectors(op) => {
                op.update_vectors
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
            UpdateOperation::DeleteVectors(op) => {
                op.delete_vectors
                    .check_strict_mode(collection, strict_mode_config)
                    .await
            }
        }
    }
}

impl StrictModeVerification for CreateFieldIndex {
    fn consumes_memory(&self) -> bool {
        true
    }

    async fn check_custom(
        &self,
        collection: &Collection,
        strict_mode_config: &StrictModeConfig,
    ) -> CollectionResult<()> {
        if let Some(max_payload_index_count) = strict_mode_config.max_payload_index_count {
            let collection_info = collection.info(&ShardSelectorInternal::All).await?;
            if collection_info.payload_schema.len() >= max_payload_index_count {
                return Err(CollectionError::strict_mode(
                    format!(
                        "Collection already has the maximum number of payload indices ({max_payload_index_count})"
                    ),
                    "Please delete an existing index before creating a new one.",
                ));
            }
        }
        Ok(())
    }

    fn indexed_filter_write(&self) -> Option<&Filter> {
        None
    }

    fn read_scope(&self) -> ReadScope<'_> {
        ReadScope::NotApplicable
    }

    fn query_limit(&self) -> Option<usize> {
        None
    }

    fn indexed_filter_read(&self) -> Option<&Filter> {
        None
    }

    fn request_exact(&self) -> Option<bool> {
        None
    }

    fn request_search_params(&self) -> Option<&segment::types::SearchParams> {
        None
    }
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct UpsertOperation {
    #[validate(nested)]
    upsert: PointInsertOperations,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct DeleteOperation {
    #[validate(nested)]
    delete: PointsSelector,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct SetPayloadOperation {
    #[validate(nested)]
    set_payload: SetPayload,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct OverwritePayloadOperation {
    #[validate(nested)]
    overwrite_payload: SetPayload,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct DeletePayloadOperation {
    #[validate(nested)]
    delete_payload: DeletePayload,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct ClearPayloadOperation {
    #[validate(nested)]
    clear_payload: PointsSelector,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct UpdateVectorsOperation {
    #[validate(nested)]
    update_vectors: UpdateVectors,
}

#[derive(Deserialize, Serialize, JsonSchema, Validate)]
pub struct DeleteVectorsOperation {
    #[validate(nested)]
    delete_vectors: DeleteVectors,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema, Validate)]
pub struct CreateFieldIndex {
    pub field_name: PayloadKeyType,
    #[serde(alias = "field_type")]
    #[validate(nested)]
    pub field_schema: Option<PayloadFieldSchema>,
}

/// Check that no payload in an upsert is nested deeper than new payloads may be.
fn check_new_payloads_depth(operation: &PointInsertOperations) -> Result<(), StorageError> {
    let check = |payload: &segment::types::Payload| {
        JsonPath::check_new_payload_depth(None, &payload.0)
            .map_err(|err| StorageError::from(CollectionError::from(err)))
    };
    match operation {
        PointInsertOperations::PointsBatch(batch) => batch
            .batch
            .payloads
            .iter()
            .flatten()
            .flatten()
            .try_for_each(check),
        PointInsertOperations::PointsList(list) => list
            .points
            .iter()
            .filter_map(|point| point.payload.as_ref())
            .try_for_each(check),
    }
}

pub async fn do_upsert_points(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: PointInsertOperations,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
    inference_params: InferenceParams,
) -> Result<(UpdateResult, Option<models::InferenceUsage>), StorageError> {
    use point_ops::UpdateMode;
    use segment::types::Filter;

    // The REST handler already runs this via `actix_web_validator::Json`, but the
    // gRPC handler does not — without this, empty vectors entering through gRPC
    // would only be rejected on the synchronous (wait=true) apply path.
    operation
        .validate()
        .map_err(|err| StorageError::bad_input(err.to_string()))?;

    // Reject before the operation is written to the WAL
    check_new_payloads_depth(&operation)?;

    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let (operation, shard_key, usage, update_filter, update_mode) = match operation {
        PointInsertOperations::PointsBatch(batch) => {
            let PointsBatch {
                batch,
                shard_key,
                update_filter,
                update_mode,
            } = batch;
            let (batch, usage) = convert_batch(batch, inference_params).await?;
            let operation = PointInsertOperationsInternal::PointsBatch(batch);
            let update_mode = update_mode.map(rest_update_mode_to_internal);
            (operation, shard_key, usage, update_filter, update_mode)
        }
        PointInsertOperations::PointsList(list) => {
            let PointsList {
                points,
                shard_key,
                update_filter,
                update_mode,
            } = list;
            let (list, usage) =
                convert_point_struct(points, InferenceType::Update, inference_params).await?;
            let operation = PointInsertOperationsInternal::PointsList(list);
            let update_mode = update_mode.map(rest_update_mode_to_internal);
            (operation, shard_key, usage, update_filter, update_mode)
        }
    };

    // Validate vector dimensions early, before writing to WAL.
    // This ensures that dimension mismatches are reported even for async (wait=false) operations,
    // rather than being silently discarded during background processing.
    {
        let collection_pass = auth
            .unlogged_access()
            .check_collection_access(&collection_name, AccessRequirements::new())?;
        let collection = toc.get_collection(&collection_pass).await?;
        let vectors_config = collection.vectors_config().await;
        validate_vector_dimensions(&operation, &vectors_config)?;
    }

    // Decide which operation to use based on update_filter and update_mode
    let operation = match (update_filter, update_mode) {
        // If update_filter is provided, always use conditional upsert
        (Some(condition), mode) => CollectionUpdateOperations::PointOperation(
            PointOperations::UpsertPointsConditional(ConditionalInsertOperationInternal {
                points_op: operation,
                condition,
                update_mode: mode,
            }),
        ),
        // If update_mode is InsertOnly or UpdateOnly, use conditional upsert with empty filter
        (None, Some(UpdateMode::InsertOnly)) | (None, Some(UpdateMode::UpdateOnly)) => {
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsConditional(
                ConditionalInsertOperationInternal {
                    points_op: operation,
                    condition: Filter::default(), // Empty filter matches all existing points
                    update_mode,
                },
            ))
        }
        // Default: regular upsert
        (None, None) | (None, Some(UpdateMode::Upsert)) => {
            CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(operation))
        }
    };

    let result = update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await?;

    Ok((result, usage))
}

/// Convert REST UpdateMode to internal UpdateMode
fn rest_update_mode_to_internal(mode: api::rest::schema::UpdateMode) -> point_ops::UpdateMode {
    match mode {
        api::rest::schema::UpdateMode::Upsert => point_ops::UpdateMode::Upsert,
        api::rest::schema::UpdateMode::InsertOnly => point_ops::UpdateMode::InsertOnly,
        api::rest::schema::UpdateMode::UpdateOnly => point_ops::UpdateMode::UpdateOnly,
    }
}

pub async fn do_delete_points(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    points: PointsSelector,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let toc = toc_provider
        .check_strict_mode(&points, &collection_name, params.timeout_as_secs(), &auth)
        .await?;

    let (operation, shard_key) = match points {
        PointsSelector::PointIdsSelector(PointIdsList { points, shard_key }) => {
            (PointOperations::DeletePoints { ids: points }, shard_key)
        }
        PointsSelector::FilterSelector(FilterSelector { filter, shard_key }) => {
            (PointOperations::DeletePointsByFilter(filter), shard_key)
        }
    };

    let operation = CollectionUpdateOperations::PointOperation(operation);

    update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await
}

pub async fn do_update_vectors(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: UpdateVectors,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
    inference_params: InferenceParams,
) -> Result<(UpdateResult, Option<models::InferenceUsage>), StorageError> {
    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let UpdateVectors {
        points,
        shard_key,
        update_filter,
    } = operation;

    let (points, usage) =
        convert_point_vectors(points, InferenceType::Update, inference_params).await?;

    let operation = CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(
        UpdateVectorsOp {
            points,
            update_filter,
        },
    ));

    let result = update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await?;

    Ok((result, usage))
}

pub async fn do_delete_vectors(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: DeleteVectors,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    // TODO: Is this cancel safe!?

    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let DeleteVectors {
        vector,
        filter,
        points,
        shard_key,
    } = operation;

    let vector_names: Vec<_> = vector.into_iter().collect();

    let mut result = None;

    if let Some(filter) = filter {
        let vectors_operation =
            VectorOperations::DeleteVectorsByFilter(filter, vector_names.clone());

        let operation = CollectionUpdateOperations::VectorOperation(vectors_operation);

        result = Some(
            update(
                toc,
                &collection_name,
                operation,
                internal_params,
                params,
                shard_key.clone(),
                auth.clone(),
            )
            .await?,
        );
    }

    if let Some(points) = points {
        let vectors_operation = VectorOperations::DeleteVectors(points.into(), vector_names);
        let operation = CollectionUpdateOperations::VectorOperation(vectors_operation);

        result = Some(
            update(
                toc,
                &collection_name,
                operation,
                internal_params,
                params,
                shard_key,
                auth,
            )
            .await?,
        );
    }

    result.ok_or_else(|| StorageError::bad_request("No filter or points provided"))
}

pub async fn do_set_payload(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: SetPayload,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let SetPayload {
        points,
        payload,
        filter,
        shard_key,
        key,
    } = operation;

    // Reject before the operation is written to the WAL
    JsonPath::check_new_payload_depth(key.as_ref(), &payload.0)
        .map_err(|err| StorageError::from(CollectionError::from(err)))?;

    let operation =
        CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
            payload,
            points,
            filter,
            key,
        }));

    update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await
}

pub async fn do_overwrite_payload(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: SetPayload,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let SetPayload {
        points,
        payload,
        filter,
        shard_key,
        key: _,
    } = operation;

    // Reject before the operation is written to the WAL
    JsonPath::check_new_payload_depth(None, &payload.0)
        .map_err(|err| StorageError::from(CollectionError::from(err)))?;

    let operation =
        CollectionUpdateOperations::PayloadOperation(PayloadOps::OverwritePayload(SetPayloadOp {
            payload,
            points,
            filter,
            // overwrite operation doesn't support payload selector
            key: None,
        }));

    update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await
}

pub async fn do_delete_payload(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    operation: DeletePayload,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let toc = toc_provider
        .check_strict_mode(
            &operation,
            &collection_name,
            params.timeout_as_secs(),
            &auth,
        )
        .await?;

    let DeletePayload {
        keys,
        points,
        filter,
        shard_key,
    } = operation;

    let operation =
        CollectionUpdateOperations::PayloadOperation(PayloadOps::DeletePayload(DeletePayloadOp {
            keys,
            points,
            filter,
        }));

    update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await
}

pub async fn do_clear_payload(
    toc_provider: impl CheckedTocProvider,
    collection_name: String,
    points: PointsSelector,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let toc = toc_provider
        .check_strict_mode(&points, &collection_name, params.timeout_as_secs(), &auth)
        .await?;

    let (point_operation, shard_key) = match points {
        PointsSelector::PointIdsSelector(PointIdsList { points, shard_key }) => {
            (PayloadOps::ClearPayload { points }, shard_key)
        }
        PointsSelector::FilterSelector(FilterSelector { filter, shard_key }) => {
            (PayloadOps::ClearPayloadByFilter(filter), shard_key)
        }
    };

    let operation = CollectionUpdateOperations::PayloadOperation(point_operation);

    update(
        toc,
        &collection_name,
        operation,
        internal_params,
        params,
        shard_key,
        auth,
    )
    .await
}

pub async fn do_batch_update_points(
    toc_provider: impl CheckedTocProvider + Clone,
    collection_name: String,
    operations: Vec<UpdateOperation>,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
    inference_params: InferenceParams,
) -> Result<(Vec<UpdateResult>, Option<InferenceUsage>), StorageError> {
    // Check strict mode for all batch operations, *before applying* them
    let mut toc = None;

    for operation in &operations {
        toc = toc_provider
            .check_strict_mode(operation, &collection_name, params.timeout_as_secs(), &auth)
            .await?
            .into();
    }

    let Some(toc) = toc else {
        // Batch is empty, return empty result vector
        return Ok((Vec::new(), None));
    };

    // Pass unchecked ToC provider into `do_*` functions, because we already checked strict mode
    let toc_provider = UncheckedTocProvider::new_unchecked(toc);

    let mut results = Vec::with_capacity(operations.len());
    let mut inference_usage = InferenceUsage::default();

    for operation in operations {
        let current_update_result = match operation {
            UpdateOperation::Upsert(operation) => {
                let (result, usage) = do_upsert_points(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.upsert,
                    internal_params,
                    params,
                    auth.clone(),
                    inference_params.clone(),
                )
                .await?;

                inference_usage.merge_opt(usage);
                result
            }
            UpdateOperation::Delete(operation) => {
                do_delete_points(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.delete,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
            UpdateOperation::SetPayload(operation) => {
                do_set_payload(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.set_payload,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
            UpdateOperation::OverwritePayload(operation) => {
                do_overwrite_payload(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.overwrite_payload,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
            UpdateOperation::DeletePayload(operation) => {
                do_delete_payload(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.delete_payload,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
            UpdateOperation::ClearPayload(operation) => {
                do_clear_payload(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.clear_payload,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
            UpdateOperation::UpdateVectors(operation) => {
                let (result, usage) = do_update_vectors(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.update_vectors,
                    internal_params,
                    params,
                    auth.clone(),
                    inference_params.clone(),
                )
                .await?;

                inference_usage.merge_opt(usage);
                result
            }
            UpdateOperation::DeleteVectors(operation) => {
                do_delete_vectors(
                    toc_provider.clone(),
                    collection_name.clone(),
                    operation.delete_vectors,
                    internal_params,
                    params,
                    auth.clone(),
                )
                .await?
            }
        };

        results.push(current_update_result);
    }

    Ok((results, inference_usage.into_non_empty()))
}

pub async fn do_create_index(
    dispatcher: Arc<Dispatcher>,
    collection_name: String,
    operation: CreateFieldIndex,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    // TODO: Is this cancel safe!?

    // An index that already exists with an identical schema needs no consensus round:
    // applications "ensure" their indexes by calling create on every write, and such a
    // no-op must not fail, or load consensus, when the cluster can't commit anything.
    // So this goes before the strict mode and quota checks too.
    //
    // The index operation is still sent to all replicas, without consensus: it is a no-op
    // on segments that already have the index, but it builds the index where it is
    // missing and makes `wait` cover the build, like the consensus path below does.
    if let Some(field_schema) = &operation.field_schema {
        let field_schema = field_schema.clone().normalized();
        if payload_index_exists(
            &dispatcher,
            &collection_name,
            &operation.field_name,
            &field_schema,
            &auth,
        )
        .await?
        {
            let toc = dispatcher
                .toc(&auth, &new_unchecked_verification_pass())
                .clone();
            // The index operation below reaches every peer, so refuse `nested` while a peer
            // too old to build it per element is present, as the consensus path does
            check_nested(&toc, &operation.field_name, &field_schema)?;
            return do_create_index_internal(
                toc,
                collection_name,
                operation.field_name,
                Some(field_schema),
                internal_params,
                params,
            )
            .await;
        }
    }

    // Check strict mode before submitting consensus operation
    let pass = check_strict_mode(
        &operation,
        // Use per-request timeout from params if provided
        params.timeout_as_secs(),
        &collection_name,
        &dispatcher,
        &auth,
    )
    .await?;

    // Building an index consumes memory and disk, but arrives at the shards
    // through consensus, past the check on the update path — a peer must not
    // refuse what the cluster has already agreed to. So the quota is applied
    // here, before the operation is proposed at all.
    shard::quota::global().check_update()?;

    let CreateFieldIndex {
        field_name,
        field_schema,
    } = operation;

    let Some(field_schema) = field_schema else {
        return Err(StorageError::bad_request(
            "Can't auto-detect field type, please specify `field_schema` in the request",
        ));
    };

    let toc = dispatcher.toc(&auth, &pass).clone();

    check_nested(&toc, &field_name, &field_schema)?;

    // Once, before the schema is proposed and applied: every node, and the
    // direct index operation below, must see the same params.
    let field_schema = field_schema.normalized();

    let consensus_op = CollectionMetaOperations::CreatePayloadIndex(CreatePayloadIndex {
        collection_name: collection_name.clone(),
        field_name: field_name.clone(),
        field_schema: field_schema.clone(),
    });

    // TODO: Is `submit_collection_meta_op` cancel-safe!? Should be, I think?.. 🤔
    dispatcher
        .submit_collection_meta_op(consensus_op, auth, params.timeout)
        .await?;

    do_create_index_internal(
        toc,
        collection_name,
        field_name,
        Some(field_schema),
        internal_params,
        params,
    )
    .await
}

/// Whether this node's applied collection state already has an index on `field_name`
/// with exactly `field_schema` (normalized).
///
/// Requires the same access as the `CreatePayloadIndex` consensus operation, see
/// `check_collection_meta_operation`. The answer is as fresh as this node's consensus
/// state, like any other read of the collection config.
async fn payload_index_exists(
    dispatcher: &Dispatcher,
    collection_name: &str,
    field_name: &JsonPath,
    field_schema: &PayloadFieldSchema,
    auth: &Auth,
) -> Result<bool, StorageError> {
    let collection_pass = auth.check_collection_access(
        collection_name,
        AccessRequirements::new().write().extras(),
        "create_payload_index",
    )?;
    let collection = dispatcher
        .toc(auth, &new_unchecked_verification_pass())
        .get_collection(&collection_pass)
        .await?;
    Ok(collection.payload_key_index_schema(field_name).as_ref() == Some(field_schema))
}

/// Refuse a per-element index that `field_name` can't have, or that some peer would not
/// build per element.
fn check_nested(
    toc: &TableOfContent,
    field_name: &JsonPath,
    field_schema: &PayloadFieldSchema,
) -> Result<(), StorageError> {
    if field_schema.nested().is_none() {
        return Ok(());
    }
    field_schema
        .validate_for_field(field_name)
        .map_err(StorageError::bad_request)?;
    if !toc
        .get_channel_service()
        .all_peers_at_version(&NESTED_PAYLOAD_INDEX_FROM_VERSION)
    {
        return Err(StorageError::bad_request(format!(
            "`nested` requires all peers to run version {} or later",
            *NESTED_PAYLOAD_INDEX_FROM_VERSION,
        )));
    }
    Ok(())
}

pub async fn do_create_index_internal(
    toc: Arc<TableOfContent>,
    collection_name: String,
    field_name: PayloadKeyType,
    field_schema: Option<PayloadFieldSchema>,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
) -> Result<UpdateResult, StorageError> {
    let operation = CollectionUpdateOperations::FieldIndexOperation(
        FieldIndexOperations::CreateIndex(CreateIndex {
            field_name,
            field_schema,
        }),
    );

    update(
        &toc,
        &collection_name,
        operation,
        internal_params,
        params,
        None,
        Auth::new_internal(Access::full("Internal API")),
    )
    .await
}

pub async fn do_delete_index(
    dispatcher: Arc<Dispatcher>,
    collection_name: String,
    index_name: JsonPath,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    // TODO: Is this cancel safe!?

    let consensus_op = CollectionMetaOperations::DropPayloadIndex(DropPayloadIndex {
        collection_name: collection_name.clone(),
        field_name: index_name.clone(),
    });

    // Nothing to verify here.
    let pass = new_unchecked_verification_pass();

    let toc = dispatcher.toc(&auth, &pass).clone();

    // TODO: Is `submit_collection_meta_op` cancel-safe!? Should be, I think?.. 🤔
    dispatcher
        .submit_collection_meta_op(
            consensus_op,
            auth,
            // Use per-request timeout from params if provided
            params.timeout,
        )
        .await?;

    do_delete_index_internal(toc, collection_name, index_name, internal_params, params).await
}

pub async fn do_delete_index_internal(
    toc: Arc<TableOfContent>,
    collection_name: String,
    index_name: JsonPath,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
) -> Result<UpdateResult, StorageError> {
    let operation = CollectionUpdateOperations::FieldIndexOperation(
        FieldIndexOperations::DeleteIndex(index_name),
    );

    update(
        &toc,
        &collection_name,
        operation,
        internal_params,
        params,
        None,
        Auth::new_internal(Access::full("Internal API")),
    )
    .await
}

pub async fn do_create_vector_name(
    dispatcher: Arc<Dispatcher>,
    collection_name: String,
    vector_name: String,
    config: VectorNameConfig,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let consensus_op = CreateNamedVector {
        collection_name: collection_name.clone(),
        vector_name: vector_name.clone(),
        config: config.clone(),
    };

    // Validate the vector name once at the single chokepoint that both REST and
    // gRPC entrypoints land in (REST also runs the format check via `VectorNamePath`).
    // This also rejects an empty sparse vector name, like collection creation does.
    consensus_op.validate_vector_name()?;

    // Reject before consensus submission — this operation allocates storage for
    // the new vector across every existing point, and once proposed it reaches
    // the shards past the check on the update path, where a peer must not refuse
    // what the cluster has already agreed to.
    let operation = shard::operations::CreateVectorName {
        vector_name: vector_name.clone(),
        config: config.clone(),
    };
    let pass = check_strict_mode(
        &operation,
        params.timeout_as_secs(),
        &collection_name,
        &dispatcher,
        &auth,
    )
    .await?;
    shard::quota::global().check_update()?;

    let toc = dispatcher.toc(&auth, &pass).clone();
    toc.check_named_vector_limit_for_new_vector(&collection_name, &vector_name)
        .await?;

    dispatcher
        .submit_collection_meta_op(
            CollectionMetaOperations::CreateNamedVector(consensus_op),
            auth,
            params.timeout,
        )
        .await?;

    do_create_vector_name_internal(
        toc,
        collection_name,
        vector_name,
        config,
        internal_params,
        params,
    )
    .await
}

pub async fn do_create_vector_name_internal(
    toc: Arc<TableOfContent>,
    collection_name: String,
    vector_name: String,
    config: segment::data_types::vector_name_config::VectorNameConfig,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
) -> Result<UpdateResult, StorageError> {
    let operation = CollectionUpdateOperations::VectorNameOperation(
        VectorNameOperations::CreateVectorName(CreateVectorName {
            vector_name,
            config,
        }),
    );

    update(
        &toc,
        &collection_name,
        operation,
        internal_params,
        params,
        None,
        Auth::new_internal(Access::full("Internal API")),
    )
    .await
}

pub async fn do_delete_vector_name(
    dispatcher: Arc<Dispatcher>,
    collection_name: String,
    vector_name: String,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    use collection::operations::verification::new_unchecked_verification_pass;

    let consensus_op = DeleteNamedVector {
        collection_name: collection_name.clone(),
        vector_name: vector_name.clone(),
    };

    let pass = new_unchecked_verification_pass();
    let toc = dispatcher.toc(&auth, &pass).clone();

    dispatcher
        .submit_collection_meta_op(
            CollectionMetaOperations::DeleteNamedVector(consensus_op),
            auth,
            params.timeout,
        )
        .await?;

    do_delete_vector_name_internal(toc, collection_name, vector_name, internal_params, params).await
}

pub async fn do_delete_vector_name_internal(
    toc: Arc<TableOfContent>,
    collection_name: String,
    vector_name: String,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
) -> Result<UpdateResult, StorageError> {
    let operation = CollectionUpdateOperations::VectorNameOperation(
        VectorNameOperations::DeleteVectorName(DeleteVectorName { vector_name }),
    );

    update(
        &toc,
        &collection_name,
        operation,
        internal_params,
        params,
        None,
        Auth::new_internal(Access::full("Internal API")),
    )
    .await
}

pub async fn update(
    toc: &TableOfContent,
    collection_name: &str,
    operation: CollectionUpdateOperations,
    internal_params: InternalUpdateParams,
    params: UpdateParams,
    shard_key: Option<ShardKeySelector>,
    auth: Auth,
) -> Result<UpdateResult, StorageError> {
    let InternalUpdateParams {
        shard_id,
        clock_tag,
        wait_override,
    } = internal_params;

    let UpdateParams {
        wait,
        ordering,
        timeout,
    } = params;

    // Default missing timeout to the inter-node update timeout so REST/gRPC
    // user requests can't wait indefinitely on a vanished client.
    let timeout = timeout.or_else(|| Some(toc.get_channel_service().request_timeout()));

    // Use wait_override if present, otherwise fall back to the wait boolean
    let wait =
        wait_override.unwrap_or_else(|| collection::shards::shard_trait::WaitUntil::from(wait));

    let shard_selector = match operation {
        CollectionUpdateOperations::PointOperation(
            point_ops::PointOperations::SyncPoints(_)
            | point_ops::PointOperations::SyncPointsRaw(_)
            | point_ops::PointOperations::UpsertPointsRaw(_),
        ) => {
            debug_assert_eq!(
                shard_key, None,
                "Sync points and raw point operations can't specify shard key"
            );

            match shard_id {
                Some(shard_id) => ShardSelectorInternal::ShardId(shard_id),
                None => {
                    debug_assert!(
                        false,
                        "Sync and raw operations are supposed to select shard directly"
                    );
                    ShardSelectorInternal::Empty
                }
            }
        }

        CollectionUpdateOperations::FieldIndexOperation(_)
        | CollectionUpdateOperations::VectorNameOperation(_) => {
            debug_assert_eq!(
                shard_key, None,
                "Field index operations can't specify shard key"
            );

            match shard_id {
                Some(shard_id) => ShardSelectorInternal::ShardId(shard_id),
                None => ShardSelectorInternal::All,
            }
        }
        CollectionUpdateOperations::VectorOperation(_)
        | CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(_))
        | CollectionUpdateOperations::PointOperation(PointOperations::UpsertPointsConditional(_))
        | CollectionUpdateOperations::PointOperation(PointOperations::DeletePoints { .. })
        | CollectionUpdateOperations::PointOperation(PointOperations::DeletePointsByFilter(_))
        | CollectionUpdateOperations::PayloadOperation(_) => {
            get_shard_selector_for_update(shard_id, shard_key)
        }
        #[cfg(feature = "staging")]
        CollectionUpdateOperations::StagingOperation(_) => {
            get_shard_selector_for_update(shard_id, shard_key)
        }
    };

    toc.update(
        collection_name,
        OperationWithClockTag::new(operation, clock_tag),
        wait,
        timeout,
        ordering,
        shard_selector,
        auth,
    )
    .await
}

/// Converts a pair of parameters into a shard selector
/// suitable for update operations.
///
/// The key difference from selector for search operations is that
/// empty shard selector in case of update means default shard,
/// while empty shard selector in case of search means all shards.
///
/// Parameters:
/// - shard_selection: selection of the exact shard ID, always have priority over shard_key
/// - shard_key: selection of the shard key, can be a single key or a list of keys
///
/// Returns:
/// - ShardSelectorInternal - resolved shard selector
fn get_shard_selector_for_update(
    shard_selection: Option<ShardId>,
    shard_key: Option<ShardKeySelector>,
) -> ShardSelectorInternal {
    match (shard_selection, shard_key) {
        (Some(shard_selection), None) => ShardSelectorInternal::ShardId(shard_selection),
        (Some(shard_selection), Some(_)) => {
            debug_assert!(
                false,
                "Shard selection and shard key are mutually exclusive"
            );
            ShardSelectorInternal::ShardId(shard_selection)
        }
        (None, Some(shard_key)) => ShardSelectorInternal::from(shard_key),
        (None, None) => ShardSelectorInternal::Empty,
    }
}

#[cfg(test)]
mod test {
    use std::time::Duration;

    use validator::ValidationErrors;

    use super::*;

    #[test]
    fn test_update_params_timeout_validation_valid() {
        // Valid timeout values (>= 1 second)
        let params = UpdateParams {
            wait: false,
            ordering: WriteOrdering::default(),
            timeout: Some(Duration::from_secs(1)),
        };
        assert!(params.validate().is_ok());

        let params = UpdateParams {
            wait: false,
            ordering: WriteOrdering::default(),
            timeout: Some(Duration::from_secs(60)),
        };
        assert!(params.validate().is_ok());

        // None timeout should be valid
        let params = UpdateParams {
            wait: false,
            ordering: WriteOrdering::default(),
            timeout: None,
        };
        assert!(params.validate().is_ok());
    }

    #[test]
    fn test_update_params_timeout_validation_invalid() {
        // timeout = 0 should be invalid
        let params = UpdateParams {
            wait: false,
            ordering: WriteOrdering::default(),
            timeout: Some(Duration::from_secs(0)),
        };
        assert_timeout_range_error(params.validate().unwrap_err());

        // Sub-second, non-zero timeout should also be rejected
        let params = UpdateParams {
            wait: false,
            ordering: WriteOrdering::default(),
            timeout: Some(Duration::from_millis(999)),
        };
        assert_timeout_range_error(params.validate().unwrap_err());
    }

    /// Assert the rejection carries the same `range`/`min` shape as
    /// `#[validate(range(min = 1))]` fields, so clients see a consistent body.
    fn assert_timeout_range_error(errors: ValidationErrors) {
        let field_errors = errors.field_errors();
        let timeout_errors = field_errors
            .get("timeout")
            .expect("timeout field should have errors");
        assert_eq!(timeout_errors.len(), 1);
        assert_eq!(timeout_errors[0].code, "range");
        assert_eq!(
            timeout_errors[0]
                .params
                .get("min")
                .and_then(|min| min.as_u64()),
            Some(1),
        );
    }
}
