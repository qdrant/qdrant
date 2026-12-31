pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::Future;
use itertools::Itertools;
use segment::types::{PointIdType, WithPayloadInterface, WithVector};
use serde::Serialize;
use shard::retrieve::record_internal::RecordInternal;
use types::PseudoId;

use crate::collection::Collection;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{CollectionError, CollectionResult, PointRequestInternal};

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WithLookup {
    /// Name of the collection to use for points lookup
    pub collection_name: String,

    /// Options for specifying which payload to include (or not)
    pub with_payload: Option<WithPayloadInterface>,

    /// Options for specifying which vectors to include (or not)
    pub with_vectors: Option<WithVector>,
}

#[allow(clippy::too_many_arguments)]
pub async fn lookup_ids<F, Fut>(
    request: WithLookup,
    values: Vec<PseudoId>,
    collection_by_name: F,
    read_consistency: Option<ReadConsistency>,
    routing_token: Option<RoutingToken>,
    shard_selection: &ShardSelectorInternal,
    timeout: Option<Duration>,
) -> CollectionResult<HashMap<PointIdType, RecordInternal>>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Option<Arc<Collection>>>,
{
    let collection = collection_by_name(request.collection_name.clone())
        .await
        .ok_or_else(|| {
            CollectionError::not_found(format!("Collection {}", request.collection_name))
        })?;

    let ids = values
        .into_iter()
        .filter_map(|v| PointIdType::try_from(v).ok())
        .collect_vec();

    if ids.is_empty() {
        return Ok(HashMap::new());
    }

    let point_request = PointRequestInternal {
        ids,
        with_payload: request.with_payload,
        with_vector: request.with_vectors.unwrap_or_default(),
    };

    // Key by the parsed point id. `PseudoId::from(point.id)` lowercases a UUID,
    // so a group key the parser accepts in another spelling would miss.
    let result = collection
        .retrieve(
            point_request,
            read_consistency,
            routing_token,
            shard_selection,
            timeout,
        )
        .await?
        .into_iter()
        .map(|point| (point.id, point))
        .collect();

    Ok(result)
}
