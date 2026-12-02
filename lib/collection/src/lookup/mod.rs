pub mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use api::rest::ShardKeySelector;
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

    /// Shards of the lookup collection to look in.
    /// If `None`, the shard selection of the main request is used.
    pub shard_key: Option<ShardKeySelector>,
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
) -> CollectionResult<HashMap<PseudoId, RecordInternal>>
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

    let WithLookup {
        collection_name: _,
        with_payload,
        with_vectors,
        shard_key,
    } = request;

    let point_request = PointRequestInternal {
        ids,
        with_payload,
        with_vector: with_vectors.unwrap_or_default(),
    };

    // The lookup collection may be sharded differently than the main one,
    // so an explicit shard key takes precedence over the inherited selection.
    let lookup_shard_selection = match shard_key {
        Some(shard_key) => ShardSelectorInternal::from(shard_key),
        None => shard_selection.clone(),
    };

    let result = collection
        .retrieve(
            point_request,
            read_consistency,
            routing_token,
            &lookup_shard_selection,
            timeout,
        )
        .await?
        .into_iter()
        .map(|point| (PseudoId::from(point.id), point))
        .collect();

    Ok(result)
}
