use std::sync::Arc;
use std::time::Duration;

use futures::Future;
use segment::data_types::vectors::{NamedQuery, VectorInternal};
use segment::types::{Condition, Filter, HasIdCondition, ScoredPoint, VectorName};
use segment::vector_storage::query::{ContextPair, ContextQuery, DiscoverQuery};
use shard::query::query_enum::QueryEnum;
use shard::search::CoreSearchRequestBatch;

use crate::collection::Collection;
use crate::common::batching::{batch_requests, empty_batch_results};
use crate::common::fetch_vectors::{ReferencedVectors, resolve_referenced_vectors_batch};
use crate::common::retrieve_request_trait::RetrieveRequest;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::{
    CollectionError, CollectionResult, CoreSearchRequest, DiscoverRequestInternal, RecommendExample,
};

/// Resolve an example into a vector. Fails if the referenced point doesn't have the vector.
fn example_to_vector(
    example: &RecommendExample,
    all_vectors_records_map: &ReferencedVectors,
    vector_name: &VectorName,
    collection_name: Option<&String>,
) -> CollectionResult<VectorInternal> {
    match example {
        RecommendExample::Dense(vector) => Ok(VectorInternal::from(vector.clone())),
        RecommendExample::Sparse(vector) => Ok(VectorInternal::from(vector.clone())),
        RecommendExample::PointId(point_id) => all_vectors_records_map
            .get(collection_name, *point_id)
            .and_then(|record| record.get_vector_by_name(vector_name))
            .map(|vector| vector.to_owned())
            .ok_or_else(|| {
                CollectionError::bad_request(format!(
                    "Point {point_id} does not have vector {vector_name:?}"
                ))
            }),
    }
}

fn discover_into_core_search(
    collection_name: &str,
    request: DiscoverRequestInternal,
    all_vectors_records_map: &ReferencedVectors,
) -> CollectionResult<CoreSearchRequest> {
    let lookup_collection_name = request.get_lookup_collection();

    let lookup_vector_name = request.get_lookup_vector_name();

    let using = request.using.as_ref().map(|using| using.as_name());

    // Check we actually fetched all referenced vectors in this request
    let referenced_ids = request.get_referenced_point_ids();

    for &point_id in &referenced_ids {
        if all_vectors_records_map
            .get(lookup_collection_name, point_id)
            .is_none()
        {
            return Err(CollectionError::PointNotFound {
                missed_point_id: point_id,
            });
        }
    }

    let to_vector = |example: &RecommendExample| {
        example_to_vector(
            example,
            all_vectors_records_map,
            &lookup_vector_name,
            lookup_collection_name,
        )
    };

    let target = request.target.as_ref().map(to_vector).transpose()?;

    let context_pairs = request
        .context
        .iter()
        .flatten()
        .map(|pair| {
            Ok(ContextPair {
                positive: to_vector(&pair.positive)?,
                negative: to_vector(&pair.negative)?,
            })
        })
        .collect::<CollectionResult<Vec<_>>>()?;

    let query: QueryEnum = match (target, context_pairs) {
        // Target with/without pairs => Discover
        (Some(target), pairs) => QueryEnum::Discover(NamedQuery {
            query: DiscoverQuery::new(target, pairs),
            using,
        }),

        // Only pairs => Context
        (None, pairs) => QueryEnum::Context(NamedQuery {
            query: ContextQuery::new(pairs),
            using,
        }),
    };

    // do not exclude vector ids from different lookup collection
    let reference_vectors_ids_to_exclude = match lookup_collection_name {
        Some(lookup_collection_name) if lookup_collection_name != collection_name => vec![],
        _ => referenced_ids,
    };

    let filter = if reference_vectors_ids_to_exclude.is_empty() {
        request.filter
    } else {
        let not_ids = Filter::new_must_not(Condition::HasId(HasIdCondition {
            has_id: reference_vectors_ids_to_exclude.into_iter().collect(),
        }));

        match &request.filter {
            None => Some(not_ids),
            Some(filter) => Some(not_ids.merge(filter)),
        }
    };

    let core_search = CoreSearchRequest {
        query,
        filter,
        params: request.params,
        limit: request.limit,
        offset: request.offset.unwrap_or_default(),
        with_payload: request.with_payload,
        with_vector: request.with_vector,
        score_threshold: None,
    };

    Ok(core_search)
}

#[allow(clippy::too_many_arguments)]
pub async fn discover<F, Fut>(
    request: DiscoverRequestInternal,
    collection: &Collection,
    collection_by_name: F,
    read_consistency: Option<ReadConsistency>,
    routing_token: Option<RoutingToken>,
    shard_selector: ShardSelectorInternal,
    timeout: Option<Duration>,
) -> CollectionResult<Vec<ScoredPoint>>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Option<Arc<Collection>>>,
{
    if request.limit == 0 {
        return Ok(vec![]);
    }
    // `discover` is a special case of discover_batch with a single batch
    let request_batch = vec![(request, shard_selector)];

    let results = discover_batch(
        request_batch,
        collection,
        collection_by_name,
        read_consistency,
        routing_token,
        timeout,
    )
    .await?;
    Ok(results.into_iter().next().unwrap())
}

pub async fn discover_batch<F, Fut>(
    request_batch: Vec<(DiscoverRequestInternal, ShardSelectorInternal)>,
    collection: &Collection,
    collection_by_name: F,
    read_consistency: Option<ReadConsistency>,
    routing_token: Option<RoutingToken>,
    timeout: Option<Duration>,
) -> CollectionResult<Vec<Vec<ScoredPoint>>>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Option<Arc<Collection>>>,
{
    let start = std::time::Instant::now();
    // shortcuts batch if all requests with limit=0
    if request_batch.iter().all(|(s, _)| s.limit == 0) {
        return Ok(empty_batch_results(request_batch.len()));
    }

    // Validate context_pairs and/or target have value(s)
    request_batch.iter().try_for_each(|(request, _)| {
        let no_pairs = request.context.is_none()
            || request
                .context
                .as_ref()
                .is_some_and(|pairs| pairs.is_empty());

        let no_target = request.target.is_none();

        if no_pairs && no_target {
            return Err(CollectionError::bad_request(
                "target and/or context_pairs must be specified".to_string(),
            ));
        }

        Ok(())
    })?;

    let all_vectors_records_map = resolve_referenced_vectors_batch(
        &request_batch,
        collection,
        collection_by_name,
        read_consistency,
        routing_token,
        timeout,
    )
    .await?;

    // update timeout
    let timeout = timeout.map(|timeout| timeout.saturating_sub(start.elapsed()));

    let res = batch_requests::<
        (DiscoverRequestInternal, ShardSelectorInternal),
        ShardSelectorInternal,
        Vec<CoreSearchRequest>,
        Vec<_>,
    >(
        request_batch,
        |(_req, shard)| shard,
        |(req, _), acc| {
            discover_into_core_search(collection.name(), req, &all_vectors_records_map).map(
                |core_req| {
                    acc.push(core_req);
                },
            )
        },
        |shard_selector, core_searches, requests| {
            if core_searches.is_empty() {
                return Ok(());
            }

            let core_search_batch_request = CoreSearchRequestBatch {
                searches: core_searches,
            };

            requests.push(collection.core_search_batch(
                core_search_batch_request,
                read_consistency,
                routing_token,
                shard_selector,
                timeout,
            ));

            Ok(())
        },
    )?;

    let results = futures::future::try_join_all(res).await?;
    let flatten_results: Vec<Vec<_>> = results.into_iter().flatten().collect();
    Ok(flatten_results)
}
