use std::sync::Arc;
use std::time::Duration;

use futures::Future;
use segment::data_types::vectors::{NamedQuery, VectorInternal, VectorRef};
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

fn resolve_example_vector(
    example: &RecommendExample,
    all_vectors_records_map: &ReferencedVectors,
    vector_name: &VectorName,
    collection_name: Option<&String>,
) -> CollectionResult<VectorInternal> {
    match example {
        RecommendExample::Dense(vector) => Ok(VectorRef::from(vector).to_owned()),
        RecommendExample::Sparse(vector) => Ok(VectorRef::from(vector).to_owned()),
        RecommendExample::PointId(point_id) => {
            let record = all_vectors_records_map
                .get(collection_name, *point_id)
                .ok_or(CollectionError::PointNotFound {
                    missed_point_id: *point_id,
                })?;
            record
                .get_vector_by_name(vector_name)
                .map(|v| v.to_owned())
                .ok_or_else(|| {
                    CollectionError::bad_request(format!(
                        "Point {point_id} does not have vector {vector_name:?}",
                    ))
                })
        }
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

    let target = request
        .target
        .as_ref()
        .map(|target| {
            resolve_example_vector(
                target,
                all_vectors_records_map,
                &lookup_vector_name,
                lookup_collection_name,
            )
        })
        .transpose()?;

    let context_pairs = request
        .context
        .iter()
        .flatten()
        .map(|pair| {
            Ok(ContextPair {
                positive: resolve_example_vector(
                    &pair.positive,
                    all_vectors_records_map,
                    &lookup_vector_name,
                    lookup_collection_name,
                )?,
                negative: resolve_example_vector(
                    &pair.negative,
                    all_vectors_records_map,
                    &lookup_vector_name,
                    lookup_collection_name,
                )?,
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use segment::data_types::vectors::VectorStructInternal;
    use segment::types::PointIdType;
    use shard::retrieve::record_internal::RecordInternal;

    use super::*;
    use crate::operations::types::{ContextExamplePair, UsingVector};

    fn referenced_with_vector(points: Vec<(u64, &str, Vec<f32>)>) -> ReferencedVectors {
        let mut referenced = ReferencedVectors::default();
        let records = points.into_iter().map(|(id, vec_name, values)| {
            let point_id: PointIdType = id.into();
            let mut map = HashMap::new();
            map.insert(vec_name.to_owned(), VectorInternal::Dense(values));
            let record = RecordInternal {
                id: point_id,
                payload: None,
                vector: Some(VectorStructInternal::Named(map)),
                shard_key: None,
                order_value: None,
            };
            (point_id, record)
        });
        referenced.extend(None, records);
        referenced
    }

    #[test]
    fn discover_context_missing_named_vector_returns_bad_request() {
        let referenced = referenced_with_vector(vec![
            (1, "b", vec![0.1, 0.2, 0.3, 0.4]),
            (2, "b", vec![0.5, 0.6, 0.7, 0.8]),
        ]);
        let request = DiscoverRequestInternal {
            target: Some(RecommendExample::Dense(vec![0.1, 0.2, 0.3, 0.4])),
            context: Some(vec![ContextExamplePair {
                positive: RecommendExample::PointId(1.into()),
                negative: RecommendExample::PointId(2.into()),
            }]),
            filter: None,
            params: None,
            limit: 5,
            offset: None,
            with_payload: None,
            with_vector: None,
            using: Some(UsingVector::Name("a".into())),
            lookup_from: None,
        };

        let err = discover_into_core_search("discv3", request, &referenced).unwrap_err();
        assert!(
            matches!(err, CollectionError::BadRequest { .. }),
            "expected BadRequest, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("1") && msg.contains("a"),
            "unexpected message: {msg}"
        );
    }

    #[test]
    fn discover_target_missing_named_vector_returns_bad_request() {
        let referenced = referenced_with_vector(vec![(1, "b", vec![0.1, 0.2, 0.3, 0.4])]);
        let request = DiscoverRequestInternal {
            target: Some(RecommendExample::PointId(1.into())),
            context: None,
            filter: None,
            params: None,
            limit: 5,
            offset: None,
            with_payload: None,
            with_vector: None,
            using: Some(UsingVector::Name("a".into())),
            lookup_from: None,
        };

        let err = discover_into_core_search("discv3", request, &referenced).unwrap_err();
        assert!(
            matches!(err, CollectionError::BadRequest { .. }),
            "expected BadRequest, got {err:?}"
        );
    }

    #[test]
    fn discover_with_present_named_vector_succeeds() {
        let referenced = referenced_with_vector(vec![
            (1, "b", vec![0.1, 0.2, 0.3, 0.4]),
            (2, "b", vec![0.5, 0.6, 0.7, 0.8]),
        ]);
        let request = DiscoverRequestInternal {
            target: Some(RecommendExample::Dense(vec![0.1, 0.2, 0.3, 0.4])),
            context: Some(vec![ContextExamplePair {
                positive: RecommendExample::PointId(1.into()),
                negative: RecommendExample::PointId(2.into()),
            }]),
            filter: None,
            params: None,
            limit: 5,
            offset: None,
            with_payload: None,
            with_vector: None,
            using: Some(UsingVector::Name("b".into())),
            lookup_from: None,
        };

        let core = discover_into_core_search("discv3", request, &referenced).unwrap();
        assert!(matches!(core.query, QueryEnum::Discover(_)));
    }
}
