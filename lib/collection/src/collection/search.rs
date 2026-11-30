use std::mem;
use std::sync::Arc;
use std::time::Duration;

use ahash::{AHashMap, AHashSet};
use futures::future;
use itertools::{Either, Itertools};
use segment::types::{
    ExtendedPointId, Filter, Order, ScoredPoint, ShardKey, WithPayloadInterface, WithVector,
};
use shard::retrieve::record_internal::RecordInternal;
use shard::search::CoreSearchRequestBatch;
use tokio::time::Instant;

use super::Collection;
use crate::common::batching::empty_batch_results;
use crate::events::SlowQueryEvent;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::*;

fn metadata_shard_selection(
    shard_selection: &ShardSelectorInternal,
    result_shard_key: Option<ShardKey>,
) -> ShardSelectorInternal {
    match shard_selection {
        ShardSelectorInternal::All
        | ShardSelectorInternal::ShardKeys(_)
        | ShardSelectorInternal::ShardKeyWithFallback(_) => result_shard_key
            .map_or_else(|| shard_selection.clone(), ShardSelectorInternal::ShardKey),
        ShardSelectorInternal::Empty
        | ShardSelectorInternal::ShardKey(_)
        | ShardSelectorInternal::ShardId(_) => shard_selection.clone(),
    }
}

impl Collection {
    #[cfg(feature = "testing")]
    pub async fn search(
        &self,
        request: CoreSearchRequest,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        if request.limit == 0 {
            return Ok(vec![]);
        }
        // search is a special case of search_batch with a single batch
        let request_batch = CoreSearchRequestBatch {
            searches: vec![request],
        };
        let results = self
            .do_core_search_batch(
                request_batch,
                read_consistency,
                routing_token,
                shard_selection,
                timeout,
            )
            .await?;
        Ok(results.into_iter().next().unwrap())
    }

    pub async fn core_search_batch(
        &self,
        request: CoreSearchRequestBatch,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let start = Instant::now();
        // shortcuts batch if all requests with limit=0
        if request.searches.iter().all(|s| s.limit == 0) {
            return Ok(empty_batch_results(request.searches.len()));
        }

        let is_payload_required = request
            .searches
            .iter()
            .all(|s| s.with_payload.as_ref().is_some_and(|p| p.is_required()));
        let with_vectors = request
            .searches
            .iter()
            .all(|s| s.with_vector.as_ref().is_some_and(|wv| wv.is_enabled()));

        let metadata_required = is_payload_required || with_vectors;

        let sum_limits: usize = request.searches.iter().map(|s| s.limit).sum();
        let sum_offsets: usize = request.searches.iter().map(|s| s.offset).sum();

        // Number of records we need to retrieve to fill the search result.
        let require_transfers = self.shards_holder.read().await.len() * (sum_limits + sum_offsets);
        // Actually used number of records.
        let used_transfers = sum_limits;

        let is_required_transfer_large_enough = require_transfers
            > used_transfers.saturating_mul(super::query::PAYLOAD_TRANSFERS_FACTOR_THRESHOLD);

        if metadata_required && is_required_transfer_large_enough {
            // If there is a significant offset, we need to retrieve the whole result
            // set without payload first and then retrieve the payload.
            // It is required to do this because the payload might be too large to send over the
            // network.
            let mut without_payload_requests = Vec::with_capacity(request.searches.len());
            for search in &request.searches {
                let mut without_payload_request = search.clone();
                without_payload_request
                    .with_payload
                    .replace(WithPayloadInterface::Bool(false));
                without_payload_request
                    .with_vector
                    .replace(WithVector::Bool(false));
                without_payload_requests.push(without_payload_request);
            }
            let without_payload_batch = CoreSearchRequestBatch {
                searches: without_payload_requests,
            };
            let without_payload_results = self
                .do_core_search_batch(
                    without_payload_batch,
                    read_consistency,
                    routing_token,
                    &shard_selection,
                    timeout,
                )
                .await?;
            // update timeout
            let timeout = timeout.map(|t| t.saturating_sub(start.elapsed()));
            let filled_results = without_payload_results
                .into_iter()
                .zip(request.searches)
                .map(|(without_payload_result, req)| {
                    self.fill_search_result_with_payload(
                        without_payload_result,
                        req.with_payload.clone(),
                        req.with_vector.unwrap_or_default(),
                        read_consistency,
                        routing_token,
                        &shard_selection,
                        timeout,
                    )
                });
            future::try_join_all(filled_results).await
        } else {
            let result = self
                .do_core_search_batch(
                    request,
                    read_consistency,
                    routing_token,
                    &shard_selection,
                    timeout,
                )
                .await?;
            Ok(result)
        }
    }

    async fn do_core_search_batch(
        &self,
        request: CoreSearchRequestBatch,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let request = Arc::new(request);

        let instant = Instant::now();

        let targets = self
            .select_shards(shard_selection, |shard, shard_key| {
                (Arc::clone(shard), shard_key.cloned())
            })
            .await?;

        // query all shards concurrently
        let all_searches = targets.into_iter().map(|(shard, shard_key)| {
            let request = request.clone();
            async move {
                let mut records = shard
                    .core_search(
                        request,
                        read_consistency,
                        routing_token,
                        shard_selection.is_shard_id(),
                        timeout,
                    )
                    .await?;
                if shard_key.is_some() {
                    for batch in &mut records {
                        for point in batch {
                            point.shard_key.clone_from(&shard_key);
                        }
                    }
                }
                CollectionResult::Ok(records)
            }
        });
        let all_searches_res = future::try_join_all(all_searches).await?;

        let result = self
            .merge_from_shards(
                all_searches_res,
                request.clone(),
                !shard_selection.is_shard_id(),
            )
            .await;

        let filters_refs = request.searches.iter().map(|req| req.filter.as_ref());

        self.post_process_if_slow_request(instant.elapsed(), filters_refs);

        result
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fill_search_result_with_payload(
        &self,
        search_result: Vec<ScoredPoint>,
        with_payload: Option<WithPayloadInterface>,
        with_vector: WithVector,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        // short-circuit if not needed
        if let (&Some(WithPayloadInterface::Bool(false)), &WithVector::Bool(false)) =
            (&with_payload, &with_vector)
        {
            return Ok(search_result
                .into_iter()
                .map(|point| ScoredPoint {
                    payload: None,
                    vector: None,
                    ..point
                })
                .collect());
        };

        // Point IDs can be reused across custom shard keys. Retrieve each key separately so
        // deferred metadata is attached to the same point that produced the search result.
        let mut ids_by_shard_key: AHashMap<Option<ShardKey>, Vec<ExtendedPointId>> =
            AHashMap::new();
        for point in &search_result {
            ids_by_shard_key
                .entry(point.shard_key.clone())
                .or_default()
                .push(point.id);
        }

        let retrieved_records =
            future::try_join_all(ids_by_shard_key.into_iter().map(|(shard_key, ids)| {
                let shard_selection = metadata_shard_selection(shard_selection, shard_key);
                let request = PointRequestInternal {
                    ids,
                    with_payload: with_payload.clone(),
                    with_vector: with_vector.clone(),
                };
                async move {
                    self.retrieve(
                        request,
                        read_consistency,
                        routing_token,
                        &shard_selection,
                        timeout,
                    )
                    .await
                }
            }))
            .await?;

        let mut records_map: AHashMap<(ExtendedPointId, Option<ShardKey>), RecordInternal> =
            retrieved_records
                .into_iter()
                .flatten()
                .map(|record| ((record.id, record.shard_key.clone()), record))
                .collect();
        let enriched_result = search_result
            .into_iter()
            .filter_map(|mut scored_point| {
                // Points might get deleted between search and retrieve.
                // But it's not a problem, because we don't want to return deleted points.
                // So we just filter out them.
                records_map
                    .remove(&(scored_point.id, scored_point.shard_key.clone()))
                    .map(|record| {
                        scored_point.payload = record.payload;
                        scored_point.vector = record.vector;
                        scored_point
                    })
            })
            .collect();
        Ok(enriched_result)
    }

    async fn merge_from_shards(
        &self,
        mut all_searches_res: Vec<Vec<Vec<ScoredPoint>>>,
        request: Arc<CoreSearchRequestBatch>,
        is_client_request: bool,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let batch_size = request.searches.len();

        let collection_params = self.collection_config.read().await.params.clone();

        // Merge results from shards in order and deduplicate based on point ID
        let mut top_results: Vec<Vec<ScoredPoint>> = Vec::with_capacity(batch_size);
        let mut seen_ids = AHashSet::new();

        for (batch_index, request) in request.searches.iter().enumerate() {
            let order = if request.query.is_distance_scored() {
                collection_params
                    .get_distance(request.query.get_vector_name())?
                    .distance_order()
            } else {
                // Score comes from special handling of the distances in a way that it doesn't
                // directly represent distance anymore, so the order is always `LargeBetter`
                Order::LargeBetter
            };

            let results_from_shards = all_searches_res
                .iter_mut()
                .map(|res| res.get_mut(batch_index).map_or(Vec::new(), mem::take));

            let merged_iter = match order {
                Order::LargeBetter => Either::Left(results_from_shards.kmerge_by(|a, b| a > b)),
                Order::SmallBetter => Either::Right(results_from_shards.kmerge_by(|a, b| a < b)),
            }
            .filter(|point| seen_ids.insert(point.id));

            // Skip `offset` only for client requests
            // to avoid applying `offset` twice in distributed mode.
            let top_res = if is_client_request && request.offset > 0 {
                merged_iter
                    .skip(request.offset)
                    .take(request.limit)
                    .collect()
            } else {
                merged_iter.take(request.offset + request.limit).collect()
            };

            top_results.push(top_res);

            seen_ids.clear();
        }

        Ok(top_results)
    }

    pub fn post_process_if_slow_request<'a>(
        &self,
        duration: Duration,
        filters: impl IntoIterator<Item = Option<&'a Filter>>,
    ) {
        if duration > crate::problems::UnindexedField::slow_query_threshold() {
            let filters = filters.into_iter().flatten().cloned().collect_vec();

            let schema = self.payload_index_schema.read().schema.clone();

            issues::publish(SlowQueryEvent {
                collection_id: self.id.clone(),
                filters,
                schema,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use api::rest::ShardKeyWithFallback;

    use super::*;

    #[test]
    fn fallback_metadata_fetch_uses_the_shard_key_that_produced_the_result() {
        let selector = ShardSelectorInternal::ShardKeyWithFallback(ShardKeyWithFallback {
            target: "target".into(),
            fallback: "fallback".into(),
        });

        assert_eq!(
            metadata_shard_selection(&selector, Some("fallback".into())),
            ShardSelectorInternal::ShardKey("fallback".into()),
        );
        assert_eq!(
            metadata_shard_selection(&selector, Some("target".into())),
            ShardSelectorInternal::ShardKey("target".into()),
        );
    }
}
