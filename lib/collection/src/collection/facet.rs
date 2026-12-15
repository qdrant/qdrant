use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use segment::data_types::facets::{FacetParams, FacetResponse, FacetValue, FacetValueHit};
use segment::json_path::JsonPath;
use segment::types::{AnyVariants, Condition, FieldCondition, Filter, Match, ValueVariants};

use super::Collection;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::CollectionResult;
use crate::shards::replica_set::ShardReplicaSet;

/// Multiplier applied to the user-facing `limit` to derive the per-shard
/// over-fetch cap when running facet queries. With unique-per-point
/// values (e.g. UUIDs), every distinct value has count = 1, so the practical
/// accuracy of approximate top-k is bounded by what each shard returns; the
/// factor is a trade-off between per-shard payload/work and result accuracy.
const FACET_OVERSAMPLE_FACTOR: usize = 4;

/// Lower bound for the per-shard over-fetch cap, so small `limit` values still
/// have enough headroom to absorb cross-shard rank differences.
const FACET_MIN_OVERSAMPLE: usize = 128;

impl Collection {
    /// Entry point for a facet request. Applies oversampling before fanning
    /// out to shards. This runs *once*, on the node
    /// that received the client request; peer nodes enter through
    /// [`Collection::facet_internal`] instead and never re-oversample.
    ///
    /// How `limit` flows through a distributed cluster for an approximate query.
    /// `L` is the user limit (here `L = 10`); `N` is the oversampled per-shard
    /// limit `N = max(L * 4, 128) = 128`:
    ///
    /// ```text
    ///                            Client  (limit = L = 10)
    ///                               │
    ///                               ▼
    ///   ┌── Node A: Collection::facet ───────────────────────────────────┐
    ///   │     request.limit:   L  ──oversample──▶  N = 128               │
    ///   │     response_limit:  L = 10  (kept for the final truncation)   │
    ///   │                              │                                 │
    ///   │                              ▼                                 │
    ///   │     Collection::facet_internal(limit = N, response_limit = L)  │
    ///   │              ┌───────────────┴────────────────┐                │
    ///   │              ▼ local shard                    ▼ remote shard   │
    ///   │     approx_facet(limit = N)          gRPC FacetCountsInternal  │
    ///   │     returns ≤ N hits                       { limit = N }       │
    ///   │              │                                 │               │
    ///   └──────────────┼─────────────────────────────────┼───────────────┘
    ///                  │                                 ▼
    ///                  │     ┌── Node B: facet_counts_internal ──────────┐
    ///                  │     │     toc.facet_internal: peer_limit = N    │
    ///                  │     │     (NOT re-oversampled)                  │
    ///                  │     │              │                            │
    ///                  │     │              ▼                            │
    ///                  │     │     Collection::facet_internal(           │
    ///                  │     │         limit = N, response_limit = N)    │
    ///                  │     │     approx_facet(limit = N)               │
    ///                  │     │     top_hits(.., N)  ──▶  ≤ N hits        │
    ///                  │     └──────────────┬────────────────────────────┘
    ///                  │                    │
    ///                  └─────────┬──────────┘
    ///                            ▼
    ///   Node A:  aggregate all shard hits (sum counts per value)
    ///            top_hits(aggregated, response_limit = L)  ──▶  L = 10 hits
    ///                            │
    ///                            ▼
    ///                          Client  (L = 10 results)
    /// ```
    ///
    /// Key points:
    /// - Oversampling (`L` → `N`) happens only here, on the entry node. Each
    ///   shard — local or remote — returns up to `N` values, giving the final
    ///   aggregation enough headroom to absorb cross-shard rank differences.
    /// - Remote peers are reached via the internal gRPC path, which calls
    ///   `facet_internal` directly with `peer_limit = N`, so the limit is *not*
    ///   multiplied a second time.
    /// - Only the final aggregation on the entry node truncates back to the
    ///   user-facing `response_limit = L`.
    ///
    /// Exact queries are oversampled the same way, but a shard that returned
    /// `N` values may have dropped values outside its own top `N` (remote
    /// peers truncate their exact counts before replying). See
    /// [`Collection::exact_facet`] for how the final counts are made exact.
    pub async fn facet(
        &self,
        mut request: FacetParams,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        let response_limit = request.limit;
        if response_limit == 0 {
            return Ok(FacetResponse::default());
        }

        // Only the established limit is sent between shards.
        //
        // Oversample to preserve accuracy.
        request.limit = request
            .limit
            .saturating_mul(FACET_OVERSAMPLE_FACTOR)
            .max(FACET_MIN_OVERSAMPLE);

        if request.exact {
            return self
                .exact_facet(
                    request,
                    response_limit,
                    shard_selection,
                    read_consistency,
                    routing_token,
                    timeout,
                )
                .await;
        }

        self.facet_internal(
            request,
            response_limit,
            shard_selection,
            read_consistency,
            routing_token,
            timeout,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn facet_internal(
        &self,
        request: FacetParams,
        response_limit: usize,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        if request.limit == 0 {
            return Ok(FacetResponse::default());
        }

        let request = Arc::new(request);

        let target_shards = self
            .select_shards(&shard_selection, |shard, _| Arc::clone(shard))
            .await?;

        let mut shards_reads_f = target_shards
            .iter()
            .map(|shard| {
                shard.facet(
                    request.clone(),
                    read_consistency,
                    routing_token,
                    shard_selection.is_shard_id(),
                    timeout,
                )
            })
            .collect::<FuturesUnordered<_>>();

        // Collect results from all shards into a single map
        let mut aggregated_results: HashMap<FacetValue, usize> = HashMap::new();
        while let Some(response) = shards_reads_f.try_next().await? {
            for hit in response.hits {
                *aggregated_results.entry(hit.value).or_insert(0) += hit.count;
            }
        }

        Ok(FacetResponse::top_hits(aggregated_results, response_limit))
    }

    /// Exact facet across shards, in two rounds.
    ///
    /// 1. Every shard returns exact counts for (up to) its top `request.limit`
    ///    values (`request.limit` is already oversampled). Counts are summed
    ///    and the top `response_limit` values are picked.
    /// 2. A shard that returned `request.limit` values may have dropped some
    ///    of the picked values. Each such shard is asked again, with a
    ///    `match any` filter on exactly the picked values it didn't return, and
    ///    its counts are added.
    ///
    /// The returned counts are therefore exact. Round 2 only raises the counts
    /// of the values already picked, so it never changes which values are
    /// picked, just their final order.
    #[allow(clippy::too_many_arguments)]
    async fn exact_facet(
        &self,
        request: FacetParams,
        response_limit: usize,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        debug_assert!(request.exact);
        let start = Instant::now();
        let local_only = shard_selection.is_shard_id();
        let shard_limit = request.limit;
        let request = Arc::new(request);

        let target_shards = self
            .select_shards(&shard_selection, |shard, _| Arc::clone(shard))
            .await?;

        // Round 1: top `shard_limit` exact counts from every shard.
        let shard_responses: Vec<(&Arc<ShardReplicaSet>, FacetResponse)> = target_shards
            .iter()
            .map(|shard| {
                let request = request.clone();
                async move {
                    let response = shard
                        .facet(
                            request,
                            read_consistency,
                            routing_token,
                            local_only,
                            timeout,
                        )
                        .await?;
                    CollectionResult::Ok((shard, response))
                }
            })
            .collect::<FuturesUnordered<_>>()
            .try_collect()
            .await?;

        let mut aggregated_results: HashMap<FacetValue, usize> = HashMap::new();
        for (_, response) in &shard_responses {
            for hit in &response.hits {
                *aggregated_results.entry(hit.value.clone()).or_insert(0) += hit.count;
            }
        }

        let FacetResponse { hits: mut top_hits } =
            FacetResponse::top_hits(aggregated_results, response_limit);

        // Round 2: ask the shards that may have truncated their response for
        // the top values they didn't return.
        let mut refinement_f = shard_responses
            .iter()
            .filter_map(|(shard, response)| {
                // Fewer hits than the limit means the shard returned all of its values.
                if response.hits.len() < shard_limit {
                    return None;
                }

                let returned_values: HashSet<&FacetValue> =
                    response.hits.iter().map(|hit| &hit.value).collect();

                let missing_values: HashSet<FacetValue> = top_hits
                    .iter()
                    .map(|hit| &hit.value)
                    .filter(|value| !returned_values.contains(value))
                    .cloned()
                    .collect();

                if missing_values.is_empty() {
                    return None;
                }

                let match_missing = Filter::new_must(match_any_values(
                    &request.key,
                    missing_values.iter().cloned(),
                ));

                let refine_request = Arc::new(FacetParams {
                    key: request.key.clone(),
                    // Points with multi-valued keys can bring other values along,
                    // don't let them push the requested values out of the response.
                    limit: usize::MAX,
                    filter: Filter::merge_opts(request.filter.clone(), Some(match_missing)),
                    exact: true,
                });

                let timeout = timeout.map(|timeout| timeout.saturating_sub(start.elapsed()));

                Some(async move {
                    let response = shard
                        .facet(
                            refine_request,
                            read_consistency,
                            routing_token,
                            local_only,
                            timeout,
                        )
                        .await?;
                    CollectionResult::Ok((missing_values, response))
                })
            })
            .collect::<FuturesUnordered<_>>();

        let mut extra_counts: HashMap<FacetValue, usize> = HashMap::new();
        while let Some((missing_values, response)) = refinement_f.try_next().await? {
            for FacetValueHit { value, count } in response.hits {
                // Only take the counts we asked for: the others are already
                // accounted for, or are not in the top.
                if missing_values.contains(&value) {
                    *extra_counts.entry(value).or_insert(0) += count;
                }
            }
        }

        if !extra_counts.is_empty() {
            for hit in &mut top_hits {
                if let Some(extra) = extra_counts.get(&hit.value) {
                    hit.count += extra;
                }
            }
            top_hits.sort_unstable_by(|a, b| b.cmp(a));
        }

        Ok(FacetResponse { hits: top_hits })
    }
}

/// Builds a condition matching points where `key` has any of the given `values`.
fn match_any_values(key: &JsonPath, values: impl IntoIterator<Item = FacetValue>) -> Condition {
    let mut strings = Vec::new();
    let mut integers = Vec::new();
    let mut bools = Vec::new();

    for value in values {
        match ValueVariants::from(value) {
            ValueVariants::String(string) => strings.push(string),
            ValueVariants::Integer(integer) => integers.push(integer),
            ValueVariants::Bool(bool) => bools.push(bool),
        }
    }

    let field_condition =
        |r#match: Match| Condition::Field(FieldCondition::new_match(key.clone(), r#match));

    let mut conditions = Vec::new();
    if !strings.is_empty() {
        conditions.push(field_condition(Match::new_any(AnyVariants::Strings(
            strings.into_iter().collect(),
        ))));
    }
    if !integers.is_empty() {
        conditions.push(field_condition(Match::new_any(AnyVariants::Integers(
            integers.into_iter().collect(),
        ))));
    }
    for bool in bools {
        conditions.push(field_condition(Match::new_value(ValueVariants::Bool(bool))));
    }

    if conditions.len() == 1
        && let Some(condition) = conditions.pop()
    {
        return condition;
    }

    Condition::Filter(Filter {
        should: Some(conditions),
        min_should: None,
        must: None,
        must_not: None,
    })
}
