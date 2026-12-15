use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use futures::stream::FuturesUnordered;
use itertools::Itertools;
use segment::data_types::facets::{FacetParams, FacetResponse, FacetValue, FacetValueHit};
use segment::json_path::JsonPath;
use segment::types::{AnyVariants, Condition, FieldCondition, Filter, Match, ValueVariants};

use super::Collection;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::CollectionResult;
use crate::shards::replica_set::ShardReplicaSet;

/// When values no shard returned could still make the top, the per-shard
/// limit of the shards that may have dropped values is multiplied by this.
const ESCALATION_FACTOR: usize = 8;

/// Number of times the per-shard limit is raised before the best-effort
/// result is returned. Bounds the cost of fields where the proof can't succeed
/// without fetching every value (e.g. all values unique).
const MAX_ESCALATIONS: usize = 2;

/// Largest number of candidate values whose exact counts are fetched in the
/// candidates round. Each one costs a filtered count on every shard that
/// didn't return it.
const MAX_CANDIDATES: usize = 4096;

impl Collection {
    /// Exact facet across shards, in the spirit of the TPUT algorithm
    /// (Cao, Wang: "Efficient top-K query calculation in distributed networks").
    ///
    /// 1. Every shard returns exact counts for (up to) its top `request.limit`
    ///    values (`request.limit` is already oversampled). A shard that
    ///    truncated its response has at most the count of its last returned
    ///    value for any value it didn't return: its *bound*.
    /// 2. Counts are summed, the top `response_limit` values are picked, and
    ///    the truncated shards are asked for the exact counts of the picked
    ///    values they didn't return. `lowest` is the lowest picked count.
    /// 3. A value no shard returned has at most the sum of the bounds. If that
    ///    exceeds `lowest`, the truncated shards are asked again with a larger
    ///    limit (at most [`MAX_ESCALATIONS`] times), and we repeat from step 2.
    /// 4. A value that was returned by some shards but not picked has at most
    ///    its partial sum plus the bounds of the truncated shards that didn't
    ///    return it. The values for which this exceeds `lowest` are the
    ///    candidates: their exact counts are fetched, and the top is picked
    ///    again from the picked values and the candidates.
    ///
    /// Any other value has at most `lowest` in total, and `lowest` can only
    /// grow in step 4, so the result is the exact top. The returned counts are
    /// always exact. Which values are returned is best-effort (like
    /// approximate facets) only if step 3 fails after [`MAX_ESCALATIONS`], or
    /// there are more than [`MAX_CANDIDATES`] candidates. Values with the same
    /// count as the lowest returned one may be left out.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn exact_facet(
        &self,
        request: FacetParams,
        response_limit: usize,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        let FacetParams {
            key,
            limit: shard_limit,
            filter,
            exact,
        } = request;
        debug_assert!(exact);

        let requests = ShardRequests {
            key,
            filter,
            read_consistency,
            routing_token,
            local_only: shard_selection.is_shard_id(),
            timeout,
            start: Instant::now(),
        };

        let target_shards = self
            .select_shards(&shard_selection, |shard, _| Arc::clone(shard))
            .await?;

        let mut tops: Vec<ShardTop> = target_shards
            .into_iter()
            .map(|shard| requests.top(shard, shard_limit))
            .collect::<FuturesUnordered<_>>()
            .try_collect()
            .await?;

        let mut escalations = 0;
        loop {
            let picked = requests.pick(&tops, response_limit).await?;

            let unseen_excluded = picked.unseen_bound <= picked.lowest;
            let candidates_fit = picked.candidates.len() <= MAX_CANDIDATES;

            if (unseen_excluded && candidates_fit) || escalations == MAX_ESCALATIONS {
                if !(unseen_excluded && candidates_fit) {
                    log::debug!(
                        "Exact facet on {}: could not prove the top {response_limit} values after {escalations} escalations ({} candidates), returning best effort",
                        requests.key,
                        picked.candidates.len(),
                    );
                }

                let hits = if candidates_fit {
                    requests
                        .add_candidates(&tops, picked, response_limit)
                        .await?
                } else {
                    picked.hits
                };
                return Ok(FacetResponse { hits });
            }
            escalations += 1;

            let requests = &requests;
            tops.iter_mut()
                .filter(|top| top.unseen_bound > 0)
                .map(|top| async move {
                    let limit = top.limit.saturating_mul(ESCALATION_FACTOR);
                    *top = requests.top(Arc::clone(&top.shard), limit).await?;
                    CollectionResult::Ok(())
                })
                .collect::<FuturesUnordered<_>>()
                .try_collect::<()>()
                .await?;
        }
    }
}

/// Top values of one shard, with their exact counts on that shard.
struct ShardTop {
    shard: Arc<ShardReplicaSet>,
    /// Per-shard limit this top was requested with.
    limit: usize,
    counts: HashMap<FacetValue, usize>,
    /// Upper bound for the count on this shard of any value not in `counts`:
    /// `0` if the shard returned all of its values.
    unseen_bound: usize,
}

/// Top values picked from the shard tops, with exact counts.
struct Picked {
    /// Sorted by count, descending.
    hits: Vec<FacetValueHit>,
    /// Count a value left out needs to exceed to belong in the result.
    lowest: usize,
    /// Upper bound for the total count of a value that no shard returned.
    unseen_bound: usize,
    /// Values returned by some shards, not picked, but whose upper bound
    /// exceeds `lowest`.
    candidates: Vec<FacetValue>,
}

/// Parameters shared by all shard requests of one exact facet.
struct ShardRequests {
    key: JsonPath,
    filter: Option<Filter>,
    read_consistency: Option<ReadConsistency>,
    routing_token: Option<RoutingToken>,
    local_only: bool,
    timeout: Option<Duration>,
    start: Instant,
}

impl ShardRequests {
    async fn facet(
        &self,
        shard: &ShardReplicaSet,
        limit: usize,
        filter: Option<Filter>,
    ) -> CollectionResult<FacetResponse> {
        let request = Arc::new(FacetParams {
            key: self.key.clone(),
            limit,
            filter,
            exact: true,
        });
        let timeout = self
            .timeout
            .map(|timeout| timeout.saturating_sub(self.start.elapsed()));

        shard
            .facet(
                request,
                self.read_consistency,
                self.routing_token,
                self.local_only,
                timeout,
            )
            .await
    }

    /// Exact counts of the top `limit` values of `shard`.
    async fn top(&self, shard: Arc<ShardReplicaSet>, limit: usize) -> CollectionResult<ShardTop> {
        let FacetResponse { hits } = self.facet(&shard, limit, self.filter.clone()).await?;

        // A shard that truncated its response returned exactly `limit` hits.
        // Local shards return all values, possibly more than `limit`.
        let truncated = hits.len() == limit;
        let unseen_bound = if truncated {
            hits.iter().map(|hit| hit.count).min().unwrap_or(0)
        } else {
            0
        };

        let counts = hits
            .into_iter()
            .map(|FacetValueHit { value, count }| (value, count))
            .collect();

        Ok(ShardTop {
            shard,
            limit,
            counts,
            unseen_bound,
        })
    }

    /// Picks the top `response_limit` values from the shard tops, makes their
    /// counts exact, and finds the values that could still outrank them.
    async fn pick(&self, tops: &[ShardTop], response_limit: usize) -> CollectionResult<Picked> {
        // Partial sums: exact on the shards that returned the value, missing
        // for the shards that didn't.
        let mut partial_counts: HashMap<&FacetValue, usize> = HashMap::new();
        for top in tops {
            for (value, count) in &top.counts {
                *partial_counts.entry(value).or_insert(0) += count;
            }
        }

        let picked_values = partial_counts
            .iter()
            .map(|(&value, &count)| FacetValueHit {
                value: value.clone(),
                count,
            })
            .k_largest(response_limit)
            .map(|hit| hit.value);

        let hits = self.exact_hits(tops, picked_values).await?;

        let lowest = if hits.len() < response_limit {
            0
        } else {
            hits.iter().map(|hit| hit.count).min().unwrap_or(0)
        };

        let unseen_bound = tops.iter().map(|top| top.unseen_bound).sum();

        let picked: HashSet<&FacetValue> = hits.iter().map(|hit| &hit.value).collect();
        let candidates = partial_counts
            .iter()
            .filter(|(value, _)| !picked.contains(*value))
            .filter(|(value, partial_count)| {
                let missing_bound: usize = tops
                    .iter()
                    .filter(|top| !top.counts.contains_key(**value))
                    .map(|top| top.unseen_bound)
                    .sum();
                **partial_count + missing_bound > lowest
            })
            .map(|(&value, _)| value.clone())
            .collect();

        Ok(Picked {
            hits,
            lowest,
            unseen_bound,
            candidates,
        })
    }

    /// Fetches the exact counts of the candidates and picks the top
    /// `response_limit` values again.
    async fn add_candidates(
        &self,
        tops: &[ShardTop],
        picked: Picked,
        response_limit: usize,
    ) -> CollectionResult<Vec<FacetValueHit>> {
        let Picked {
            mut hits,
            lowest: _,
            unseen_bound: _,
            candidates,
        } = picked;

        if candidates.is_empty() {
            return Ok(hits);
        }

        hits.extend(self.exact_hits(tops, candidates).await?);

        Ok(hits.into_iter().k_largest(response_limit).collect())
    }

    /// Exact total counts of `values`, which were returned by some shards,
    /// sorted by count, descending. The shards that may have dropped some of
    /// them are asked for their counts.
    async fn exact_hits(
        &self,
        tops: &[ShardTop],
        values: impl IntoIterator<Item = FacetValue>,
    ) -> CollectionResult<Vec<FacetValueHit>> {
        let mut counts: HashMap<FacetValue, usize> = values
            .into_iter()
            .map(|value| {
                let count = tops.iter().filter_map(|top| top.counts.get(&value)).sum();
                (value, count)
            })
            .collect();

        let mut missing_counts_f = tops
            .iter()
            .filter(|top| top.unseen_bound > 0)
            .filter_map(|top| {
                let missing_values: HashSet<FacetValue> = counts
                    .keys()
                    .filter(|value| !top.counts.contains_key(*value))
                    .cloned()
                    .collect();

                if missing_values.is_empty() {
                    return None;
                }

                Some(async move {
                    let response = self.count_values(&top.shard, &missing_values).await?;
                    CollectionResult::Ok((missing_values, response))
                })
            })
            .collect::<FuturesUnordered<_>>();

        while let Some((missing_values, response)) = missing_counts_f.try_next().await? {
            for FacetValueHit { value, count } in response.hits {
                // Only take the counts we asked for: the others are already
                // accounted for, or were not asked for.
                if missing_values.contains(&value)
                    && let Some(total) = counts.get_mut(&value)
                {
                    *total += count;
                }
            }
        }

        let mut hits = counts
            .into_iter()
            .map(|(value, count)| FacetValueHit { value, count })
            .collect_vec();
        hits.sort_unstable_by(|a, b| b.cmp(a));
        Ok(hits)
    }

    /// Exact counts on `shard` of the given values.
    async fn count_values(
        &self,
        shard: &ShardReplicaSet,
        values: &HashSet<FacetValue>,
    ) -> CollectionResult<FacetResponse> {
        // Nested under `must`, so that a `should` in the user filter isn't
        // merged with it.
        let match_values = Filter::new_must(match_any_values(&self.key, values.iter().cloned()));
        let filter = Filter::merge_opts(self.filter.clone(), Some(match_values));

        // Points with multi-valued keys can bring other values along, don't let
        // them push the requested values out of the response.
        self.facet(shard, usize::MAX, filter).await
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
