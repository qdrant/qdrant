use std::time::{Duration, Instant};

use api::rest::{BatchErrorMode, FilterFrom};
use collection::collection::Collection;
use collection::collection::distance_matrix::{
    CollectionSearchMatrixRequest, CollectionSearchMatrixResponse,
};
use collection::config::ShardingMethod;
use collection::grouping::GroupBy;
use collection::grouping::group_by::{GroupRequest, SourceRequest};
use collection::operations::consistency_params::ReadConsistency;
use collection::operations::point_ops::WriteOrdering;
use collection::operations::routing::RoutingToken;
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use collection::operations::types::*;
use collection::operations::universal_query::collection_query::{
    CollectionPrefetch, CollectionQueryRequest,
};
use collection::operations::{CollectionUpdateOperations, OperationWithClockTag};
use collection::shards::shard_trait::WaitUntil;
use collection::{discovery, recommendations};
use futures::TryStreamExt as _;
use futures::stream::FuturesUnordered;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::json_path::JsonPath;
use segment::types::{
    Condition, FieldCondition, Filter, HasIdCondition, Match, PayloadContainer, PointIdType,
    ScoredPoint, ShardKey, WithPayloadInterface,
};
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;

use super::TableOfContent;
use crate::content_manager::collection_verification::check_strict_mode_toc;
use crate::content_manager::errors::{StorageError, StorageResult};
use crate::rbac::Auth;

// Bound the source reads and the resulting filters independently: one source
// point may contain many values, or a single very large string.
const MAX_FILTER_FROM_POINTS: usize = 1_000_000;
const FILTER_FROM_PAGE_SIZE: usize = 10_000;

struct FilterFromBudget {
    values_left: usize,
    bytes_left: usize,
}

impl TableOfContent {
    /// Recommend points using positive and negative example from the request
    ///
    /// # Arguments
    ///
    /// * `collection_name` - for what collection do we recommend
    /// * `request` - [`RecommendRequestInternal`]
    ///
    /// # Result
    ///
    /// Points with recommendation score
    #[allow(clippy::too_many_arguments)]
    pub async fn recommend(
        &self,
        collection_name: &str,
        request: RecommendRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selector: ShardSelectorInternal,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<ScoredPoint>> {
        let collection_pass = auth.check_point_op(collection_name, &request, "recommend")?;

        let collection = self.get_collection(&collection_pass).await?;
        self.validate_recommend_lookup_from(&request).await?;
        recommendations::recommend_by(
            request,
            &collection,
            |name| self.get_collection_opt(name),
            read_consistency,
            routing_token,
            shard_selector,
            timeout,
        )
        .await
        .map_err(|err| err.into())
    }

    /// Recommend points in a batching fashion using positive and negative example from the request
    ///
    /// # Arguments
    ///
    /// * `collection_name` - for what collection do we recommend
    /// * `requests` - [`RecommendRequestBatch`]
    ///
    /// # Result
    ///
    /// Points with recommendation score
    #[allow(clippy::too_many_arguments)]
    pub async fn recommend_batch(
        &self,
        collection_name: &str,
        mut requests: Vec<(RecommendRequestInternal, ShardSelectorInternal)>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<Vec<ScoredPoint>>> {
        let mut collection_pass = None;
        for (request, _shard_selector) in &mut requests {
            collection_pass =
                Some(auth.check_point_op(collection_name, request, "recommend_batch")?);
        }
        let Some(collection_pass) = collection_pass else {
            return Ok(vec![]);
        };

        let collection = self.get_collection(&collection_pass).await?;
        for (request, _shard_selector) in &requests {
            self.validate_recommend_lookup_from(request).await?;
        }
        recommendations::recommend_batch_by(
            requests,
            &collection,
            |name| self.get_collection_opt(name),
            read_consistency,
            routing_token,
            timeout,
        )
        .await
        .map_err(|err| err.into())
    }

    /// Search in a batching fashion for the closest points using vector similarity with given restrictions defined
    /// in the request
    ///
    /// # Arguments
    ///
    /// * `collection_name` - in what collection do we search
    /// * `request` - [`CoreSearchRequestBatch`]
    /// * `shard_selection` - which local shard to use
    /// * `timeout` - how long to wait for the response
    /// * `read_consistency` - consistency level
    ///
    /// # Result
    ///
    /// Points with search score
    #[allow(clippy::too_many_arguments)]
    pub async fn core_search_batch(
        &self,
        collection_name: &str,
        mut request: CoreSearchRequestBatch,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<Vec<ScoredPoint>>> {
        let mut collection_pass = None;
        for request in &mut request.searches {
            collection_pass =
                Some(auth.check_point_op(collection_name, request, "core_search_batch")?);
        }
        let Some(collection_pass) = collection_pass else {
            return Ok(vec![]);
        };

        let collection = self.get_collection(&collection_pass).await?;
        collection
            .core_search_batch(
                request,
                read_consistency,
                routing_token,
                shard_selection,
                timeout,
            )
            .await
            .map_err(|err| err.into())
    }

    /// Count points in the collection.
    ///
    /// # Arguments
    ///
    /// * `collection_name` - in what collection do we count
    /// * `request` - [`CountRequestInternal`]
    /// * `shard_selection` - which local shard to use
    ///
    /// # Result
    ///
    /// Number of points in the collection.
    ///
    #[allow(clippy::too_many_arguments)]
    pub async fn count(
        &self,
        collection_name: &str,
        request: CountRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
    ) -> StorageResult<CountResult> {
        let collection_pass = auth.check_point_op(collection_name, &request, "count")?;

        let collection = self.get_collection(&collection_pass).await?;
        collection
            .count(
                request,
                read_consistency,
                routing_token,
                &shard_selection,
                timeout,
            )
            .await
            .map_err(|err| err.into())
    }

    /// Return specific points by IDs
    ///
    /// # Arguments
    ///
    /// * `collection_name` - select from this collection
    /// * `request` - [`PointRequestInternal`]
    /// * `shard_selection` - which local shard to use
    ///
    /// # Result
    ///
    /// List of points with specified information included
    #[allow(clippy::too_many_arguments)]
    pub async fn retrieve(
        &self,
        collection_name: &str,
        request: PointRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
    ) -> StorageResult<Vec<RecordInternal>> {
        let collection_pass = auth.check_point_op(collection_name, &request, "retrieve")?;

        let collection = self.get_collection(&collection_pass).await?;
        collection
            .retrieve(
                request,
                read_consistency,
                routing_token,
                &shard_selection,
                timeout,
            )
            .await
            .map_err(|err| err.into())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn group(
        &self,
        collection_name: &str,
        request: GroupRequest,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<GroupsResult> {
        let collection_pass = auth.check_point_op(collection_name, &request, "group")?;

        let collection = self.get_collection(&collection_pass).await?;
        self.validate_group_lookup_from(&request).await?;

        let collection_by_name = |name| self.get_collection_opt(name);

        let group_by = GroupBy::new(request, &collection, collection_by_name)
            .set_read_consistency(read_consistency)
            .set_routing_token(routing_token)
            .set_shard_selection(shard_selection)
            .set_timeout(timeout);

        group_by
            .execute()
            .await
            .map(|groups| GroupsResult { groups })
            .map_err(|err| err.into())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn discover(
        &self,
        collection_name: &str,
        request: DiscoverRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selector: ShardSelectorInternal,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<ScoredPoint>> {
        let collection_pass = auth.check_point_op(collection_name, &request, "discover")?;

        let collection = self.get_collection(&collection_pass).await?;
        discovery::discover(
            request,
            &collection,
            |name| self.get_collection_opt(name),
            read_consistency,
            routing_token,
            shard_selector,
            timeout,
        )
        .await
        .map_err(|err| err.into())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn discover_batch(
        &self,
        collection_name: &str,
        mut requests: Vec<(DiscoverRequestInternal, ShardSelectorInternal)>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<Vec<ScoredPoint>>> {
        let mut collection_pass = None;
        for (request, _shard_selector) in &mut requests {
            collection_pass =
                Some(auth.check_point_op(collection_name, request, "discover_batch")?);
        }
        let Some(collection_pass) = collection_pass else {
            return Ok(vec![]);
        };

        let collection = self.get_collection(&collection_pass).await?;

        discovery::discover_batch(
            requests,
            &collection,
            |name| self.get_collection_opt(name),
            read_consistency,
            routing_token,
            timeout,
        )
        .await
        .map_err(|err| err.into())
    }

    /// Paginate over all stored points with given filtering conditions
    ///
    /// # Arguments
    ///
    /// * `collection_name` - which collection to use
    /// * `request` - [`ScrollRequestInternal`]
    /// * `shard_selection` - which local shard to use
    ///
    /// # Result
    ///
    /// List of points with specified information included
    #[allow(clippy::too_many_arguments)]
    pub async fn scroll(
        &self,
        collection_name: &str,
        request: ScrollRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        timeout: Option<Duration>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
    ) -> StorageResult<ScrollResult> {
        let collection_pass = auth.check_point_op(collection_name, &request, "scroll")?;

        let collection = self.get_collection(&collection_pass).await?;
        collection
            .scroll_by(
                request,
                read_consistency,
                routing_token,
                &shard_selection,
                timeout,
            )
            .await
            .map_err(|err| err.into())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn query_batch(
        &self,
        collection_name: &str,
        requests: Vec<(CollectionQueryRequest, ShardSelectorInternal)>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<Vec<Vec<ScoredPoint>>> {
        let results = self
            .query_batch_with_error_mode(
                collection_name,
                requests,
                read_consistency,
                routing_token,
                auth,
                timeout,
                BatchErrorMode::FailBatch,
            )
            .await?;
        results
            .into_iter()
            .map(|result| result.map_err(StorageError::from))
            .collect()
    }

    /// Like [`Self::query_batch`], but with configurable handling of per-query errors,
    /// see [`collection::collection::Collection::query_batch_with_error_mode`].
    ///
    /// Inner errors are per-query, the outer error fails the whole batch.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_batch_with_error_mode(
        &self,
        collection_name: &str,
        mut requests: Vec<(CollectionQueryRequest, ShardSelectorInternal)>,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: Auth,
        timeout: Option<Duration>,
        error_mode: BatchErrorMode,
    ) -> StorageResult<Vec<CollectionResult<Vec<ScoredPoint>>>> {
        let mut collection_pass = None;
        let mut points_left = MAX_FILTER_FROM_POINTS;
        for (request, _) in &requests {
            collection_pass = Some(auth.check_point_op(collection_name, request, "query_batch")?);
            if let Some(source) = &request.filter_from {
                points_left = points_left.checked_sub(source.limit).ok_or_else(|| {
                    StorageError::bad_input(format!(
                        "Combined filter_from limits exceed {MAX_FILTER_FROM_POINTS} points"
                    ))
                })?;
            }
        }
        let Some(collection_pass) = collection_pass else {
            // This can happen only if there are no requests
            return Ok(vec![]);
        };

        let collection = self.get_collection(&collection_pass).await?;
        for (request, _shard_selector) in &requests {
            self.validate_query_lookup_from(request).await?;
        }

        let mut timeout = timeout;
        let mut failures = Vec::new();
        if points_left < MAX_FILTER_FROM_POINTS {
            let start = Instant::now();
            let budget = timeout.unwrap_or_else(|| {
                self.storage_config
                    .to_shared_storage_config(self.is_distributed())
                    .search_timeout
            });
            let remaining = || {
                budget
                    .checked_sub(start.elapsed())
                    .ok_or_else(|| StorageError::timeout(budget, "filter_from"))
            };
            let timeout_secs = timeout.map(|t| t.as_secs() as usize);
            // Keep the small lookup allowance for arrays. For larger requests
            // reserve room for one canonical UUID string per requested point.
            let requested = MAX_FILTER_FROM_POINTS - points_left;
            let mut key_budget = FilterFromBudget {
                values_left: requested.max(10_000),
                bytes_left: (requested * 36).max(1024 * 1024),
            };
            let mut resolved = Vec::with_capacity(requests.len());
            for (idx, (mut request, selector)) in requests.into_iter().enumerate() {
                if let Some(source) = request.filter_from.take() {
                    let condition = match self
                        .scroll_filter_from(
                            *source,
                            read_consistency,
                            routing_token,
                            &auth,
                            timeout_secs,
                            &remaining,
                            &mut key_budget,
                        )
                        .await?
                    {
                        Ok(condition) => condition,
                        Err(err) if error_mode == BatchErrorMode::FailQuery => {
                            failures.push((idx, err));
                            continue;
                        }
                        Err(err) => return Err(StorageError::from(err)),
                    };
                    request.filter = Filter::merge_opts(
                        request.filter.take(),
                        Some(Filter::new_must(condition)),
                    );
                    // Check the actual generated filter against the target's index and size limits.
                    check_strict_mode_toc(&request, timeout_secs, collection_name, self, &auth)
                        .await?;
                }
                resolved.push((request, selector));
            }
            requests = resolved;
            timeout = Some(remaining()?);
        }

        let results = collection
            .query_batch_with_error_mode(
                requests,
                |name| self.get_collection_opt(name),
                read_consistency,
                routing_token,
                timeout,
                error_mode,
            )
            .await?;
        if failures.is_empty() {
            return Ok(results);
        }

        // Merge query-local lookup errors without shifting the rest of the batch per error.
        let count = results.len() + failures.len();
        let mut results = results.into_iter();
        let mut failures = failures.into_iter().peekable();
        (0..count)
            .map(|idx| {
                if let Some((_, err)) = failures.next_if(|(pos, _)| *pos == idx) {
                    Ok(Err(err))
                } else {
                    results
                        .next()
                        .ok_or_else(|| StorageError::service_error("Missing query batch result"))
                }
            })
            .collect()
    }

    /// Resolve the source once on the coordinator. Only the resulting ordinary
    /// filter is forwarded to the target shards.
    #[allow(clippy::too_many_arguments)]
    async fn scroll_filter_from(
        &self,
        source: FilterFrom,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: &Auth,
        timeout_secs: Option<usize>,
        remaining: impl Fn() -> StorageResult<Duration>,
        budget: &mut FilterFromBudget,
    ) -> StorageResult<CollectionResult<Condition>> {
        let mut scroll = ScrollRequestInternal {
            filter: source.filter,
            limit: Some(source.limit),
            with_payload: Some(match &source.source_key {
                Some(path) => WithPayloadInterface::Fields(vec![path.wildcard_indices()]),
                None => WithPayloadInterface::Bool(false),
            }),
            ..Default::default()
        };
        // Apply strict mode to the logical read before splitting it into pages.
        check_strict_mode_toc(&scroll, timeout_secs, &source.collection, self, auth).await?;
        let pass = auth.check_point_op(&source.collection, &scroll, "scroll")?;
        let collection = self.get_collection(&pass).await?;
        let selector = source
            .shard_key
            .map_or(ShardSelectorInternal::All, ShardSelectorInternal::from);
        let mut points_left = source.limit;
        let mut integers = Vec::new();
        let mut strings = Vec::new();
        loop {
            scroll.limit = Some(points_left.min(FILTER_FROM_PAGE_SIZE));
            let page = collection
                .scroll_by(
                    scroll.clone(),
                    read_consistency,
                    routing_token,
                    &selector,
                    Some(remaining()?),
                )
                .await?;
            points_left -= page.points.len();
            if page.next_page_offset.is_some() && points_left == 0 {
                return Ok(Err(CollectionError::bad_request(
                    "filter_from matched more points than its limit",
                )));
            }
            if let Err(err) = collect_filter_from_values(
                source.source_key.as_ref(),
                page.points,
                &mut integers,
                &mut strings,
                budget,
            ) {
                return Ok(Err(err));
            }
            let Some(next) = page.next_page_offset else {
                break;
            };
            scroll.offset = Some(next);
        }

        let key = source.key;
        let matches = |values| Condition::Field(FieldCondition::new_match(key.clone(), values));
        Ok(Ok(match (integers.is_empty(), strings.is_empty()) {
            (true, true) => Condition::HasId(HasIdCondition::from_iter([])),
            (false, true) => matches(Match::from(integers)),
            (true, false) => matches(Match::from(strings)),
            (false, false) => Condition::Filter(Filter {
                should: Some(vec![
                    matches(Match::from(integers)),
                    matches(Match::from(strings)),
                ]),
                ..Filter::new()
            }),
        }))
    }

    // Return unique values for a payload key, and a count of points for each value.
    #[allow(clippy::too_many_arguments)]
    pub async fn facet(
        &self,
        collection_name: &str,
        request: FacetParams,
        shard_selection: ShardSelectorInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> StorageResult<FacetResponse> {
        let collection_pass = auth.check_point_op(collection_name, &request, "facet")?;

        let collection = self.get_collection(&collection_pass).await?;

        collection
            .facet(
                request,
                shard_selection,
                read_consistency,
                routing_token,
                timeout,
            )
            .await
            .map_err(StorageError::from)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn search_points_matrix(
        &self,
        collection_name: &str,
        request: CollectionSearchMatrixRequest,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: ShardSelectorInternal,
        auth: Auth,
        timeout: Option<Duration>,
    ) -> Result<CollectionSearchMatrixResponse, StorageError> {
        let collection_pass =
            auth.check_point_op(collection_name, &request, "search_points_matrix")?;

        let collection = self.get_collection(&collection_pass).await?;

        collection
            .search_points_matrix(
                request,
                shard_selection,
                read_consistency,
                routing_token,
                timeout,
            )
            .await
            .map_err(StorageError::from)
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// When it is cancelled, the operation may not be applied on some shard keys. But, all nodes
    /// are guaranteed to be consistent.
    async fn _update_shard_keys(
        collection: &Collection,
        shard_keys: Vec<ShardKey>,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> StorageResult<UpdateResult> {
        // `Collection::update_from_client` is cancel safe, so this method is cancel safe.

        let updates: FuturesUnordered<_> = shard_keys
            .into_iter()
            .map(|shard_key| {
                collection.update_from_client(
                    operation.clone(),
                    wait,
                    timeout,
                    ordering,
                    Some(shard_key),
                )
            })
            .collect();

        // `Collection::update_from_client` is cancel safe, so it's safe to use `TryStreamExt::try_collect`
        let results: Vec<_> = updates.try_collect().await?;

        results
            .into_iter()
            .next()
            .ok_or_else(|| StorageError::bad_input("Empty shard keys selection"))
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    #[allow(clippy::too_many_arguments)]
    pub async fn update(
        &self,
        collection_name: &str,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
        shard_selector: ShardSelectorInternal,
        auth: Auth,
    ) -> StorageResult<UpdateResult> {
        let collection_pass = auth.check_point_op(
            collection_name,
            &operation.operation,
            operation.operation.operation_name(),
        )?;

        // `TableOfContent::_update_shard_keys` and `Collection::update_from_*` are cancel safe,
        // so this method is cancel safe.

        let collection = self.get_collection(&collection_pass).await?;

        // Ordered operation flow:
        //
        // ┌───────────────────┐
        // │ User              │
        // └┬──────────────────┘
        //  │ Shard: None
        //  │ Ordering: Strong
        //  │ ShardKey: Some("cats")
        //  │ ClockTag: None
        // ┌▼──────────────────┐
        // │ First Node        │ <- update_from_client
        // └┬──────────────────┘
        //  │ Shard: Some(N)
        //  │ Ordering: Strong
        //  │ ShardKey: None
        //  │ ClockTag: None
        // ┌▼──────────────────┐
        // │ Leader node       │ <- update_from_peer
        // └┬──────────────────┘
        //  │ Shard: Some(N)
        //  │ Ordering: None(Weak)
        //  │ ShardKey: None
        //  │ ClockTag: { peer_id: IdOf(Leader node), clock_id: 1, clock_tick: 123 }
        // ┌▼──────────────────┐
        // │ Updating node     │ <- update_from_peer
        // └───────────────────┘

        let _update_rate_limiter = match &self.update_rate_limiter {
            Some(update_rate_limiter) => {
                // We only want to rate limit the first node in the chain
                if !shard_selector.is_shard_id() {
                    Some(update_rate_limiter.acquire().await)
                } else {
                    None
                }
            }

            None => None,
        };

        // TODO: `debug_assert(operation.clock_tag.is_none())` for `_update_shard_keys`/`update_from_client`!?

        let res = match shard_selector {
            ShardSelectorInternal::Empty => {
                collection
                    .update_from_client(operation.operation, wait, timeout, ordering, None)
                    .await?
            }

            ShardSelectorInternal::All => {
                let (sharding_method, shard_keys) = collection.get_sharding_method_and_keys().await;

                if shard_keys.is_empty() {
                    match sharding_method {
                        ShardingMethod::Custom => {
                            // No shards exist to apply the operation, but we acknowledge it
                            return Ok(UpdateResult {
                                operation_id: None,
                                status: UpdateStatus::Acknowledged,
                                clock_tag: operation.clock_tag,
                            });
                        }
                        ShardingMethod::Auto => {
                            collection
                                .update_from_client(
                                    operation.operation,
                                    wait,
                                    timeout,
                                    ordering,
                                    None,
                                )
                                .await?
                        }
                    }
                } else {
                    Self::_update_shard_keys(
                        &collection,
                        shard_keys,
                        operation.operation,
                        wait,
                        timeout,
                        ordering,
                    )
                    .await?
                }
            }

            ShardSelectorInternal::ShardKey(shard_key) => {
                collection
                    .update_from_client(
                        operation.operation,
                        wait,
                        timeout,
                        ordering,
                        Some(shard_key),
                    )
                    .await?
            }

            ShardSelectorInternal::ShardKeys(shard_keys) => {
                Self::_update_shard_keys(
                    &collection,
                    shard_keys,
                    operation.operation,
                    wait,
                    timeout,
                    ordering,
                )
                .await?
            }

            ShardSelectorInternal::ShardKeyWithFallback(key) => {
                let shard_keys: Vec<_> = collection
                    .shards_holder()
                    .read()
                    .await
                    .route_with_fallback_for_write(key)?
                    .into_iter()
                    .map(|(_shard_ids, shard_key)| shard_key)
                    .collect();

                Self::_update_shard_keys(
                    &collection,
                    shard_keys,
                    operation.operation,
                    wait,
                    timeout,
                    ordering,
                )
                .await?
            }
            ShardSelectorInternal::ShardId(shard_selection) => {
                collection
                    .update_from_peer(operation, shard_selection, wait, timeout, ordering)
                    .await?
            }
        };

        Ok(res)
    }

    async fn validate_lookup_from_collection_exists(
        &self,
        collection_name: &str,
    ) -> StorageResult<()> {
        match self.get_collection_unchecked(collection_name).await {
            Ok(_) => Ok(()),
            Err(StorageError::NotFound { .. }) => Err(StorageError::not_found(format!(
                "Collection {collection_name} not found"
            ))),
            Err(err) => Err(err),
        }
    }

    async fn validate_recommend_lookup_from(
        &self,
        request: &RecommendRequestInternal,
    ) -> StorageResult<()> {
        if let Some(lookup_from) = &request.lookup_from {
            self.validate_lookup_from_collection_exists(&lookup_from.collection)
                .await?;
        }
        Ok(())
    }

    async fn validate_query_lookup_from(
        &self,
        request: &CollectionQueryRequest,
    ) -> StorageResult<()> {
        if let Some(lookup_from) = &request.lookup_from {
            self.validate_lookup_from_collection_exists(&lookup_from.collection)
                .await?;
        }

        let mut prefetches: Vec<&CollectionPrefetch> = request.prefetch.iter().collect();
        while let Some(prefetch) = prefetches.pop() {
            if let Some(lookup_from) = &prefetch.lookup_from {
                self.validate_lookup_from_collection_exists(&lookup_from.collection)
                    .await?;
            }
            prefetches.extend(prefetch.prefetch.iter());
        }

        Ok(())
    }

    async fn validate_group_lookup_from(&self, request: &GroupRequest) -> StorageResult<()> {
        match &request.source {
            SourceRequest::Search(_) => {}
            SourceRequest::Recommend(request) => {
                self.validate_recommend_lookup_from(request).await?;
            }
            SourceRequest::Query(request) => {
                self.validate_query_lookup_from(request).await?;
            }
        }

        Ok(())
    }
}

/// Project source values into a single condition so that mixed key types
/// do not broaden an existing `should` clause in the target query.
fn collect_filter_from_values(
    source_key: Option<&JsonPath>,
    points: Vec<api::rest::Record>,
    integers: &mut Vec<i64>,
    strings: &mut Vec<String>,
    budget: &mut FilterFromBudget,
) -> CollectionResult<()> {
    let mut charge = |bytes| {
        if budget.values_left == 0 || bytes > budget.bytes_left {
            return Err(CollectionError::bad_request(
                "filter_from exceeds the batch key count or byte limit",
            ));
        }
        budget.values_left -= 1;
        budget.bytes_left -= bytes;
        Ok(())
    };

    for point in points {
        let Some(path) = source_key else {
            match point.id {
                PointIdType::NumId(id) => {
                    charge(size_of::<i64>())?;
                    integers.push(i64::try_from(id).map_err(|_| {
                        CollectionError::bad_request(
                            "filter_from point ID exceeds the signed integer range",
                        )
                    })?);
                }
                PointIdType::Uuid(id) => {
                    let id = id.to_string();
                    charge(id.len())?;
                    strings.push(id);
                }
            }
            continue;
        };

        let Some(payload) = point.payload else {
            continue;
        };
        for value in payload.get_value(path) {
            let values = value
                .as_array()
                .map_or(std::slice::from_ref(value), Vec::as_slice);
            for value in values {
                if value.is_null() {
                    continue;
                }
                if let Some(n) = value.as_i64() {
                    charge(size_of::<i64>())?;
                    integers.push(n);
                } else if let Some(s) = value.as_str() {
                    charge(s.len())?;
                    strings.push(s.to_owned());
                } else {
                    return Err(CollectionError::bad_request(
                        "filter_from requires integer or string values",
                    ));
                }
            }
        }
    }

    Ok(())
}
