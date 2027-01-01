use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::ambient::AmbientFutureExt as _;
use common::types::DeferredBehavior;
use futures::stream::FuturesUnordered;
use futures::{StreamExt as _, TryStreamExt as _, future};
use itertools::Itertools;
use segment::data_types::order_by::{Direction, OrderBy};
use segment::types::{PointIdType, ShardKey, WithPayload, WithPayloadInterface};
use shard::count::CountRequestInternal;
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;

use super::Collection;
use crate::operations::consistency_params::ReadConsistency;
use crate::operations::point_ops::WriteOrdering;
use crate::operations::routing::RoutingToken;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::*;
use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::shard::ShardId;
use crate::shards::shard_holder::OperationsByMode;
use crate::shards::shard_trait::WaitUntil;

impl Collection {
    /// Apply collection update operation to all local shards.
    /// Return None if no shard returns an update result
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn update_all_local(
        &self,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        force: bool,
    ) -> CollectionResult<Option<UpdateResult>> {
        let shards: Vec<_> = self
            .shards_holder
            .clone()
            .read_owned()
            .await
            .all_shards()
            .map(Arc::clone)
            .collect();

        let is_index_operation = matches!(
            operation,
            CollectionUpdateOperations::FieldIndexOperation(_)
        );

        let results = self
            .update_runtime
            .spawn(
                async move {
                    // `ShardReplicaSet::update_local` is *not* cancel safe, so we *have to* execute *all*
                    // `update_local` requests to completion.
                    //
                    // Note that `futures::try_join_all`/`TryStreamExt::try_collect` *cancel* pending
                    // requests if any of them returns an error, so we *have to* use
                    // `futures::join_all`/`TryStreamExt::collect` instead!

                    let local_updates = FuturesUnordered::new();

                    for shard in shards {
                        // The operation *can't* have a clock tag!
                        //
                        // We update *all* shards with a single operation, but each shard has it's own clock,
                        // so it's *impossible* to assign any single clock tag to this operation.
                        let operation = OperationWithClockTag::from(operation.clone());

                        let local_update =
                            async move { shard.update_local(operation, wait, None, force).await };

                        local_updates.push(local_update);
                    }

                    let results: Vec<_> = local_updates.collect().await;
                    results
                }
                .in_current_ambient(),
            )
            .await?;

        let mut result = None;

        for update_result in results {
            if let Err(CollectionError::ForwardProxyError { peer_id, error }) = &update_result
                && is_index_operation
            {
                // If the local shard is a `ForwardProxy`, it applies the payload index operation
                // locally, then forwards it to a remote replica.
                //
                // All peers receive and apply the same payload index operation through consensus,
                // so the remote replica does not need the forwarded update to apply it.
                //
                // `ForwardProxyError` means the local update succeeded and forwarding failed,
                // so we can ignore that error.
                log::debug!("Failed to forward payload index update to peer {peer_id}: {error}");
                continue;
            }

            let update_result = update_result?;

            // Propagate first non-None result
            if result.is_none() && update_result.is_some() {
                result = update_result;
            }
        }

        Ok(result)
    }

    /// Handle collection updates from peers.
    ///
    /// Shard transfer aware.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn update_from_peer(
        &self,
        operation: OperationWithClockTag,
        shard_selection: ShardId,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> CollectionResult<UpdateResult> {
        check_quota(&operation.operation)?;

        let shards_holder = self.shards_holder.clone();
        let shard = self
            .shards_holder
            .clone()
            .read_owned()
            .await
            .get_shard(shard_selection)
            .cloned();

        let result = self.update_runtime.spawn(async move {
            let Some(shard) = shard else {
                return Ok(None);
            };

            match ordering {
                WriteOrdering::Weak => shard.update_local(operation, wait, timeout, false).await,
                WriteOrdering::Medium | WriteOrdering::Strong => {
                    if let Some(clock_tag) = operation.clock_tag {
                        log::warn!(
                            "Received update operation forwarded from another peer with {ordering:?} \
                             with non-`None` clock tag {clock_tag:?} (operation: {})",
                             operation.operation.log_summary(),
                        );
                    }

                    // Split with this peer's resharding state, as for an update from a client
                    let operations = shards_holder
                        .read()
                        .await
                        .split_by_mode(shard_selection, operation.operation);

                    update_by_mode(&shard, operations, wait, timeout, ordering)
                        .await
                        .map(Some)
                }
            }
        }.in_current_ambient())
        .await??;

        if let Some(result) = result {
            Ok(result)
        } else {
            // Special error type needed to handle creation of partial shards
            // In all other scenarios, equivalent to `service_error`
            Err(CollectionError::pre_condition_failed(format!(
                "No target shard {shard_selection} found for update"
            )))
        }
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn update_from_client(
        &self,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
        shard_keys_selection: Option<ShardKey>,
    ) -> CollectionResult<UpdateResult> {
        // Deliberately no quota check here: this node may hold no replica of the
        // shards being written, and even where it does, its own limit must not
        // decide the fate of replicas on other machines. Each replica set gates
        // its own local write instead.
        let updates = FuturesUnordered::new();

        {
            let shard_holder = self.shards_holder.clone().read_owned().await;
            let operations = shard_holder.split_by_shard(operation, &shard_keys_selection)?;

            for (shard, operation) in operations {
                let operation = shard_holder.split_by_mode(shard.shard_id, operation);

                let shard = shard.clone();

                updates.push(async move {
                    update_by_mode(&shard, operation, wait, timeout, ordering).await
                });
            }
        }

        let start_time = std::time::Instant::now();

        let results: Vec<_> = self
            .update_runtime
            .spawn(updates.collect().in_current_ambient())
            .await?;

        if results.is_empty() {
            return Err(CollectionError::bad_request(
                "Empty update request".to_string(),
            ));
        }

        let with_error = results.iter().filter(|result| result.is_err()).count();

        // one request per shard
        let result_len = results.len();

        if with_error > 0 {
            let first_err = results.into_iter().find(|result| result.is_err()).unwrap();
            // inconsistent if only a subset of the requests fail - one request per shard.
            if with_error < result_len {
                first_err.map_err(|err| {
                    // compute final status code based on the first error
                    // e.g. a partially successful batch update failing because of bad input is a client error
                    CollectionError::InconsistentShardFailure {
                        shards_total: result_len as u32, // report only the number of shards that took part in the update
                        shards_failed: with_error as u32,
                        first_err: Box::new(err),
                    }
                })
            } else {
                // all requests per shard failed - propagate first error (assume there are all the same)
                first_err
            }
        } else {
            // If client-side timeout is specified, we can return `WaitTimeout` status as-is.
            // Otherwise, we fall back to timeout error.

            let is_user_timeout = timeout.is_some();

            let results: Vec<_> = results.into_iter().flatten().collect();
            // Aggregate status: WaitTimeout > .. > ClockRejected
            let status = results
                .iter()
                .map(|res| res.status)
                .max_by_key(|s| s.priority())
                .unwrap_or(UpdateStatus::Acknowledged);

            if !is_user_timeout && results.iter().any(|res| res.status.is_timeout()) {
                // if user didn't specify timeout, but one of the shards timed out,
                // we need to return timeout error

                let total_timeout_shards = results
                    .iter()
                    .filter(|result| result.status.is_timeout())
                    .count();

                let elapsed_sec = start_time.elapsed().as_secs_f32();

                return Err(CollectionError::Timeout {
                    description: format!(
                        "Update operation timed out in {elapsed_sec:.2} seconds on {total_timeout_shards} out of {result_len} shards."
                    ),
                });
            }

            let max_operation_id = results.into_iter().map(|r| r.operation_id).max().unwrap(); // We checked that results is not empty above

            Ok(UpdateResult {
                operation_id: max_operation_id,
                status,
                clock_tag: None, // clock_tag is not used in the user response
            })
        }
    }

    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn update_from_client_simple(
        &self,
        operation: CollectionUpdateOperations,
        wait: bool,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> CollectionResult<UpdateResult> {
        self.update_from_client(operation, WaitUntil::from(wait), timeout, ordering, None)
            .await
    }

    pub async fn scroll_by(
        &self,
        mut request: ScrollRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<ScrollResult> {
        let default_request = ScrollRequestInternal::default();

        let mut limit = request
            .limit
            .unwrap_or_else(|| default_request.limit.unwrap());

        if limit == 0 {
            return Err(CollectionError::bad_request("Limit cannot be 0"));
        }

        let local_only = shard_selection.is_shard_id();

        let order_by = request.order_by.clone().map(OrderBy::from);

        // `order_by` does not support offset
        if order_by.is_none() {
            // Needed to return next page offset.
            limit = limit.saturating_add(1);
            request.limit = Some(limit);
        }

        let request = Arc::new(request);

        let target_shards = self
            .select_shards(shard_selection, |shard, shard_key| {
                (Arc::clone(shard), shard_key.cloned())
            })
            .await?;

        let scroll_futures = target_shards.into_iter().map(|(shard, shard_key)| {
            let request = request.clone();
            async move {
                let mut records = shard
                    .scroll_by(
                        request,
                        read_consistency,
                        routing_token,
                        local_only,
                        timeout,
                    )
                    .await?;
                if shard_key.is_some() {
                    for point in &mut records {
                        point.shard_key.clone_from(&shard_key);
                    }
                }
                CollectionResult::Ok(records)
            }
        });
        let retrieved_points = future::try_join_all(scroll_futures).await?;

        let retrieved_iter = retrieved_points.into_iter();

        let mut points = match &order_by {
            None => retrieved_iter
                .flatten()
                .sorted_unstable_by_key(|point| point.id)
                // Add each point only once, deduplicate point IDs
                .dedup_by(|a, b| a.id == b.id)
                .take(limit)
                .map(api::rest::Record::from)
                .collect_vec(),
            Some(order_by) => {
                retrieved_iter
                    // Get top results
                    .kmerge_by(|a, b| match order_by.direction() {
                        Direction::Asc => (a.order_value, a.id) < (b.order_value, b.id),
                        Direction::Desc => (a.order_value, a.id) > (b.order_value, b.id),
                    })
                    .dedup_by(|record_a, record_b| {
                        (record_a.order_value, record_a.id) == (record_b.order_value, record_b.id)
                    })
                    .map(api::rest::Record::from)
                    .take(limit)
                    .collect_vec()
            }
        };

        let next_page_offset = if points.len() < limit || order_by.is_some() {
            // This was the last page
            None
        } else {
            // remove extra point, it would be a first point of the next page
            Some(points.pop().unwrap().id)
        };
        Ok(ScrollResult {
            points,
            next_page_offset,
        })
    }

    pub async fn count(
        &self,
        request: CountRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<CountResult> {
        let shards = self
            .select_shards(shard_selection, |shard, _| Arc::clone(shard))
            .await?;

        let request = Arc::new(request);

        let mut requests: FuturesUnordered<_> = shards
            .iter()
            // `count` requests received through internal gRPC *always* have `shard_selection`
            .map(|shard| {
                shard.count(
                    Arc::clone(&request),
                    read_consistency,
                    routing_token,
                    timeout,
                    shard_selection.is_shard_id(),
                    DeferredBehavior::VisibleOnly,
                )
            })
            .collect();

        let mut count = 0;
        while let Some(response) = requests.try_next().await? {
            count += response.count;
        }

        Ok(CountResult { count })
    }

    async fn retrieve_shard_records(
        &self,
        request: PointRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<(Vec<PointIdType>, Vec<RecordInternal>)> {
        let ids = request.ids.clone();
        if ids.is_empty() {
            return Ok((ids, Vec::new()));
        }
        let with_payload_interface = request
            .with_payload
            .as_ref()
            .unwrap_or(&WithPayloadInterface::Bool(false));
        let with_payload = WithPayload::from(with_payload_interface);
        let request = Arc::new(request);

        let target_shards = self
            .select_shards(shard_selection, |shard, shard_key| {
                (Arc::clone(shard), shard_key.cloned())
            })
            .await?;
        let mut all_shard_collection_requests = target_shards
            .into_iter()
            .map(|(shard, shard_key)| {
                // Explicitly borrow `request` and `with_payload`, so we can use them in `async move`
                // block below without unnecessarily cloning anything
                let request = &request;
                let with_payload = &with_payload;

                async move {
                    let mut records = shard
                        .retrieve(
                            request.clone(),
                            with_payload,
                            &request.with_vector,
                            read_consistency,
                            routing_token,
                            timeout,
                            shard_selection.is_shard_id(),
                        )
                        .await?;

                    if shard_key.is_none() {
                        return Ok(records);
                    }

                    for point in &mut records {
                        point.shard_key.clone_from(&shard_key);
                    }

                    CollectionResult::Ok(records)
                }
            })
            .collect::<FuturesUnordered<_>>();

        let mut records = Vec::new();
        while let Some(response) = all_shard_collection_requests.try_next().await? {
            records.extend(response);
        }

        Ok((ids, records))
    }

    pub async fn retrieve(
        &self,
        request: PointRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let (ids, records) = self
            .retrieve_shard_records(
                request,
                read_consistency,
                routing_token,
                shard_selection,
                timeout,
            )
            .await?;

        // pre-allocate hashmap with capped capacity to protect from malevolent input
        let mut covered_point_ids = HashMap::with_capacity(ids.len().min(1024));
        for point in records {
            // Add each point only once, deduplicate point IDs
            covered_point_ids.insert(point.id, point);
        }

        // Collect points in the same order as they were requested
        let points = ids
            .iter()
            .filter_map(|id| covered_point_ids.remove(id))
            .collect();

        Ok(points)
    }

    pub(crate) async fn retrieve_records_by_shard_key(
        &self,
        request: PointRequestInternal,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        shard_selection: &ShardSelectorInternal,
        timeout: Option<Duration>,
    ) -> CollectionResult<HashMap<(Option<ShardKey>, PointIdType), RecordInternal>> {
        let (_, records) = self
            .retrieve_shard_records(
                request,
                read_consistency,
                routing_token,
                shard_selection,
                timeout,
            )
            .await?;

        Ok(records
            .into_iter()
            .map(|record| ((record.shard_key.clone(), record.id), record))
            .collect())
    }
}

/// Reject an update that would take this node past its resource quota.
///
/// Guards the forwarded-write entry point, where this node is acting as a
/// replica and answers only for itself. The coordinator sees the rejection as
/// this peer failing the operation, and deactivates it exactly as it would a
/// peer that had gone offline — see `ShardReplicaSet::update`, which applies the
/// same gate to the local replica.
fn check_quota(operation: &CollectionUpdateOperations) -> CollectionResult<()> {
    if !operation.consumes_quota() {
        return Ok(());
    }

    Ok(shard::quota::global().check_update()?)
}

/// Apply an update split by resharding mode; missing points are fine in the update-only-existing part.
///
/// # Cancel safety
///
/// This function is *not* cancel safe.
async fn update_by_mode(
    shard: &ShardReplicaSet,
    operations: OperationsByMode,
    wait: WaitUntil,
    timeout: Option<Duration>,
    ordering: WriteOrdering,
) -> CollectionResult<UpdateResult> {
    let mut result = UpdateResult {
        operation_id: None,
        status: UpdateStatus::Acknowledged,
        clock_tag: None,
    };

    for operation in operations.update_all {
        result = shard
            .update_with_consistency(operation, wait, timeout, ordering, false)
            .await?;
    }

    for operation in operations.update_only_existing {
        let res = shard
            .update_with_consistency(operation, wait, timeout, ordering, true)
            .await;

        if let Err(err) = &res
            && err.is_missing_point()
        {
            continue;
        }

        result = res?;
    }

    Ok(result)
}
