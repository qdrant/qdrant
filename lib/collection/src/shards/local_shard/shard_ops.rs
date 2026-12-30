use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use common::ambient;
use common::ambient::hw;
use common::types::DeferredBehavior;
use segment::common::operation_error::OperationError;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::data_types::order_by::OrderBy;
use segment::data_types::vectors::DEFAULT_VECTOR_NAME;
use segment::types::{
    ExtendedPointId, Filter, ScoredPoint, WithPayload, WithPayloadInterface, WithVector,
};
use shard::count::CountRequestInternal;
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::generalizer::Generalizer;
use crate::operations::point_ops::{PointStructRawPersisted, VectorStructPersisted};
use crate::operations::shared_storage_config::DEFAULT_UPDATE_QUEUE_RAM_BUFFER;
use crate::operations::types::{
    CollectionError, CollectionInfo, CollectionResult, CountResult, PointRequestInternal,
    UpdateResult, UpdateStatus,
};
use crate::operations::universal_query::planned_query::PlannedQuery;
use crate::operations::universal_query::shard_query::{ShardQueryRequest, ShardQueryResponse};
use crate::operations::vector_ops::VectorOperations;
use crate::operations::verification::operation_rate_cost::{BASE_COST, filter_rate_cost};
use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
use crate::profiling::interface::log_request_to_collector;
use crate::shards::local_shard::LocalShard;
use crate::shards::local_shard::filter_update_limit::FilterUpdateLimitCheck;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::update_handler::{OperationData, UpdateSignal};
use crate::update_workers::internal_update_result::InternalUpdateResult;

/// Outcome of submitting an update to the worker queue.
pub enum SubmitOutcome {
    /// Operation was written to the WAL and dispatched to the update worker.
    /// Awaiting the embedded receiver yields the operation's result.
    Submitted {
        operation_id: segment::types::SeqNumberType,
        receiver: Option<oneshot::Receiver<CollectionResult<InternalUpdateResult>>>,
        clock_tag: Option<crate::operations::ClockTag>,
    },
    /// Operation was rejected because of an outdated clock; nothing was queued.
    ClockRejected {
        clock_tag: Option<crate::operations::ClockTag>,
    },
}

impl LocalShard {
    /// Submit an update to the worker queue without waiting for completion.
    ///
    /// Holds locks only for the brief WAL write + channel send. The returned
    /// [`SubmitOutcome::Submitted`] carries an owned `oneshot::Receiver` that
    /// can be awaited via [`await_update_result`] after dropping any outer
    /// read guards on the replica set.
    ///
    /// `limit_check` decides if `max_filter_update_points` applies to this replica.
    pub async fn submit_update(
        &self,
        mut operation: OperationWithClockTag,
        wait: WaitUntil,
        limit_check: FilterUpdateLimitCheck,
    ) -> CollectionResult<SubmitOutcome> {
        // Reject unknown vector names before the WAL write. Apply-time rejection
        // still returns an error to a waiting client, but the record would remain
        // in the WAL and succeed on replay once that name is created (#12268).
        //
        // Queue-proxy transfer replays historical WAL records with `clock_tag.force`.
        // Those records were valid when the sender wrote them; the receiver's current
        // config may already reflect a later `DeleteVectorName`. Rejecting them drops
        // the whole operation (including surviving vector names) and the replica
        // diverges. Strip names that no longer exist, matching local WAL replay.
        self.prepare_update_vector_names(&mut operation).await?;

        // Filter/condition-resolving operations must never reach the WAL as-is:
        // resolve them to concrete point ids first (issue #9575). Every replica
        // resolves against its own state; replicas holding the same data resolve
        // the same filter to the same point set.
        if shard::resolve::is_filter_resolving(&operation.operation) {
            return self
                .submit_update_filter_resolving(operation, wait, limit_check)
                .await;
        }

        self.check_wal_disk_space().await?;

        let _update_lock = self.update_lock.read().await;

        self.append_and_dispatch(operation, wait).await
    }

    /// Client `UpdateVectors` must name vectors that exist in the current schema.
    /// Transfer-replayed records (`clock_tag.force`) instead drop names that were
    /// deleted after the sender applied the operation.
    async fn prepare_update_vector_names(
        &self,
        operation: &mut OperationWithClockTag,
    ) -> CollectionResult<()> {
        let CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(_)) =
            &operation.operation
        else {
            return Ok(());
        };

        if operation.clock_tag.as_ref().is_some_and(|tag| tag.force) {
            let valid_vector_names = self.collection_config.read().await.params.vector_names();
            operation.operation.retain_vector_names(&valid_vector_names);
            return Ok(());
        }

        self.check_update_vector_names(&operation.operation).await
    }

    /// Ensure every vector name referenced by an `UpdateVectors` operation exists
    /// in the current collection schema (dense, default, and sparse).
    async fn check_update_vector_names(
        &self,
        operation: &CollectionUpdateOperations,
    ) -> CollectionResult<()> {
        let CollectionUpdateOperations::VectorOperation(VectorOperations::UpdateVectors(update)) =
            operation
        else {
            return Ok(());
        };

        let valid_vector_names = self.collection_config.read().await.params.vector_names();

        for point in &update.points {
            match &point.vector {
                VectorStructPersisted::Single(_) | VectorStructPersisted::MultiDense(_) => {
                    if !valid_vector_names.contains(DEFAULT_VECTOR_NAME) {
                        return Err(CollectionError::from(
                            OperationError::vector_name_not_exists(DEFAULT_VECTOR_NAME),
                        ));
                    }
                }
                VectorStructPersisted::Named(named) => {
                    for name in named.keys() {
                        if !valid_vector_names.contains(name) {
                            return Err(CollectionError::from(
                                OperationError::vector_name_not_exists(name.clone()),
                            ));
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Fail if the disk is too full to safely grow the WAL.
    pub(super) async fn check_wal_disk_space(&self) -> CollectionResult<()> {
        if self
            .disk_usage_watcher
            .is_disk_full()
            .await?
            .unwrap_or(false)
        {
            return Err(CollectionError::service_error(
                "No space left on device: WAL buffer size exceeds available disk space".to_string(),
            ));
        }
        Ok(())
    }

    /// Shared tail of update submission: reserve a worker-channel slot, write
    /// the operation to the WAL, and dispatch it to the update worker.
    ///
    /// The caller must hold `update_lock` (read for regular submits, write
    /// for the filter-resolving fence) across this call.
    pub(super) async fn append_and_dispatch(
        &self,
        mut operation: OperationWithClockTag,
        wait: WaitUntil,
    ) -> CollectionResult<SubmitOutcome> {
        let (callback_sender, callback_receiver) = if wait.needs_callback() {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };

        let pending_operations_count = self.update_queue_length();

        let update_sender = self.update_sender.load();
        let channel_permit = update_sender.reserve().await?;

        // Write a staging untagged update without its clock tag. Return the tag anyway, so the
        // update leader counts the update as accepted.
        #[cfg(feature = "staging")]
        let untagged_clock_tag = if let CollectionUpdateOperations::StagingOperation(staging) =
            &operation.operation
            && staging.writes_untagged()
        {
            operation.clock_tag.take()
        } else {
            None
        };

        // It is *critical* to hold `_wal_lock` while sending operation to the update handler!
        //
        // TODO: Refactor `lock_and_write`, so this is less terrible? :/
        let (operation_id, _wal_lock) = match self.wal.lock_and_write(&mut operation).await {
            Ok(id_and_lock) => id_and_lock,

            Err(shard::wal::WalError::ClockRejected) => {
                // Propagate clock rejection to operation sender
                return Ok(SubmitOutcome::ClockRejected {
                    clock_tag: operation.clock_tag,
                });
            }

            Err(err) => return Err(err.into()),
        };

        // If there are too many pending operations, don't keep operation data in RAM.
        // Instead, read operation data from the WAL when processing the operation.
        let keep_operation_in_ram = pending_operations_count < DEFAULT_UPDATE_QUEUE_RAM_BUFFER;
        let clock_tag = operation.clock_tag;
        #[cfg(feature = "staging")]
        let clock_tag = clock_tag.or(untagged_clock_tag);
        let operation_in_ram = keep_operation_in_ram.then(|| Box::new(operation.operation));

        channel_permit.send(UpdateSignal::Operation(OperationData {
            op_num: operation_id,
            operation: operation_in_ram,
            sender: callback_sender,
            wait_for_deferred: wait.wait_for_deferred(),
            handoff: ambient::current(),
        }));

        Ok(SubmitOutcome::Submitted {
            operation_id,
            receiver: callback_receiver,
            clock_tag,
        })
    }
}

/// Wait for an update previously dispatched via [`LocalShard::submit_update`].
///
/// The future is `'static` on its inputs (no borrow on the originating shard),
/// so the caller can drop replica-set read guards before awaiting it.
pub async fn await_update_result(
    outcome: SubmitOutcome,
    timeout: Option<Duration>,
) -> CollectionResult<UpdateResult> {
    let (operation_id, receiver, clock_tag) = match outcome {
        SubmitOutcome::Submitted {
            operation_id,
            receiver,
            clock_tag,
        } => (operation_id, receiver, clock_tag),
        SubmitOutcome::ClockRejected { clock_tag } => {
            return Ok(UpdateResult {
                operation_id: None,
                status: UpdateStatus::ClockRejected,
                clock_tag,
            });
        }
    };

    match (receiver, timeout) {
        // Wait indefinitely
        (Some(receiver), None) => {
            let _ = receiver.await??;
            Ok(UpdateResult {
                operation_id: Some(operation_id),
                status: UpdateStatus::Completed,
                clock_tag,
            })
        }
        // Wait for timeout
        (Some(receiver), Some(timeout)) => match tokio::time::timeout(timeout, receiver).await {
            Ok(res) => {
                let InternalUpdateResult { op_num, status } = res??;
                debug_assert_eq!(
                    op_num, operation_id,
                    "Operation ID from WAL should match the one received from update worker"
                );
                Ok(UpdateResult {
                    operation_id: Some(op_num),
                    status,
                    clock_tag,
                })
            }
            Err(elapsed) => {
                let _elapsed: Elapsed = elapsed;
                Ok(UpdateResult {
                    operation_id: Some(operation_id),
                    status: UpdateStatus::WaitTimeout,
                    clock_tag,
                })
            }
        },
        // Don't wait at all
        (None, _) => Ok(UpdateResult {
            operation_id: Some(operation_id),
            status: UpdateStatus::Acknowledged,
            clock_tag,
        }),
    }
}

#[async_trait]
impl ShardOperation for LocalShard {
    /// Imply interior mutability.
    /// Performs update operation on this collection asynchronously.
    /// Explicitly waits for result to be updated.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn update(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateResult> {
        // `LocalShard::update` only has a single cancel safe `await`, `lock_and_write` doesn't await
        // after advancing the clock, and update is applied by a separate task, so, surprisingly,
        // this method is cancel safe. :D
        //
        // The filter-resolving fallback inside `submit_update` adds more awaits (fence, drain,
        // resolution scan), but nothing is appended or dispatched until its single WAL write, so
        // cancelling before that point leaves no partial state and the property still holds.
        let limit_check = FilterUpdateLimitCheck::for_current_scope();
        let outcome = self.submit_update(operation, wait, limit_check).await?;
        await_update_result(outcome, timeout).await
    }

    /// This call is rate limited by the read rate limiter.
    async fn scroll_by(
        &self,
        request: Arc<ScrollRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let ScrollRequestInternal {
            offset,
            limit,
            filter,
            with_payload,
            with_vector,
            order_by,
        } = request.as_ref();

        let default_with_payload = ScrollRequestInternal::default_with_payload();

        // Validate user did not try to use an id offset with order_by
        if order_by.is_some() && offset.is_some() {
            return Err(CollectionError::bad_input("Cannot use an `offset` when using `order_by`. The alternative for paging is to use `order_by.start_from` and a filter to exclude the IDs that you've already seen for the `order_by.start_from` value".to_string()));
        };

        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("scroll_by", || {
            let mut cost = BASE_COST;
            if let Some(filter) = &filter {
                cost += filter_rate_cost(filter);
            }
            cost
        })
        .await?;
        let start_time = Instant::now();
        let cpu_utilization = hw::cpu_utilization();

        let limit = limit.unwrap_or(ScrollRequestInternal::default_limit());
        let order_by = order_by.clone().map(OrderBy::from);
        let timeout = self.timeout_or_default_search_timeout(timeout);
        let result = match order_by {
            None => {
                self.internal_scroll_by_id(
                    *offset,
                    limit,
                    with_payload.as_ref().unwrap_or(&default_with_payload),
                    with_vector,
                    filter.as_ref(),
                    search_runtime_handle,
                    timeout,
                    DeferredBehavior::VisibleOnly,
                )
                .await
            }
            Some(order_by) => {
                self.internal_scroll_by_field(
                    limit,
                    with_payload.as_ref().unwrap_or(&default_with_payload),
                    with_vector,
                    filter.as_ref(),
                    search_runtime_handle,
                    &order_by,
                    timeout,
                    DeferredBehavior::VisibleOnly,
                )
                .await
            }
        };

        let elapsed = start_time.elapsed();
        let cpu_ratio = cpu_utilization.ratio();
        let cpu_usage_ratio = if cpu_ratio > 0.0 {
            Some(cpu_ratio)
        } else {
            None
        };
        log_request_to_collector(&self.collection_name, elapsed, cpu_usage_ratio, || request);
        result
    }

    async fn local_scroll_by_id(
        &self,
        offset: Option<ExtendedPointId>,
        limit: usize,
        with_payload_interface: &WithPayloadInterface,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let timeout = self.timeout_or_default_search_timeout(timeout);
        self.internal_scroll_by_id(
            offset,
            limit,
            with_payload_interface,
            with_vector,
            filter,
            search_runtime_handle,
            timeout,
            deferred_behavior,
        )
        .await
    }

    /// Collect overview information about the shard
    async fn info(&self) -> CollectionResult<CollectionInfo> {
        Ok(CollectionInfo::from(self.local_shard_info().await))
    }

    /// This call is rate limited by the read rate limiter.
    async fn core_search(
        &self,
        request: Arc<CoreSearchRequestBatch>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("core_search", || {
            request.searches.iter().map(|s| s.search_rate_cost()).sum()
        })
        .await?;
        let timeout = self.timeout_or_default_search_timeout(timeout);
        self.do_search(request, search_runtime_handle, timeout)
            .await
    }

    /// This call is rate limited by the read rate limiter.
    async fn count(
        &self,
        request: Arc<CountRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<CountResult> {
        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("count", || {
            let mut cost = BASE_COST;
            if let Some(filter) = &request.filter {
                cost += filter_rate_cost(filter);
            }
            cost
        })
        .await?;
        let start_time = Instant::now();
        let cpu_utilization = hw::cpu_utilization();
        let result: CollectionResult<usize> = if request.exact {
            let timeout = self.timeout_or_default_search_timeout(timeout);
            match tokio::time::timeout(
                timeout,
                self.count_filtered(
                    request.filter.as_ref(),
                    search_runtime_handle,
                    Some(timeout),
                    deferred_behavior,
                ),
            )
            .await
            {
                Ok(Ok(count)) => Ok(count),
                Ok(Err(err)) => Err(err),
                Err(_elapsed) => Err(CollectionError::timeout(timeout, "count")),
            }
        } else {
            self.estimate_cardinality(request.filter.as_ref())
                .await
                .map(|cardinality| cardinality.exp)
        };
        let elapsed = start_time.elapsed();
        let cpu_ratio = cpu_utilization.ratio();
        let cpu_usage_ratio = if cpu_ratio > 0.0 {
            Some(cpu_ratio)
        } else {
            None
        };
        log_request_to_collector(&self.collection_name, elapsed, cpu_usage_ratio, || request);
        result.map(|total_count| CountResult { count: total_count })
    }

    /// This call is rate limited by the read rate limiter.
    async fn retrieve(
        &self,
        request: Arc<PointRequestInternal>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("retrieve", || request.ids.len())
            .await?;
        let timeout = self.timeout_or_default_search_timeout(timeout);

        let start_time = Instant::now();
        let cpu_utilization = hw::cpu_utilization();
        let result = match tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve(
                self.segments.clone(),
                &request.ids,
                with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            ),
        )
        .await
        {
            Ok(Ok(mut records_map)) => {
                // Repeated ids get a record each, otherwise take the records without cloning
                let may_repeat = records_map.len() < request.ids.len();
                let ordered_records = request
                    .ids
                    .iter()
                    .filter_map(|point| {
                        if may_repeat {
                            records_map.get(point).cloned()
                        } else {
                            records_map.remove(point)
                        }
                    })
                    .collect();

                Ok(ordered_records)
            }
            Ok(Err(err)) => Err(err),
            Err(_elapsed) => Err(CollectionError::timeout(timeout, "retrieve")),
        };

        let elapsed = start_time.elapsed();
        let cpu_ratio = cpu_utilization.ratio();
        let cpu_usage_ratio = if cpu_ratio > 0.0 {
            Some(cpu_ratio)
        } else {
            None
        };
        log_request_to_collector(&self.collection_name, elapsed, cpu_usage_ratio, || request);

        result
    }

    /// This call is rate limited by the read rate limiter.
    async fn query_batch(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        let start_time = Instant::now();
        let planned_query = PlannedQuery::try_from(requests.as_ref().to_owned())?;

        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("query_batch", || {
            planned_query
                .searches
                .iter()
                .map(|s| s.search_rate_cost())
                .chain(planned_query.scrolls.iter().map(|s| s.scroll_rate_cost()))
                .chain(planned_query.texts.iter().map(|t| t.text_rate_cost()))
                .sum()
        })
        .await?;
        let timeout = self.timeout_or_default_search_timeout(timeout);
        let cpu_utilization = hw::cpu_utilization();
        let result = self
            .do_planned_query(planned_query, search_runtime_handle, timeout)
            .await;

        let elapsed = start_time.elapsed();
        let cpu_ratio = cpu_utilization.ratio();
        let cpu_usage_ratio = if cpu_ratio > 0.0 {
            Some(cpu_ratio)
        } else {
            None
        };
        log_request_to_collector(&self.collection_name, elapsed, cpu_usage_ratio, || {
            requests.remove_details()
        });

        result
    }

    /// This call is rate limited by the read rate limiter.
    async fn facet(
        &self,
        request: Arc<FacetParams>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        // Check read rate limiter before proceeding
        self.check_read_rate_limiter("facet", || {
            let mut cost = BASE_COST;
            if let Some(filter) = &request.filter {
                cost += filter_rate_cost(filter);
            }
            cost
        })
        .await?;

        let start_time = Instant::now();
        let timeout = self.timeout_or_default_search_timeout(timeout);
        let cpu_utilization = hw::cpu_utilization();
        let result = if request.exact {
            self.exact_facet(request.clone(), search_runtime_handle, timeout)
                .await
        } else {
            self.approx_facet(request.clone(), search_runtime_handle, timeout)
                .await
        };
        let elapsed = start_time.elapsed();
        let cpu_ratio = cpu_utilization.ratio();
        let cpu_usage_ratio = if cpu_ratio > 0.0 {
            Some(cpu_ratio)
        } else {
            None
        };
        log_request_to_collector(&self.collection_name, elapsed, cpu_usage_ratio, || request);
        result.map(|hits| FacetResponse { hits })
    }

    /// Finishes ongoing update tasks
    async fn stop_gracefully(mut self) {
        {
            // Send stop signals to workers
            let mut update_handler = self.update_handler.lock().await;
            update_handler.stop_flush_worker();
            update_handler.stop_update_worker();
        }

        match self.wait_update_workers_stop().await {
            Ok(pending_receiver) => {
                if let Some(receiver) = pending_receiver {
                    // Log number of pending operations that were not processed
                    let pending_count = receiver.len();
                    if pending_count > 0 {
                        log::debug!(
                            "Shard stopped with {pending_count} pending update operations in channel"
                        );
                    }
                }
            }
            Err(err) => {
                log::warn!("Update workers failed with: {err}");
            }
        }

        self.is_gracefully_stopped = true;

        drop(self);
    }
}

/// Byte-blob (raw vector bytes) analogues of the `retrieve` / `local_scroll_by_id`
/// shard ops, used by shard transfer to relocate points without a lossy
/// quantization round-trip. They mirror the decoded twins above but read
/// storage-native bytes ([`PointStructRawPersisted`]) via `retrieve_raw`.
impl LocalShard {
    /// Byte-blob analogue of [`ShardOperation::retrieve`] for an explicit id set:
    /// returns storage-native raw vector bytes for shard transfer. Preserves
    /// input id order and silently drops ids not found (like `retrieve`).
    pub async fn retrieve_raw(
        &self,
        ids: &[ExtendedPointId],
        with_vector: &WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<PointStructRawPersisted>> {
        let timeout = self.timeout_or_default_search_timeout(timeout);
        let mut records_map = tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve_raw(
                self.segments.clone(),
                ids,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "retrieve_raw"))??;

        let ordered_records = ids
            .iter()
            // Use remove to avoid cloning, we take each point ID only once
            .filter_map(|id| records_map.remove(id))
            .map(PointStructRawPersisted::from)
            .collect();

        Ok(ordered_records)
    }

    /// Byte-blob analogue of `local_scroll_by_id`: resolves the default search
    /// timeout and delegates to [`Self::internal_scroll_by_id_raw`].
    #[allow(clippy::too_many_arguments)]
    pub async fn local_scroll_by_id_raw(
        &self,
        offset: Option<ExtendedPointId>,
        limit: usize,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<PointStructRawPersisted>> {
        let timeout = self.timeout_or_default_search_timeout(timeout);
        self.internal_scroll_by_id_raw(
            offset,
            limit,
            with_vector,
            filter,
            search_runtime_handle,
            timeout,
            deferred_behavior,
        )
        .await
    }
}
