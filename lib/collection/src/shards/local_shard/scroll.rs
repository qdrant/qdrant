use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use common::ambient;
use common::ambient::hw;
use common::types::DeferredBehavior;
use futures::future::try_join_all;
use itertools::Itertools as _;
use rand::RngExt;
use rand::distr::weighted::WeightedIndex;
use rand::rngs::StdRng;
use segment::common::operation_error::OperationResult;
use segment::data_types::order_by::{Direction, OrderBy};
use segment::types::{
    ExtendedPointId, Filter, ScoredPoint, WithPayload, WithPayloadInterface, WithVector,
};
use shard::common::stopping_guard::StoppingGuard;
use shard::operations::point_ops::PointStructRawPersisted;
use shard::retrieve::record_internal::RecordInternal;
use tokio::sync::RwLockReadGuard;
use tokio_util::task::AbortOnDropHandle;

use super::LocalShard;
use crate::collection_manager::holders::segment_holder::LockedSegment;
use crate::collection_manager::segments_searcher::SegmentsSearcher;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::operations::types::{
    CollectionError, CollectionResult, QueryScrollRequestInternal, ScrollOrder,
};

impl LocalShard {
    /// Basic parallel batching, it is conveniently used for the universal query API.
    pub(super) async fn query_scroll_batch(
        &self,
        batch: Arc<Vec<QueryScrollRequestInternal>>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        if batch.is_empty() {
            return Ok(vec![]);
        }

        let scrolls = batch
            .iter()
            .map(|request| self.query_scroll(request, search_runtime_handle, timeout));

        // execute all the scrolls concurrently
        let all_scroll_results = try_join_all(scrolls);
        tokio::time::timeout(timeout, all_scroll_results)
            .await
            .map_err(|_| {
                log::debug!("Query scroll timeout reached: {timeout:?}");
                CollectionError::timeout(timeout, "Query scroll")
            })?
    }

    /// Scroll a single page, to be used for the universal query API only.
    async fn query_scroll(
        &self,
        request: &QueryScrollRequestInternal,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<ScoredPoint>> {
        let QueryScrollRequestInternal {
            limit,
            with_vector,
            filter,
            scroll_order,
            with_payload,
        } = request;

        let limit = *limit;

        let offset_id = None;

        let record_results = match scroll_order {
            ScrollOrder::ById => {
                self.internal_scroll_by_id(
                    offset_id,
                    limit,
                    with_payload,
                    with_vector,
                    filter.as_ref(),
                    search_runtime_handle,
                    Some(timeout),
                    DeferredBehavior::VisibleOnly,
                )
                .await?
            }
            ScrollOrder::ByField(order_by) => {
                self.internal_scroll_by_field(
                    limit,
                    with_payload,
                    with_vector,
                    filter.as_ref(),
                    search_runtime_handle,
                    order_by,
                    timeout,
                    DeferredBehavior::VisibleOnly,
                )
                .await?
            }
            ScrollOrder::Random => {
                self.scroll_randomly(
                    limit,
                    with_payload,
                    with_vector,
                    filter.as_ref(),
                    search_runtime_handle,
                    timeout,
                )
                .await?
            }
        };

        let point_results = record_results
            .into_iter()
            .map(|record| ScoredPoint {
                id: record.id,
                version: 0,
                score: 1.0,
                payload: record.payload,
                vector: record.vector,
                shard_key: record.shard_key,
                order_value: record.order_value,
                location: None,
                prefetch: None,
            })
            .collect();

        Ok(point_results)
    }

    /// Wait for a running update operation, so a scroll never sees it partly applied
    ///
    /// Returns the lock, and the time that is left for the scroll. Without a timeout, this waits
    /// until the operation is done, and the scroll gets the default search timeout. Shard transfers
    /// need that, they must not fail if the shard is busy.
    async fn lock_update_operation(
        &self,
        timeout: Option<Duration>,
    ) -> CollectionResult<(RwLockReadGuard<'_, ()>, Duration)> {
        let Some(timeout) = timeout else {
            let lock = self.update_operation_lock.read().await;
            return Ok((lock, self.shared_storage_config.search_timeout));
        };

        let start = Instant::now();
        let lock = tokio::time::timeout(timeout, self.update_operation_lock.read())
            .await
            .map_err(|_| CollectionError::timeout(timeout, "scroll, waiting for an update"))?;
        Ok((lock, timeout.saturating_sub(start.elapsed())))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn internal_scroll_by_id(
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
        let (update_operation_lock, timeout) = self.lock_update_operation(timeout).await?;
        let start = Instant::now();
        let stopping_guard = StoppingGuard::new();
        let segments = self.segments.clone();
        let (non_appendable, appendable) = {
            let Some(segments_guard) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "internal_scroll_by_id"));
            };
            segments_guard.split_segments()
        };
        let read_filtered = |segment: LockedSegment| {
            let filter = filter.cloned();
            let is_stopped = stopping_guard.get_is_stopped();
            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = search_runtime_handle.spawn_blocking(move || -> OperationResult<_> {
                let _scope = handoff.enter_guard();
                let work = || {
                    segment.get().read().read_filtered(
                        offset,
                        Some(limit),
                        filter.as_ref(),
                        &is_stopped,
                        deferred_behavior,
                    )
                };
                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = tokio::time::timeout(
            timeout,
            try_join_all(
                non_appendable
                    .into_iter()
                    .chain(appendable)
                    .map(read_filtered),
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "scroll_by_id"))??;

        let point_ids = all_reads
            .into_iter()
            .process_results(|iter| iter.flatten().sorted().dedup().take(limit).collect_vec())?;

        let with_payload = WithPayload::from(with_payload_interface);
        // update timeout
        let timeout = timeout.saturating_sub(start.elapsed());
        let mut records_map = self
            .scroll_records(
                &point_ids,
                &with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            )
            .await?;

        drop(update_operation_lock);

        let ordered_records = point_ids
            .iter()
            // Use remove to avoid cloning, we take each point ID only once
            .filter_map(|point_id| records_map.remove(point_id))
            .collect();

        Ok(ordered_records)
    }

    /// Byte-blob analogue of [`Self::internal_scroll_by_id`]: reads points as
    /// storage-native raw vector bytes ([`PointStructRawPersisted`]) instead of
    /// decoded records, avoiding a lossy quantization round-trip during shard
    /// transfer. Point-id selection is identical to the decoded twin.
    #[allow(clippy::too_many_arguments)]
    pub async fn internal_scroll_by_id_raw(
        &self,
        offset: Option<ExtendedPointId>,
        limit: usize,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<PointStructRawPersisted>> {
        let (update_operation_lock, timeout) = self.lock_update_operation(timeout).await?;
        let start = Instant::now();
        let stopping_guard = StoppingGuard::new();
        let segments = self.segments.clone();
        let (non_appendable, appendable) = {
            let Some(segments_guard) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(
                    timeout,
                    "internal_scroll_by_id_raw",
                ));
            };
            segments_guard.split_segments()
        };
        let read_filtered = |segment: LockedSegment| {
            let filter = filter.cloned();
            let is_stopped = stopping_guard.get_is_stopped();
            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = search_runtime_handle.spawn_blocking(move || -> OperationResult<_> {
                let _scope = handoff.enter_guard();
                let work = || {
                    segment.get().read().read_filtered(
                        offset,
                        Some(limit),
                        filter.as_ref(),
                        &is_stopped,
                        deferred_behavior,
                    )
                };
                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = tokio::time::timeout(
            timeout,
            try_join_all(
                non_appendable
                    .into_iter()
                    .chain(appendable)
                    .map(read_filtered),
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "scroll_by_id_raw"))??;

        let point_ids = all_reads
            .into_iter()
            .process_results(|iter| iter.flatten().sorted().dedup().take(limit).collect_vec())?;

        // update timeout
        let timeout = timeout.saturating_sub(start.elapsed());
        let mut records_map = tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve_raw(
                segments,
                &point_ids,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "retrieve_raw"))??;

        drop(update_operation_lock);

        let ordered_records = point_ids
            .iter()
            // Use remove to avoid cloning, we take each point ID only once
            .filter_map(|point_id| records_map.remove(point_id))
            .map(PointStructRawPersisted::from)
            .collect();

        Ok(ordered_records)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn internal_scroll_by_field(
        &self,
        limit: usize,
        with_payload_interface: &WithPayloadInterface,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        search_runtime_handle: &AdaptiveSearchHandle,
        order_by: &OrderBy,
        timeout: Duration,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let (update_operation_lock, timeout) = self.lock_update_operation(Some(timeout)).await?;
        let start = Instant::now();
        let stopping_guard = StoppingGuard::new();
        let segments = self.segments.clone();

        let (non_appendable, appendable) = {
            let Some(segments_guard) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(
                    timeout,
                    "internal_scroll_by_field",
                ));
            };
            segments_guard.split_segments()
        };

        let read_ordered_filtered = |segment: LockedSegment| {
            let is_stopped = stopping_guard.get_is_stopped();
            let filter = filter.cloned();
            let order_by = order_by.clone();

            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = search_runtime_handle.spawn_blocking(move || {
                let _scope = handoff.enter_guard();
                let work = || {
                    segment.get().read().read_ordered_filtered(
                        Some(limit),
                        filter.as_ref(),
                        &order_by,
                        &is_stopped,
                        deferred_behavior,
                    )
                };
                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = tokio::time::timeout(
            timeout,
            try_join_all(
                non_appendable
                    .into_iter()
                    .chain(appendable)
                    .map(read_ordered_filtered),
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "scroll_by_field"))??;

        let (values, point_ids): (Vec<_>, Vec<_>) =
            itertools::process_results(all_reads, |iter| {
                iter.kmerge_by(|a, b| match order_by.direction() {
                    Direction::Asc => a <= b,
                    Direction::Desc => a >= b,
                })
                .dedup()
                .take(limit)
                .unzip()
            })?;

        let with_payload = WithPayload::from(with_payload_interface);

        // update timeout
        let timeout = timeout.saturating_sub(start.elapsed());

        let records_map = self
            .scroll_records(
                &point_ids,
                &with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            )
            .await?;

        drop(update_operation_lock);

        let ordered_records = point_ids
            .iter()
            .zip(values)
            .filter_map(|(point_id, value)| {
                let mut record = records_map.get(point_id).cloned()?;
                record.order_value = Some(value);
                Some(record)
            })
            .collect();

        Ok(ordered_records)
    }

    #[allow(clippy::too_many_arguments)]
    async fn scroll_randomly(
        &self,
        limit: usize,
        with_payload_interface: &WithPayloadInterface,
        with_vector: &WithVector,
        filter: Option<&Filter>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let (update_operation_lock, timeout) = self.lock_update_operation(Some(timeout)).await?;
        let start = Instant::now();
        let stopping_guard = StoppingGuard::new();
        let segments = self.segments.clone();

        let (non_appendable, appendable) = {
            let Some(segments_guard) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "scroll_randomly"));
            };
            segments_guard.split_segments()
        };

        let read_filtered = |segment: LockedSegment| {
            let is_stopped = stopping_guard.get_is_stopped();
            let filter = filter.cloned();

            let handoff = ambient::current();
            let cpu_utilization = hw::cpu_utilization();
            let task = search_runtime_handle.spawn_blocking(move || -> OperationResult<_> {
                let _scope = handoff.enter_guard();
                let work = || -> OperationResult<_> {
                    let get_segment = segment.get();
                    let read_segment = get_segment.read();

                    Ok((
                        read_segment.available_point_count_without_deferred(),
                        read_segment.read_random_filtered(limit, filter.as_ref(), &is_stopped)?,
                    ))
                };
                cpu_utilization.measure(work)
            });
            AbortOnDropHandle::new(task)
        };

        let all_reads = tokio::time::timeout(
            timeout,
            try_join_all(
                non_appendable
                    .into_iter()
                    .chain(appendable)
                    .map(read_filtered),
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "scroll_randomly"))??;

        let (availability, mut segments_reads): (Vec<_>, Vec<_>) =
            all_reads.into_iter().process_results(|iter| iter.unzip())?;

        // Shortcut if all segments are empty
        if availability.iter().all(|&count| count == 0) {
            return Ok(Vec::new());
        }
        // Cap HashSet capacity at filter-aware candidates in `segments_reads` (not segment sizes).
        // Unbounded client `limit` would otherwise abort via `handle_alloc_error`.
        let candidate_count: usize = segments_reads.iter().map(|points| points.len()).sum();

        // Select points in a weighted fashion from each segment, depending on how many points each segment has.
        let distribution = WeightedIndex::new(availability).map_err(|err| {
            CollectionError::service_error(format!(
                "Failed to create weighted index for random scroll: {err:?}"
            ))
        })?;

        let mut rng = rand::make_rng::<StdRng>();
        let mut random_points = HashSet::with_capacity(limit.min(candidate_count));

        // Randomly sample points in two stages
        //
        // 1. This loop iterates <= LIMIT times, and either breaks early if we
        // have enough points, or if some of the segments are exhausted.
        //
        // 2. If the segments are exhausted, we will fill up the rest of the
        // points from other segments. In total, the complexity is guaranteed to
        // be O(limit).
        while random_points.len() < limit {
            let segment_offset = rng.sample(&distribution);
            let points = segments_reads.get_mut(segment_offset).unwrap();
            if let Some(point) = points.pop() {
                random_points.insert(point);
            } else {
                // It seems that some segments are empty early,
                // so distribution does not make sense anymore.
                // This is only possible if segments size < limit.
                break;
            }
        }

        // If we still need more points, we will get them from the rest of the segments.
        // This is a rare case, as it seems we don't have enough points in individual segments.
        // Therefore, we can ignore "proper" distribution, as it won't be accurate anyway.
        if random_points.len() < limit {
            let rest_points = segments_reads.into_iter().flatten();
            for point in rest_points {
                random_points.insert(point);
                if random_points.len() >= limit {
                    break;
                }
            }
        }

        let selected_points: Vec<_> = random_points.into_iter().collect();

        let with_payload = WithPayload::from(with_payload_interface);
        // update timeout
        let timeout = timeout.saturating_sub(start.elapsed());
        let records_map = self
            .scroll_records(
                &selected_points,
                &with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                DeferredBehavior::VisibleOnly,
            )
            .await?;

        drop(update_operation_lock);

        Ok(records_map.into_values().collect())
    }

    /// Records for scrolled ids; skips retrieval when neither payload nor vectors are requested.
    #[allow(clippy::too_many_arguments)]
    async fn scroll_records(
        &self,
        point_ids: &[ExtendedPointId],
        with_payload: &WithPayload,
        with_vector: &WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Duration,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<AHashMap<ExtendedPointId, RecordInternal>> {
        if !with_payload.enable && !with_vector.is_enabled() {
            return Ok(point_ids
                .iter()
                .map(|&id| (id, RecordInternal::new_empty(id)))
                .collect());
        }

        tokio::time::timeout(
            timeout,
            SegmentsSearcher::retrieve(
                self.segments.clone(),
                point_ids,
                with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            ),
        )
        .await
        .map_err(|_| CollectionError::timeout(timeout, "retrieve"))?
    }
}

#[cfg(test)]
mod tests {
    use common::ambient::AmbientFutureExt as _;
    use common::budget::ResourceBudget;
    use common::reason::reason;
    use common::save_on_disk::SaveOnDisk;
    use segment::data_types::order_by::OrderByInterface;
    use shard::scroll::ScrollRequestInternal;
    use tempfile::Builder;
    use tokio::runtime::Handle;
    use tokio::sync::RwLock;

    use super::*;
    use crate::operations::shared_storage_config::SharedStorageConfig;
    use crate::shards::shard_trait::ShardOperation;
    use crate::tests::fixtures::create_collection_config;

    /// Scroll requests time out while an update operation is running, internal scrolls without a
    /// timeout keep waiting
    #[tokio::test(flavor = "multi_thread")]
    async fn test_scroll_timeout_during_update_operation() {
        const SEARCH_TIMEOUT: Duration = Duration::from_millis(100);
        const TEST_TIMEOUT: Duration = Duration::from_secs(10);

        let dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let schema_dir = Builder::new().prefix("test_schema").tempdir().unwrap();
        let config = create_collection_config();
        let search_runtime = AdaptiveSearchHandle::current_for_tests();
        let shard = LocalShard::build(
            0,
            "test".to_string(),
            dir.path(),
            Arc::new(RwLock::new(config.clone())),
            Arc::new(SharedStorageConfig {
                search_timeout: SEARCH_TIMEOUT,
                ..Default::default()
            }),
            Arc::new(
                SaveOnDisk::load_or_init_default(schema_dir.path().join("schema.json")).unwrap(),
            ),
            Handle::current(),
            search_runtime.clone(),
            ResourceBudget::default(),
            config.optimizer_config.clone(),
        )
        .await
        .unwrap();

        let running_update = shard.update_operation_lock.write().await;

        for order_by in [None, Some(OrderByInterface::Key("key".parse().unwrap()))] {
            let request = Arc::new(ScrollRequestInternal {
                order_by,
                ..Default::default()
            });
            let scroll = shard
                .scroll_by(request, &search_runtime, None)
                .unmeasured(reason("test"));
            let result = tokio::time::timeout(TEST_TIMEOUT, scroll)
                .await
                .expect("scroll ignores its timeout");
            assert!(matches!(result, Err(CollectionError::Timeout { .. })));
        }

        let transfer_scroll = shard
            .local_scroll_by_id(
                None,
                10,
                &WithPayloadInterface::Bool(true),
                &WithVector::Bool(true),
                None,
                &search_runtime,
                None,
                DeferredBehavior::WithDeferred,
            )
            .unmeasured(reason("test"));
        let mut transfer_scroll = Box::pin(transfer_scroll);
        tokio::time::timeout(SEARCH_TIMEOUT * 5, &mut transfer_scroll)
            .await
            .expect_err("scroll without a timeout must wait for the update operation");

        drop(running_update);
        tokio::time::timeout(TEST_TIMEOUT, transfer_scroll)
            .await
            .unwrap()
            .unwrap();

        shard.stop_gracefully().await;
    }
}
