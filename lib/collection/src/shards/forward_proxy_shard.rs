use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::HashSet;
use async_trait::async_trait;
use common::ambient::AmbientFutureExt;
use common::flags::feature_flags;
use common::reason::reason;
use common::tar_ext;
use common::types::{DeferredBehavior, TelemetryDetail};
use parking_lot::Mutex as ParkingMutex;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::index::field_index::CardinalityEstimation;
use segment::types::{
    Condition, ExtendedPointId, Filter, HasIdCondition, PointIdType, ScoredPoint, SizeStats,
    SnapshotFormat, StrictModeConfig, WithPayload, WithPayloadInterface, WithVector,
};
use shard::count::CountRequestInternal;
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;
use shard::snapshots::snapshot_manifest::SnapshotManifest;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use super::shard::ShardId;
use super::update_tracker::UpdateTracker;
use crate::collection_manager::optimizers::TrackerLog;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::common::memory_reporter::CollectionMemoryReport;
use crate::hash_ring::HashRingRouter;
use crate::operations::payload_ops::PayloadOps;
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, PointStructRawPersisted,
    PointSyncOperation, PointSyncRawOperation,
};
use crate::operations::types::{
    CollectionError, CollectionInfo, CollectionResult, CountResult, OptimizersStatus,
    PointRequestInternal, UpdateResult, UpdateStatus,
};
use crate::operations::universal_query::shard_query::{ShardQueryRequest, ShardQueryResponse};
use crate::operations::vector_ops::VectorOperations;
use crate::operations::{
    CollectionUpdateOperations, CreateIndex, FieldIndexOperations, OperationToShard,
    OperationWithClockTag, SplitByShard as _,
};
use crate::shards::local_shard::LocalShard;
use crate::shards::remote_shard::RemoteShard;
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::shards::telemetry::LocalShardTelemetry;

/// Result of a single batch transfer, including timing breakdown.
pub struct TransferBatchResult {
    pub next_page_offset: Option<PointIdType>,
    pub count: usize,
    /// Time spent reading points from local storage (scroll + retrieve).
    pub read_duration: Duration,
    /// Time spent sending points to the remote shard (gRPC upsert).
    pub send_duration: Duration,
}

/// A transfer batch that has been read from local storage but not yet sent to the remote shard.
///
/// Holds a shared guard on the forward proxy's update lock from before reading until the remote has
/// accepted the batch. Updates need the lock exclusively, so no update can be applied and forwarded
/// in between. Otherwise the remote might receive the update before this batch, and the stale data
/// in this batch would overwrite it. The guard is released when this struct is dropped.
///
/// Multiple batches may hold the shared guard at the same time, so they can be sent in parallel.
///
/// Use [`PreparedTransferBatch::send`] to send the batch to a remote shard.
pub struct PreparedTransferBatch {
    /// Operations to send, in order
    pub operations: Vec<CollectionUpdateOperations>,
    pub next_page_offset: Option<PointIdType>,
    pub count: usize,
    pub read_duration: Duration,
    /// Whether to wait for the remote to process the batch.
    pub wait: bool,
    /// Shared guard on the update lock, blocks updates until this batch is sent.
    _update_lock: OwnedRwLockReadGuard<()>,
}

impl PreparedTransferBatch {
    /// Send this batch to the given remote shard.
    ///
    /// The shared update lock guard is released after sending completes.
    pub async fn send(self, remote_shard: &RemoteShard) -> CollectionResult<TransferBatchResult> {
        let Self {
            operations,
            next_page_offset,
            count,
            read_duration,
            wait,
            _update_lock,
        } = self;

        let send_start = Instant::now();

        // Send operations one by one, in order. The remote applies them in order, so waiting on the
        // last one is enough.
        let last_index = operations.len().saturating_sub(1);
        for (index, operation) in operations.into_iter().enumerate() {
            let wait = wait && index == last_index;

            remote_shard
                .update(
                    // Don't add clock tag, this transfers points out of regular order (SyncPoints)
                    OperationWithClockTag::from(operation),
                    WaitUntil::from(wait),
                    None,
                )
                .unmeasured(reason("Internal operation"))
                .await?;
        }

        let send_duration = send_start.elapsed();

        Ok(TransferBatchResult {
            next_page_offset,
            count,
            read_duration,
            send_duration,
        })
    }
}

/// ForwardProxyShard
///
/// ForwardProxyShard is a wrapper type for a LocalShard.
///
/// It can be used to provide all read and write operations while the wrapped shard is being transferred to another node.
/// Proxy forwards all operations to remote shards.
pub struct ForwardProxyShard {
    shard_id: ShardId,
    pub(crate) wrapped_shard: LocalShard,
    pub(crate) remote_shard: RemoteShard,
    resharding_hash_ring: Option<HashRingRouter>,
    filter: Option<Box<Filter>>,
    /// Lock required to protect transfer-in-progress updates.
    ///
    /// Transfer batches hold it shared from before reading until sent, updates hold it
    /// exclusively. It blocks data updating operations while any batch is being transferred.
    update_lock: Arc<RwLock<()>>,
}

impl ForwardProxyShard {
    #[allow(clippy::result_large_err)]
    pub fn new(
        shard_id: ShardId,
        wrapped_shard: LocalShard,
        remote_shard: RemoteShard,
        resharding_hash_ring: Option<HashRingRouter>,
        filter: Option<Filter>,
    ) -> Result<Self, (CollectionError, LocalShard)> {
        // Validate that `ForwardProxyShard` initialized correctly

        if resharding_hash_ring.is_some() && filter.is_some() {
            return Err((CollectionError::forward_proxy_error(
                remote_shard.peer_id,
                "ForwardProxyShard cannot have both resharding_hash_ring and filter set at the same time".to_string(),
            ), wrapped_shard));
        }

        debug_assert!({
            let is_regular = shard_id == remote_shard.id && resharding_hash_ring.is_none();
            let is_resharding = shard_id != remote_shard.id && resharding_hash_ring.is_some();
            let is_replicating_points = shard_id != remote_shard.id && filter.is_some();

            is_regular || is_resharding || is_replicating_points
        });

        if shard_id == remote_shard.id && resharding_hash_ring.is_some() {
            log::warn!(
                "ForwardProxyShard initialized with resharding hashring, \
                 but wrapped shard id and remote shard id are the same",
            );
        }

        Ok(Self {
            shard_id,
            wrapped_shard,
            remote_shard,
            resharding_hash_ring,
            filter: filter.map(Box::new),
            update_lock: Arc::new(RwLock::new(())),
        })
    }

    /// Create payload indexes in the remote shard same as in the wrapped shard.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn transfer_indexes(&self) -> CollectionResult<()> {
        let _update_lock = self.update_lock.write().await;
        for (index_key, index_type) in self.wrapped_shard.info().await?.payload_schema {
            // TODO: Is cancelling `RemoteShard::update` safe for *receiver*?
            self.remote_shard
                .update(
                    // Don't add clock tag, this transfers indices out of regular order
                    OperationWithClockTag::from(CollectionUpdateOperations::FieldIndexOperation(
                        FieldIndexOperations::CreateIndex(CreateIndex {
                            field_name: index_key,
                            field_schema: Some(index_type.try_into()?),
                        }),
                    )),
                    WaitUntil::Wal,
                    None,
                )
                .unmeasured(reason("Internal operation"))
                .await?;
        }
        Ok(())
    }

    /// Read a batch of points to transfer, without sending it yet.
    ///
    /// Returns a [`PreparedTransferBatch`] holding the batch data and a shared guard on the update
    /// lock. The guard prevents concurrent updates between reading and sending. Other batches may
    /// be read and sent concurrently. Use [`PreparedTransferBatch::send`] to send the batch to a
    /// remote shard.
    ///
    /// This allows the caller to release other locks (e.g. the shard holder lock) before sending,
    /// which avoids holding the shard holder lock during the potentially slow network transfer.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn read_transfer_batch(
        &self,
        offset: Option<PointIdType>,
        batch_size: usize,
        hashring_filter: Option<&HashRingRouter>,
        merge_points: bool,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<PreparedTransferBatch> {
        debug_assert!(batch_size > 0);
        let update_lock = self.update_lock.clone().read_owned().await;

        let transfer_raw = self.is_transfer_raw().await;

        let read_start = Instant::now();
        let (point_operation, next_page_offset, count) = if transfer_raw {
            let (mut points, next_page_offset) = match hashring_filter {
                Some(hashring_filter) => {
                    self.read_batch_with_hashring_raw(
                        offset,
                        batch_size,
                        hashring_filter,
                        runtime_handle,
                    )
                    .await?
                }
                None => {
                    self.read_batch_raw(offset, batch_size, self.filter.as_deref(), runtime_handle)
                        .await?
                }
            };

            decode_raw_payloads_if_needed(&mut points)?;

            let count = points.len();
            let point_operation = if !merge_points {
                PointOperations::SyncPointsRaw(PointSyncRawOperation {
                    from_id: offset,
                    to_id: next_page_offset,
                    points,
                })
            } else {
                PointOperations::UpsertPointsRaw(points)
            };
            (point_operation, next_page_offset, count)
        } else {
            let (points, next_page_offset) = match hashring_filter {
                Some(hashring_filter) => {
                    self.read_batch_with_hashring(
                        offset,
                        batch_size,
                        hashring_filter,
                        runtime_handle,
                    )
                    .await?
                }
                None => {
                    self.read_batch(offset, batch_size, self.filter.as_deref(), runtime_handle)
                        .await?
                }
            };
            let count = points.len();
            let point_operation = if !merge_points {
                PointOperations::SyncPoints(PointSyncOperation {
                    from_id: offset,
                    to_id: next_page_offset,
                    points,
                })
            } else {
                PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(points))
            };
            (point_operation, next_page_offset, count)
        };
        let read_duration = read_start.elapsed();

        // Only wait on last batch
        let wait = next_page_offset.is_none();

        let operation = CollectionUpdateOperations::PointOperation(point_operation);

        Ok(PreparedTransferBatch {
            operations: vec![operation],
            next_page_offset,
            count,
            read_duration,
            wait,
            _update_lock: update_lock,
        })
    }

    /// Read a batch of points by ID to transfer, without sending it yet.
    ///
    /// The batch overwrites these points on the remote shard with our versions of them: it
    /// upserts the points we have, and deletes the ones we don't. Like
    /// [`Self::read_transfer_batch`], it holds a shared guard on the update lock until it is sent.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn read_points_transfer_batch(
        &self,
        point_ids: &[PointIdType],
        wait: bool,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<PreparedTransferBatch> {
        let update_lock = self.update_lock.clone().read_owned().await;

        let transfer_raw = self.is_transfer_raw().await;

        let has_id = point_ids.iter().copied().collect::<HasIdCondition>();
        let filter = Filter::new_must(Condition::HasId(has_id));

        let read_start = Instant::now();
        let (upsert, found_ids) = if transfer_raw {
            let (mut points, _) = self
                .read_batch_raw(None, point_ids.len(), Some(&filter), runtime_handle)
                .await?;

            decode_raw_payloads_if_needed(&mut points)?;

            let found_ids: HashSet<_> = points.iter().map(|point| point.id).collect();
            (PointOperations::UpsertPointsRaw(points), found_ids)
        } else {
            let (points, _) = self
                .read_batch(None, point_ids.len(), Some(&filter), runtime_handle)
                .await?;

            let found_ids: HashSet<_> = points.iter().map(|point| point.id).collect();
            let upsert =
                PointOperations::UpsertPoints(PointInsertOperationsInternal::PointsList(points));
            (upsert, found_ids)
        };
        let read_duration = read_start.elapsed();

        let missing_ids: Vec<_> = point_ids
            .iter()
            .copied()
            .filter(|point_id| !found_ids.contains(point_id))
            .collect();

        let mut operations = Vec::with_capacity(2);

        if !found_ids.is_empty() {
            operations.push(CollectionUpdateOperations::PointOperation(upsert));
        }

        if !missing_ids.is_empty() {
            let delete = PointOperations::DeletePoints { ids: missing_ids };
            operations.push(CollectionUpdateOperations::PointOperation(delete));
        }

        Ok(PreparedTransferBatch {
            operations,
            next_page_offset: None,
            count: point_ids.len(),
            read_duration,
            wait,
            _update_lock: update_lock,
        })
    }

    /// Whether to transfer storage-native (raw) points instead of decoded ones
    ///
    /// When any named vector uses a TurboQuant (`Turbo4`) storage datatype,
    /// ship storage-native (raw) vector bytes instead of decoded floats.
    /// This avoids a lossy TQ decode -> encode round-trip on the receiving
    /// node, which would drift the encoding and degrade recall. The feature flag
    /// extends that to every collection, where it is a plain saving.
    async fn is_transfer_raw(&self) -> bool {
        feature_flags().transfer_raw_points
            || self
                .wrapped_shard
                .collection_config
                .read()
                .await
                .has_turbo_vector_storage()
    }

    /// Read a batch of points to transfer to the remote shard
    ///
    /// This function is optimized for reading and transferring 100% of the points in this shard
    /// without filtering. If you need to filter by hash ring, use [`read_batch_with_hashring`]
    /// instead.
    ///
    /// Returns batch of points and new point offset. The new point offset can be used to start the
    /// next batch from.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn read_batch(
        &self,
        offset: Option<PointIdType>,
        batch_size: usize,
        filter: Option<&Filter>,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<(Vec<PointStructPersisted>, Option<PointIdType>)> {
        let limit = batch_size + 1;

        let mut batch = self
            .wrapped_shard
            .local_scroll_by_id(
                offset,
                limit,
                &WithPayloadInterface::Bool(true),
                &WithVector::Bool(true),
                filter,
                runtime_handle,
                None,                           // No timeout
                DeferredBehavior::WithDeferred, // We must transfer deferred points too so we include them in this scroll operation.
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        let next_page_offset = (batch.len() >= limit).then(|| batch.pop().unwrap().id);

        let points = batch
            .into_iter()
            .map(PointStructPersisted::try_from)
            .collect::<Result<Vec<PointStructPersisted>, String>>()?;

        Ok((points, next_page_offset))
    }

    /// Read a batch of points using a hash ring to transfer to the remote shard
    ///
    /// Only the points that satisfy the hash ring filter will be transferred.
    ///
    /// This applies oversampling in case of resharding to account for points that will be filtered
    /// out by the hash ring. Each batch of points should therefore be roughly `batch_size`, but it
    /// may be a bit smaller or larger.
    ///
    /// It is optimized for reading and transferring only a fraction of the points in this shard by
    /// using a hash ring. If you need to read and transfer 100% of the points, use [`read_batch`]
    /// instead.
    ///
    /// Returns batch of points and new point offset. The new point offset can be used to start the
    /// next batch from.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn read_batch_with_hashring(
        &self,
        offset: Option<PointIdType>,
        batch_size: usize,
        hashring_filter: &HashRingRouter,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<(Vec<PointStructPersisted>, Option<PointIdType>)> {
        // Oversample batch size to account for points that will be filtered out by the hash ring
        let oversample_factor = match &hashring_filter {
            HashRingRouter::Single(_) => 1,
            // - resharding: 1 -> 2, transfer 50%,  factor 2
            // - resharding: 2 -> 3, transfer 33%,  factor 3
            // - resharding: 3 -> 4, transfer 25%,  factor 4
            // - resharding: 2 -> 1, transfer 100%, factor 1
            // - resharding: 3 -> 2, transfer 50%,  factor 2
            // - resharding: 4 -> 3, transfer 33%,  factor 3
            HashRingRouter::Resharding { old: _, new } => new.len().max(1),
        };
        let limit = (batch_size * oversample_factor) + 1;

        // Read only point IDs without point data
        // We first make a preselection of those point IDs by applying the hash ring filter, and
        // then we read the actual point data in a separate request. It prevents reading a lot of
        // data we immediately discard due to the hash ring. That is much more efficient,
        // especially on large deployments when only a small fraction of points needs to be
        // transferred.
        let mut batch = self
            .wrapped_shard
            .local_scroll_by_id(
                offset,
                limit,
                &WithPayloadInterface::Bool(false),
                &WithVector::Bool(false),
                None,
                runtime_handle,
                None,                           // No timeout
                DeferredBehavior::WithDeferred, // We must transfer deferred points too so we include them in this scroll op.
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        let next_page_offset = (batch.len() >= limit).then(|| batch.pop().unwrap().id);

        // Make preselection of point IDs by hash ring
        let ids = batch
            .into_iter()
            .map(|point| point.id)
            .filter(|point_id| hashring_filter.is_in_shard(point_id, self.remote_shard.id))
            .collect();

        // Read actual vectors and payloads for preselection of points
        let request = PointRequestInternal {
            ids,
            with_payload: Some(WithPayloadInterface::Bool(true)),
            with_vector: WithVector::Bool(true),
        };
        let batch = self
            .wrapped_shard
            .retrieve(
                Arc::new(request),
                &WithPayload::from(true),
                &WithVector::Bool(true),
                runtime_handle,
                None, // No timeout
                DeferredBehavior::WithDeferred,
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        let points = batch
            .into_iter()
            .map(PointStructPersisted::try_from)
            .collect::<Result<Vec<PointStructPersisted>, String>>()?;

        Ok((points, next_page_offset))
    }

    /// Byte-blob analogue of [`Self::read_batch`]: reads a transfer batch as
    /// storage-native raw vector bytes. Used when the collection has a
    /// TurboQuant storage, to avoid a lossy quantization round-trip.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn read_batch_raw(
        &self,
        offset: Option<PointIdType>,
        batch_size: usize,
        filter: Option<&Filter>,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<(Vec<PointStructRawPersisted>, Option<PointIdType>)> {
        let limit = batch_size + 1;

        let mut batch = self
            .wrapped_shard
            .local_scroll_by_id_raw(
                offset,
                limit,
                &WithVector::Bool(true),
                filter,
                runtime_handle,
                None,                           // No timeout
                DeferredBehavior::WithDeferred, // We must transfer deferred points too so we include them in this scroll operation.
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        let next_page_offset = (batch.len() >= limit).then(|| batch.pop().unwrap().id);

        Ok((batch, next_page_offset))
    }

    /// Byte-blob analogue of [`Self::read_batch_with_hashring`]. See
    /// [`Self::read_batch_raw`].
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn read_batch_with_hashring_raw(
        &self,
        offset: Option<PointIdType>,
        batch_size: usize,
        hashring_filter: &HashRingRouter,
        runtime_handle: &AdaptiveSearchHandle,
    ) -> CollectionResult<(Vec<PointStructRawPersisted>, Option<PointIdType>)> {
        // Oversample batch size to account for points that will be filtered out by the hash ring
        let oversample_factor = match &hashring_filter {
            HashRingRouter::Single(_) => 1,
            HashRingRouter::Resharding { old: _, new } => new.len().max(1),
        };
        let limit = (batch_size * oversample_factor) + 1;

        // Read only point IDs without point data, then apply the hash ring filter, then read the
        // actual (raw) point data for the preselection only. See `read_batch_with_hashring`.
        let mut batch = self
            .wrapped_shard
            .local_scroll_by_id(
                offset,
                limit,
                &WithPayloadInterface::Bool(false),
                &WithVector::Bool(false),
                None,
                runtime_handle,
                None,                           // No timeout
                DeferredBehavior::WithDeferred, // We must transfer deferred points too so we include them in this scroll op.
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        let next_page_offset = (batch.len() >= limit).then(|| batch.pop().unwrap().id);

        // Make preselection of point IDs by hash ring
        let ids: Vec<PointIdType> = batch
            .into_iter()
            .map(|point| point.id)
            .filter(|point_id| hashring_filter.is_in_shard(point_id, self.remote_shard.id))
            .collect();

        // Read actual raw vectors and payloads for preselection of points
        let points = self
            .wrapped_shard
            .retrieve_raw(
                &ids,
                &WithVector::Bool(true),
                runtime_handle,
                None, // No timeout
                DeferredBehavior::WithDeferred,
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here.",
            ))
            .await?;

        Ok((points, next_page_offset))
    }

    pub fn deconstruct(self) -> (LocalShard, RemoteShard) {
        (self.wrapped_shard, self.remote_shard)
    }

    /// Forward `get_snapshot_creator` to `wrapped_shard`
    pub async fn get_snapshot_creator(
        &self,
        temp_path: &Path,
        tar: &tar_ext::BuilderExt,
        format: SnapshotFormat,
        manifest: Option<SnapshotManifest>,
        save_wal: bool,
    ) -> CollectionResult<impl Future<Output = CollectionResult<()>> + use<>> {
        self.wrapped_shard
            .get_snapshot_creator(temp_path, tar, format, manifest, save_wal)
            .await
    }

    pub async fn snapshot_manifest(&self) -> CollectionResult<SnapshotManifest> {
        self.wrapped_shard.snapshot_manifest().await
    }

    pub async fn on_optimizer_config_update(&self) -> CollectionResult<()> {
        self.wrapped_shard.on_optimizer_config_update().await
    }

    pub fn on_strict_mode_config_update(&mut self, new_strict_mode: &StrictModeConfig) {
        self.wrapped_shard
            .on_strict_mode_config_update(new_strict_mode)
    }

    pub fn trigger_optimizers(&self) {
        self.wrapped_shard.trigger_optimizers();
    }

    pub async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        timeout: Duration,
    ) -> CollectionResult<LocalShardTelemetry> {
        self.wrapped_shard.get_telemetry_data(detail, timeout).await
    }

    pub async fn get_optimization_status(
        &self,
        timeout: Duration,
    ) -> CollectionResult<OptimizersStatus> {
        self.wrapped_shard.get_optimization_status(timeout).await
    }

    pub async fn get_size_stats(&self, timeout: Duration) -> CollectionResult<SizeStats> {
        self.wrapped_shard.get_size_stats(timeout).await
    }

    pub fn update_tracker(&self) -> &UpdateTracker {
        self.wrapped_shard.update_tracker()
    }

    pub fn optimizers_log(&self) -> Arc<ParkingMutex<TrackerLog>> {
        self.wrapped_shard.optimizers_log()
    }

    pub async fn estimate_cardinality(
        &self,
        filter: Option<&Filter>,
    ) -> CollectionResult<CardinalityEstimation> {
        self.wrapped_shard.estimate_cardinality(filter).await
    }

    pub async fn set_extended_wal_retention(&self) {
        self.wrapped_shard.set_extended_wal_retention().await;
    }

    pub async fn set_normal_wal_retention(&self) {
        self.wrapped_shard.set_normal_wal_retention().await;
    }

    pub async fn memory_report(&self) -> CollectionResult<CollectionMemoryReport> {
        self.wrapped_shard.memory_report().await
    }

    /// IDs of local points matching `filter`, up to `limit`
    async fn points_matching_filter(
        &self,
        filter: &Filter,
        limit: usize,
    ) -> CollectionResult<HashSet<PointIdType>> {
        let points = self
            .wrapped_shard
            .local_scroll_by_id(
                None,
                limit,
                &WithPayloadInterface::Bool(false),
                &WithVector::Bool(false),
                Some(filter),
                &self.wrapped_shard.search_runtime,
                None, // No timeout
                DeferredBehavior::WithDeferred,
            )
            .unmeasured(reason(
                "Internal operation, no need to measure hardware here?",
            ))
            .await?
            .into_iter()
            .map(|record| record.id)
            .collect();
        Ok(points)
    }
}

/// Filter selecting the points matching `filter` that `operation` may change, and their limit
///
/// Returns `None` if the operation deletes points or doesn't change any point.
fn affected_points_filter(
    filter: &Filter,
    operation: &CollectionUpdateOperations,
) -> Option<(Filter, usize)> {
    if operation.is_delete_points() {
        return None;
    }

    if let Some(point_ids) = operation.point_ids() {
        let limit = point_ids.len();
        return Some((filter.clone().with_point_ids(point_ids), limit));
    }

    let operation_filter = match operation {
        CollectionUpdateOperations::PayloadOperation(op) => match op {
            PayloadOps::SetPayload(op) | PayloadOps::OverwritePayload(op) => op.filter.as_ref(),
            PayloadOps::DeletePayload(op) => op.filter.as_ref(),
            PayloadOps::ClearPayloadByFilter(filter) => Some(filter),
            PayloadOps::ClearPayload { .. } => None,
        },
        CollectionUpdateOperations::VectorOperation(VectorOperations::DeleteVectorsByFilter(
            filter,
            _,
        )) => Some(filter),
        _ => None,
    }?;

    let filter = filter
        .clone()
        .merge_owned(Filter::new_must(Condition::Filter(
            operation_filter.clone(),
        )));
    Some((filter, usize::MAX))
}

/// Decode the payloads of raw points read for a transfer, unless raw payloads may be transferred
///
/// A raw read hands out the payload as its stored blob. Shipping it is
/// feature-flagged for the same reason as raw points: the receiving node has
/// to understand it first.
fn decode_raw_payloads_if_needed(points: &mut [PointStructRawPersisted]) -> CollectionResult<()> {
    if !feature_flags().transfer_raw_payloads {
        for point in points {
            point.decode_payload_raw()?;
        }
    }

    Ok(())
}

#[async_trait]
impl ShardOperation for ForwardProxyShard {
    /// Update `wrapped_shard` while keeping track of the changed points
    ///
    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    async fn update(
        &self,
        operation: OperationWithClockTag,
        _wait: WaitUntil,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateResult> {
        // If we apply `local_shard` update, we *have to* execute `remote_shard` update to completion
        // (or we *might* introduce an inconsistency between shards?), so this method is not cancel
        // safe.

        let _update_lock = self.update_lock.write().await;

        // Shard update is within a write lock scope, because we need a way to block the shard updates
        // during the transfer restart and finalization.

        // Points matching the filter before the update may have been transferred already, so the
        // ones that stop matching must be deleted on the remote shard
        let points_matched_filter = match &self.filter {
            Some(filter) if self.resharding_hash_ring.is_none() => {
                match affected_points_filter(filter, &operation.operation) {
                    Some((affected_filter, limit)) => {
                        self.points_matching_filter(&affected_filter, limit).await?
                    }
                    None => HashSet::default(),
                }
            }
            _ => HashSet::default(),
        };

        // We always have to wait for the operation to be written to segments, because after we
        // release the lock, the transfer needs to have access to the latest version of points.
        // Note that we wait on `Segment` and not on `Visible`, because with the latter we'd also
        // wait on deferred points to be fully optimized which is not necessary for transfers.
        let mut result = self
            .wrapped_shard
            .update(operation.clone(), WaitUntil::Segment, timeout)
            .await?;

        let points_matching_filter_before = {
            if let Some(filter) = &self.filter
                && let Some(point_ids) = operation.operation.upsert_point_ids()
            {
                let filter = filter.clone();

                let affected_points: HashSet<_> = self
                    .wrapped_shard
                    .local_scroll_by_id(
                        None,
                        point_ids.len(),
                        &WithPayloadInterface::Bool(false),
                        &WithVector::Bool(false),
                        Some(&filter.with_point_ids(point_ids)),
                        &self.wrapped_shard.search_runtime,
                        None, // No timeout
                        DeferredBehavior::WithDeferred,
                    )
                    .unmeasured(reason(
                        "Internal operation, no need to measure hardware here?",
                    ))
                    .await?
                    .into_iter()
                    .map(|record| record.id)
                    .collect();
                // Operation is applicable to a subset of points, only forward those
                Some(affected_points)
            } else {
                // If operation doesn't create new points, we can safely forward it as-is
                // Worst-case, it will error out with "point not found" on the remote side
                // Which we will ignore anyway
                None
            }
        };

        let forward_operation = if let Some(ring) = &self.resharding_hash_ring {
            // If `ForwardProxyShard::resharding_hash_ring` is `Some`, we assume that proxy is used
            // during *resharding* shard transfer, which forwards points to a remote shard with
            // *different* shard ID.

            debug_assert_ne!(self.shard_id, self.remote_shard.id);

            // Only forward a *part* of the operation that belongs to remote shard.
            let op = match operation.operation.split_by_shard(ring) {
                OperationToShard::ToAll(op) => Some(op),
                OperationToShard::ByShard(by_shard) => by_shard
                    .into_iter()
                    .find(|&(shard_id, _)| shard_id == self.remote_shard.id)
                    .map(|(_, op)| op),
            };

            op.map(|op| OperationWithClockTag::new(op, operation.clock_tag))
        } else if let Some(point_ids) = points_matching_filter_before {
            let mut modified_operation = operation;
            modified_operation
                .operation
                .retain_point_ids(|point_id| point_ids.contains(point_id));

            Some(modified_operation)
        } else {
            #[cfg(debug_assertions)]
            if self.filter.is_none() {
                // If `ForwardProxyShard` `resharding_hash_ring` and `filter` are `None`, we assume that proxy is used
                // during *regular* shard transfer, so operation can be forwarded as-is, without any
                // additional handling.
                debug_assert_eq!(self.shard_id, self.remote_shard.id);
            }

            Some(operation)
        };

        let Some(mut operation) = forward_operation else {
            return Ok(result);
        };

        // Strip the clock tag from the operation, because clock tags are incompatible between different shards.
        if self.shard_id != self.remote_shard.id {
            operation.clock_tag = None;
        }

        let remote_result = self
            .remote_shard
            .update(operation, WaitUntil::Wal, None)
            .await
            .map_err(|err| CollectionError::forward_proxy_error(self.remote_shard.peer_id, err))?;

        // Look for points that stopped matching only after forwarding, so a failed lookup never
        // keeps the original operation from reaching the remote shard
        let points_stopped_matching_filter: Vec<_> = match &self.filter {
            Some(filter) if !points_matched_filter.is_empty() => {
                let filter = filter.clone().with_point_ids(points_matched_filter.clone());
                let points_still_matching = self
                    .points_matching_filter(&filter, points_matched_filter.len())
                    .await?;
                points_matched_filter
                    .into_iter()
                    .filter(|point_id| !points_still_matching.contains(point_id))
                    .collect()
            }
            _ => Vec::new(),
        };

        if !points_stopped_matching_filter.is_empty() {
            self.remote_shard
                .update(
                    OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
                        PointOperations::DeletePoints {
                            ids: points_stopped_matching_filter,
                        },
                    )),
                    WaitUntil::Wal,
                    None,
                )
                .await
                .map_err(|err| {
                    CollectionError::forward_proxy_error(self.remote_shard.peer_id, err)
                })?;
        }

        // Merge `result` and `remote_result`:
        //
        // - Pick `clock_tag` with *newer* `clock_tick`
        let tick = result.clock_tag.map(|tag| tag.clock_tick);
        let remote_tick = remote_result.clock_tag.map(|tag| tag.clock_tick);

        if remote_tick > tick || tick.is_none() {
            result.clock_tag = remote_result.clock_tag;
        }

        // - If any node *rejected* the operation, propagate `UpdateStatus::ClockRejected`
        if remote_result.status == UpdateStatus::ClockRejected {
            result.status = UpdateStatus::ClockRejected;
        }

        Ok(result)
    }

    /// Forward read-only `scroll_by` to `wrapped_shard`
    async fn scroll_by(
        &self,
        request: Arc<ScrollRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .scroll_by(request, search_runtime_handle, timeout)
            .await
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
        let local_shard = &self.wrapped_shard;
        local_shard
            .local_scroll_by_id(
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

    async fn info(&self) -> CollectionResult<CollectionInfo> {
        let local_shard = &self.wrapped_shard;
        local_shard.info().await
    }
    async fn core_search(
        &self,
        request: Arc<CoreSearchRequestBatch>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .core_search(request, search_runtime_handle, timeout)
            .await
    }

    async fn count(
        &self,
        request: Arc<CountRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<CountResult> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .count(request, search_runtime_handle, timeout, deferred_behavior)
            .await
    }

    async fn retrieve(
        &self,
        request: Arc<PointRequestInternal>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .retrieve(
                request,
                with_payload,
                with_vector,
                search_runtime_handle,
                timeout,
                deferred_behavior,
            )
            .await
    }

    async fn query_batch(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .query_batch(requests, search_runtime_handle, timeout)
            .await
    }

    async fn facet(
        &self,
        request: Arc<FacetParams>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .facet(request, search_runtime_handle, timeout)
            .await
    }

    async fn stop_gracefully(self) {
        self.wrapped_shard.stop_gracefully().await
    }
}
