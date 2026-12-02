use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use api::grpc::UpdateBatchInternal;
use async_trait::async_trait;
use common::ambient::AmbientFutureExt;
use common::reason::reason;
use common::tar_ext;
use common::types::{DeferredBehavior, TelemetryDetail};
use parking_lot::Mutex as ParkingMutex;
use segment::data_types::facets::{FacetParams, FacetResponse};
use segment::index::field_index::CardinalityEstimation;
use segment::types::{
    ExtendedPointId, Filter, ScoredPoint, SizeStats, SnapshotFormat, StrictModeConfig, WithPayload,
    WithPayloadInterface, WithVector,
};
use shard::count::CountRequestInternal;
use shard::retrieve::record_internal::RecordInternal;
use shard::scroll::ScrollRequestInternal;
use shard::search::CoreSearchRequestBatch;
use shard::snapshots::snapshot_manifest::SnapshotManifest;
use shard::wal::SerdeWal;
use tokio::sync::{Mutex, MutexGuard};
use tokio_util::task::AbortOnDropHandle;

use super::remote_shard::RemoteShard;
use super::transfer::driver::MAX_RETRY_COUNT;
use super::transfer::transfer_tasks_pool::TransferTaskProgress;
use super::update_tracker::UpdateTracker;
use crate::collection_manager::optimizers::TrackerLog;
use crate::common::adaptive_handle::AdaptiveSearchHandle;
use crate::common::memory_reporter::CollectionMemoryReport;
use crate::operations::point_ops::WriteOrdering;
use crate::operations::types::{
    CollectionError, CollectionInfo, CollectionResult, CountResult, OptimizersStatus,
    PointRequestInternal, UpdateResult,
};
use crate::operations::universal_query::shard_query::{ShardQueryRequest, ShardQueryResponse};
use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
use crate::shards::local_shard::LocalShard;
use crate::shards::local_shard::shard_ops::{SubmitOutcome, await_update_result};
use crate::shards::shard_trait::{ShardOperation, WaitUntil};
use crate::shards::telemetry::LocalShardTelemetry;
use crate::wal_ack_pin::{WalAckPinGuard, WalAckPins};

/// Maximum total serialized byte size of a single transfer batch.
/// Each WAL operation can vary widely in size (a delete vs an upsert of many high-dimensional
/// vectors), so we use a byte budget rather than a fixed operation count.
const MAX_BATCH_BYTES: usize = 32 * 1024 * 1024; // 32 MiB

/// Maximum number of operations in a single transfer batch.
/// Caps memory usage and WAL lock duration when operations are small.
const MAX_BATCH_OPS: usize = 10_000;

/// Number of times to retry transferring updates batch
const BATCH_RETRIES: usize = MAX_RETRY_COUNT;

/// Largest batch at the end of the WAL that is transferred while holding `update_lock`.
/// A larger one is transferred without the lock first, so writes to the shard are only blocked
/// for the few operations that arrive meanwhile.
const MAX_LOCKED_TAIL_OPS: usize = 64;

/// Maximum number of times the end of the WAL is transferred without `update_lock`.
/// Halving the tail each round from `MAX_BATCH_OPS` reaches `MAX_LOCKED_TAIL_OPS` within this.
const MAX_UNLOCKED_TAIL_ROUNDS: usize = 8;

/// QueueProxyShard shard
///
/// QueueProxyShard is a wrapper type for a LocalShard.
///
/// It can be used to provide all read and write operations while the wrapped shard is being
/// snapshotted and transferred to another node. It keeps track of all collection updates since its
/// creation, and allows to transfer these updates to a remote shard at a given time to assure
/// consistency.
///
/// This keeps track of all updates through the WAL of the wrapped shard. It therefore doesn't have
/// any memory overhead while updates are accumulated. This type is called 'queue' even though it
/// doesn't use a real queue, just so it is easy to understand its purpose.
pub struct QueueProxyShard {
    /// Inner queue proxy shard.
    ///
    /// This is always `Some` until `finalize()` is called. This architecture is used to allow
    /// taking out the queue proxy shard for destructing when finalizing. Destructing the current
    /// type directly is not possible because it implements `Drop`.
    inner: Option<Inner>,
}

impl QueueProxyShard {
    /// Queue proxy the given local shard and point to the remote shard.
    ///
    /// This starts queueing all new updates on the local shard at the point of creation.
    ///
    /// `wal_lock` must be the locked WAL of `wrapped_shard`. It is taken by the caller so that
    /// this function doesn't have to await while owning the local shard.
    pub fn new(
        wrapped_shard: LocalShard,
        wal_lock: &MutexGuard<'_, SerdeWal<OperationWithClockTag>>,
        remote_shard: RemoteShard,
        wal_ack_pins: &WalAckPins,
        progress: Arc<ParkingMutex<TransferTaskProgress>>,
    ) -> Self {
        debug_assert_wal_of_shard(wal_lock, &wrapped_shard);

        let start_from = wal_lock.last_index() + 1;
        Self {
            inner: Some(Inner::new_from_version(
                wrapped_shard,
                remote_shard,
                wal_ack_pins,
                start_from,
                progress,
            )),
        }
    }

    /// Queue proxy the given local shard and point to the remote shard, from a specific WAL version.
    ///
    /// This queues all (existing) updates from a specific WAL `version` and onwards. In other
    /// words, this will ensure we transfer updates we already have and all new updates from a
    /// specific point in our WAL. The `version` may be in the past, but must always be within
    /// range of the current WAL.
    ///
    /// `wal_lock` must be the locked WAL of `wrapped_shard`. It is taken by the caller so that
    /// this function doesn't have to await while owning the local shard.
    ///
    /// # Errors
    ///
    /// This fails if the given `version` is not in bounds of our current WAL. If the given
    /// `version` is too old or too new, queue proxy creation is rejected.
    #[allow(clippy::result_large_err)]
    pub fn new_from_version(
        wrapped_shard: LocalShard,
        wal_lock: &MutexGuard<'_, SerdeWal<OperationWithClockTag>>,
        remote_shard: RemoteShard,
        wal_ack_pins: &WalAckPins,
        version: u64,
        progress: Arc<ParkingMutex<TransferTaskProgress>>,
    ) -> Result<Self, (LocalShard, CollectionError)> {
        debug_assert_wal_of_shard(wal_lock, &wrapped_shard);

        // If start version is not in current WAL bounds [first_idx, last_idx + 1], we cannot reliably transfer WAL
        // Allow it to be one higher than the last index to only send new updates
        let (first_idx, last_idx) = (wal_lock.first_closed_index(), wal_lock.last_index());
        if !(first_idx..=last_idx + 1).contains(&version) {
            return Err((
                wrapped_shard,
                CollectionError::service_error(format!(
                    "Cannot create queue proxy shard from version {version} because it is out of WAL bounds ({first_idx}..={last_idx})",
                )),
            ));
        }

        Ok(Self {
            inner: Some(Inner::new_from_version(
                wrapped_shard,
                remote_shard,
                wal_ack_pins,
                version,
                progress,
            )),
        })
    }

    /// Get the wrapped local shard
    pub(super) fn wrapped_shard(&self) -> Option<&LocalShard> {
        self.inner.as_ref().map(|inner| &inner.wrapped_shard)
    }

    /// Get inner queue proxy shard. Will panic if the queue proxy has been finalized.
    fn inner_unchecked(&self) -> &Inner {
        self.inner.as_ref().expect("Queue proxy has been finalized")
    }

    fn inner_mut_unchecked(&mut self) -> &mut Inner {
        self.inner.as_mut().expect("Queue proxy has been finalized")
    }

    pub async fn get_snapshot_creator(
        &self,
        temp_path: &Path,
        tar: &tar_ext::BuilderExt,
        format: SnapshotFormat,
        manifest: Option<SnapshotManifest>,
        save_wal: bool,
    ) -> CollectionResult<impl Future<Output = CollectionResult<()>> + use<>> {
        self.inner_unchecked()
            .wrapped_shard
            .get_snapshot_creator(temp_path, tar, format, manifest, save_wal)
            .await
    }

    pub async fn snapshot_manifest(&self) -> CollectionResult<SnapshotManifest> {
        self.inner_unchecked()
            .wrapped_shard
            .snapshot_manifest()
            .await
    }

    /// Transfer all updates that the remote missed from WAL
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If cancelled - none, some or all operations may be transmitted to the remote.
    ///
    /// The internal field keeping track of the last transfer and maximum acknowledged WAL version
    /// likely won't be updated. In the worst case this might cause double sending operations.
    /// This should be fine as operations are idempotent.
    pub async fn transfer_all_missed_updates(&self) -> CollectionResult<()> {
        self.inner_unchecked().transfer_all_missed_updates().await
    }

    /// Submit an update to `wrapped_shard` without waiting for it to complete
    ///
    /// The result can be awaited with [`await_update_result`] after releasing outer locks.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn submit_update(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
    ) -> CollectionResult<SubmitOutcome> {
        self.inner_unchecked().submit_update(operation, wait).await
    }

    pub async fn on_optimizer_config_update(&self) -> CollectionResult<()> {
        self.inner_unchecked()
            .wrapped_shard
            .on_optimizer_config_update()
            .await
    }

    pub fn on_strict_mode_config_update(&mut self, new_strict_mode: &StrictModeConfig) {
        self.inner_mut_unchecked()
            .wrapped_shard
            .on_strict_mode_config_update(new_strict_mode)
    }

    pub fn trigger_optimizers(&self) {
        self.inner_unchecked().wrapped_shard.trigger_optimizers();
    }

    pub async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        timeout: Duration,
    ) -> CollectionResult<LocalShardTelemetry> {
        self.inner_unchecked()
            .wrapped_shard
            .get_telemetry_data(detail, timeout)
            .await
    }

    pub async fn get_optimization_status(
        &self,
        timeout: Duration,
    ) -> CollectionResult<OptimizersStatus> {
        self.inner_unchecked()
            .wrapped_shard
            .get_optimization_status(timeout)
            .await
    }

    pub async fn get_size_stats(&self, timeout: Duration) -> CollectionResult<SizeStats> {
        self.inner_unchecked()
            .wrapped_shard
            .get_size_stats(timeout)
            .await
    }

    pub fn update_tracker(&self) -> &UpdateTracker {
        self.inner_unchecked().wrapped_shard.update_tracker()
    }

    pub fn optimizers_log(&self) -> Arc<ParkingMutex<TrackerLog>> {
        self.inner_unchecked().wrapped_shard.optimizers_log()
    }

    /// Check if the queue proxy shard is already finalized
    #[cfg(debug_assertions)]
    fn is_finalized(&self) -> bool {
        self.inner.is_none()
    }

    /// Forget all updates and finalize.
    ///
    /// Forget all missed updates since creation of this queue proxy shard and finalize. This
    /// unwraps the inner wrapped and remote shard.
    ///
    /// It also releases our WAL acknowledge pin.
    ///
    /// # Warning
    ///
    /// This intentionally forgets and drops updates pending to be transferred to the remote shard.
    /// The remote shard is therefore left in an inconsistent state, which should be resolved
    /// separately.
    pub fn forget_updates_and_finalize(mut self) -> (LocalShard, RemoteShard) {
        // Unwrap queue proxy shards, dropping the rest releases our WAL acknowledge pin
        let queue_proxy = self
            .inner
            .take()
            .expect("Queue proxy has already been finalized");

        (queue_proxy.wrapped_shard, queue_proxy.remote_shard)
    }

    pub async fn estimate_cardinality(
        &self,
        filter: Option<&Filter>,
    ) -> CollectionResult<CardinalityEstimation> {
        self.inner_unchecked()
            .wrapped_shard
            .estimate_cardinality(filter)
            .await
    }

    pub async fn set_extended_wal_retention(&self) {
        if let Some(inner) = &self.inner {
            inner.wrapped_shard.set_extended_wal_retention().await;
        }
    }

    pub async fn set_normal_wal_retention(&self) {
        if let Some(inner) = &self.inner {
            inner.wrapped_shard.set_normal_wal_retention().await;
        }
    }

    pub async fn memory_report(&self) -> CollectionResult<CollectionMemoryReport> {
        if let Some(inner) = &self.inner {
            return inner.wrapped_shard.memory_report().await;
        }
        Ok(CollectionMemoryReport::default())
    }
}

#[async_trait]
impl ShardOperation for QueueProxyShard {
    /// Update `wrapped_shard` while keeping track of operations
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
        // `Inner::update` is cancel safe, so this is also cancel safe.
        self.inner_unchecked()
            .update(operation, wait, timeout)
            .await
    }

    /// Forward read-only `scroll_by` to `wrapped_shard`
    async fn scroll_by(
        &self,
        request: Arc<ScrollRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<RecordInternal>> {
        self.inner_unchecked()
            .scroll_by(request, search_runtime_handle, timeout)
            .await
    }

    /// Forward read-only `local_scroll_by_id` to `wrapped_shard`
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
        self.inner_unchecked()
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

    /// Forward read-only `info` to `wrapped_shard`
    async fn info(&self) -> CollectionResult<CollectionInfo> {
        self.inner_unchecked().info().await
    }
    async fn core_search(
        &self,
        request: Arc<CoreSearchRequestBatch>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<Vec<ScoredPoint>>> {
        self.inner_unchecked()
            .core_search(request, search_runtime_handle, timeout)
            .await
    }

    /// Forward read-only `count` to `wrapped_shard`
    async fn count(
        &self,
        request: Arc<CountRequestInternal>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<CountResult> {
        self.inner_unchecked()
            .count(request, search_runtime_handle, timeout, deferred_behavior)
            .await
    }

    /// Forward read-only `retrieve` to `wrapped_shard`
    async fn retrieve(
        &self,
        request: Arc<PointRequestInternal>,
        with_payload: &WithPayload,
        with_vector: &WithVector,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
        deferred_behavior: DeferredBehavior,
    ) -> CollectionResult<Vec<RecordInternal>> {
        self.inner_unchecked()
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

    /// Forward read-only `query` to `wrapped_shard`
    async fn query_batch(
        &self,
        requests: Arc<Vec<ShardQueryRequest>>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        self.inner_unchecked()
            .wrapped_shard
            .query_batch(requests, search_runtime_handle, timeout)
            .await
    }

    async fn facet(
        &self,
        request: Arc<FacetParams>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<FacetResponse> {
        self.inner_unchecked()
            .wrapped_shard
            .facet(request, search_runtime_handle, timeout)
            .await
    }

    async fn stop_gracefully(mut self) {
        if let Some(inner) = self.inner.take() {
            debug_assert!(
                false,
                "QueueProxyShard should be finalized before stopping gracefully"
            );
            inner.wrapped_shard.stop_gracefully().await;
        }
    }
}

/// Debug check that `wal_lock` is a lock on the WAL of the given `shard`.
fn debug_assert_wal_of_shard(
    wal_lock: &MutexGuard<'_, SerdeWal<OperationWithClockTag>>,
    shard: &LocalShard,
) {
    debug_assert!(
        std::ptr::eq(MutexGuard::mutex(wal_lock), Arc::as_ptr(&shard.wal.wal)),
        "WAL lock must be of the WAL of the wrapped shard",
    );
}

// Safe guard in debug mode to ensure that `finalize()` is called before dropping
#[cfg(debug_assertions)]
impl Drop for QueueProxyShard {
    fn drop(&mut self) {
        if !self.is_finalized() && !std::thread::panicking() {
            panic!("To drop a queue proxy shard, finalize() must be used");
        }
    }
}

/// A batch of WAL operations read for transfer.
struct WalBatch {
    /// Operations in this batch, ready to be sent to the remote.
    operations: Vec<OperationWithClockTag>,
    /// WAL index of the last operation in this batch, `None` if the batch is empty.
    last_idx: Option<u64>,
    /// Whether this batch reaches the end of the WAL.
    reached_end: bool,
    /// Total number of items to transfer (for progress reporting).
    total: u64,
}

struct Inner {
    /// Wrapped local shard to operate on.
    pub(super) wrapped_shard: LocalShard,
    /// Wrapped remote shard, to transfer operations to.
    pub(super) remote_shard: RemoteShard,
    /// WAL record at which we started the transfer.
    started_at: u64,
    /// ID of the WAL operation we should transfer next. We consider everything before it to be
    /// transferred.
    transfer_from: AtomicU64,
    /// Lock required to protect transfer-in-progress updates.
    /// It should block data updating operations while the batch is being transferred.
    update_lock: Mutex<()>,
    /// Keeps the WAL from acknowledging/truncating the operations we still have to transfer.
    ///
    /// Because this proxy shard relies on the WAL to obtain operations in the past, those
    /// operations must not be truncated before we transferred them. This pin is moved forward as
    /// we transfer, and releases everything as soon as it is dropped with this shard.
    ///
    /// See [`WalAckPins`] and `UpdateHandler::wal_ack_pins` for more details.
    wal_ack_pin: WalAckPinGuard,
    /// Progression tracker.
    progress: Arc<ParkingMutex<TransferTaskProgress>>,
}

impl Inner {
    pub fn new_from_version(
        wrapped_shard: LocalShard,
        remote_shard: RemoteShard,
        wal_ack_pins: &WalAckPins,
        version: u64,
        progress: Arc<ParkingMutex<TransferTaskProgress>>,
    ) -> Self {
        Self {
            wrapped_shard,
            remote_shard,
            transfer_from: version.into(),
            started_at: version,
            update_lock: Default::default(),
            // Keep all WAL entries from `version` so we don't truncate them off when we still need
            // to transfer them
            wal_ack_pin: wal_ack_pins.pin(version),
            progress,
        }
    }

    /// Submit an update to `wrapped_shard` without waiting for it to complete
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn submit_update(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
    ) -> CollectionResult<SubmitOutcome> {
        // Hold the update lock while the update is written to the WAL, so the transfer of missed
        // updates can block new updates when it finalizes. Waiting for the update to complete
        // doesn't need the lock: the transfer only reads updates from the WAL.
        let _update_lock = self.update_lock.lock().await;
        self.wrapped_shard.submit_update(operation, wait).await
    }

    /// Transfer all updates that the remote missed from WAL
    ///
    /// Uses pipelining to overlap WAL reads with network sends: while the current batch is being
    /// sent to the remote, the next batch is read from the WAL concurrently.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If cancelled - none, some or all operations of that batch may be transmitted to the remote.
    ///
    /// The internal field keeping track of the last transfer and maximum acknowledged WAL version
    /// likely won't be updated. In the worst case this might cause double sending operations.
    /// This should be fine as operations are idempotent.
    pub async fn transfer_all_missed_updates(&self) -> CollectionResult<()> {
        let mut update_lock = None;
        let mut unlocked_tail_rounds = 0;
        let mut previous_unlocked_tail = None;
        // First read not under `update_lock`
        let mut batch = self
            .read_wal_batch(self.transfer_from.load(Ordering::Relaxed))
            .await?;

        loop {
            // Send a large batch at the end of the WAL before taking `update_lock`, and wait until
            // the remote has applied it, so only the writes that arrive meanwhile are transferred
            // under the lock.
            if update_lock.is_none()
                && batch.reached_end
                && send_tail_unlocked(
                    batch.operations.len(),
                    previous_unlocked_tail,
                    unlocked_tail_rounds,
                )
                && let Some(last_idx) = batch.last_idx
            {
                unlocked_tail_rounds += 1;
                previous_unlocked_tail = Some(batch.operations.len());
                self.send_wal_batch(batch, true).await?;
                batch = self.read_wal_batch(last_idx + 1).await?;
                continue;
            }

            // Once a batch reaches the end of the WAL (or appears empty), acquire `update_lock`
            // and hold it for the rest of the transfer so no new writes can accumulate.
            // If the batch was empty without the lock, re-read under lock to confirm — otherwise
            // a concurrent write could have committed between our read and our return.
            if (batch.operations.is_empty() || batch.reached_end) && update_lock.is_none() {
                update_lock = Some(self.update_lock.lock().await);
                if batch.operations.is_empty() {
                    batch = self
                        .read_wal_batch(self.transfer_from.load(Ordering::Relaxed))
                        .await?;
                }
            }

            let Some(last_idx) = batch.last_idx else {
                break;
            };

            // Send the current batch and prefetch the next one concurrently. This overlaps the
            // network round-trip with the WAL read for the next batch.
            // Note: this temporarily holds two batches in memory (~2x MAX_BATCH_BYTES).
            let wait_for_segment = batch.reached_end;
            let next_from = last_idx + 1;
            let (send_result, read_result) = tokio::join!(
                self.send_wal_batch(batch, wait_for_segment),
                self.read_wal_batch(next_from),
            );
            send_result?;
            batch = read_result?;
        }

        // Move the pin to the next item we should transfer, releasing what we transferred
        let transfer_from = self.transfer_from.load(Ordering::Relaxed);
        self.wal_ack_pin.set(transfer_from);

        Ok(())
    }

    /// Read a batch of WAL entries starting from `from`.
    ///
    /// Locks the WAL, reads up to `MAX_BATCH_BYTES` / `MAX_BATCH_OPS` entries, and returns them.
    ///
    /// The read itself runs on the blocking pool.
    /// A batch is up to `MAX_BATCH_BYTES` of WAL data to read from disk and deserialize.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If cancelled - the spawned read still runs to completion and its result is dropped. The WAL
    /// lock is held until it finishes. Nothing is mutated either way.
    async fn read_wal_batch(&self, from: u64) -> CollectionResult<WalBatch> {
        // Take the lock here rather than inside the closure, so a blocking-pool thread is only
        // occupied by the read itself and never by waiting for a concurrent writer.
        let wal = Mutex::lock_owned(self.wrapped_shard.wal.wal.clone()).await;
        let started_at = self.started_at;

        AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            let items_left = (wal.last_index() + 1).saturating_sub(from);
            let items_total = (from - started_at) + items_left;

            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            let mut last_idx = None;
            for result in wal.read_with_size(from) {
                let (idx, size, mut op) = result.map_err(|e| {
                    CollectionError::service_error(format!(
                        "Failed to read WAL during queue proxy transfer: {e}"
                    ))
                })?;

                // Set force flag because operations from WAL may be unordered if another node is
                // sending new operations at the same time
                if let Some(clock_tag) = &mut op.clock_tag {
                    clock_tag.force = true;
                }

                batch_bytes += size;
                last_idx = Some(idx);
                batch.push(op);

                // Always include at least one operation per batch
                if batch_bytes > MAX_BATCH_BYTES || batch.len() >= MAX_BATCH_OPS {
                    break;
                }
            }

            let reached_end = batch.len() as u64 >= items_left;
            debug_assert!(
                batch.len() as u64 <= items_left,
                "batch cannot be larger than items_left",
            );

            Ok(WalBatch {
                operations: batch,
                last_idx,
                reached_end,
                total: items_total,
            })
        }))
        .await
        .map_err(|err| {
            CollectionError::service_error(format!(
                "Failed to join WAL read task during queue proxy transfer: {err}"
            ))
        })?
    }

    /// Send a batch of WAL operations to the remote shard with retries.
    ///
    /// Only waits for WAL write on the remote. When `wait_for_segment` is true, also waits until
    /// the remote has written the batch to segment (stronger consistency).
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    ///
    /// If cancelled - none, some or all operations may be transmitted to the remote.
    /// The `transfer_from` cursor may not be updated, causing idempotent re-sends on retry.
    async fn send_wal_batch(
        &self,
        wal_batch: WalBatch,
        wait_for_segment: bool,
    ) -> CollectionResult<()> {
        let WalBatch {
            operations,
            last_idx,
            reached_end: _,
            total,
        } = wal_batch;

        let transfer_from = self.transfer_from.load(Ordering::Relaxed);

        log::trace!(
            "Queue proxy transferring batch of {} updates to peer {}",
            operations.len(),
            self.remote_shard.peer_id,
        );

        // If we are transferring the last batch, we need to wait for it to be written to a segment.
        //  - Why can we not wait? Assuming that order of operations is still enforced by the WAL,
        //    we should end up in exactly the same state with or without waiting.
        //  - Why do we need to wait on the last batch? If we switch to ready state before
        //    updates are actually applied, we might create an inconsistency for read operations.
        //  - Why Segment and not Visible? We only need the data to be written, not necessarily
        //    visible through deferred indexing. Waiting for full visibility would be unnecessarily slow.
        //
        // The batch itself only waits for the WAL, so an operation declined when applied (as it
        // was on this node) does not fail it. The remote applies operations in order, so waiting
        // for its last operation, sent once more, waits for the whole batch.
        let wait_operation = if wait_for_segment {
            operations
                .iter()
                .rev()
                .find(|operation| is_forwarded(&operation.operation))
                .cloned()
        } else {
            None
        };

        // Set initial progress on the first batch
        let is_first = transfer_from == self.started_at;
        if is_first {
            self.progress.lock().set(0, total as usize);
        }

        // Build the requests once, moving the operations into them, so retries below never copy
        // the operation data again.
        let request = Arc::new(
            self.remote_shard
                .build_update_batch(operations, WaitUntil::Wal, None, WriteOrdering::Weak)
                .await?,
        );
        let wait_request = match wait_operation {
            Some(operation) => Some(Arc::new(
                self.remote_shard
                    .build_update_batch(
                        vec![operation],
                        WaitUntil::Segment,
                        None,
                        WriteOrdering::Weak,
                    )
                    .await?,
            )),
            None => None,
        };

        // Transfer batch with retries and store last transferred ID
        for remaining_attempts in (0..BATCH_RETRIES).rev() {
            match transfer_batch(&request, &self.remote_shard)
                .unmeasured(reason("Internal operation"))
                .await
            {
                Ok(()) => {
                    // Only move on once the wait succeeded, so a retried transfer waits again
                    if let Some(wait_request) = &wait_request {
                        self.wait_until_applied(wait_request).await?;
                    }

                    if let Some(idx) = last_idx {
                        self.transfer_from.store(idx + 1, Ordering::Relaxed);

                        let transferred = (idx + 1 - self.started_at) as usize;
                        self.progress.lock().set(transferred, total as usize);
                    }
                    break;
                }
                Err(err) if remaining_attempts > 0 => {
                    log::error!(
                        "Failed to transfer batch of updates to peer {}, retrying: {err}",
                        self.remote_shard.peer_id,
                    );
                }
                Err(err) => return Err(err),
            }
        }

        Ok(())
    }

    /// Send the last operation of a transferred batch once more and wait until the remote has
    /// written it to segment, with retries.
    ///
    /// Re-applying it is safe: transferred operations carry a forced clock tag and are
    /// idempotent.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn wait_until_applied(&self, request: &Arc<UpdateBatchInternal>) -> CollectionResult<()> {
        for remaining_attempts in (0..BATCH_RETRIES).rev() {
            match self
                .remote_shard
                .forward_update_batch(Arc::clone(request))
                .unmeasured(reason("Internal operation"))
                .await
            {
                Ok(_) => return Ok(()),
                // Declined when applied, as on this node: the remote still got this far
                Err(err) if !err.is_transient() => {
                    log::debug!(
                        "Operation declined by peer {} while waiting for transferred updates: {err}",
                        self.remote_shard.peer_id,
                    );
                    return Ok(());
                }
                Err(err) if remaining_attempts > 0 => {
                    log::error!(
                        "Failed to wait for transferred updates on peer {}, retrying: {err}",
                        self.remote_shard.peer_id,
                    );
                }
                Err(err) => return Err(err),
            }
        }

        Ok(())
    }
}

#[async_trait]
impl ShardOperation for Inner {
    /// Update `wrapped_shard` while keeping track of operations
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
        // Same as `LocalShard::update`, which is cancel safe, so this is also cancel safe.
        let outcome = self.submit_update(operation, wait).await?;
        await_update_result(outcome, timeout).await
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

    /// Forward read-only `info` to `wrapped_shard`
    async fn info(&self) -> CollectionResult<CollectionInfo> {
        let local_shard = &self.wrapped_shard;
        local_shard.info().await
    }

    /// Forward read-only `search` to `wrapped_shard`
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

    /// Forward read-only `count` to `wrapped_shard`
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

    /// Forward read-only `retrieve` to `wrapped_shard`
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

    /// Forward read-only `query` to `wrapped_shard`
    async fn query_batch(
        &self,
        request: Arc<Vec<ShardQueryRequest>>,
        search_runtime_handle: &AdaptiveSearchHandle,
        timeout: Option<Duration>,
    ) -> CollectionResult<Vec<ShardQueryResponse>> {
        let local_shard = &self.wrapped_shard;
        local_shard
            .query_batch(request, search_runtime_handle, timeout)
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

/// Whether a batch that reaches the end of the WAL is transferred before taking `update_lock`.
///
/// Only worth it while the remote catches up faster than new writes arrive, so each tail must be
/// at most half of the previous one. Otherwise the lock is taken right away.
fn send_tail_unlocked(
    tail_ops: usize,
    previous_unlocked_tail: Option<usize>,
    unlocked_rounds: usize,
) -> bool {
    tail_ops > MAX_LOCKED_TAIL_OPS
        && unlocked_rounds < MAX_UNLOCKED_TAIL_ROUNDS
        && previous_unlocked_tail.is_none_or(|previous| tail_ops <= previous / 2)
}

/// Transfer a prepared batch of operations without retries
///
/// # Cancel safety
///
/// This method is cancel safe.
///
/// If cancelled - none, some or all operations of the batch may be transmitted to the remote.
async fn transfer_batch(
    request: &Arc<UpdateBatchInternal>,
    remote_shard: &RemoteShard,
) -> CollectionResult<()> {
    if request.operations.is_empty() {
        return Ok(());
    }

    match remote_shard.forward_update_batch(Arc::clone(request)).await {
        Ok(_) => return Ok(()),
        // A transient error is a delivery failure: let the caller retry the whole batch.
        Err(err) if err.is_transient() => return Err(err),
        // A non-transient error means some operation in the batch is permanently
        // rejected by the remote (e.g. bad request). The batch is
        // applied sequentially and aborts at the first such operation, so we cannot
        // tell which one failed. Re-send the batch one-by-one to isolate and skip
        // the offending operation(s); see the loop below.
        Err(err) => {
            log::warn!(
                "Non-transient error transferring batch of updates to peer {}, \
                 retrying operations individually: {err}",
                remote_shard.peer_id,
            );
        }
    }

    for operation in &request.operations {
        let single = Arc::new(UpdateBatchInternal {
            operations: vec![operation.clone()],
            wait_override: request.wait_override,
        });

        let result = remote_shard.forward_update_batch(single).await;

        skip_if_rejected(result, remote_shard)?;
    }

    Ok(())
}

/// Handle the result of transferring a single operation.
///
/// Transient errors are delivery failures and are propagated, so the caller can retry the batch.
///
/// A non-transient error means the operation is permanently rejected by the remote. This operation
/// was replayed from the WAL, so it was already applied (and rejected the same way) on the sender -
/// the sender's state therefore reflects it as a no-op. Skipping it here keeps both sides
/// consistent and prevents a single bad operation from aborting the whole shard transfer.
fn skip_if_rejected(
    result: CollectionResult<UpdateResult>,
    remote_shard: &RemoteShard,
) -> CollectionResult<()> {
    match result {
        Ok(_) => Ok(()),
        Err(err) if err.is_transient() => Err(err),
        Err(err) => {
            log::warn!(
                "Skipping operation permanently rejected by peer {} during shard \
                 transfer (non-transient): {err}",
                remote_shard.peer_id,
            );
            Ok(())
        }
    }
}

/// Whether [`RemoteShard::build_update_batch`] puts the operation into the request it builds.
fn is_forwarded(operation: &CollectionUpdateOperations) -> bool {
    match operation {
        CollectionUpdateOperations::PointOperation(_)
        | CollectionUpdateOperations::VectorOperation(_)
        | CollectionUpdateOperations::PayloadOperation(_)
        | CollectionUpdateOperations::FieldIndexOperation(_)
        | CollectionUpdateOperations::VectorNameOperation(_) => true,
        #[cfg(feature = "staging")]
        CollectionUpdateOperations::StagingOperation(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_send_tail_unlocked() {
        // First large tail of the pass
        assert!(send_tail_unlocked(8_000, None, 0));
        // Small tail
        assert!(!send_tail_unlocked(MAX_LOCKED_TAIL_OPS, None, 0));
        // Tail at most half of the previous one
        assert!(send_tail_unlocked(4_000, Some(8_000), 1));
        // Tail not shrinking enough
        assert!(!send_tail_unlocked(4_001, Some(8_000), 1));
        assert!(!send_tail_unlocked(9_000, Some(800), 1));
        // Bound reached
        assert!(!send_tail_unlocked(
            1_000,
            Some(100_000),
            MAX_UNLOCKED_TAIL_ROUNDS
        ));
    }
}
