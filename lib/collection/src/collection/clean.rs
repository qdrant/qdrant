use std::collections::HashMap;
use std::ops::Deref;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ahash::AHashMap;
use cancel::{CancellationToken, DropGuard};
use common::ambient::AmbientFutureExt;
use common::reason::reason;
use common::types::DeferredBehavior;
use futures::FutureExt as _;
use parking_lot::RwLock;
use segment::types::ExtendedPointId;
use tokio::sync::watch::{Receiver, Sender};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::Collection;
use crate::operations::point_ops::PointOperations;
use crate::operations::types::{CollectionError, CollectionResult, UpdateResult, UpdateStatus};
use crate::operations::{CollectionUpdateOperations, OperationWithClockTag};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::shard::ShardId;
use crate::shards::shard_holder::{SharedShardHolder, WeakShardHolder};
use crate::shards::shard_trait::WaitUntil;
use crate::telemetry::{
    ShardCleanStatusFailedTelemetry, ShardCleanStatusProgressTelemetry, ShardCleanStatusTelemetry,
};

/// Number of points the delete background task will delete in each iteration.
///
/// This number is arbitrary and seemed 'good enough' in local testing. It is not too low to
/// prevent having a huge amount of iterations, nor is it too large causing latency spikes in user
/// operations.
const CLEAN_BATCH_SIZE: usize = 5_000;

/// A collection of local shard clean tasks
///
/// Manages tasks for shards and allows easily awaiting a completion state.
///
/// These tasks are not persisted in any way and are lost on restart. In case of resharding,
/// cluster manager will take care of calling the task again and again until it eventually
/// completes. Once it completes it does not have to be run again on restart.
#[derive(Clone, Default)]
pub(super) struct ShardCleanTasks {
    tasks: Arc<RwLock<AHashMap<ShardId, ShardCleanTask>>>,
}

impl ShardCleanTasks {
    /// Clean a shard and await for the operation to finish
    ///
    /// Creates a new task if none is going, the task failed or if the task was invalidated. Joins
    /// the existing task if one is currently ongoing or if it successfully finished.
    ///
    /// If `wait` is `false`, the function will return immediately after creating a new task with
    /// the `Acknowledged` status. If `wait` is `true` this function will await at most `timeout`
    /// for the task to finish. If the task is not completed within the timeout the `Acknowledged`
    /// status is returned.
    ///
    /// To probe for completeness this function must be called again repeatedly until it returns
    /// the `Completed` status.
    ///
    /// # Cancel safety
    ///
    /// This function is cancel safe. It either will or will not spawn a task if cancelled, and
    /// will not abort any ongoing task.
    async fn clean_and_await(
        &self,
        shards_holder: &SharedShardHolder,
        shard_id: ShardId,
        wait: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateStatus> {
        let mut tasks = self.tasks.upgradable_read();

        // Await existing task if not cancelled or failed
        if let Some(task) = tasks
            .get(&shard_id)
            .filter(|task| !task.is_cancelled_or_failed())
        {
            let receiver = task.status.clone();
            drop(tasks);
            return Self::await_task(receiver, wait, timeout).await;
        }

        // Create and await new task
        let receiver = tasks.with_upgraded(|tasks| {
            let task = ShardCleanTask::new(shards_holder, shard_id, CleanMode::Requested);
            let receiver = task.status.clone();
            tasks.insert(shard_id, task);
            receiver
        });
        drop(tasks);

        Self::await_task(receiver, wait, timeout).await
    }

    /// Clean a shard marked for cleanup, and await the result
    ///
    /// The task removes the marker with id `marker` once the shard is clean. Returns `false` if
    /// the task stopped early because a transfer or resharding started.
    pub(super) async fn clean_marked(
        &self,
        shards_holder: &SharedShardHolder,
        shard_id: ShardId,
        marker: Uuid,
    ) -> CollectionResult<bool> {
        let mut receiver = loop {
            let (mut receiver, own) = {
                let mut tasks = self.tasks.write();
                match tasks.get(&shard_id) {
                    Some(task) if task.is_running() => {
                        (task.status.clone(), task.mode == CleanMode::Marker(marker))
                    }
                    // Never join a finished task, it may have finished before the shard was marked
                    Some(_) | None => {
                        let task =
                            ShardCleanTask::new(shards_holder, shard_id, CleanMode::Marker(marker));
                        let receiver = task.status.clone();
                        tasks.insert(shard_id, task);
                        (receiver, true)
                    }
                }
            };
            if own {
                break receiver;
            }

            // A requested clean, or one for an older marker, never removes this marker. Don't
            // cancel it, cluster manager may wait for it. Clean again once it ended.
            while receiver.borrow_and_update().is_running() {
                if receiver.changed().await.is_err() {
                    break;
                }
            }
        };

        loop {
            match receiver.borrow_and_update().deref() {
                ShardCleanStatus::Started | ShardCleanStatus::Progress { .. } => {}
                ShardCleanStatus::Done => return Ok(true),
                ShardCleanStatus::Cancelled => return Ok(false),
                ShardCleanStatus::Failed { reason } => {
                    return Err(CollectionError::service_error(format!(
                        "Failed to clean shard points: {reason}",
                    )));
                }
            }
            if receiver.changed().await.is_err() {
                return Ok(false);
            }
        }
    }

    /// Clean a shard marked for cleanup on request, and await the result like
    /// [`Self::clean_and_await`]
    ///
    /// Joins a running clean of the shard. Never joins a finished one, it may have finished before
    /// the shard was marked.
    async fn clean_marked_and_await(
        &self,
        shards_holder: &SharedShardHolder,
        shard_id: ShardId,
        marker: Uuid,
        wait: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateStatus> {
        let receiver = {
            let mut tasks = self.tasks.write();
            match tasks.get(&shard_id) {
                Some(task) if task.is_running() => task.status.clone(),
                Some(_) | None => {
                    let task =
                        ShardCleanTask::new(shards_holder, shard_id, CleanMode::Marker(marker));
                    let receiver = task.status.clone();
                    tasks.insert(shard_id, task);
                    receiver
                }
            }
        };

        Self::await_task(receiver, wait, timeout).await
    }

    /// Await for an ongoing task to finish by its status receiver
    ///
    /// # Cancel safety
    ///
    /// This function is cancel safe.
    async fn await_task(
        mut receiver: Receiver<ShardCleanStatus>,
        wait: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateStatus> {
        let start = Instant::now();

        loop {
            match receiver.borrow_and_update().deref() {
                ShardCleanStatus::Started => {}
                ShardCleanStatus::Progress { .. } => {}
                ShardCleanStatus::Done => return Ok(UpdateStatus::Completed),
                ShardCleanStatus::Failed { reason } => {
                    return Err(CollectionError::service_error(format!(
                        "Failed to clean shard points: {reason}",
                    )));
                }
                ShardCleanStatus::Cancelled => {
                    return Err(CollectionError::service_error(
                        "Failed to clean shard points due to cancellation, please try again",
                    ));
                }
            }

            if !wait {
                return Ok(UpdateStatus::Acknowledged);
            }

            let result = if let Some(timeout) = timeout {
                tokio::time::timeout(timeout.saturating_sub(start.elapsed()), receiver.changed())
                    .await
            } else {
                Ok(receiver.changed().await)
            };
            match result {
                // Status updated, loop again to check it another time
                Ok(Ok(_)) => (),
                // Channel dropped, return error
                Ok(Err(_)) => {
                    return Err(CollectionError::service_error(
                        "Failed to clean shard points, notification channel dropped",
                    ));
                }
                // Timeout elapsed, acknowledge so the client can probe again later
                Err(_) => return Ok(UpdateStatus::Acknowledged),
            }
        }
    }

    /// Invalidate shard cleaning operations for the given shards, marking them as dirty
    ///
    /// Aborts any ongoing cleaning tasks and waits until all tasks are stopped.
    ///
    /// # Cancel safety
    ///
    /// This function is cancel safe. If cancelled, we may not actually await on all tasks to
    /// finish but they will always still abort in the background.
    pub(super) async fn invalidate(&self, shard_ids: impl IntoIterator<Item = ShardId>) {
        // Take relevant tasks out of task list, abort and take handles
        let handles = {
            let mut tasks = self.tasks.write();
            shard_ids
                .into_iter()
                .filter_map(|shard_id| tasks.remove(&shard_id))
                .map(ShardCleanTask::abort)
                .collect::<Vec<_>>()
        };

        // Await all tasks to finish
        for handle in handles {
            if let Err(err) = handle.await {
                log::error!("Failed to join shard clean task: {err}");
            }
        }
    }

    /// List all shards we have any status for
    ///
    /// Only includes shards we've triggered cleaning for. On restart, or when invalidating shards,
    /// items are removed from the list.
    pub fn statuses(&self) -> AHashMap<ShardId, ShardCleanStatus> {
        self.tasks
            .read()
            .iter()
            .map(|(shard_id, task)| (*shard_id, task.status()))
            .collect()
    }
}

/// A background task for cleaning a shard
///
/// The task will delete points that don't belong in the shard according to the hash ring. This is
/// used in context of resharding, where points are transferred to different shards.
pub(super) struct ShardCleanTask {
    /// Handle of the clean task
    handle: JoinHandle<()>,
    /// Watch channel with current status of the task
    status: Receiver<ShardCleanStatus>,
    /// Cancellation token drop guard, cancels the task if this is dropped
    cancel: DropGuard,
    /// Who started the task
    mode: CleanMode,
}

impl ShardCleanTask {
    /// Create a new shard clean task and immediately execute it
    pub fn new(shards_holder: &SharedShardHolder, shard_id: ShardId, mode: CleanMode) -> Self {
        let (sender, receiver) = tokio::sync::watch::channel(ShardCleanStatus::Started);
        let shard_holder = shards_holder.downgrade();
        let cancel = CancellationToken::default();

        let clean = clean_task(shard_holder, shard_id, mode, sender.clone());
        let task = tokio::task::spawn(Self::task(clean, shard_id, sender, cancel.clone()));

        ShardCleanTask {
            handle: task,
            status: receiver,
            cancel: cancel.drop_guard(),
            mode,
        }
    }

    /// Current status of the task
    ///
    /// A task that ended without reporting how counts as failed, so it is never joined again and a
    /// new clean replaces it. The task reports a panic itself, this is only a safety net.
    fn status(&self) -> ShardCleanStatus {
        // Check before reading the status: a task that finished has sent its final status, a task
        // that finishes after the read may have sent it just now
        let finished = self.handle.is_finished();
        let status = self.status.borrow().clone();
        match status {
            ShardCleanStatus::Started | ShardCleanStatus::Progress { .. } if finished => {
                ShardCleanStatus::Failed {
                    reason: "clean task ended unexpectedly".to_string(),
                }
            }
            status @ (ShardCleanStatus::Started
            | ShardCleanStatus::Progress { .. }
            | ShardCleanStatus::Done
            | ShardCleanStatus::Cancelled
            | ShardCleanStatus::Failed { .. }) => status,
        }
    }

    pub fn is_cancelled_or_failed(&self) -> bool {
        match self.status() {
            ShardCleanStatus::Cancelled | ShardCleanStatus::Failed { .. } => true,
            ShardCleanStatus::Started
            | ShardCleanStatus::Progress { .. }
            | ShardCleanStatus::Done => false,
        }
    }

    fn is_running(&self) -> bool {
        self.status().is_running()
    }

    fn abort(self) -> JoinHandle<()> {
        // Explicitly cancel clean task
        self.cancel.disarm().cancel();
        self.handle
    }

    /// Run `clean` and report how it ended, also if it panics
    async fn task(
        clean: impl Future<Output = CollectionResult<CleanEnd>>,
        shard_id: ShardId,
        sender: Sender<ShardCleanStatus>,
        cancel: CancellationToken,
    ) {
        let clean = AssertUnwindSafe(cancel.run_until_cancelled(clean)).catch_unwind();
        let status = match clean.await {
            Err(panic) => {
                let message = common::panic::downcast_str(&panic).unwrap_or("unknown panic");
                log::error!("Background task to clean shard {shard_id} panicked: {message}");
                ShardCleanStatus::Failed {
                    reason: format!("clean task panicked: {message}"),
                }
            }
            Ok(Some(Ok(CleanEnd::Done))) => {
                log::trace!("Background task to clean shard {shard_id} is completed");
                ShardCleanStatus::Done
            }
            Ok(Some(Ok(CleanEnd::Stopped))) => {
                log::debug!(
                    "Background task to clean shard {shard_id} stopped for a transfer or resharding"
                );
                ShardCleanStatus::Cancelled
            }
            Ok(Some(Err(err))) => {
                log::error!("Background task to clean shard {shard_id} failed: {err}");
                ShardCleanStatus::Failed {
                    reason: err.to_string(),
                }
            }
            Ok(None) => {
                log::trace!("Background task to clean shard {shard_id} is cancelled");
                ShardCleanStatus::Cancelled
            }
        };

        // Ignore channel dropped error, then there's no one listening anyway
        let _ = sender.send(status);
    }
}

/// Submit a no-op operation to a local shard and wait for it to reach the segments.
///
/// The update queue is FIFO and per-shard, so when the no-op acks at
/// `WaitUntil::Segment` every operation queued before it has also been
/// applied to segments. This is used as a barrier to flush pending
/// operations before we read segment state directly (e.g. via scroll).
/// Not `Visible`: that also waits for deferred points, which the scroll reads anyway.
/// Returns `false` if the replica state rejected the barrier
async fn drain_update_queue(
    shard_holder: &WeakShardHolder,
    shard_id: ShardId,
) -> CollectionResult<bool> {
    let shard: Arc<ShardReplicaSet> = {
        let Some(shard_holder) = shard_holder.upgrade() else {
            return Err(CollectionError::not_found("Shard holder dropped"));
        };
        let shard_holder = shard_holder.read().await;
        let Some(shard) = shard_holder.get_shard(shard_id) else {
            return Err(CollectionError::not_found(format!(
                "Shard {shard_id} not found",
            )));
        };
        if !shard.is_local().await {
            return Err(CollectionError::not_found(format!(
                "Shard {shard_id} is not a local shard",
            )));
        }

        shard.clone()
    };

    drain_shard_update_queue(&shard).await
}

async fn drain_shard_update_queue(shard: &ShardReplicaSet) -> CollectionResult<bool> {
    let drain_error = |err| {
        CollectionError::service_error(format!("Failed to drain update queue before clean: {err}"))
    };

    // Use empty delete points as plunger
    let barrier = OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
        PointOperations::DeletePoints { ids: vec![] },
    ));
    let result = shard
        .update_local(barrier, WaitUntil::Segment, None, false)
        .unmeasured(reason("Internal operation"))
        .await
        .map_err(drain_error)?;
    if result.is_none() {
        return Ok(false);
    }

    // A listener replica only waits for the WAL above, the plunger waits until every queued
    // update reached the segments in any replica state
    if let Some(plunger) = shard.plunge_local_async().await.map_err(drain_error)? {
        plunger.await.map_err(|err| drain_error(err.into()))?;
    }

    Ok(true)
}

/// Why a shard is cleaned
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CleanMode {
    /// The cleanup endpoint on an unmarked shard, for example cluster manager during a resharding
    Requested,
    /// A shard marked by an aborted scale-down, with the id of the marker
    ///
    /// Stops when a transfer or a resharding of the shard key starts. Their points must not be
    /// filtered with the current hash ring. Removes the marker once the shard is clean.
    Marker(Uuid),
}

impl CleanMode {
    fn is_marker(self) -> bool {
        match self {
            CleanMode::Requested => false,
            CleanMode::Marker(_) => true,
        }
    }
}

/// How a clean task ended without error
enum CleanEnd {
    Done,
    Stopped,
}

async fn clean_task(
    weak_shard_holder: WeakShardHolder,
    shard_id: ShardId,
    mode: CleanMode,
    sender: Sender<ShardCleanStatus>,
) -> CollectionResult<CleanEnd> {
    // Do not measure the hardware usage of these deletes as clean the shard is always considered an internal operation
    // users should not be billed for.

    // Drain whatever is currently in the update queue before we start
    // scrolling. Cleanup scrolls segment storage directly and does not see
    // operations that are still pending in the queue. Without this drain,
    // pending operations that target this shard could be applied *after*
    // we have computed the set of points to delete - leaving invalid
    // points behind that this cleanup pass would never catch.
    //
    // The write hash ring must be committed before cleanup is invoked, so
    // any operation queued *after* this barrier is routed via the new
    // hash ring and will not land on this shard.
    let applied = drain_update_queue(&weak_shard_holder, shard_id).await?;
    if mode.is_marker() && !applied {
        return Ok(CleanEnd::Stopped);
    }

    let mut offset = None;
    let mut deleted_points = 0;

    let last_shard = loop {
        // Get shard
        let Some(shard_holder) = weak_shard_holder.upgrade() else {
            return Err(CollectionError::not_found("Shard holder dropped"));
        };
        // Held until the batch is in the WAL, so the ring can't change in between
        let shard_holder = shard_holder.read().await;
        let Some(shard) = shard_holder.get_shard(shard_id) else {
            return Err(CollectionError::not_found(format!(
                "Shard {shard_id} not found",
            )));
        };
        if mode.is_marker() && shard_holder.marker_clean_blocked(shard_id).await {
            return Ok(CleanEnd::Stopped);
        }
        if !shard.is_local().await {
            return Err(CollectionError::not_found(format!(
                "Shard {shard_id} is not a local shard",
            )));
        }

        // Scroll next batch of points
        let mut ids = match shard
            .local_scroll_by_id(
                offset,
                CLEAN_BATCH_SIZE + 1,
                &false.into(),
                &false.into(),
                None,
                None,
                None,
                DeferredBehavior::WithDeferred, // Include also deferred points in the cleanup task.
            )
            .unmeasured(reason("Internal operation"))
            .await
        {
            Ok(batch) => batch.into_iter().map(|entry| entry.id).collect::<Vec<_>>(),
            Err(err) => {
                return Err(CollectionError::service_error(format!(
                    "Failed to read points to delete from shard: {err}",
                )));
            }
        };

        // Update offset for next batch
        offset = (ids.len() > CLEAN_BATCH_SIZE).then(|| ids.pop().unwrap());
        deleted_points += ids.len();
        let last_batch = offset.is_none();

        // Filter list of point IDs after scrolling, delete points that don't belong in this shard
        // Checking the hash ring to determine if a point belongs in the shard is very expensive.
        // We scroll all point IDs and only filter points by the hash ring after scrolling on
        // purpose, this way we check each point ID against the hash ring only once. Naively we
        // might pass a hash ring filter into the scroll operation itself, but that will make it
        // significantly slower, because then we'll do the expensive hash ring check on every
        // point, in every segment.
        // See: <https://github.com/qdrant/qdrant/pull/6085>
        let hashring = shard_holder.hash_ring_router(shard_id).ok_or_else(|| {
            CollectionError::service_error(format!(
                "Shard {shard_id} cannot be cleaned, failed to get shard hash ring"
            ))
        })?;
        let ids: Vec<ExtendedPointId> = ids
            .into_iter()
            // TODO: run test with this inverted?
            .filter(|id| !hashring.is_in_shard(id, shard_id))
            .collect();

        // Delete points from local shard, only wait for the WAL while holding the lock
        let applied = delete_local_points(shard, ids).await?;
        // A replica in a state that rejects updates skips the delete, keep the marker
        if mode.is_marker() && !applied {
            return Ok(CleanEnd::Stopped);
        }

        let _ = sender.send(ShardCleanStatus::Progress { deleted_points });

        if last_batch {
            break shard.clone();
        }
    };

    // Wait until all deletes are visible, without holding the shard holder lock. A transfer may
    // proxy the shard meanwhile, the proxy still applies the barrier to the local shard.
    let applied = drain_shard_update_queue(&last_shard).await?;
    match mode {
        CleanMode::Requested => {}
        CleanMode::Marker(marker) => {
            if !applied {
                return Ok(CleanEnd::Stopped);
            }

            // Only remove the marker this task cleaned for, a newer one needs another clean
            let Some(shard_holder) = weak_shard_holder.upgrade() else {
                return Err(CollectionError::not_found("Shard holder dropped"));
            };
            shard_holder
                .read()
                .await
                .cleanup_markers
                .unmark(&last_shard.shard_path, marker)?;
        }
    }

    Ok(CleanEnd::Done)
}

/// Delete points from the local replica of `shard`, only wait for the WAL
///
/// Returns `false` if the replica is in a state that rejects updates and skipped the delete.
pub(super) async fn delete_local_points(
    shard: &ShardReplicaSet,
    ids: Vec<ExtendedPointId>,
) -> CollectionResult<bool> {
    let delete_operation = OperationWithClockTag::from(CollectionUpdateOperations::PointOperation(
        PointOperations::DeletePoints { ids },
    ));
    // Internal operation, users are not billed for it
    match shard
        .update_local(delete_operation, WaitUntil::Wal, None, false)
        .unmeasured(reason("Internal operation"))
        .await
    {
        Ok(result) => Ok(result.is_some()),
        Err(err) => Err(CollectionError::service_error(format!(
            "Failed to delete points from shard: {err}",
        ))),
    }
}

impl Collection {
    pub async fn cleanup_local_shard(
        &self,
        shard_id: ShardId,
        wait: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateResult> {
        // Ensure we have this local shard
        let no_pending_stray_writes = {
            let shard_holder = self.shards_holder.read().await;
            let Some(shard) = shard_holder.get_shard(shard_id) else {
                return Err(CollectionError::not_found(format!(
                    "Shard {shard_id} not found",
                )));
            };
            if !shard.is_local().await {
                return Err(CollectionError::not_found(format!(
                    "Shard {shard_id} is not a local shard",
                )));
            }
            shard.stray_points.no_pending_writes()
        };

        // A late write's stray point check deletes its points or marks the shard. A finished clean
        // task doesn't cover them, so wait for the check before reading the marker.
        let start = Instant::now();
        let stray_points_pending = match (wait, timeout) {
            (false, _) => no_pending_stray_writes.now_or_never().is_none(),
            (true, None) => {
                no_pending_stray_writes.await;
                false
            }
            (true, Some(timeout)) => tokio::time::timeout(timeout, no_pending_stray_writes)
                .await
                .is_err(),
        };
        let timeout = timeout.map(|timeout| timeout.saturating_sub(start.elapsed()));

        let marker = self.shards_holder.read().await.cleanup_marker(shard_id);
        let status = match marker {
            None => {
                self.shard_clean_tasks
                    .clean_and_await(&self.shards_holder, shard_id, wait, timeout)
                    .await?
            }
            Some(marker) => {
                self.cleanup_marked_local_shard(shard_id, marker, wait, timeout)
                    .await?
            }
        };
        let status = match status {
            UpdateStatus::Completed if stray_points_pending => UpdateStatus::Acknowledged,
            UpdateStatus::Completed
            | UpdateStatus::Acknowledged
            | UpdateStatus::WaitTimeout
            | UpdateStatus::ClockRejected => status,
        };

        Ok(UpdateResult {
            operation_id: None,
            status,
            clock_tag: None,
        })
    }

    /// Clean a shard marked by an aborted scale-down on request
    ///
    /// Cluster manager requests this while it waits for clean shards before a resharding, so a
    /// marker whose cleanup failed or never triggered doesn't block it forever. Only reports
    /// `Completed` once the marker is gone.
    async fn cleanup_marked_local_shard(
        &self,
        shard_id: ShardId,
        marker: Uuid,
        wait: bool,
        timeout: Option<Duration>,
    ) -> CollectionResult<UpdateStatus> {
        // Before this peer caught up with consensus its hash ring may be stale
        if !self.marker_cleanup.is_enabled() {
            return Ok(UpdateStatus::Acknowledged);
        }
        // The end of the transfer or resharding blocking it triggers the clean
        if self
            .shards_holder
            .read()
            .await
            .marker_clean_blocked(shard_id)
            .await
        {
            return Ok(UpdateStatus::Acknowledged);
        }

        let status = self
            .shard_clean_tasks
            .clean_marked_and_await(&self.shards_holder, shard_id, marker, wait, timeout)
            .await?;

        // A joined clean may have started before the shard was marked, or the shard was marked
        // again meanwhile
        let marked = self
            .shards_holder
            .read()
            .await
            .cleanup_marker(shard_id)
            .is_some();
        match status {
            UpdateStatus::Completed if marked => Ok(UpdateStatus::Acknowledged),
            UpdateStatus::Completed
            | UpdateStatus::Acknowledged
            | UpdateStatus::WaitTimeout
            | UpdateStatus::ClockRejected => Ok(status),
        }
    }

    /// Invalidate shard cleaning operations for the given shards
    ///
    /// Aborts any ongoing cleaning tasks and waits until all tasks are stopped.
    ///
    /// This does nothing if the given shards have no known status or do not exist.
    ///
    /// # Cancel safety
    ///
    /// This function is cancel safe. If cancelled, we may not actually await on all tasks to
    /// finish but they will always still abort in the background.
    pub async fn invalidate_clean_local_shards(
        &self,
        shard_ids: impl IntoIterator<Item = ShardId>,
    ) {
        self.shard_clean_tasks.invalidate(shard_ids).await;
    }

    pub async fn clean_local_shards_statuses(&self) -> HashMap<ShardId, ShardCleanStatusTelemetry> {
        let mut statuses: HashMap<_, _> = self
            .shard_clean_tasks
            .statuses()
            .into_iter()
            .map(|(shard_id, status)| (shard_id, ShardCleanStatusTelemetry::from(status)))
            .collect();

        // A marked shard is not clean, whatever an earlier task reported. Report it as started
        // until a cleanup removes the marker, so cluster manager doesn't take it for clean. Same
        // for a shard whose stray point check didn't delete a late write's points yet.
        let not_clean: Vec<ShardId> = {
            let shard_holder = self.shards_holder.read().await;
            let marked = shard_holder
                .marked_shards()
                .into_iter()
                .map(|(shard_id, _, _)| shard_id);
            let pending = shard_holder
                .get_shards()
                .filter(|(_, shard)| shard.stray_points.has_pending_writes())
                .map(|(shard_id, _)| shard_id);
            marked.chain(pending).collect()
        };
        for shard_id in not_clean {
            let status = statuses
                .entry(shard_id)
                .or_insert(ShardCleanStatusTelemetry::Started);
            match status {
                ShardCleanStatusTelemetry::Started
                | ShardCleanStatusTelemetry::Progress(_)
                | ShardCleanStatusTelemetry::Failed(_) => {}
                ShardCleanStatusTelemetry::Done | ShardCleanStatusTelemetry::Cancelled => {
                    *status = ShardCleanStatusTelemetry::Started;
                }
            }
        }

        statuses
    }
}

#[derive(Debug, Clone)]
pub(super) enum ShardCleanStatus {
    Started,
    Progress { deleted_points: usize },
    Done,
    Failed { reason: String },
    Cancelled,
}

impl ShardCleanStatus {
    fn is_running(&self) -> bool {
        match self {
            ShardCleanStatus::Started | ShardCleanStatus::Progress { .. } => true,
            ShardCleanStatus::Done
            | ShardCleanStatus::Cancelled
            | ShardCleanStatus::Failed { .. } => false,
        }
    }
}

impl From<ShardCleanStatus> for ShardCleanStatusTelemetry {
    fn from(status: ShardCleanStatus) -> Self {
        match status {
            ShardCleanStatus::Started => ShardCleanStatusTelemetry::Started,
            ShardCleanStatus::Progress { deleted_points } => {
                ShardCleanStatusTelemetry::Progress(ShardCleanStatusProgressTelemetry {
                    deleted_points,
                })
            }
            ShardCleanStatus::Done => ShardCleanStatusTelemetry::Done,
            ShardCleanStatus::Failed { reason } => {
                ShardCleanStatusTelemetry::Failed(ShardCleanStatusFailedTelemetry { reason })
            }
            ShardCleanStatus::Cancelled => ShardCleanStatusTelemetry::Cancelled,
        }
    }
}

#[cfg(test)]
mod invalidation_tests {
    use tokio::sync::oneshot;

    use super::*;
    use crate::config::ShardingMethod;
    use crate::shards::shard_holder::ShardHolder;

    #[tokio::test]
    async fn invalidate_clean_local_shards_replay() {
        let tasks = ShardCleanTasks::default();
        let (first, mut first_stopped) = pending_clean_task(CleanMode::Requested);
        let (unrelated, mut unrelated_stopped) = pending_clean_task(CleanMode::Requested);
        let (third, mut third_stopped) = pending_clean_task(CleanMode::Requested);
        {
            let mut entries = tasks.tasks.write();
            entries.insert(1, first);
            entries.insert(2, unrelated);
            entries.insert(3, third);
        }

        tokio::time::timeout(Duration::from_secs(5), tasks.invalidate([1, 1, 3, 99]))
            .await
            .expect("invalidating clean tasks must finish");
        tasks.invalidate([1, 3, 99]).await;

        assert_eq!(first_stopped.try_recv(), Ok(()));
        assert_eq!(third_stopped.try_recv(), Ok(()));
        assert!(matches!(
            unrelated_stopped.try_recv(),
            Err(oneshot::error::TryRecvError::Empty),
        ));
        let statuses = tasks.statuses();
        assert_eq!(statuses.len(), 1);
        assert!(matches!(statuses[&2], ShardCleanStatus::Started));

        tasks.invalidate([2]).await;
    }

    #[tokio::test]
    async fn clean_marked_waits_for_requested_clean() {
        let dir = tempfile::tempdir().unwrap();
        let holder =
            SharedShardHolder::new(ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap());
        let tasks = ShardCleanTasks::default();
        let (status_sender, status) = tokio::sync::watch::channel(ShardCleanStatus::Started);
        let cancel = CancellationToken::new();
        // A finished handle would count as a dead task, keep it running until it reports done
        let mut task_status = status.clone();
        let requested = ShardCleanTask {
            handle: tokio::spawn(async move {
                let _ = task_status.wait_for(|status| !status.is_running()).await;
            }),
            status,
            cancel: cancel.clone().drop_guard(),
            mode: CleanMode::Requested,
        };
        tasks.tasks.write().insert(1, requested);

        // Cluster manager may wait for this clean, the pass must neither cancel nor skip it
        let marker = Uuid::new_v4();
        let clean = tokio::spawn({
            let (tasks, holder) = (tasks.clone(), holder.clone());
            async move { tasks.clean_marked(&holder, 1, marker).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!clean.is_finished());
        assert!(!cancel.is_cancelled());

        // Once it ends, the pass cleans for its own marker
        status_sender.send(ShardCleanStatus::Done).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(5), clean)
            .await
            .expect("the pass must go on once the requested clean ends")
            .unwrap();
        // The shard doesn't exist here, the marker task fails
        assert!(result.is_err());
        assert_eq!(tasks.tasks.read()[&1].mode, CleanMode::Marker(marker));

        tasks.invalidate([1]).await;
    }

    #[tokio::test]
    async fn panicking_clean_task_reports_failed() {
        let panicking = std::future::ready(()).map(|()| -> CollectionResult<CleanEnd> {
            panic!("boom");
        });

        let (sender, status) = tokio::sync::watch::channel(ShardCleanStatus::Started);
        ShardCleanTask::task(panicking, 1, sender, CancellationToken::new()).await;

        match status.borrow().deref() {
            ShardCleanStatus::Failed { reason } => assert!(reason.contains("boom"), "{reason}"),
            status @ (ShardCleanStatus::Started
            | ShardCleanStatus::Progress { .. }
            | ShardCleanStatus::Done
            | ShardCleanStatus::Cancelled) => {
                panic!("a panicked clean must report failed, got {status:?}")
            }
        }
    }

    #[tokio::test]
    async fn clean_task_ended_without_status_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let holder =
            SharedShardHolder::new(ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap());
        let tasks = ShardCleanTasks::default();

        let task = ended_clean_task(CleanMode::Requested).await;
        assert!(task.is_cancelled_or_failed());
        tasks.tasks.write().insert(1, task);
        assert!(matches!(
            tasks.statuses()[&1],
            ShardCleanStatus::Failed { .. }
        ));

        // A request must start a new clean instead of joining the dead one. That one fails
        // too, because the shard doesn't exist, but it reports why.
        let err = tasks
            .clean_and_await(&holder, 1, true, Some(Duration::from_secs(5)))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not found"), "{err}");
    }

    #[tokio::test]
    async fn clean_marked_replaces_task_ended_without_status() {
        let dir = tempfile::tempdir().unwrap();
        let holder =
            SharedShardHolder::new(ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap());
        let tasks = ShardCleanTasks::default();
        let marker = Uuid::new_v4();
        let task = ended_clean_task(CleanMode::Marker(marker)).await;
        assert!(!task.is_running());
        tasks.tasks.write().insert(1, task);

        // Joining the dead task would stop the pass and leave the marker. A new clean fails
        // instead, because the shard doesn't exist.
        let err = tokio::time::timeout(
            Duration::from_secs(5),
            tasks.clean_marked(&holder, 1, marker),
        )
        .await
        .expect("the pass must not hang on a dead task")
        .unwrap_err()
        .to_string();
        assert!(err.contains("not found"), "{err}");
    }

    /// A task that ended while it still reports started, its sender is gone
    async fn ended_clean_task(mode: CleanMode) -> ShardCleanTask {
        let (sender, status) = tokio::sync::watch::channel(ShardCleanStatus::Started);
        let task = ShardCleanTask {
            handle: tokio::spawn(async move { drop(sender) }),
            status,
            cancel: CancellationToken::new().drop_guard(),
            mode,
        };
        while !task.handle.is_finished() {
            tokio::task::yield_now().await;
        }
        task
    }

    fn pending_clean_task(mode: CleanMode) -> (ShardCleanTask, oneshot::Receiver<()>) {
        let (sender, status) = tokio::sync::watch::channel(ShardCleanStatus::Started);
        let (stopped, receiver) = oneshot::channel();
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let handle = tokio::spawn(async move {
            task_cancel.cancelled().await;
            let _ = sender.send(ShardCleanStatus::Cancelled);
            stopped.send(()).unwrap();
        });
        let task = ShardCleanTask {
            handle,
            status,
            cancel: cancel.drop_guard(),
            mode,
        };

        (task, receiver)
    }
}
