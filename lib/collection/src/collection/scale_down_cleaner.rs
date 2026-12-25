//! Cleanup of local shards marked by an aborted scale-down.
//!
//! The abort only writes a marker per local receiver shard. Events that may make a marked shard
//! cleanable call [`Collection::trigger_marker_cleanup`]: the end of a transfer or resharding, a
//! replica state change, a restored shard snapshot, catching up with consensus on startup. A
//! trigger starts a short task that cleans the marked shards one at a time and then ends.
//!
//! A shard that can't be cleaned yet keeps its marker until the next event, and is reported as not
//! clean. Nothing retries on a timer: a cleanup request through the API (cluster manager, before
//! it starts a resharding) cleans a marked shard too.
//!
//! A write routed with the hash ring of the aborted scale-down can still reach a receiver after
//! its cleanup: from a peer that applies the abort later, or from a request in flight. Points that
//! a local write inserts outside the shard's hash ring are deleted right after it, or the shard is
//! marked again if it can't be cleaned now, see [`StrayPointCheck`]. A snapshot taken before they
//! are deleted carries a marker, see
//! [`StrayPointsTracker`](crate::shards::replica_set::stray_points_tracker::StrayPointsTracker).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use cancel::CancellationToken;
use segment::types::PointIdType;
use tokio::runtime::Handle;

use super::Collection;
use super::clean::{ShardCleanTasks, delete_local_points};
use crate::hash_ring::HashRingRouter;
use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::PointOperations;
use crate::shards::replica_set::stray_points_tracker::PendingStrayWrite;
use crate::shards::shard::ShardId;
use crate::shards::shard_holder::{ShardHolder, WeakShardHolder};

/// Runs marker cleanup passes, at most one at a time per collection
#[derive(Default)]
pub(super) struct MarkerCleanup {
    /// Set once this peer caught up with consensus
    ///
    /// Before that the hash ring may be stale, cleaning with it could delete points that a later
    /// resharding moved into the shard.
    enabled: AtomicBool,
    pass: parking_lot::Mutex<PassState>,
    /// Cancelled when the collection stops, a running pass ends and no new one starts
    stop: CancellationToken,
}

#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
enum PassState {
    #[default]
    Idle,
    Running,
    /// Triggered while running, run another pass after this one
    RunAgain,
}

impl MarkerCleanup {
    pub(super) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Whether the caller must start a pass
    fn request_pass(&self) -> bool {
        let mut pass = self.pass.lock();
        match *pass {
            PassState::Idle => {
                *pass = PassState::Running;
                true
            }
            PassState::Running | PassState::RunAgain => {
                *pass = PassState::RunAgain;
                false
            }
        }
    }

    #[cfg(feature = "testing")]
    fn is_running(&self) -> bool {
        match *self.pass.lock() {
            PassState::Idle => false,
            PassState::Running | PassState::RunAgain => true,
        }
    }

    /// Whether the pass that just finished must run again
    fn finish_pass(&self) -> bool {
        let mut pass = self.pass.lock();
        match *pass {
            PassState::RunAgain => {
                *pass = PassState::Running;
                true
            }
            PassState::Running | PassState::Idle => {
                *pass = PassState::Idle;
                false
            }
        }
    }
}

/// Owns the marker cleanup of a collection, stops its passes when dropped
///
/// A pass holds the shard holder and the clean tasks while it runs, they must not outlive the
/// collection.
#[derive(Default)]
pub(super) struct MarkerCleanupOwner(Arc<MarkerCleanup>);

impl MarkerCleanupOwner {
    pub(super) fn is_enabled(&self) -> bool {
        self.0.is_enabled()
    }

    /// End a running pass and start no new one
    pub(super) fn stop(&self) {
        self.0.stop.cancel();
    }
}

impl Drop for MarkerCleanupOwner {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Resets the pass state if a pass panics, so later triggers still start one
struct PassGuard(Arc<MarkerCleanup>);

impl Drop for PassGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            *self.0.pass.lock() = PassState::Idle;
        }
    }
}

/// Starts marker cleanup passes of one collection, can outlive a borrow of the collection
#[derive(Clone)]
pub(super) struct MarkerCleanupTrigger {
    collection_id: String,
    weak_shard_holder: WeakShardHolder,
    clean_tasks: ShardCleanTasks,
    cleanup: Arc<MarkerCleanup>,
    runtime: Handle,
}

impl MarkerCleanupTrigger {
    /// See [`Collection::trigger_marker_cleanup`]
    pub(super) fn trigger(&self) {
        if self.cleanup.stop.is_cancelled()
            || !self.cleanup.is_enabled()
            || !self.cleanup.request_pass()
        {
            return;
        }

        self.runtime.spawn(run(
            self.collection_id.clone(),
            self.weak_shard_holder.clone(),
            self.clean_tasks.clone(),
            self.cleanup.clone(),
        ));
    }
}

impl Collection {
    /// Allow cleaning marked shards, and clean the ones marked now
    ///
    /// Call once this peer has caught up with consensus. A stale hash ring would make the cleanup
    /// delete points that a later resharding moved into the shard.
    pub fn enable_marker_cleanup(&self) {
        self.marker_cleanup.0.enabled.store(true, Ordering::Release);
        self.trigger_marker_cleanup();
    }

    /// Clean marked shards that can be cleaned now, in the background
    ///
    /// Call after an event that may make a marked shard cleanable. Cheap and never blocks, so it
    /// can be called on the consensus thread and under the shard holder lock. Does nothing before
    /// [`Self::enable_marker_cleanup`].
    pub fn trigger_marker_cleanup(&self) {
        self.marker_cleanup_trigger().trigger();
    }

    /// Whether a marker cleanup pass is running or about to run
    #[cfg(feature = "testing")]
    pub fn is_marker_cleanup_running(&self) -> bool {
        self.marker_cleanup.0.is_running()
    }

    pub(super) fn marker_cleanup_trigger(&self) -> MarkerCleanupTrigger {
        MarkerCleanupTrigger {
            collection_id: self.id.clone(),
            weak_shard_holder: self.shards_holder.downgrade(),
            clean_tasks: self.shard_clean_tasks.clone(),
            cleanup: self.marker_cleanup.0.clone(),
            runtime: self.update_runtime.clone(),
        }
    }

    /// Check to run once `operation` was applied to shard `shard_id`, `None` if none is needed
    ///
    /// Call it under the shard holder lock taken for the write, so a write that leaves no point
    /// outside the hash ring doesn't take the lock again.
    pub(super) fn stray_point_check(
        &self,
        shard_holder: &ShardHolder,
        shard_id: ShardId,
        operation: &CollectionUpdateOperations,
        routed_by: RoutedBy,
    ) -> Option<StrayPointCheck> {
        let point_ids = inserted_point_ids(operation)?;
        let (point_ids, counted): (Vec<_>, _) =
            match (shard_holder.hash_ring_router(shard_id)?, routed_by) {
                // A resharding that ends before the write is applied can leave points outside
                // the ring. It ends with its old or its new ring, so a point that both route to
                // the shard stays in it.
                //
                // Not counted for snapshots: during a resharding the shard holds such points
                // anyway, whether a write runs or not. Its end cleans or marks the shard.
                (
                    HashRingRouter::Resharding { old, new },
                    RoutedBy::ThisPeer | RoutedBy::OtherPeer,
                ) => {
                    let point_ids = point_ids
                        .into_iter()
                        .filter(|point_id| {
                            old.get(point_id) != Some(&shard_id)
                                || new.get(point_id) != Some(&shard_id)
                        })
                        .collect();
                    (point_ids, CountForSnapshot::No)
                }

                // Routed with this ring, every point is in the shard
                (HashRingRouter::Single(_), RoutedBy::ThisPeer) => return None,

                // The ring only leaves single mode for a resharding, which routes every point of
                // the shard to it still
                (ring @ HashRingRouter::Single(_), RoutedBy::OtherPeer) => {
                    let point_ids = point_ids
                        .into_iter()
                        .filter(|point_id| !ring.is_in_shard(point_id, shard_id))
                        .collect();
                    (point_ids, CountForSnapshot::Yes)
                }
            };
        if point_ids.is_empty() {
            return None;
        }

        // Counted before the write, so a snapshot that archives its points sees it
        let pending = match counted {
            CountForSnapshot::Yes => {
                Some(shard_holder.get_shard(shard_id)?.stray_points.begin_write())
            }
            CountForSnapshot::No => None,
        };

        Some(StrayPointCheck {
            trigger: self.marker_cleanup_trigger(),
            shard_id,
            point_ids,
            pending,
        })
    }

    /// Count a write that may insert stray points into shard `shard_id`, until the result is
    /// dropped
    #[cfg(feature = "testing")]
    pub async fn hold_pending_stray_write(&self, shard_id: ShardId) -> Option<impl Sized> {
        let shard_holder = self.shards_holder.read().await;
        let replica_set = shard_holder.get_shard(shard_id)?;
        Some(replica_set.stray_points.begin_write())
    }

    /// Whether a write that may insert stray points into shard `shard_id` is still pending
    #[cfg(feature = "testing")]
    pub async fn has_pending_stray_writes(&self, shard_id: ShardId) -> bool {
        let shard_holder = self.shards_holder.read().await;
        shard_holder
            .get_shard(shard_id)
            .is_some_and(|replica_set| replica_set.stray_points.has_pending_writes())
    }
}

/// Whether a snapshot must see a write's stray points, see [`Collection::stray_point_check`]
#[derive(Clone, Copy, Debug)]
enum CountForSnapshot {
    Yes,
    No,
}

/// Who routed a write to a shard
#[derive(Clone, Copy, Debug)]
pub(super) enum RoutedBy {
    /// This peer, with the hash ring of its shard holder
    ThisPeer,
    /// Another peer, which may still use an older hash ring
    OtherPeer,
}

/// Deletes points that a write inserted outside the hash ring of a local shard
///
/// Run it after the write was queued, so the delete is applied after it. If the shard can't be
/// cleaned now, it marks the shard instead: the cleanup it triggers drains the update queue first,
/// so it sees these points.
pub(super) struct StrayPointCheck {
    trigger: MarkerCleanupTrigger,
    shard_id: ShardId,
    point_ids: Vec<PointIdType>,
    /// `None` during a resharding, see [`Collection::stray_point_check`]
    pending: Option<PendingStrayWrite>,
}

impl StrayPointCheck {
    /// Run the check in the background, so the reply to the write doesn't wait for it
    ///
    /// The delete waits for the shard's update lock, which a filter operation holds while it drains
    /// the update queue.
    pub(super) fn spawn(self) {
        let runtime = self.trigger.runtime.clone();
        runtime.spawn(self.run());
    }

    async fn run(self) {
        let Self {
            trigger,
            shard_id,
            point_ids,
            // Dropped on return, once the delete is in the WAL or the shard is marked
            pending: _pending,
        } = self;

        let Some(shard_holder) = trigger.weak_shard_holder.upgrade() else {
            return;
        };

        {
            // Held until the delete is in the WAL, so the ring can't change in between
            let shard_holder = shard_holder.read().await;

            // During a resharding points are in both rings, its end cleans the shards
            let ring = match shard_holder.hash_ring_router(shard_id) {
                Some(ring @ HashRingRouter::Single(_)) => ring,
                Some(HashRingRouter::Resharding { .. }) | None => return,
            };
            let stray = point_ids
                .into_iter()
                .filter(|point_id| !ring.is_in_shard(point_id, shard_id))
                .collect::<Vec<_>>();
            let Some(&first_stray) = stray.first() else {
                return;
            };

            let Some(replica_set) = shard_holder.get_shard(shard_id) else {
                return;
            };
            if !replica_set.holds_local_data().await {
                return;
            }

            // Delete them now if a cleanup could, instead of marking and scanning the whole shard
            if trigger.cleanup.is_enabled() && !shard_holder.marker_clean_blocked(shard_id).await {
                match delete_local_points(replica_set, stray).await {
                    Ok(true) => {
                        log::debug!(
                            "Deleted points written to shard {shard_id} of collection {} outside \
                             its hash ring",
                            trigger.collection_id,
                        );
                        return;
                    }
                    // The replica rejects updates, mark it instead
                    Ok(false) => {}
                    Err(err) => log::warn!(
                        "Failed to delete points written to shard {shard_id} outside its hash \
                         ring, marking it for cleanup: {err}",
                    ),
                }
            }

            log::warn!(
                "Point {first_stray} was written to shard {shard_id} of collection {}, outside its \
                 hash ring, marking the shard for cleanup",
                trigger.collection_id,
            );
            if let Err(err) = shard_holder.cleanup_markers.mark(replica_set) {
                log::warn!("Failed to mark shard {shard_id} for cleanup: {err}");
                return;
            }
        }

        trigger.trigger();
    }
}

/// Points an operation may insert, `None` if it inserts none
///
/// A transfer target holding a source's stray points is marked by the transfer itself.
fn inserted_point_ids(operation: &CollectionUpdateOperations) -> Option<Vec<PointIdType>> {
    match operation {
        CollectionUpdateOperations::PointOperation(op) => match op {
            PointOperations::UpsertPoints(_)
            | PointOperations::UpsertPointsConditional(_)
            | PointOperations::UpsertPointsRaw(_) => op.point_ids(),
            PointOperations::DeletePoints { .. }
            | PointOperations::DeletePointsByFilter(_)
            | PointOperations::SyncPoints(_)
            | PointOperations::SyncPointsRaw(_) => None,
        },
        CollectionUpdateOperations::VectorOperation(_)
        | CollectionUpdateOperations::PayloadOperation(_)
        | CollectionUpdateOperations::FieldIndexOperation(_)
        | CollectionUpdateOperations::VectorNameOperation(_) => None,
        #[cfg(feature = "staging")]
        CollectionUpdateOperations::StagingOperation(_) => None,
    }
}

async fn run(
    collection_id: String,
    weak_shard_holder: WeakShardHolder,
    clean_tasks: ShardCleanTasks,
    marker_cleanup: Arc<MarkerCleanup>,
) {
    let _guard = PassGuard(marker_cleanup.clone());
    let passes = async {
        loop {
            clean_marked_shards(&collection_id, &weak_shard_holder, &clean_tasks).await;
            if !marker_cleanup.finish_pass() {
                return;
            }
        }
    };
    // Dropping the pass releases the shard holder and the clean tasks, so dropping the
    // collection cancels a running clean task
    marker_cleanup.stop.run_until_cancelled(passes).await;
}

/// Clean every marked shard that can be cleaned right now, one at a time
async fn clean_marked_shards(
    collection_id: &str,
    weak_shard_holder: &WeakShardHolder,
    clean_tasks: &ShardCleanTasks,
) {
    let Some(shard_holder) = weak_shard_holder.upgrade() else {
        return;
    };

    let marked = shard_holder.read().await.marked_shards();
    for (shard_id, shard_path, marker) in marked {
        {
            let shard_holder = shard_holder.read().await;
            // The replica was removed from this peer, its marker is meaningless now
            let has_replica = match shard_holder.get_shard(shard_id) {
                Some(shard) => shard.holds_local_data().await || shard.is_dummy().await,
                None => false,
            };
            if !has_replica {
                if let Err(err) = shard_holder.cleanup_markers.unmark(&shard_path, marker) {
                    log::warn!("Failed to remove cleanup marker of shard {shard_id}: {err}");
                }
                continue;
            }
            // The event that unblocks it triggers another pass
            if shard_holder.marker_clean_blocked(shard_id).await {
                continue;
            }
        }

        log::info!(
            "Cleaning shard {shard_id} of collection {collection_id} after an aborted scale-down"
        );
        match clean_tasks
            .clean_marked(&shard_holder, shard_id, marker)
            .await
        {
            Ok(true) => log::info!(
                "Cleaned shard {shard_id} of collection {collection_id} after an aborted scale-down",
            ),
            // A transfer or resharding started, its end triggers another pass
            Ok(false) => {}
            Err(err) => log::warn!(
                "Failed to clean shard {shard_id} of collection {collection_id}, it stays marked \
                 until the next trigger or cleanup request: {err}",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pass_state() {
        let cleanup = MarkerCleanup::default();

        // First trigger starts a pass, the pass ends without another trigger
        assert!(cleanup.request_pass());
        assert!(!cleanup.finish_pass());
        assert_eq!(*cleanup.pass.lock(), PassState::Idle);

        // Triggers while running coalesce into one more pass
        assert!(cleanup.request_pass());
        assert!(!cleanup.request_pass());
        assert!(!cleanup.request_pass());
        assert!(cleanup.finish_pass());
        assert!(!cleanup.finish_pass());
        assert_eq!(*cleanup.pass.lock(), PassState::Idle);
    }
}
