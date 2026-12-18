//! Tells a snapshot of a local shard whether its archive may hold points outside the shard's hash
//! ring, so it carries a cleanup marker and the shard it is restored into gets cleaned.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::shards::shard_holder::cleanup_marker::read_marker;

/// Tracks when the local shard of a replica set may gain points outside its hash ring
///
/// A shard gains such stray points in two ways:
/// - The hash ring changes under points it holds, and the shard is marked for cleanup. For example,
///   an aborted scale-down leaves copies in the shards that stay. See [`Self::marker_written`].
/// - A write inserts them, for example a late write after an aborted scale-down. Its stray point
///   check deletes them right after the write. See [`Self::begin_write`].
#[derive(Debug, Default)]
pub struct StrayPointsTracker(Arc<Counters>);

#[derive(Debug, Default)]
struct Counters {
    /// +1 every time the shard may have gained stray points
    stray_events: AtomicU64,
    /// Writes whose stray points are not deleted yet, and not covered by a marker
    pending_stray_writes: AtomicU64,
}

impl StrayPointsTracker {
    /// Count a cleanup marker written for the shard
    ///
    /// Call it after the marker is written, under the lock that removing a marker takes, so no
    /// cleanup removes the marker before a snapshot can see it was written.
    pub fn marker_written(&self) {
        self.0.stray_events.fetch_add(1, Ordering::AcqRel);
    }

    /// Count a write that may insert stray points, until the returned guard is dropped
    ///
    /// Call it before the write. Drop the guard once the delete of its stray points is in the WAL,
    /// or the shard is marked.
    #[must_use]
    pub fn begin_write(&self) -> PendingStrayWrite {
        // Pending first, then the event: a snapshot that sees this event in its first load of
        // events also sees this write as pending, see `watch`
        self.0.pending_stray_writes.fetch_add(1, Ordering::AcqRel);
        self.0.stray_events.fetch_add(1, Ordering::AcqRel);
        PendingStrayWrite(self.0.clone())
    }

    /// Whether a write counted by [`Self::begin_write`] is still pending
    #[cfg(feature = "testing")]
    pub fn has_pending_writes(&self) -> bool {
        self.0.pending_stray_writes.load(Ordering::Acquire) > 0
    }

    /// Start watching for stray points, before a snapshot archives the shard's data
    ///
    /// `shard_path` is the shard's directory, which holds its cleanup marker.
    pub fn watch(&self, shard_path: &Path) -> StrayPointWatch {
        // Events first: an event counted after this load is caught by `may_hold_stray_points`.
        // A write counted before it is still pending here, or its stray points are deleted already.
        let events_before = self.0.stray_events.load(Ordering::Acquire);
        let pending_writes = self.0.pending_stray_writes.load(Ordering::Acquire) > 0;
        let marked = read_marker(shard_path).is_some();

        StrayPointWatch {
            counters: self.0.clone(),
            events_before,
            held_at_start: pending_writes || marked,
        }
    }
}

/// A write that may insert stray points, counted until dropped, see
/// [`StrayPointsTracker::begin_write`]
#[derive(Debug)]
pub struct PendingStrayWrite(Arc<Counters>);

impl Drop for PendingStrayWrite {
    fn drop(&mut self) {
        self.0.pending_stray_writes.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Whether a shard may have held stray points while a snapshot archived its data, see
/// [`StrayPointsTracker::watch`]
#[derive(Debug)]
pub struct StrayPointWatch {
    counters: Arc<Counters>,
    events_before: u64,
    /// The shard was marked, or a write was pending, when the snapshot started
    ///
    /// A cleanup or a stray point check may delete the points after the data is archived.
    held_at_start: bool,
}

impl StrayPointWatch {
    /// Whether the archived data may hold stray points
    ///
    /// Call it once the data is archived. Also true if the shard gained stray points while it was
    /// archived, even if they are deleted again: the archive may hold them.
    pub fn may_hold_stray_points(&self) -> bool {
        let events_now = self.counters.stray_events.load(Ordering::Acquire);
        self.held_at_start || events_now != self.events_before
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_sees_pending_write() {
        let dir = tempfile::tempdir().unwrap();
        let tracking = StrayPointsTracker::default();

        // Begun before the snapshot starts
        let write = tracking.begin_write();
        let watch = tracking.watch(dir.path());
        drop(write);
        assert!(watch.may_hold_stray_points());

        // Begun while the snapshot runs
        let watch = tracking.watch(dir.path());
        assert!(!watch.may_hold_stray_points());
        drop(tracking.begin_write());
        assert!(watch.may_hold_stray_points());

        // None since the snapshot started
        let watch = tracking.watch(dir.path());
        assert!(!watch.may_hold_stray_points());
    }
}
