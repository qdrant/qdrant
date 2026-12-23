//! Reading all segments of a shard in parallel without missing a point that moves meanwhile.
//!
//! An update moves a point out of a non-appendable segment by writing it to an appendable one and
//! deleting it from the first, all under the write lock of the first. A read of the appendable
//! segment from before the move and a read of the other from after it both miss the point.
//!
//! So the appendable segments are read once the reads of all non-appendable ones hold their lock:
//! a move is then either over, and the appendable segment has the point, or it waits for the read
//! that still finds the point in its old segment. Nothing waits for a read to finish.

use std::convert::Infallible;

use shard::segment_holder::SegmentHolder;
use tokio::sync::mpsc;

use super::holders::segment_holder::LockedSegment;

/// Held by a segment read until it has the lock of its segment: drop it right after locking.
///
/// A read that fails or is aborted drops it too, so nothing waits for it forever.
#[must_use = "dropping it tells that the segment is locked"]
#[derive(Default)]
pub(crate) struct LockPending {
    /// Closes the channel once all are dropped. `None` if no other read waits for this one.
    _waited_for: Option<mpsc::Sender<Infallible>>,
}

/// Segments of a shard to read in parallel, see the [module](self).
pub(crate) struct SegmentReads {
    non_appendable: Vec<LockedSegment>,
    appendable: Vec<LockedSegment>,
}

impl SegmentReads {
    /// Lists the segments, for the holder not to stay locked during the reads.
    pub fn new(holder: &SegmentHolder) -> Self {
        let (non_appendable, appendable) = holder.split_segments();
        Self {
            non_appendable,
            appendable,
        }
    }

    /// Calls `spawn` for each segment, the non-appendable ones first, and returns the spawned
    /// reads in this order.
    pub async fn spawn<T>(self, mut spawn: impl FnMut(LockedSegment, LockPending) -> T) -> Vec<T> {
        let Self {
            non_appendable,
            appendable,
        } = self;
        let mut reads = Vec::with_capacity(non_appendable.len() + appendable.len());

        let (sender, mut all_locked) = mpsc::channel(1);
        for segment in non_appendable {
            let pending = LockPending {
                _waited_for: Some(sender.clone()),
            };
            reads.push(spawn(segment, pending));
        }
        drop(sender);

        if !appendable.is_empty() {
            // Nothing is ever sent: this returns when the last sender is dropped
            let None = all_locked.recv().await;
        }
        for segment in appendable {
            reads.push(spawn(segment, LockPending::default()));
        }
        reads
    }
}
