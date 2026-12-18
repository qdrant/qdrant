use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard};
use segment::entry::ReadSegmentEntry;
use segment::index::UniversalReadExt;
use segment::segment::read_only::ReadOnlySegment;
use shard::locked_segment::LockedSegment;

/// A handle to a single segment that can be read-locked to yield a [`ReadSegmentEntry`].
///
/// Abstracting over the handle (rather than the segment type) keeps the read path monomorphic for
/// homogeneous callers — a read-only follower's handle is the concrete
/// `Arc<RwLock<ReadOnlySegment<S>>>` — while the read-write shard, whose holder is intrinsically
/// heterogeneous (`Segment` and `ProxySegment` coexist during optimization), uses the
/// [`LockedSegment`] enum. Dynamic dispatch is confined to the `LockedSegment` impl, mirroring the
/// pre-existing [`LockedSegment::get_read`].
///
/// `Send + Sync` so a snapshot of handles can be shared across the shard's search thread pool and
/// read in parallel (see [`EdgeReadView::par_map_segments`]). Both concrete handles —
/// `Arc<RwLock<ReadOnlySegment<S>>>` and [`LockedSegment`] — already satisfy this.
///
/// [`EdgeReadView::par_map_segments`]: crate::read_view::EdgeReadView::par_map_segments
pub trait ReadSegmentHandle: Send + Sync {
    type Segment: ReadSegmentEntry + ?Sized;

    /// Acquire a read guard. One guard is held for the whole per-segment operation, so reads that
    /// call several methods on the same segment observe a consistent state.
    fn read_segment(&self) -> RwLockReadGuard<'_, Self::Segment>;

    /// [`Self::Segment`] when other threads may read it too, see [`Self::shared`].
    type SharedSegment: ReadSegmentEntry + Sync + ?Sized;

    /// `segment`, read-locked by the caller, as a reference other threads may read from, so the
    /// independent sub-tasks of one per-segment operation (e.g. the vector groups of a batch
    /// search) run in parallel under the caller's single guard. `None` when the segment type
    /// cannot be shared across threads: the caller runs those sub-tasks one after the other.
    fn shared(segment: &Self::Segment) -> Option<&Self::SharedSegment>;

    /// Owned handle for the retrieval / version-dedup path ([`retrieve_over`]).
    ///
    /// [`retrieve_over`]: shard::retrieve::retrieve_blocking::retrieve_over
    fn segment_arc(&self) -> Arc<RwLock<Self::Segment>>;
}

impl<S: UniversalReadExt + 'static> ReadSegmentHandle for Arc<RwLock<ReadOnlySegment<S>>>
where
    S::Fs: Send + Sync,
{
    type Segment = ReadOnlySegment<S>;
    type SharedSegment = ReadOnlySegment<S>;

    fn read_segment(&self) -> RwLockReadGuard<'_, ReadOnlySegment<S>> {
        self.read()
    }

    fn shared(segment: &ReadOnlySegment<S>) -> Option<&ReadOnlySegment<S>> {
        Some(segment)
    }

    fn segment_arc(&self) -> Arc<RwLock<ReadOnlySegment<S>>> {
        self.clone()
    }
}

impl ReadSegmentHandle for LockedSegment {
    type Segment = dyn ReadSegmentEntry;
    type SharedSegment = dyn ReadSegmentEntry + Sync;

    fn read_segment(&self) -> RwLockReadGuard<'_, dyn ReadSegmentEntry> {
        self.get_read().read()
    }

    fn shared(_segment: &Self::Segment) -> Option<&Self::SharedSegment> {
        // A type-erased segment of the read-write shard is not known to be `Sync`.
        None
    }

    fn segment_arc(&self) -> Arc<RwLock<dyn ReadSegmentEntry>> {
        self.get_read_arc()
    }
}
