use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ahash::AHashMap;

use super::{PointOffset, PointerUpdates};
use crate::Result;
use crate::error::BlobstoreError;

/// Pending updates captured for a flush, see [`super::Tracker::capture_pending`].
///
/// Flushes are serialized by the segment holder, so a tracker never has two captures alive at
/// once. Overlapping captures would corrupt values: a later capture still holds the updates of an
/// earlier one, so writing both frees old pointers twice (their blocks may be reused in between)
/// and frees the pointer the earlier one wrote. Written in reverse order, the earlier one reverts
/// the pointers of the later one.
///
/// We don't handle that, but detect it: a capture taken while another one is alive is not
/// exclusive, and [`super::Tracker::write_pending`] refuses to write it.
#[derive(Debug)]
pub(crate) struct PendingCapture {
    updates: AHashMap<PointOffset, PointerUpdates>,
    exclusive: Exclusivity,
    _guard: LiveCaptureGuard,
}

/// Whether a capture was taken while no other capture of the same tracker was alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exclusivity {
    Exclusive,
    Overlapping,
}

impl PendingCapture {
    /// Capture the given updates, `live_captures` counts the captures alive for the tracker.
    pub(super) fn new(
        updates: AHashMap<PointOffset, PointerUpdates>,
        live_captures: &Arc<AtomicUsize>,
    ) -> Self {
        let previously_live = live_captures.fetch_add(1, Ordering::AcqRel);
        let exclusive = if previously_live == 0 {
            Exclusivity::Exclusive
        } else {
            Exclusivity::Overlapping
        };

        Self {
            updates,
            exclusive,
            _guard: LiveCaptureGuard(Arc::clone(live_captures)),
        }
    }

    pub(crate) fn updates(&self) -> &AHashMap<PointOffset, PointerUpdates> {
        &self.updates
    }

    pub(crate) fn exclusivity(&self) -> Exclusivity {
        self.exclusive
    }

    /// Error if this capture overlaps with another one, it must not be written then.
    pub(crate) fn check_exclusive(&self) -> Result<()> {
        match self.exclusive {
            Exclusivity::Exclusive => Ok(()),
            Exclusivity::Overlapping => Err(BlobstoreError::service_error(
                "Gridstore flusher overlaps with another one, refusing to write its pending \
                 updates to not corrupt values",
            )),
        }
    }
}

/// Counts a capture as alive until it is dropped, whether it was written or not. A flusher that
/// fails or is cancelled, or is dropped without running, drops its capture too.
#[derive(Debug)]
struct LiveCaptureGuard(Arc<AtomicUsize>);

impl Drop for LiveCaptureGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
