use std::sync::Arc;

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
/// We don't handle that, but detect it: a capture can't be taken while another one is alive.
#[derive(Debug)]
pub(crate) struct PendingCapture {
    updates: AHashMap<PointOffset, PointerUpdates>,
    /// Counts this capture as alive until it is dropped, whether it was written or not. A flusher
    /// that fails or is cancelled, or is dropped without running, drops its capture too.
    _live: Arc<()>,
}

impl PendingCapture {
    /// Capture the given updates. Every live capture of the tracker holds a clone of `live`.
    ///
    /// # Errors
    ///
    /// If another capture of the tracker is alive.
    pub(super) fn new(
        updates: &AHashMap<PointOffset, PointerUpdates>,
        live: &Arc<()>,
    ) -> Result<Self> {
        // Clone before counting, so of two racing captures at most one succeeds. The tracker holds
        // the other reference
        let live = Arc::clone(live);
        if Arc::strong_count(&live) > 2 {
            return Err(BlobstoreError::service_error(
                "Gridstore flusher overlaps with another one, refusing to write its pending \
                 updates to not corrupt values",
            ));
        }

        Ok(Self {
            updates: updates.clone(),
            _live: live,
        })
    }

    pub(crate) fn updates(&self) -> &AHashMap<PointOffset, PointerUpdates> {
        &self.updates
    }
}
