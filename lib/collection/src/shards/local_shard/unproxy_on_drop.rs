use parking_lot::RwLockUpgradableReadGuard;
use segment::common::operation_error::{OperationError, OperationResult};
use shard::locked_segment::LockedSegment;
use shard::segment_holder::locked::LockedSegmentHolder;
use shard::segment_holder::{SegmentHolder, SegmentId, TmpSegmentAbsorbLimits};

/// Unproxies the segments proxied by [`SegmentHolder::proxy_all_segments`] when dropped, so an
/// early return can't leave proxy segments behind.
///
/// Call [`Self::unproxy`] on the success path to get the unproxy error. When dropped without it,
/// for example on an early return with `?`, it unproxies and can only log the error.
pub(super) struct UnproxyOnDrop<'a> {
    segments: &'a LockedSegmentHolder,
    /// `None` only while [`Self::try_unproxy_segment`] holds it, or once unproxied
    segments_lock: Option<RwLockUpgradableReadGuard<'a, SegmentHolder>>,
    /// Set by [`Self::unproxy`], which only unproxies once
    finalized: bool,
    /// Proxies not unproxied yet
    proxy_ids: Vec<SegmentId>,
    tmp_segment_id: SegmentId,
    absorb_limits: TmpSegmentAbsorbLimits,
}

impl<'a> UnproxyOnDrop<'a> {
    pub(super) fn new(
        segments: &'a LockedSegmentHolder,
        segments_lock: RwLockUpgradableReadGuard<'a, SegmentHolder>,
        proxies: &[(SegmentId, LockedSegment)],
        tmp_segment_id: SegmentId,
        absorb_limits: TmpSegmentAbsorbLimits,
    ) -> Self {
        Self {
            segments,
            segments_lock: Some(segments_lock),
            finalized: false,
            proxy_ids: proxies.iter().map(|(segment_id, _)| *segment_id).collect(),
            tmp_segment_id,
            absorb_limits,
        }
    }

    pub(super) fn segments_lock(&self) -> OperationResult<&SegmentHolder> {
        self.segments_lock
            .as_deref()
            .ok_or_else(lock_released_error)
    }

    /// Number of proxies not unproxied yet
    pub(super) fn remaining_proxies(&self) -> usize {
        self.proxy_ids.len()
    }

    /// Try to unproxy a single segment early, see [`SegmentHolder::try_unproxy_segment`].
    pub(super) fn try_unproxy_segment(&mut self, segment_id: SegmentId) -> OperationResult<()> {
        let segments_lock = self.segments_lock.take().ok_or_else(lock_released_error)?;
        // Both sides hold the lock, `Err` means the segment stays proxied
        let result = SegmentHolder::try_unproxy_segment(self.segments, segments_lock, segment_id);
        if result.is_ok() {
            self.proxy_ids.retain(|proxy_id| *proxy_id != segment_id);
        }
        let (Ok(segments_lock) | Err(segments_lock)) = result;
        self.segments_lock = Some(segments_lock);
        Ok(())
    }

    pub(super) fn unproxy(&mut self) -> OperationResult<()> {
        if self.finalized {
            return Ok(());
        }
        self.finalized = true;

        let segments_lock = self.segments_lock.take().ok_or_else(lock_released_error)?;
        log::trace!("Unproxying all shard segments");
        SegmentHolder::unproxy_all_segments(
            self.segments,
            segments_lock,
            &self.proxy_ids,
            self.tmp_segment_id,
            self.absorb_limits,
        )
    }
}

impl Drop for UnproxyOnDrop<'_> {
    fn drop(&mut self) {
        if let Err(err) = self.unproxy() {
            log::error!(
                "Failed to unproxy shard segments, proxy segments {:?} may be left behind: {err}",
                self.proxy_ids,
            );
        }
    }
}

/// The segments lock is only missing after a panic in [`UnproxyOnDrop::try_unproxy_segment`] or
/// once unproxied
fn lock_released_error() -> OperationError {
    OperationError::service_error("segments lock of proxied shard segments is already released")
}
