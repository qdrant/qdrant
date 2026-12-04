use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::reason::reason;
use common::types::DeferredBehavior;
use parking_lot::RwLock;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::named_vectors::NamedVectors;
use segment::entry::{ReadSegmentEntry as _, SegmentEntry as _, StorageSegmentEntry as _};
use segment::segment::Segment;
use segment::types::{RawPayload, SegmentConfig, WithVector};

use crate::locked_segment::LockedSegment;
use crate::segment_holder::{SegmentHolder, SegmentId};

impl SegmentHolder {
    /// Release a temp segment that took the writes while other segments were proxied.
    ///
    /// If it holds at most `absorb_max_points` points, they are moved into another appendable
    /// segment and the temp segment is removed, see [`Self::absorb_tmp_segment`]. Otherwise it
    /// is kept if it isn't empty, and removed if it is, see
    /// [`Self::remove_segment_if_not_needed`]. Pass `0` to never move points.
    ///
    /// Must be called while updates are blocked.
    pub(crate) fn release_tmp_segment(
        &mut self,
        tmp_segment_id: SegmentId,
        absorb_max_points: usize,
    ) -> OperationResult<()> {
        let absorbed = self
            .absorb_tmp_segment(tmp_segment_id, absorb_max_points)
            .unwrap_or_else(|err| {
                log::warn!("Failed to move points of temporary segment, keeping it: {err}");
                false
            });

        if !absorbed {
            self.remove_segment_if_not_needed(tmp_segment_id)?;
        }

        Ok(())
    }

    /// Move the points of a temp segment into another appendable segment, and remove the temp
    /// segment.
    ///
    /// While segments are proxied, by a snapshot or an optimization, writes go into a temp
    /// segment. Keeping it adds a segment to the shard, and the merge optimizer then rewrites
    /// existing segments to bring the segment count down again. Moving the few points it holds
    /// into an existing appendable segment avoids that.
    ///
    /// Points keep their versions. A point updated while proxied had its older copy deleted at
    /// the version of that update when the proxies propagated their changes. So it is upserted
    /// again at that version, even if the target is the segment it came from.
    ///
    /// The target is the smallest other appendable segment with a compatible config and no
    /// deferred points. Points that take the target past its deferred threshold become deferred,
    /// like any other write to it.
    ///
    /// Returns `false` and leaves the temp segment in the holder if it holds no points, more than
    /// `max_points` points or deferred points, if it is proxied itself, if points moved out of it
    /// are not flushed yet, or if there is no target.
    ///
    /// Must be called while updates are blocked. The target is flushed before the temp segment is
    /// dropped, so the moved points are persisted in one of them at all times.
    fn absorb_tmp_segment(
        &mut self,
        tmp_segment_id: SegmentId,
        max_points: usize,
    ) -> OperationResult<bool> {
        let _scope = ambient::unmeasured_guard(reason(
            "Moving points of a temp segment is an internal operation, not part of any request",
        ));

        let Some(LockedSegment::Original(tmp_segment)) = self.get(tmp_segment_id).cloned() else {
            return Ok(false);
        };

        let tmp_read = tmp_segment.read();
        let point_count = tmp_read.available_point_count();
        if point_count == 0 || point_count > max_points || tmp_read.has_deferred_points() {
            return Ok(false);
        }

        // Points moved copy-on-write out of the temp segment are durable only in the temp segment
        // until a flush persists their destination, so it can't be dropped before that
        let has_pending_moves_out = self
            .flush_dependency
            .lock()
            .dependencies_of(&tmp_segment_id)
            .next()
            .is_some();
        if has_pending_moves_out {
            return Ok(false);
        }

        let Some(target_segment) = self.absorb_target(tmp_segment_id, tmp_read.config()) else {
            return Ok(false);
        };

        // Read every point before writing any, so a failed read leaves the target untouched
        let point_ids: Vec<_> = tmp_read.iter_points().collect();
        let mut records = tmp_read.retrieve_raw(
            &point_ids,
            &WithVector::Bool(true),
            &AtomicBool::new(false),
            DeferredBehavior::WithDeferred,
        )?;

        let mut points = Vec::with_capacity(point_ids.len());
        for point_id in point_ids {
            let record = records.remove(&point_id);
            let version = tmp_read.point_version(point_id);
            let (Some(record), Some(version)) = (record, version) else {
                return Err(OperationError::service_error(format!(
                    "failed to read point {point_id} of temporary segment {tmp_segment_id}",
                )));
            };

            let payload = record
                .payload
                .as_ref()
                .map(RawPayload::decode)
                .transpose()?
                .unwrap_or_default();

            points.push((
                point_id,
                version,
                record.vectors.unwrap_or_default(),
                payload,
            ));
        }

        let mut target_write = target_segment.write();
        for (point_id, version, raw_vectors, payload) in &points {
            target_write.upsert_moved_point(
                *version,
                *point_id,
                raw_vectors,
                NamedVectors::default(),
                payload,
            )?;
        }
        drop(target_write);

        // A background flush may have captured the target's flushers and not run them yet.
        // Flushing in between would corrupt the target's storage, see `with_flush_serialized`.
        self.with_flush_serialized(|| target_segment.read().flush(true))?;

        // Copy-on-write moves into the temp segment made their source segments depend on it.
        // Its points are durable in the target now, so those dependencies are satisfied. Left in
        // place until the next flush, they make the source count as full in
        // `has_appendable_segment_with_capacity`, and the next update creates a new appendable
        // segment: the extra segment this absorb is meant to avoid.
        self.flush_dependency
            .lock()
            .retain(|_, depends_on, _| *depends_on != tmp_segment_id);

        drop(tmp_read);
        drop(tmp_segment);

        for segment in self.remove(&[tmp_segment_id]) {
            segment.drop_data()?;
        }

        log::debug!(
            "Moved {} points of temporary segment {tmp_segment_id} into another appendable segment",
            points.len(),
        );

        Ok(true)
    }

    /// The segment [`Self::absorb_tmp_segment`] moves the points of a temp segment into
    fn absorb_target(
        &self,
        tmp_segment_id: SegmentId,
        tmp_config: &SegmentConfig,
    ) -> Option<Arc<RwLock<Segment>>> {
        self.appendable_segments
            .iter()
            .filter(|&(&segment_id, _)| segment_id != tmp_segment_id)
            .filter_map(|(_, segment)| match segment {
                LockedSegment::Original(segment) => Some(segment),
                LockedSegment::Proxy(_) => None,
            })
            .filter(|segment| {
                let segment = segment.read();
                segment.config().check_compatible(tmp_config).is_ok()
                    && !segment.has_deferred_points()
            })
            .min_by_key(|segment| segment.read().available_point_count())
            .cloned()
    }
}
