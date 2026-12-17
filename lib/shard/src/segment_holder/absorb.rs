use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::reason::reason;
use common::types::DeferredBehavior;
use parking_lot::RwLock;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::named_vectors::NamedVectors;
use segment::entry::{ReadSegmentEntry as _, SegmentEntry as _, StorageSegmentEntry as _};
use segment::id_tracker::IdTrackerRead as _;
use segment::pending_changes::try_list_pending_changes_log_files;
use segment::segment::Segment;
use segment::types::{RawPayload, WithVector};

use crate::locked_segment::LockedSegment;
use crate::segment_holder::{SegmentHolder, SegmentId};

const BYTES_IN_KB: usize = 1024;

/// When the points of a temp segment are moved into another appendable segment, see
/// [`SegmentHolder::release_tmp_segment`].
#[derive(Copy, Clone, Debug)]
pub struct TmpSegmentAbsorbLimits {
    /// Most points to move. `0` never moves points.
    pub max_points: usize,
    /// Indexing threshold of the collection. Points are not moved into a segment if any of its
    /// vector storages would reach it, so the move doesn't trigger the indexing optimizer.
    pub indexing_threshold_kb: usize,
}

impl TmpSegmentAbsorbLimits {
    /// Never move points, always keep a non-empty temp segment.
    pub const DISABLED: Self = Self {
        max_points: 0,
        indexing_threshold_kb: 0,
    };
}

impl SegmentHolder {
    /// Release a temp segment that took the writes while other segments were proxied.
    ///
    /// If it fits within `absorb_limits`, its points are moved into another appendable segment
    /// and the temp segment is removed, see [`Self::absorb_tmp_segment`]. Otherwise it is kept
    /// if it isn't empty, and removed if it is, see [`Self::remove_segment_if_not_needed`].
    ///
    /// Must be called while updates are blocked.
    pub(crate) fn release_tmp_segment(
        &mut self,
        tmp_segment_id: SegmentId,
        absorb_limits: TmpSegmentAbsorbLimits,
    ) {
        let absorbed = self
            .absorb_tmp_segment(tmp_segment_id, absorb_limits)
            .unwrap_or_else(|err| {
                log::warn!("Failed to move points of temporary segment, keeping it: {err}");
                false
            });

        if !absorbed {
            self.remove_segment_if_not_needed(tmp_segment_id);
        }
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
    /// The target is the smallest other appendable segment that has a compatible config and no
    /// deferred points, and that stays below the following after the move:
    ///
    /// - The indexing threshold, in every vector storage. Otherwise the move would make the
    ///   indexing optimizer rewrite the target.
    /// - Its deferred threshold, counting a new internal ID for every moved point. Otherwise
    ///   points that are visible in the temp segment would become deferred, and hidden from
    ///   search until the target is optimized.
    ///
    /// Returns `false` and leaves the temp segment in the holder if it holds no points, more than
    /// `limits.max_points` points or deferred points, if it is proxied itself, if points moved
    /// out of it are not flushed yet, or if there is no target.
    ///
    /// Must be called while updates are blocked. The temp segment is flushed before any point is
    /// written to the target, the target is flushed before the temp segment is removed, and the
    /// temp segment's files are deleted after a later flush, see [`Self::register_segment_drop`].
    /// So the moved points are persisted in one of them at all times, also if the target's flush
    /// is cut short between its ID tracker mappings and its point versions.
    fn absorb_tmp_segment(
        &mut self,
        tmp_segment_id: SegmentId,
        limits: TmpSegmentAbsorbLimits,
    ) -> OperationResult<bool> {
        let _scope = ambient::unmeasured_guard(reason(
            "Moving points of a temp segment is an internal operation, not part of any request",
        ));

        let Some(LockedSegment::Original(tmp_segment)) = self.get(tmp_segment_id).cloned() else {
            return Ok(false);
        };

        let tmp_read = tmp_segment.read();
        let point_count = tmp_read.available_point_count();
        if point_count == 0 || point_count > limits.max_points || tmp_read.has_deferred_points() {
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

        let Some(target_segment) = self.absorb_target(tmp_segment_id, &tmp_read, limits) else {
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

        // Persist the temp segment completely, point versions included, before touching the
        // target. The old copies of points moved into it are already deleted in their source
        // segments, which may be the target itself. The target's flush below writes its ID
        // tracker mappings before the point versions, and load drops a mapping without a
        // version. A crash in between would lose the points from both segments, and WAL replay
        // can't bring them back if their only later operations are partial updates. With the
        // temp segment flushed, its files still hold the points until they are deleted, which is
        // only after the target is flushed.
        self.with_flush_serialized(|| tmp_read.flush(true))?;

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

        // The target may have been proxied until just now, by the snapshot or the failed
        // optimization that created the temp segment. Its pending changes log then still holds
        // the deletes of the points moved copy-on-write into the temp segment, and a restart
        // replays the log into the target. The points are back in the target at the same versions,
        // so the replay would delete them again, and once the temp segment is gone, they would be
        // lost. The flush above made every change in the log durable in the target, so remove the
        // log now. Its removal scheduled after the next flush then finds nothing to do. If the
        // logs can't be listed, fail, which keeps the temp segment.
        let target_path = target_segment.read().segment_path.clone();
        for log_path in try_list_pending_changes_log_files(&target_path)? {
            fs_err::remove_file(&log_path)?;
        }

        // Copy-on-write moves into the temp segment made their source segments depend on it.
        // Its points are durable in the target now, so those dependencies are satisfied. Left in
        // place until the next flush, they make the source count as full in
        // `has_appendable_segment_with_capacity`, and the next update creates a new appendable
        // segment: the extra segment this absorb is meant to avoid.
        self.flush_dependency
            .lock()
            .retain(|_, depends_on, _| *depends_on != tmp_segment_id);

        let ack_pin = tmp_read.persistent_version();

        drop(tmp_read);
        drop(tmp_segment);

        // Its points are durable in the target, so its files can go after the next flush. That
        // runs outside the holder lock and waits for readers still using the segment, instead of
        // blocking updates. Until then the WAL isn't acknowledged past what the files hold, so a
        // restart replays later operations on their points, deletions in particular.
        for segment in self.remove(&[tmp_segment_id]) {
            self.register_segment_drop(0, ack_pin, segment);
        }

        // The snapshot listed the temp segment in the on-disk segment manifest. Remove it there
        // before its files are deleted, so a reader that reloads never finds a listed segment
        // without files. The points have moved either way, so a failure doesn't fail the absorb.
        if let Err(err) = self.sync_segment_manifest(None) {
            log::warn!(
                "Failed to update segment manifest after moving points of temporary segment \
                 {tmp_segment_id}: {err}",
            );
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
        tmp_segment: &Segment,
        limits: TmpSegmentAbsorbLimits,
    ) -> Option<Arc<RwLock<Segment>>> {
        self.appendable_segments
            .iter()
            // The target is flushed on its own, so it must not depend on another segment for
            // flushing: points it moved out would be persisted as gone before their copies are,
            // see `flush_all`. Moves into the temp segment are fine, the absorb brings them back.
            .filter(|&(&segment_id, _)| {
                segment_id != tmp_segment_id
                    && self
                        .flush_dependency
                        .lock()
                        .dependencies_of(&segment_id)
                        .all(|(&depends_on, _)| depends_on == tmp_segment_id)
            })
            .filter_map(|(_, segment)| match segment {
                LockedSegment::Original(segment) => Some(segment),
                LockedSegment::Proxy(_) => None,
            })
            .filter(|segment| {
                let segment = segment.read();
                segment
                    .config()
                    .check_compatible(tmp_segment.config())
                    .is_ok()
                    && !segment.has_deferred_points()
                    && Self::stays_below_thresholds(&segment, tmp_segment, limits)
            })
            .min_by_key(|segment| segment.read().available_point_count())
            .cloned()
    }

    /// Whether `target` stays below the indexing threshold and its deferred threshold after the
    /// points of `tmp_segment` are moved into it, see [`Self::absorb_tmp_segment`]
    fn stays_below_thresholds(
        target: &Segment,
        tmp_segment: &Segment,
        limits: TmpSegmentAbsorbLimits,
    ) -> bool {
        // Each moved point may take a new internal ID: a new point, or a copy of an existing
        // one with append-only mutations
        let moved_points = tmp_segment.available_point_count();
        let id_tracker = target.id_tracker.borrow();
        if let Some(deferred_internal_id) = id_tracker.deferred_internal_id()
            && id_tracker.total_point_count() + moved_points > deferred_internal_id as usize
        {
            return false;
        }
        drop(id_tracker);

        let indexing_threshold_bytes = limits.indexing_threshold_kb.saturating_mul(BYTES_IN_KB);
        let config = target.config();
        config
            .vector_data
            .keys()
            .chain(config.sparse_vector_data.keys())
            .all(|vector_name| {
                let size = |segment: &Segment| {
                    segment
                        .available_vectors_size_in_bytes(vector_name)
                        .unwrap_or(usize::MAX)
                };
                size(target).saturating_add(size(tmp_segment)) < indexing_threshold_bytes
            })
    }
}
