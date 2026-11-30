use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::reason::reason;
use common::save_on_disk::SaveOnDisk;
use common::storage_version::StorageVersion;
use common::types::{DeferredBehavior, PointOffsetType};
use parking_lot::{RwLock, RwLockUpgradableReadGuard, RwLockWriteGuard};
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::manifest::SegmentManifest;
use segment::data_types::named_vectors::NamedVectors;
use segment::entry::{ReadSegmentEntry as _, SegmentEntry as _, StorageSegmentEntry as _};
use segment::segment::{Segment, SegmentVersion};
use segment::types::{RawPayload, SegmentConfig, WithVector};

use crate::generations::ShardGenerations;
use crate::locked_segment::LockedSegment;
use crate::payload_index_schema::PayloadIndexSchema;
use crate::proxy_segment::UnsyncedProxySegment;
use crate::segment_holder::locked::LockedSegmentHolder;
use crate::segment_holder::{SegmentHolder, SegmentId};
use crate::snapshots::snapshot_manifest::{self, SnapshotManifest};

impl SegmentHolder {
    /// Snapshot manifest of the segments, without generations.
    pub fn snapshot_manifest(&self) -> OperationResult<SnapshotManifest> {
        Ok(SnapshotManifest::new(
            ShardGenerations::default(),
            self.segment_manifests()?,
        ))
    }

    /// Manifests of the segments, by segment id.
    pub fn segment_manifests(&self) -> OperationResult<HashMap<String, SegmentManifest>> {
        let mut segments = HashMap::new();

        for (_, segment) in self.iter() {
            let segment_manifest = segment.get().read().get_segment_manifest()?;
            snapshot_manifest::add_segment(&mut segments, segment_manifest);
        }

        Ok(segments)
    }

    /// Proxy all shard segments for [`proxy_all_segments_and_apply`].
    #[allow(clippy::type_complexity)]
    pub fn proxy_all_segments<'a>(
        segments_lock: RwLockUpgradableReadGuard<'a, SegmentHolder>,
        segments_path: &Path,
        segment_config: Option<SegmentConfig>,
        payload_index_schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
        deferred_internal_id: Option<PointOffsetType>,
    ) -> OperationResult<(
        Vec<(SegmentId, LockedSegment)>,
        SegmentId,
        RwLockUpgradableReadGuard<'a, SegmentHolder>,
    )> {
        let _scope = ambient::unmeasured_guard(reason(
            "This counter will be used to measure operations on temp segment, \
             which is part of internal process and can be ignored",
        ));

        // Create temporary appendable segment to direct all proxy writes into
        let (tmp_segment, tmp_token) = segments_lock.build_tmp_segment(
            segments_path,
            segment_config,
            payload_index_schema,
            deferred_internal_id,
            false,
        )?;

        // List all segments we want to snapshot
        let segment_ids = segments_lock.segment_ids();

        // Create proxy for all segments
        let mut new_proxies = Vec::with_capacity(segment_ids.len());
        for segment_id in segment_ids {
            let segment = segments_lock.get(segment_id).unwrap();
            let proxy = UnsyncedProxySegment::new(segment.clone())?;

            // Write segment is fresh, so it has no operations
            // Operation with number 0 will be applied
            proxy.replicate_field_indexes(0, &tmp_segment)?;
            new_proxies.push((segment_id, proxy));
        }

        // Save segment version once all payload indices have been converted
        // If this ends up not being saved due to a crash, the segment will not be used
        match &tmp_segment {
            LockedSegment::Original(segment) => {
                // Register the temp segment before saving its version, so it exists in the manifest
                // before it can receive proxied writes.
                segments_lock.sync_segment_manifest(Some(tmp_token))?;
                let segment_path = &segment.read().segment_path;
                SegmentVersion::save(segment_path)?;
            }
            LockedSegment::Proxy(_) => unreachable!(),
        }

        // Replace all segments with proxies
        // We cannot fail past this point to prevent only having some segments proxified
        let mut proxies = Vec::with_capacity(new_proxies.len());
        let mut write_segments = RwLockUpgradableReadGuard::upgrade(segments_lock);
        for (segment_id, proxy) in new_proxies {
            // Some points might have been changed in the underlying segment before we upgraded the
            // `write_segments` lock, so the wrapped segment is only frozen now. Finalizing here
            // syncs `deleted_mask` from the now-immutable segment — the type-state guarantees this
            // happens exactly once and cannot be skipped.
            let proxy = proxy.finalize();

            // Replicate field indexes the second time, because optimized segments could have
            // been changed. The probability is small, though, so we can afford this operation
            // under the full collection write lock
            let op_num = proxy.version();
            if let Err(err) = proxy.replicate_field_indexes(op_num, &tmp_segment) {
                log::error!("Failed to replicate proxy segment field indexes, ignoring: {err}");
            }

            // We must keep existing segment IDs because ongoing optimizations might depend on the mapping being the same
            write_segments.replace(segment_id, proxy)?;
            let locked_proxy_segment = write_segments
                .get(segment_id)
                .cloned()
                .expect("failed to get segment from segment holder we just swapped in");
            proxies.push((segment_id, locked_proxy_segment));
        }

        // Make sure at least one appendable segment exists
        let temp_segment_id = write_segments.add_new_locked(tmp_segment);

        let segments_lock = RwLockWriteGuard::downgrade_to_upgradable(write_segments);

        Ok((proxies, temp_segment_id, segments_lock))
    }

    /// Try to unproxy a single shard segment for [`proxy_all_segments_and_apply`].
    ///
    /// # Warning
    ///
    /// If unproxying fails an error is returned with the lock and the proxy is left behind in the
    /// shard holder.
    pub fn try_unproxy_segment<'a>(
        segments: &'a LockedSegmentHolder,
        segments_lock: RwLockUpgradableReadGuard<'a, SegmentHolder>,
        segment_id: SegmentId,
    ) -> Result<
        RwLockUpgradableReadGuard<'a, SegmentHolder>,
        RwLockUpgradableReadGuard<'a, SegmentHolder>,
    > {
        if !matches!(segments_lock.get(segment_id), Some(LockedSegment::Proxy(_))) {
            log::warn!(
                "Unproxying segment {segment_id} that is not proxified, that is unexpected, skipping",
            );
            return Err(segments_lock);
        }

        // Propagate changes to wrapped segment with segment holder read lock. On failure keep the
        // proxy installed rather than unwrapping into a segment that never got the changes;
        // `unproxy_all_segments` retries the propagation for every proxy left behind.
        let (write_segments, updates_guard) =
            match SegmentHolder::unproxy_segments(segments, segments_lock, &[segment_id]) {
                Ok(unproxied) => unproxied,
                Err((segments_lock, _err)) => return Err(segments_lock),
            };

        drop(updates_guard); // Release updates lock as soon as possible

        // Downgrade write lock to read and give it back
        Ok(RwLockWriteGuard::downgrade_to_upgradable(write_segments))
    }

    /// Unproxy all shard segments for [`proxy_all_segments_and_apply`].
    ///
    /// If the temp segment holds at most `absorb_max_points` points, they are moved into another
    /// appendable segment and the temp segment is removed, see [`Self::absorb_tmp_segment`].
    /// Pass `0` to never do that.
    pub fn unproxy_all_segments(
        segments: &LockedSegmentHolder,
        segments_lock: RwLockUpgradableReadGuard<SegmentHolder>,
        proxy_ids: &[SegmentId],
        tmp_segment_id: SegmentId,
        absorb_max_points: usize,
    ) -> OperationResult<()> {
        // Propagate all changes in the proxies into their wrapped segments and put the wrapped
        // segments back into the segment holder. On failure nothing is unwrapped: every proxy
        // stays installed and keeps serving its changes, and the temp segment they write into is
        // left in place.
        let (mut write_segments, updates_guard) =
            SegmentHolder::unproxy_segments(segments, segments_lock, proxy_ids)
                .map_err(|(_segments_lock, err)| err)?;

        debug_assert!(
            write_segments.get(tmp_segment_id).is_some(),
            "temp segment must exist",
        );

        // Move the points of the temp segment into another appendable segment, so the snapshot
        // doesn't leave an extra segment behind. Updates are still blocked here, as required.
        let absorbed = write_segments
            .absorb_tmp_segment(tmp_segment_id, absorb_max_points)
            .unwrap_or_else(|err| {
                log::warn!("Failed to move points of temporary segment, keeping it: {err}");
                false
            });

        // Remove temporary appendable segment, if we don't need it anymore
        if !absorbed {
            write_segments.remove_segment_if_not_needed(tmp_segment_id)?;
        }

        drop(updates_guard); // Release updates lock as soon as possible

        Ok(())
    }

    /// Move the points of a snapshot's temp segment into another appendable segment, and remove
    /// the temp segment.
    ///
    /// While a snapshot runs, writes go into a temp segment (see [`Self::proxy_all_segments`]).
    /// Keeping it adds a segment to the shard on every snapshot taken under write load, and the
    /// merge optimizer then rewrites existing segments to bring the segment count down again.
    /// Moving the few points it holds into an existing appendable segment avoids that.
    ///
    /// Points keep their versions. A point updated during the snapshot was deleted from its old
    /// segment at the version of that update, when the proxies propagated their changes. So it is
    /// upserted again at that version, even if the target is the segment it came from.
    ///
    /// The target is the smallest other appendable segment with a compatible config and no
    /// deferred points. Points that take the target past its deferred threshold become deferred,
    /// like any other write to it.
    ///
    /// Returns `false` and leaves the temp segment in the holder if it holds no points, more than
    /// `max_points` points or deferred points, or if there is no target.
    ///
    /// Must be called while updates are blocked. The target is flushed before the temp segment is
    /// dropped, so the moved points are persisted in one of them at all times.
    fn absorb_tmp_segment(
        &mut self,
        tmp_segment_id: SegmentId,
        max_points: usize,
    ) -> OperationResult<bool> {
        let Some(LockedSegment::Original(tmp_segment)) = self.get(tmp_segment_id).cloned() else {
            return Ok(false);
        };

        let tmp_read = tmp_segment.read();
        let point_count = tmp_read.available_point_count();
        if point_count == 0 || point_count > max_points || tmp_read.has_deferred_points() {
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
