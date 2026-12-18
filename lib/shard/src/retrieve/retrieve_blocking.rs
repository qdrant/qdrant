use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ahash::AHashMap;
use common::types::DeferredBehavior;
use parking_lot::RwLock;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::segment_record::SegmentRecordRaw;
use segment::entry::ReadSegmentEntry;
use segment::types::{PointAtOffset, PointIdType, SeqNumberType, WithPayload, WithVector};
use uuid::Uuid;

use crate::retrieve::record_internal::RecordInternal;
use crate::segment_holder::SegmentHolder;
use crate::segment_holder::locked::LockedSegmentHolder;

#[allow(clippy::too_many_arguments)]
pub fn retrieve_blocking(
    segments: LockedSegmentHolder,
    points: &[PointIdType],
    with_payload: &WithPayload,
    with_vector: &WithVector,
    timeout: Duration,
    is_stopped: &AtomicBool,
    deferred_behavior: DeferredBehavior,
) -> OperationResult<AHashMap<PointIdType, RecordInternal>> {
    // Snapshot the segments (non-appendable first, then appendable) under a bounded read lock, then
    // run the version-dedup over that snapshot. The holder lock is released before retrieval.
    let segments: Vec<_> = {
        let Some(holder_guard) = segments.try_read_for(timeout) else {
            return Err(OperationError::timeout(timeout, "retrieve"));
        };
        holder_guard
            .non_appendable_then_appendable_segments()
            .map(|segment| segment.get_read_arc())
            .collect()
    };

    retrieve_over(
        segments,
        points,
        with_payload,
        with_vector,
        is_stopped,
        deferred_behavior,
    )
}

/// [`retrieve_blocking`] for points a search of these segments located: each of `located` is
/// read by offset from the segment whose uuid it carries (see `ScoredPoint::location`), with no
/// id lookup. The rest, and a located point its segment no longer holds at that offset and
/// version (deleted, rewritten, moved by an optimization), are read by id from `unlocated`.
#[allow(clippy::too_many_arguments)]
pub fn retrieve_located_blocking(
    segments: LockedSegmentHolder,
    located: &[(Uuid, PointAtOffset)],
    unlocated: &[PointIdType],
    with_payload: &WithPayload,
    with_vector: &WithVector,
    timeout: Duration,
    is_stopped: &AtomicBool,
    deferred_behavior: DeferredBehavior,
) -> OperationResult<AHashMap<PointIdType, RecordInternal>> {
    let segments: Vec<_> = {
        let Some(holder_guard) = segments.try_read_for(timeout) else {
            return Err(OperationError::timeout(timeout, "retrieve"));
        };
        holder_guard
            .non_appendable_then_appendable_segments()
            .map(|segment| segment.get_read_arc())
            .collect()
    };

    let mut located_by_segment: AHashMap<Uuid, Vec<PointAtOffset>> = AHashMap::new();
    for &(segment_uuid, point) in located {
        located_by_segment
            .entry(segment_uuid)
            .or_default()
            .push(point);
    }

    let mut records: AHashMap<PointIdType, RecordInternal> = AHashMap::new();
    for segment in &segments {
        if located_by_segment.is_empty() {
            break;
        }
        let segment = segment.read();
        if let Some(points) = located_by_segment.remove(&segment.segment_uuid()) {
            let found = segment.retrieve_at(
                &points,
                with_payload,
                with_vector,
                is_stopped,
                deferred_behavior,
            )?;
            records.extend(
                found
                    .into_iter()
                    .map(|(id, record)| (id, RecordInternal::from(record))),
            );
        }
    }

    let by_id: Vec<_> = located
        .iter()
        .map(|(_, point)| point.id)
        .chain(unlocated.iter().copied())
        .filter(|id| !records.contains_key(id))
        .collect();
    if !by_id.is_empty() {
        records.extend(retrieve_over(
            segments,
            &by_id,
            with_payload,
            with_vector,
            is_stopped,
            deferred_behavior,
        )?);
    }
    Ok(records)
}

/// Retrieve records over an explicit, pre-collected snapshot of read handles.
///
/// Holds the same cross-segment version-dedup as [`retrieve_blocking`], but operates on a caller
/// owned set of segments rather than a [`LockedSegmentHolder`], so it can be shared by callers that
/// keep their own snapshot (e.g. `EdgeReadView` and the read-only follower shard).
///
/// Generic over the segment type `R` so callers with a homogeneous snapshot (e.g. a follower's
/// `ReadOnlySegment<S>`) are monomorphized; the heterogeneous leader instantiates `R = dyn
/// ReadSegmentEntry`.
pub fn retrieve_over<R: ReadSegmentEntry + ?Sized>(
    segments: Vec<Arc<RwLock<R>>>,
    points: &[PointIdType],
    with_payload: &WithPayload,
    with_vector: &WithVector,
    is_stopped: &AtomicBool,
    deferred_behavior: DeferredBehavior,
) -> OperationResult<AHashMap<PointIdType, RecordInternal>> {
    let mut point_version: AHashMap<PointIdType, SeqNumberType> = Default::default();
    let mut point_records: AHashMap<PointIdType, RecordInternal> = Default::default();

    SegmentHolder::read_points_over(
        segments,
        points,
        is_stopped,
        deferred_behavior,
        |ids, segment| {
            let mut newer_version_points: Vec<_> = Vec::with_capacity(ids.len());

            let mut applied = 0;

            let versions = segment.point_versions(ids)?;
            for &id in ids {
                let version = versions.get(&id).copied().ok_or_else(|| {
                    OperationError::service_error(format!("No version for point {id}"))
                })?;

                // If we already have the latest point version, keep that and continue
                let version_entry = point_version.entry(id);
                if matches!(&version_entry, Entry::Occupied(entry) if *entry.get() >= version) {
                    applied += 1;
                    continue;
                }
                newer_version_points.push(id);
                *version_entry.or_default() = version;
            }

            for (id, record) in segment.retrieve(
                &newer_version_points,
                with_payload,
                with_vector,
                is_stopped,
                deferred_behavior,
            )? {
                // We expect all points to be found since we already checked their versions
                point_records.insert(id, RecordInternal::from(record));
                applied += 1;
            }

            Ok(applied)
        },
    )?;

    Ok(point_records)
}

/// Byte-blob analogue of [`retrieve_blocking`]: returns vectors as
/// storage-native bytes ([`SegmentRecordRaw`]) instead of decoded records, to
/// avoid a lossy quantization round-trip when relocating points (shard
/// transfer). Applies the same cross-segment version-dedup.
pub fn retrieve_raw_blocking(
    segments: LockedSegmentHolder,
    points: &[PointIdType],
    with_vector: &WithVector,
    timeout: Duration,
    is_stopped: &AtomicBool,
    deferred_behavior: DeferredBehavior,
) -> OperationResult<AHashMap<PointIdType, SegmentRecordRaw>> {
    let segments: Vec<_> = {
        let Some(holder_guard) = segments.try_read_for(timeout) else {
            return Err(OperationError::timeout(timeout, "retrieve_raw"));
        };
        holder_guard
            .non_appendable_then_appendable_segments()
            .map(|segment| segment.get_read_arc())
            .collect()
    };

    retrieve_raw_over(segments, points, with_vector, is_stopped, deferred_behavior)
}

/// Byte-blob analogue of [`retrieve_over`]. See [`retrieve_raw_blocking`].
pub fn retrieve_raw_over<R: ReadSegmentEntry + ?Sized>(
    segments: Vec<Arc<RwLock<R>>>,
    points: &[PointIdType],
    with_vector: &WithVector,
    is_stopped: &AtomicBool,
    deferred_behavior: DeferredBehavior,
) -> OperationResult<AHashMap<PointIdType, SegmentRecordRaw>> {
    let mut point_version: AHashMap<PointIdType, SeqNumberType> = Default::default();
    let mut point_records: AHashMap<PointIdType, SegmentRecordRaw> = Default::default();

    SegmentHolder::read_points_over(
        segments,
        points,
        is_stopped,
        deferred_behavior,
        |ids, segment| {
            let mut newer_version_points: Vec<_> = Vec::with_capacity(ids.len());

            let mut applied = 0;

            let versions = segment.point_versions(ids)?;
            for &id in ids {
                let version = versions.get(&id).copied().ok_or_else(|| {
                    OperationError::service_error(format!("No version for point {id}"))
                })?;

                // If we already have the latest point version, keep that and continue
                let version_entry = point_version.entry(id);
                if matches!(&version_entry, Entry::Occupied(entry) if *entry.get() >= version) {
                    applied += 1;
                    continue;
                }
                newer_version_points.push(id);
                *version_entry.or_default() = version;
            }

            for (id, record) in segment.retrieve_raw(
                &newer_version_points,
                with_vector,
                is_stopped,
                deferred_behavior,
            )? {
                // We expect all points to be found since we already checked their versions
                point_records.insert(id, record);
                applied += 1;
            }

            Ok(applied)
        },
    )?;

    Ok(point_records)
}
