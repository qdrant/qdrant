use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ahash::AHashMap;
use common::types::DeferredBehavior;
use segment::common::check_stopped;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::types::{PointAtOffset, PointIdType, ScoredPoint, WithPayload, WithVector};
use uuid::Uuid;

use crate::retrieve::record_internal::RecordInternal;
use crate::segment_holder::locked::LockedSegmentHolder;

/// Reads payload and vectors of `points` in the very copies a search scored, see
/// [`ScoredPoint::location`].
///
/// A point is left out if that copy is gone: updated, deleted, or moved to another segment since
/// the search. It is not looked up by id, as the record found could be of another version than the
/// score.
pub fn retrieve_scored_blocking(
    segments: LockedSegmentHolder,
    points: &[ScoredPoint],
    with_payload: &WithPayload,
    with_vector: &WithVector,
    timeout: Duration,
    is_stopped: &AtomicBool,
) -> OperationResult<AHashMap<PointIdType, RecordInternal>> {
    let mut points_by_segment: AHashMap<Uuid, Vec<PointAtOffset>> = AHashMap::new();
    for point in points {
        if let Some(location) = point.location {
            points_by_segment
                .entry(location.segment)
                .or_default()
                .push(PointAtOffset {
                    id: point.id,
                    offset: location.offset,
                    version: point.version,
                });
        }
    }

    // The holder lock is released before the segments are read
    let segments: Vec<_> = {
        let Some(holder_guard) = segments.try_read_for(timeout) else {
            return Err(OperationError::timeout(timeout, "retrieve"));
        };
        holder_guard
            .non_appendable_then_appendable_segments()
            .map(|segment| segment.get_read_arc())
            .collect()
    };

    let mut records = AHashMap::with_capacity(points.len());
    for segment in segments {
        check_stopped(is_stopped)?;
        let segment = segment.read();
        let Some(points) = points_by_segment.get(&segment.segment_uuid()) else {
            continue;
        };
        let segment_records = segment.retrieve_at(
            points,
            with_payload,
            with_vector,
            is_stopped,
            DeferredBehavior::VisibleOnly,
        )?;
        records.extend(
            segment_records
                .into_iter()
                .map(|(id, record)| (id, RecordInternal::from(record))),
        );
    }
    Ok(records)
}
