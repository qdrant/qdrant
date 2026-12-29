//! Point upserts: plain, conditional and raw.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use ahash::{AHashMap, AHashSet};
use parking_lot::RwLockWriteGuard;
use segment::common::operation_error::{OperationError, OperationResult};
use segment::data_types::named_vectors::NamedVectors;
use segment::entry::entry_point::SegmentEntry;
use segment::payload_storage::query_checker::check_in_memory_point_filter;
use segment::types::{
    Filter, Payload, PayloadFieldSchema, PayloadKeyType, PointIdType, SeqNumberType, VectorNameBuf,
};
use smallvec::SmallVec;

use crate::operations::point_ops::{
    ConditionalInsertOperationInternal, PointInsertOperationsInternal, PointStructPersisted,
    PointStructRawPersisted, UpdateMode,
};
use crate::segment_holder::SegmentHolder;
use crate::update::helpers::select_excluded_by_filter_ids;

/// Do not insert more than this number of points in a single update operation chunk
/// This is needed to avoid locking segments for too long, so that
/// parallel read operations are not starved.
const UPDATE_OP_CHUNK_SIZE: usize = 32;

/// Checks point id in each segment, update point if found.
/// All not found points are inserted into random segment.
/// Returns: number of updated points.
pub fn upsert_points<'a, T>(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    points: T,
    max_segment_size_bytes: Option<NonZeroUsize>,
) -> OperationResult<usize>
where
    T: IntoIterator<Item = &'a PointStructPersisted>,
{
    upsert_points_impl(segments, op_num, points, max_segment_size_bytes)
}

/// Same as [`upsert_points`], but for points carrying raw vector bytes verbatim.
pub fn upsert_points_raw(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    points: &[PointStructRawPersisted],
    max_segment_size_bytes: Option<NonZeroUsize>,
) -> OperationResult<usize> {
    ensure_payloads_decoded(points)?;
    upsert_points_impl(segments, op_num, points, max_segment_size_bytes)
}

/// Applying a point writes [`PointStructRawPersisted::payload`], so one still holding a
/// blob would be stored with no payload at all. Blobs are decoded where the operation is
/// unpacked (`process_point_operation`); this refuses a point that skipped that.
pub(super) fn ensure_payloads_decoded(points: &[PointStructRawPersisted]) -> OperationResult<()> {
    if points.iter().any(|point| point.payload_raw.is_some()) {
        return Err(OperationError::service_error(
            "Raw point reached the apply path with an undecoded payload blob",
        ));
    }
    Ok(())
}

/// Drop from `points_op` every point that the conditional-upsert
/// `update_mode` excludes, judged against current segment state.
///
/// This is the state-reading half of a conditional upsert, shared by the
/// apply path ([`conditional_upsert`]) and the submit-time resolution that
/// rewrites the operation to a plain upsert before it reaches the WAL
/// (`resolve::resolve_operation`).
pub(crate) fn retain_conditional_upsert_points(
    segments: &SegmentHolder,
    points_op: &mut PointInsertOperationsInternal,
    condition: Filter,
    update_mode: Option<UpdateMode>,
) -> OperationResult<()> {
    let point_ids = points_op.point_ids();
    let update_mode = update_mode.unwrap_or_default();

    match update_mode {
        UpdateMode::Upsert => {
            // Default behavior: insert new points, update existing points that match the condition
            let points_to_exclude =
                select_excluded_by_filter_ids(segments, point_ids, condition.clone())?;
            retain_sequential_conditional_points(segments, points_op, &condition, |idx| {
                !points_to_exclude.contains(idx)
            });
        }
        UpdateMode::InsertOnly => {
            // Only insert new points, skip all existing points and repeated IDs within the request
            let existing_points = segments.select_existing_points(point_ids);
            let mut seen = AHashSet::new();
            points_op.retain_point_ids(|idx| !existing_points.contains(idx) && seen.insert(*idx));
        }
        UpdateMode::UpdateOnly => {
            // Only update existing points that match the condition, don't insert new points
            let points_to_exclude =
                select_excluded_by_filter_ids(segments, point_ids.clone(), condition.clone())?;
            let existing_points = segments.select_existing_points(point_ids);
            // Keep only points that exist AND are not excluded by the condition
            retain_sequential_conditional_points(segments, points_op, &condition, |idx| {
                existing_points.contains(idx) && !points_to_exclude.contains(idx)
            });
        }
    }

    Ok(())
}

/// Retains points for `Upsert` / `UpdateOnly` conditional upserts using sequential semantics
/// when the same point ID appears multiple times in a single request.
///
/// The first occurrence of an ID is checked against the pre-request segment state via
/// `initially_allowed`. Any subsequent occurrence of a surviving ID is checked against the
/// state written by that ID's latest surviving occurrence.
fn retain_sequential_conditional_points(
    segments: &SegmentHolder,
    points_op: &mut PointInsertOperationsInternal,
    condition: &Filter,
    initially_allowed: impl Fn(&PointIdType) -> bool,
) {
    let len = points_op.len();
    let mut seen_allowed = AHashSet::with_capacity(len);
    let mut has_duplicate_allowed = false;
    for i in 0..len {
        let id = points_op.point_id_at(i);
        if initially_allowed(&id) && !seen_allowed.insert(id) {
            has_duplicate_allowed = true;
            break;
        }
    }

    if !has_duplicate_allowed {
        points_op.retain_point_ids(initially_allowed);
        return;
    }

    let indexed_fields = collect_indexed_fields(segments);
    let empty_payload = Payload::default();
    let mut keep = vec![false; len];
    // Maps each surviving ID to the index of its latest applied occurrence.
    let mut active: AHashMap<PointIdType, usize> = AHashMap::with_capacity(len);

    for i in 0..len {
        let id = points_op.point_id_at(i);
        if !initially_allowed(&id) {
            continue;
        }
        match active.get(&id).copied() {
            None => {
                keep[i] = true;
                active.insert(id, i);
            }
            Some(prev_idx) => {
                let prev_payload = points_op.payload_at(prev_idx).unwrap_or(&empty_payload);
                let has_vector = |vector_name: &str| points_op.has_vector_at(prev_idx, vector_name);
                if check_in_memory_point_filter(
                    condition,
                    id,
                    prev_payload,
                    &has_vector,
                    &indexed_fields,
                ) {
                    keep[prev_idx] = false;
                    keep[i] = true;
                    active.insert(id, i);
                }
            }
        }
    }

    points_op.retain_by_index(|idx| keep[idx]);
}

fn collect_indexed_fields(segments: &SegmentHolder) -> HashMap<PayloadKeyType, PayloadFieldSchema> {
    let mut indexed_fields = HashMap::new();
    for (_, segment) in segments.iter() {
        let segment = segment.get().read();
        for (key, schema) in segment.get_indexed_fields() {
            indexed_fields.entry(key).or_insert(schema);
        }
    }
    indexed_fields
}

pub fn conditional_upsert(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    operation: ConditionalInsertOperationInternal,
    max_segment_size_bytes: Option<NonZeroUsize>,
) -> OperationResult<usize> {
    let ConditionalInsertOperationInternal {
        mut points_op,
        condition,
        update_mode,
    } = operation;

    retain_conditional_upsert_points(segments, &mut points_op, condition, update_mode)?;

    let points = points_op.into_point_vec();
    let upserted_points = upsert_points(segments, op_num, points.iter(), max_segment_size_bytes)?;

    if upserted_points == 0 {
        // In case we didn't hit any points, we suggest this op_num to the segment-holder to make WAL acknowledge this operation.
        // If we don't do this, startup might take up a lot of time in some scenarios because of recovering these no-op operations.
        segments.bump_max_segment_version_overwrite(op_num);
    }

    Ok(upserted_points)
}

/// A point struct that can be written into a segment as a whole-point
/// replacement: nothing of a previously stored point (vectors or payload)
/// survives an upsert, whichever write path it takes.
pub(super) trait PointToUpsert {
    fn id(&self) -> PointIdType;

    /// The parts of the whole point this upsert writes.
    fn parts(&self) -> PointParts<'_>;

    /// Upsert into a writable segment, as one segment operation.
    ///
    /// One operation and not an upsert followed by a payload step: on an
    /// append-only segment every step clones the point to a fresh slot, so a
    /// second step is a second slot.
    ///
    /// Returns
    /// - Ok(true) if the operation was successful and point replaced existing value
    /// - Ok(false) if the operation was successful and point was inserted
    /// - Err if the operation failed
    fn upsert_into(
        &self,
        segment: &mut RwLockWriteGuard<dyn SegmentEntry>,
        op_num: SeqNumberType,
    ) -> OperationResult<bool> {
        let PointParts {
            raw_vectors,
            updated_vectors,
            payload,
        } = self.parts();

        let empty = Payload::default();
        segment.upsert_moved_point(
            op_num,
            self.id(),
            raw_vectors,
            updated_vectors,
            payload.unwrap_or(&empty),
        )
    }

    /// Adapter for the copy-on-write move callback. An upsert replaces the
    /// whole point, so it moves via
    /// [`SegmentHolder::apply_points_with_conditional_replace`], which does not
    /// read the old point; any content in the buffers is discarded anyway.
    fn write_moved<'op>(
        &'op self,
        raw_vectors: &mut SmallVec<[(VectorNameBuf, Vec<u8>); 1]>,
        updated_vectors: &mut NamedVectors<'op>,
        payload: &mut Payload,
    ) {
        let parts = self.parts();

        raw_vectors.clear();
        raw_vectors.extend(parts.raw_vectors.iter().cloned());
        *updated_vectors = parts.updated_vectors;
        *payload = parts.payload.cloned().unwrap_or_default();
    }
}

/// The parts of a whole point, as one upsert writes them.
pub(super) struct PointParts<'a> {
    /// Vectors in storage-native bytes; `updated_vectors` overrides them by
    /// name.
    raw_vectors: &'a [(VectorNameBuf, Vec<u8>)],
    /// Vectors supplied decoded.
    updated_vectors: NamedVectors<'a>,
    /// The point's full payload; `None` stores none.
    payload: Option<&'a Payload>,
}

/// Checks point id in each segment, update point if found.
/// All not found points are inserted into the smallest appendable segment.
/// Returns: number of updated points.
pub(super) fn upsert_points_impl<'a, P>(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    points: impl IntoIterator<Item = &'a P>,
    max_segment_size_bytes: Option<NonZeroUsize>,
) -> OperationResult<usize>
where
    P: PointToUpsert + 'a,
{
    let points_map: AHashMap<PointIdType, &P> = points.into_iter().map(|p| (p.id(), p)).collect();
    let ids: Vec<PointIdType> = points_map.keys().copied().collect();

    let mut res = 0;

    for ids_chunk in ids.chunks(UPDATE_OP_CHUNK_SIZE) {
        // Update points in writable segments
        let updated_points = segments.apply_points_with_conditional_replace(
            op_num,
            ids_chunk,
            |id, write_segment| points_map[&id].upsert_into(write_segment, op_num),
            |id, raw_vectors, updated_vectors, old_payload| {
                points_map[&id].write_moved(raw_vectors, updated_vectors, old_payload)
            },
            max_segment_size_bytes,
        )?;

        res += updated_points.len();
        // Insert new points, which was not updated or existed
        let new_point_ids = ids_chunk
            .iter()
            .copied()
            .filter(|x| !updated_points.contains(x));

        {
            let default_write_segment =
                segments.smallest_appendable_segment().ok_or_else(|| {
                    OperationError::service_error(
                        "No appendable segments exist, expected at least one",
                    )
                })?;

            let segment_arc = default_write_segment.get();
            let mut write_segment = segment_arc.write();
            for point_id in new_point_ids {
                res += usize::from(points_map[&point_id].upsert_into(&mut write_segment, op_num)?);
            }
            RwLockWriteGuard::unlock_fair(write_segment);
        };
    }

    Ok(res)
}

impl PointToUpsert for PointStructPersisted {
    fn id(&self) -> PointIdType {
        self.id
    }

    fn parts(&self) -> PointParts<'_> {
        PointParts {
            raw_vectors: &[],
            updated_vectors: self.get_vectors(),
            payload: self.payload.as_ref(),
        }
    }
}

impl PointToUpsert for PointStructRawPersisted {
    fn id(&self) -> PointIdType {
        self.id
    }

    fn parts(&self) -> PointParts<'_> {
        PointParts {
            // The incoming bytes travel verbatim.
            raw_vectors: &self.vectors,
            updated_vectors: NamedVectors::default(),
            payload: self.payload.as_ref(),
        }
    }
}
