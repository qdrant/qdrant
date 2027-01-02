//! Re-apply WAL operations to segments that may already hold them.
//!
//! Re-applying an operation the segments hold is a no-op thanks to point versions, but an operation
//! that selects its points by a filter has to evaluate that filter first, only to find points it
//! must not touch. Without a payload index this reads the payload of every point, for every such
//! operation in the WAL.
//!
//! [`WalReplay`] avoids most of these reads. A segment loaded from disk at version `V` holds every
//! operation older than `V` that touched it, so a filter of an operation older than `V` can't select
//! anything new in it. With one exception, which is why comparing versions alone is not enough: the
//! replay itself changes segments. It inserts a point again if an operation later in the WAL deletes
//! it, and it moves points between segments. If that later delete selects by a filter, skipping the
//! segment would bring the deleted point back for good. The replay therefore keeps track of the
//! points it wrote, and always evaluates filters on them.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::ops::Bound;

use ahash::AHashMap;
use common::types::DeferredBehavior;
use segment::common::operation_error::OperationResult;
use segment::types::{Filter, PointIdType, SeqNumberType};

use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::PointOperations;
use crate::resolve::resolve_operation_with;
use crate::segment_holder::{SegmentHolder, SegmentId};
use crate::update::points_by_segment_filter;

/// Evaluate the original filter in full if the replay wrote more points than this.
///
/// Every restricted filter lists all written points, which costs more than it saves if there are
/// many of them and the filter is cheap to evaluate thanks to a payload index.
const MAX_POINTS_IN_FILTER: usize = 1000;

/// State of one pass over the WAL. Operations must be replayed in WAL order.
pub struct WalReplay {
    /// Version of each segment as loaded from disk, before the replay changes it.
    loaded_versions: AHashMap<SegmentId, SeqNumberType>,

    /// Points that exist and were last written by this replay. Ordered, to find those in the range
    /// of a sync without going through all of them.
    written_points: BTreeSet<PointIdType>,
}

/// Points an operation lists or may delete, by whether the replay has to write them.
#[must_use = "pass to `WalReplay::finish` after applying the operation"]
pub struct ReplayedPoints {
    /// Already hold the operation
    current: Vec<PointIdType>,
    /// Older than the operation, or missing
    outdated: Vec<PointIdType>,
}

impl WalReplay {
    /// Must be created after loading the segments, before replaying the first operation.
    pub fn new(segments: &SegmentHolder) -> Self {
        let loaded_versions = segments
            .iter()
            .map(|(segment_id, segment)| (segment_id, segment.get().read().version()))
            .collect();

        Self {
            loaded_versions,
            written_points: BTreeSet::new(),
        }
    }

    /// Resolve the filter of an operation, if it has one, to the points it can still change.
    ///
    /// Apply the returned operation, then pass the returned points to [`Self::finish`], also if
    /// applying it failed.
    pub fn prepare(
        &self,
        segments: &SegmentHolder,
        op_num: SeqNumberType,
        operation: CollectionUpdateOperations,
    ) -> OperationResult<(CollectionUpdateOperations, ReplayedPoints)> {
        let operation = resolve_operation_with(segments, operation, |filter| {
            points_by_segment_filter(segments, |segment_id| {
                self.segment_filter(segment_id, op_num, filter)
            })
        })?;

        let point_ids = operation.point_ids().unwrap_or_default();
        let synced_points = self.written_points_in_synced_range(&operation);

        // Points already at this version or newer are left as they are
        let (current, outdated) =
            point_ids
                .into_iter()
                .chain(synced_points)
                .partition(|&point_id| {
                    newest_version(segments, point_id).is_some_and(|version| version >= op_num)
                });

        Ok((operation, ReplayedPoints { current, outdated }))
    }

    /// Record which points an operation from [`Self::prepare`] wrote.
    pub fn finish(&mut self, segments: &SegmentHolder, points: ReplayedPoints) {
        let ReplayedPoints { current, outdated } = points;

        self.written_points.extend(outdated.iter().copied());

        // Forget deleted points, so that filters are not evaluated on more and more points
        for point_id in current.into_iter().chain(outdated) {
            if !point_exists(segments, point_id) {
                self.written_points.remove(&point_id);
            }
        }
    }

    /// Written points a sync operation may delete. It doesn't list them: it deletes all points in its
    /// range that it doesn't list.
    fn written_points_in_synced_range(
        &self,
        operation: &CollectionUpdateOperations,
    ) -> Vec<PointIdType> {
        let (from_id, to_id) = match operation {
            CollectionUpdateOperations::PointOperation(operation) => match operation {
                PointOperations::SyncPoints(sync) => (sync.from_id, sync.to_id),
                PointOperations::SyncPointsRaw(sync) => (sync.from_id, sync.to_id),
                PointOperations::UpsertPoints(_)
                | PointOperations::UpsertPointsConditional(_)
                | PointOperations::UpsertPointsRaw(_)
                | PointOperations::DeletePoints { ids: _ }
                | PointOperations::DeletePointsByFilter(_) => return Vec::new(),
            },
            CollectionUpdateOperations::VectorOperation(_)
            | CollectionUpdateOperations::PayloadOperation(_)
            | CollectionUpdateOperations::FieldIndexOperation(_)
            | CollectionUpdateOperations::VectorNameOperation(_) => return Vec::new(),
        };

        // `BTreeSet::range` panics on an inverted range
        if let (Some(from_id), Some(to_id)) = (from_id, to_id)
            && from_id > to_id
        {
            return Vec::new();
        }

        let from = from_id.map_or(Bound::Unbounded, Bound::Included);
        let to = to_id.map_or(Bound::Unbounded, Bound::Included);
        self.written_points.range((from, to)).copied().collect()
    }

    /// Filter that selects the points of a segment operation `op_num` can still change.
    /// `None` if there are no such points.
    fn segment_filter<'a>(
        &self,
        segment_id: SegmentId,
        op_num: SeqNumberType,
        filter: &'a Filter,
    ) -> Option<Cow<'a, Filter>> {
        // Strictly newer: a segment can be persisted in the middle of an operation, and then has the
        // version of that operation while holding only a part of it.
        let is_persisted = self
            .loaded_versions
            .get(&segment_id)
            .is_some_and(|&version| version > op_num);

        if !is_persisted {
            return Some(Cow::Borrowed(filter));
        }

        if self.written_points.is_empty() {
            return None;
        }

        if self.written_points.len() > MAX_POINTS_IN_FILTER {
            return Some(Cow::Borrowed(filter));
        }

        let written_points = self.written_points.iter().copied();
        Some(Cow::Owned(filter.clone().with_point_ids(written_points)))
    }
}

fn newest_version(segments: &SegmentHolder, point_id: PointIdType) -> Option<SeqNumberType> {
    segments
        .iter()
        .filter_map(|(_, segment)| segment.get().read().point_version(point_id))
        .max()
}

fn point_exists(segments: &SegmentHolder, point_id: PointIdType) -> bool {
    segments.iter().any(|(_, segment)| {
        segment
            .get()
            .read()
            .has_point(point_id, DeferredBehavior::WithDeferred)
    })
}

#[cfg(test)]
mod tests;
