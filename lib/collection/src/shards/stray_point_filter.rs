//! Drop inserted points that the hash ring of a local shard doesn't route to it.
//!
//! An upsert routed with an older hash ring can reach a shard after the ring changed, for
//! example a write routed with the ring of an aborted scale-down. Applying it would leave a
//! stray copy in the shard, that later updates and deletes no longer reach. The shard writes
//! every operation into its WAL as it came, and drops such points only when it applies an
//! operation to its segments. WAL replay applies operations the same way, with the ring known
//! at that time.

use std::sync::Arc;

use arc_swap::ArcSwapOption;

use crate::hash_ring::HashRingRouter;
use crate::operations::CollectionUpdateOperations;
use crate::operations::point_ops::PointOperations;
use crate::shards::shard::ShardId;

/// The hash ring that routes points to one shard
///
/// The shard holder owns one cell per shard, and stores the ring of the shard's shard key into
/// it whenever its rings or its shard key mapping change. `None` if the shard holder has no ring
/// for the shard.
#[derive(Clone, Debug, Default)]
pub struct ShardRingCell(Arc<ArcSwapOption<HashRingRouter>>);

impl ShardRingCell {
    pub(crate) fn store(&self, ring: Option<Arc<HashRingRouter>>) {
        self.0.store(ring);
    }

    pub fn load(&self) -> Option<Arc<HashRingRouter>> {
        self.0.load_full()
    }
}

/// Drops the inserted points that a shard's hash ring doesn't route to the shard
#[derive(Clone, Debug)]
pub struct StrayPointFilter {
    shard_id: ShardId,
    ring: ShardRingCell,
}

impl StrayPointFilter {
    pub fn new(shard_id: ShardId, ring: ShardRingCell) -> Self {
        Self { shard_id, ring }
    }

    /// Remove the points that `operation` inserts and the shard's current ring doesn't route to
    /// the shard
    ///
    /// Only upserts are filtered. Deletes and updates of existing points must still reach a
    /// stray copy that is already in the shard. Leaves the operation unchanged if there is no
    /// ring for the shard, or if the ring doesn't have the shard at all, as for a shard that a
    /// resharding is creating.
    ///
    /// Returns the number of removed points.
    pub fn retain_routed(&self, operation: &mut CollectionUpdateOperations) -> usize {
        let Some(point_operation) = inserting_point_operation(operation) else {
            return 0;
        };

        let Some(ring) = self.ring.load() else {
            return 0;
        };

        if !ring.contains(&self.shard_id) {
            return 0;
        }

        let Some(point_ids) = point_operation.point_ids() else {
            return 0;
        };

        let stray = point_ids
            .iter()
            .filter(|point_id| !ring.routes_to(*point_id, self.shard_id))
            .count();

        if stray > 0 {
            point_operation.retain_point_ids(|point_id| ring.routes_to(point_id, self.shard_id));
        }

        stray
    }
}

/// The point operation of `operation`, if it inserts points
fn inserting_point_operation(
    operation: &mut CollectionUpdateOperations,
) -> Option<&mut PointOperations> {
    match operation {
        CollectionUpdateOperations::PointOperation(point_operation) => match point_operation {
            PointOperations::UpsertPoints(_)
            | PointOperations::UpsertPointsConditional(_)
            | PointOperations::UpsertPointsRaw(_) => Some(point_operation),
            PointOperations::DeletePoints { .. }
            | PointOperations::DeletePointsByFilter(_)
            | PointOperations::SyncPoints(_)
            | PointOperations::SyncPointsRaw(_) => None,
        },
        CollectionUpdateOperations::VectorOperation(_)
        | CollectionUpdateOperations::PayloadOperation(_)
        | CollectionUpdateOperations::FieldIndexOperation(_)
        | CollectionUpdateOperations::VectorNameOperation(_) => None,
        #[cfg(feature = "staging")]
        CollectionUpdateOperations::StagingOperation(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use segment::types::PointIdType;

    use super::*;
    use crate::operations::cluster_ops::ReshardingDirection;
    use crate::operations::point_ops::{PointInsertOperationsInternal, PointStructPersisted};

    fn upsert(point_ids: &[PointIdType]) -> CollectionUpdateOperations {
        let points = point_ids
            .iter()
            .map(|&id| PointStructPersisted {
                id,
                vector: vec![1.0, 2.0].into(),
                payload: None,
            })
            .collect();

        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(points),
        ))
    }

    fn ids(operation: &CollectionUpdateOperations) -> Vec<PointIdType> {
        operation.point_ids().unwrap()
    }

    #[test]
    fn test_retain_routed() {
        let mut router = HashRingRouter::single();
        router.add(0);
        router.add(1);

        let point_ids: Vec<PointIdType> = (0..100).map(PointIdType::NumId).collect();
        let routed: Vec<PointIdType> = point_ids
            .iter()
            .copied()
            .filter(|point_id| router.is_in_shard(point_id, 0))
            .collect();
        assert!(!routed.is_empty() && routed.len() < point_ids.len());

        let cell = ShardRingCell::default();
        let filter = StrayPointFilter::new(0, cell.clone());

        // No ring, unchanged
        let mut operation = upsert(&point_ids);
        assert_eq!(filter.retain_routed(&mut operation), 0);
        assert_eq!(ids(&operation), point_ids);

        // Ring without the shard, unchanged
        let mut other = HashRingRouter::single();
        other.add(1);
        cell.store(Some(Arc::new(other)));
        let mut operation = upsert(&point_ids);
        assert_eq!(filter.retain_routed(&mut operation), 0);
        assert_eq!(ids(&operation), point_ids);

        // Ring with the shard, keeps routed points
        cell.store(Some(Arc::new(router.clone())));
        let mut operation = upsert(&point_ids);
        assert_eq!(
            filter.retain_routed(&mut operation),
            point_ids.len() - routed.len(),
        );
        assert_eq!(ids(&operation), routed);

        // Deletes are not filtered
        let mut operation =
            CollectionUpdateOperations::PointOperation(PointOperations::DeletePoints {
                ids: point_ids.clone(),
            });
        assert_eq!(filter.retain_routed(&mut operation), 0);
        assert_eq!(ids(&operation), point_ids);

        // Scaling down shard 1 into shard 0, shard 0 keeps all points
        router.start_resharding(1, ReshardingDirection::Down);
        cell.store(Some(Arc::new(router)));
        let mut operation = upsert(&point_ids);
        assert_eq!(filter.retain_routed(&mut operation), 0);
        assert_eq!(ids(&operation), point_ids);
    }
}
