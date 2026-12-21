//! Hash rings of a shard holder, and the ring cells that hand each local shard its ring.

use std::collections::HashMap;
use std::sync::Arc;

use ahash::AHashMap;
use segment::types::ShardKey;

use crate::hash_ring::HashRingRouter;
use crate::shards::shard::ShardId;
use crate::shards::stray_point_filter::ShardRingCell;

type RingMap = HashMap<Option<ShardKey>, Arc<HashRingRouter>>;

/// Hash rings per shard key
///
/// In case of auto sharding, this only has a `None` hash ring. In case of custom sharding, this
/// only has hash rings for defined shard keys excluding `None`.
///
/// Each shard also has a ring cell, see [`ShardRingCell`]. Every change of the rings goes through
/// [`Self::update`], which stores the new ring of each shard into its cell. A cell that drifts
/// from the rings would make its shard drop points it should keep, so the rings can't be changed
/// any other way.
#[derive(Debug, Default)]
pub struct Rings {
    rings: RingMap,
    cells: Arc<RingCells>,
}

/// Ring cell of each shard that asked for one
///
/// Shared with the collection, so it can hand a cell to a new replica set without taking the
/// shard holder lock. Cells are kept after their shard is removed, so a new shard with the same
/// ID, like the target of a scale-up after an aborted one, gets the same cell.
#[derive(Debug, Default)]
pub struct RingCells(parking_lot::Mutex<HashMap<ShardId, ShardRingCell>>);

impl RingCells {
    /// Ring cell of a shard
    ///
    /// A new cell is empty until the shard holder changes its rings or its shard key mapping, so
    /// the shard doesn't filter until then. Use [`super::ShardHolder::ring_cell`] to get a cell
    /// that holds the current ring.
    pub fn get(&self, shard_id: ShardId) -> ShardRingCell {
        self.0.lock().entry(shard_id).or_default().clone()
    }
}

impl Rings {
    pub fn new(rings: HashMap<Option<ShardKey>, HashRingRouter>) -> Self {
        let rings = rings
            .into_iter()
            .map(|(shard_key, ring)| (shard_key, Arc::new(ring)))
            .collect();

        Self {
            rings,
            cells: Default::default(),
        }
    }

    pub fn get(&self, shard_key: &Option<ShardKey>) -> Option<&HashRingRouter> {
        self.rings.get(shard_key).map(Arc::as_ref)
    }

    #[cfg(test)]
    pub fn contains_key(&self, shard_key: &Option<ShardKey>) -> bool {
        self.rings.contains_key(shard_key)
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.rings.is_empty()
    }

    /// Change the rings, then store the ring of every shard into its cell
    ///
    /// `shard_keys` maps shard IDs to shard keys, and must already be the mapping as it is after
    /// the change.
    pub fn update<R>(
        &mut self,
        shard_keys: &AHashMap<ShardId, ShardKey>,
        change: impl FnOnce(&mut RingsMut<'_>) -> R,
    ) -> R {
        let result = change(&mut RingsMut(&mut self.rings));
        self.publish(shard_keys);
        result
    }

    /// Store the ring of every shard into its cell
    ///
    /// [`Self::update`] does this. Call it directly after changing the shard key mapping alone.
    pub fn publish(&self, shard_keys: &AHashMap<ShardId, ShardKey>) {
        for (&shard_id, cell) in self.cells.0.lock().iter() {
            cell.store(self.ring_of(shard_id, shard_keys));
        }
    }

    /// Ring cell of a shard, it holds the ring the shard has now
    pub fn cell(
        &self,
        shard_id: ShardId,
        shard_keys: &AHashMap<ShardId, ShardKey>,
    ) -> ShardRingCell {
        let ring = self.ring_of(shard_id, shard_keys);
        let cell = self.cells.get(shard_id);
        cell.store(ring);
        cell
    }

    pub fn cells(&self) -> Arc<RingCells> {
        self.cells.clone()
    }

    fn ring_of(
        &self,
        shard_id: ShardId,
        shard_keys: &AHashMap<ShardId, ShardKey>,
    ) -> Option<Arc<HashRingRouter>> {
        let shard_key = shard_keys.get(&shard_id).cloned();
        self.rings.get(&shard_key).cloned()
    }
}

impl std::ops::Index<&Option<ShardKey>> for Rings {
    type Output = HashRingRouter;

    fn index(&self, shard_key: &Option<ShardKey>) -> &HashRingRouter {
        &self.rings[shard_key]
    }
}

/// Changes the rings in [`Rings::update`]
pub struct RingsMut<'a>(&'a mut RingMap);

impl RingsMut<'_> {
    pub fn get_mut(&mut self, shard_key: &Option<ShardKey>) -> Option<&mut HashRingRouter> {
        self.0.get_mut(shard_key).map(Arc::make_mut)
    }

    /// Ring of the shard key, a new single ring if there is none
    pub fn get_or_insert_single(&mut self, shard_key: Option<ShardKey>) -> &mut HashRingRouter {
        let ring = self
            .0
            .entry(shard_key)
            .or_insert_with(|| Arc::new(HashRingRouter::single()));
        Arc::make_mut(ring)
    }

    pub fn insert(&mut self, shard_key: Option<ShardKey>, ring: HashRingRouter) {
        self.0.insert(shard_key, Arc::new(ring));
    }

    pub fn remove(&mut self, shard_key: &Option<ShardKey>) {
        self.0.remove(shard_key);
    }

    /// Replace all rings
    pub fn replace(&mut self, rings: HashMap<Option<ShardKey>, HashRingRouter>) {
        *self.0 = rings
            .into_iter()
            .map(|(shard_key, ring)| (shard_key, Arc::new(ring)))
            .collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::cluster_ops::ReshardingDirection;

    #[test]
    fn test_cells_follow_rings_and_shard_keys() {
        let key = ShardKey::from("tenant");
        let mut shard_keys = AHashMap::new();
        let mut rings = Rings::new(HashMap::new());

        // A cell asked for before its shard has a ring is empty
        let cell = rings.cell(1, &shard_keys);
        assert!(cell.load().is_none());

        // Adding the shard to a ring fills the cell
        shard_keys.insert(1, key.clone());
        rings.update(&shard_keys, |rings| {
            rings.get_or_insert_single(Some(key.clone())).add(1);
        });
        assert!(cell.load().unwrap().contains(&1));

        // Changing the ring changes the cell
        rings.update(&shard_keys, |rings| {
            let ring = rings.get_mut(&Some(key.clone())).unwrap();
            ring.add(2);
            ring.start_resharding(2, ReshardingDirection::Up);
        });
        assert!(cell.load().unwrap().is_resharding());

        // Moving the shard to another key without a ring empties the cell
        shard_keys.insert(1, ShardKey::from("other"));
        rings.publish(&shard_keys);
        assert!(cell.load().is_none());

        // Removing the ring empties the cell
        shard_keys.insert(1, key.clone());
        rings.publish(&shard_keys);
        assert!(cell.load().is_some());
        rings.update(&shard_keys, |rings| rings.remove(&Some(key.clone())));
        assert!(cell.load().is_none());

        // The same shard ID gets the same cell
        rings.update(&shard_keys, |rings| {
            rings.get_or_insert_single(Some(key.clone())).add(1);
        });
        let same_cell = rings.cell(1, &shard_keys);
        assert!(same_cell.load().is_some());
        assert!(cell.load().is_some());
    }
}
