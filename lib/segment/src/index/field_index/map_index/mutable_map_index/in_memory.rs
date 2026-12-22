use std::borrow::{Borrow, Cow};
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::iter;
use std::sync::atomic::AtomicBool;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::UserData;
use itertools::Itertools as _;
use roaring::RoaringBitmap;

use super::super::read_ops::{MapIndexRead, default_count_for_values_batch};
use super::super::{IdIter, MapIndexKey};
use crate::common::operation_error::OperationResult;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::StorageType;

/// In-memory state shared by `MutableMapIndex` and `ReadOnlyAppendableMapIndex`.
///
/// Both wrappers add a different backing storage (`Blobstore` vs
/// `BlobstoreReader`); the in-memory layout that serves every
/// [`MapIndexRead`] method is the same, so it lives here once.
pub(in crate::index::field_index::map_index) struct InMemoryMapIndex<N: MapIndexKey + ?Sized>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub(in crate::index::field_index::map_index) map:
        HashMap<<N as MapIndexKey>::Owned, RoaringBitmap>,
    pub(in crate::index::field_index::map_index) point_to_values:
        Vec<Vec<<N as MapIndexKey>::Owned>>,
    /// Amount of point which have at least one indexed payload value
    pub(in crate::index::field_index::map_index) indexed_points: usize,
    pub(in crate::index::field_index::map_index) values_count: usize,
    /// Ordered mirror of `map`'s keys, maintained only when the index is
    /// built with the `prefix` option; enables prefix range scans. Like
    /// `map`, keys are never removed when their postings become empty.
    pub(in crate::index::field_index::map_index) sorted_keys:
        Option<BTreeSet<<N as MapIndexKey>::Owned>>,
}

impl<N: MapIndexKey + ?Sized> InMemoryMapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub(in crate::index::field_index::map_index) fn empty(prefix_index: bool) -> Self {
        Self {
            map: HashMap::new(),
            point_to_values: Vec::new(),
            indexed_points: 0,
            values_count: 0,
            sorted_keys: prefix_index.then(BTreeSet::new),
        }
    }

    pub fn add_many_to_map(&mut self, idx: u32, values: Vec<<N as MapIndexKey>::Owned>) {
        if values.is_empty() {
            return;
        }

        if self.point_to_values.len() <= idx as usize {
            self.point_to_values.resize_with(idx as usize + 1, Vec::new)
        }

        self.point_to_values[idx as usize] = Vec::with_capacity(values.len());

        for value in values {
            let entry = self.map.entry(value.clone());
            if let (Entry::Vacant(_), Some(sorted_keys)) = (&entry, &mut self.sorted_keys) {
                sorted_keys.insert(value.clone());
            }
            let inserted = entry.or_default().insert(idx);

            // only insert into forward index if it is not a duplicate
            if inserted {
                self.values_count += 1;
                self.point_to_values[idx as usize].push(value);
            }
        }

        self.indexed_points += 1;
    }

    /// Remove a point from the in-memory state, updating the value map and
    /// counters accordingly.
    ///
    /// Returns `true` if the point was within the indexed range; callers backed
    /// by a store should delete the on-disk entry only in that case.
    pub fn remove_point(&mut self, idx: PointOffsetType) -> bool {
        if self.point_to_values.len() <= idx as usize {
            return false;
        }

        let removed_values = std::mem::take(&mut self.point_to_values[idx as usize]);

        if !removed_values.is_empty() {
            self.indexed_points -= 1;
        }
        self.values_count -= removed_values.len();

        for value in &removed_values {
            if let Some(vals) = self.map.get_mut(value.borrow()) {
                vals.remove(idx);
            }
        }

        true
    }

    pub(in crate::index::field_index::map_index) fn for_points_values(
        &self,
        points: impl Iterator<Item = PointOffsetType>,
        mut f: impl FnMut(PointOffsetType, &[<N as MapIndexKey>::Owned]),
    ) {
        points.for_each(|idx| {
            if let Some(values) = self.point_to_values.get(idx as usize) {
                f(idx, values);
            }
        });
    }
}

impl<'a, N: MapIndexKey + ?Sized + 'a> MapIndexRead<'a, N> for InMemoryMapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool> {
        Ok(self
            .point_to_values
            .get(idx as usize)
            .map(|values| values.iter().any(|v| check_fn(v.borrow())))
            .unwrap_or(false))
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        _is_stopped: &AtomicBool,
        check_fn: impl Fn(&N) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        check_each_sequential(items, |idx| self.check_values_any(idx, &check_fn), on_match)
    }

    fn get_values(
        &'a self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<impl Iterator<Item = Cow<'a, N>> + 'a>> {
        let values = self.point_to_values.get(idx as usize);
        Ok(values.map(|values| values.iter().map(|v| Cow::Borrowed(v.borrow()))))
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        Ok(self.point_to_values.get(idx as usize).map(Vec::len))
    }

    fn get_indexed_points(&self) -> usize {
        self.indexed_points
    }

    fn get_values_count(&self) -> usize {
        self.values_count
    }

    fn get_unique_values_count(&self) -> usize {
        self.map.len()
    }

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>> {
        Ok(self.map.get(value).map(|p| p.len() as usize))
    }

    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()> {
        default_count_for_values_batch(self, values, f)
    }

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>> {
        Ok(self
            .map
            .get(value)
            .map(|ids| Box::new(ids.iter()) as IdIter)
            .unwrap_or_else(|| Box::new(iter::empty::<PointOffsetType>())))
    }

    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>> {
        Ok(Box::new(
            values
                .flat_map(move |value| self.map.get(value.borrow()).into_iter().flatten())
                .unique_with_hasher(ahash::RandomState::new()),
        ))
    }

    fn for_each_value(&self, mut f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()> {
        self.map.keys().try_for_each(|v| f(v.borrow()))
    }

    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        mut f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.map.iter().try_for_each(|(k, v)| {
            let count = match deferred_internal_id {
                Some(deferred_internal_id) => v.range_cardinality(..deferred_internal_id) as usize,
                None => v.len() as usize,
            };
            f(k.borrow(), count)
        })
    }

    fn for_each_value_map(
        &self,
        mut f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.map
            .iter()
            .try_for_each(|(k, v)| f(k.borrow(), &mut v.iter()))
    }

    /// Placeholder — neither wrapper exposes the inner directly; both override
    /// `storage_type()` in their own `MapIndexRead` impls to report the
    /// concrete storage. The inner is never consumed as a bare
    /// `&dyn MapIndexRead`, so this value is unobservable in practice.
    fn storage_type(&self) -> StorageType {
        StorageType::Gridstore
    }

    /// Placeholder telemetry tag — like [`Self::storage_type`], the inner is
    /// never queried directly; wrappers override this on their own
    /// [`MapIndexRead`] impls.
    fn telemetry_index_type(&self) -> &'static str {
        "mutable_map"
    }

    /// Approximate RAM usage in bytes for in-memory index structures.
    fn ram_usage_bytes(&self) -> usize {
        let Self {
            map,
            point_to_values,
            indexed_points: _,
            values_count: _,
            sorted_keys,
        } = self;

        let sorted_keys_bytes = sorted_keys.as_ref().map_or(0, |keys| {
            keys.len() * size_of::<<N as MapIndexKey>::Owned>()
                + keys.iter().map(|k| N::owned_heap_bytes(k)).sum::<usize>()
        });

        let hashmap_entry_overhead = std::mem::size_of::<u64>() + std::mem::size_of::<usize>();
        let map_base_bytes = map.capacity()
            * (std::mem::size_of::<<N as MapIndexKey>::Owned>()
                + std::mem::size_of::<RoaringBitmap>()
                + hashmap_entry_overhead);
        // Account for heap-allocated key data (e.g., long strings)
        let map_key_heap_bytes: usize = map.keys().map(|k| N::owned_heap_bytes(k)).sum();
        let map_bitmap_bytes: usize = map.values().map(|bitmap| bitmap.serialized_size()).sum();
        let map_bytes = map_base_bytes + map_key_heap_bytes + map_bitmap_bytes;
        let ptv_bytes: usize = point_to_values.capacity()
            * std::mem::size_of::<Vec<<N as MapIndexKey>::Owned>>()
            + point_to_values
                .iter()
                .map(|v| v.capacity() * std::mem::size_of::<<N as MapIndexKey>::Owned>())
                .sum::<usize>();
        map_bytes + ptv_bytes + sorted_keys_bytes
    }
}
