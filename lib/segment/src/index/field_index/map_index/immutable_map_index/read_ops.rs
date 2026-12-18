use std::borrow::{Borrow, Cow};
use std::iter;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};
use itertools::Itertools as _;

use super::super::read_ops::{MapIndexRead, default_count_for_values_batch};
use super::super::{IdIter, MapIndexKey};
use super::{ContainerSegment, ImmutableMapIndex};
use crate::common::operation_error::OperationResult;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::{ImmutableLayout, StorageType};

impl<'a, N, S> MapIndexRead<'a, N> for ImmutableMapIndex<N, S>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
    N: MapIndexKey + ?Sized + 'a,
    S: UniversalRead,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool> {
        Ok(self
            .point_to_values
            .check_values_any(idx, |v| check_fn(v.borrow())))
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&N) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        check_each_sequential(items, |idx| self.check_values_any(idx, &check_fn), on_match)
    }

    fn get_values(
        &'a self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<impl Iterator<Item = Cow<'a, N>> + 'a>> {
        let values = self.point_to_values.get_values(idx);
        Ok(values.map(|values| values.map(|v| Cow::Borrowed(v.borrow()))))
    }

    /// Known from the build-time counts of the backing storage: deletions keep it true.
    fn is_single_valued(&self) -> bool {
        self.storage.single_valued
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        Ok(self.point_to_values.get_values(idx).map(Iterator::count))
    }

    fn get_indexed_points(&self) -> usize {
        self.indexed_points
    }

    fn get_values_count(&self) -> usize {
        self.values_count
    }

    fn get_unique_values_count(&self) -> usize {
        self.value_to_points.len()
    }

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>> {
        Ok(self
            .value_to_points
            .get(value)
            .map(|entry| entry.count as usize))
    }

    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()> {
        default_count_for_values_batch(self, values, f)
    }

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>> {
        Ok(if let Some(entry) = self.value_to_points.get(value) {
            Box::new(self.get_entry_iterator(entry))
        } else {
            Box::new(iter::empty::<PointOffsetType>())
        })
    }

    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>> {
        Ok(Box::new(
            values
                .flat_map(move |value| {
                    self.value_to_points
                        .get(value.borrow())
                        .into_iter()
                        .flat_map(|entry| self.get_entry_iterator(entry))
                })
                .unique_with_hasher(ahash::RandomState::new()),
        ))
    }

    fn for_each_value(&self, mut f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()> {
        self.value_to_points.keys().try_for_each(|v| f(v.borrow()))
    }

    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        mut f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()> {
        // Immutable indexes don't support deferred filtering; callers must
        // pass `None`. See `MapIndex::for_each_count_per_value` for context.
        debug_assert!(deferred_internal_id.is_none());
        let _ = deferred_internal_id;
        self.value_to_points
            .iter()
            .try_for_each(|(k, entry)| f(k.borrow(), entry.count as usize))
    }

    fn for_each_value_map(
        &self,
        mut f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.value_to_points
            .iter()
            .try_for_each(|(k, entry)| f(k.borrow(), &mut self.get_entry_iterator(entry)))
    }

    fn storage_type(&self) -> StorageType {
        StorageType::Mmap {
            layout: ImmutableLayout::Heap,
        }
    }

    /// Approximate RAM usage in bytes (cached at construction).
    fn ram_usage_bytes(&self) -> usize {
        self.cached_ram_usage_bytes
    }

    fn telemetry_index_type(&self) -> &'static str {
        "immutable_map"
    }
}

impl<N, S> ImmutableMapIndex<N, S>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
    N: MapIndexKey + ?Sized,
    S: UniversalRead,
{
    pub fn for_points_values(
        &self,
        points: impl Iterator<Item = PointOffsetType>,
        mut f: impl FnMut(PointOffsetType, &[<N as MapIndexKey>::Owned]),
    ) {
        points.for_each(|idx| {
            if let Some(values) = self.point_to_values.get_values_slice(idx) {
                f(idx, values);
            }
        });
    }

    fn get_entry_iterator(
        &self,
        entry: &ContainerSegment,
    ) -> impl Iterator<Item = PointOffsetType> {
        let range = entry.range.start as usize..entry.range.end as usize;

        let deleted_flags = self
            .deleted_value_to_points_container
            .iter()
            .by_vals()
            .skip(range.start)
            .chain(std::iter::repeat(false));

        self.value_to_points_container[range]
            .iter()
            .zip(deleted_flags)
            .filter(|(_, is_deleted)| !is_deleted)
            .map(|(idx, _)| *idx)
    }

    pub(super) fn compute_ram_usage_bytes(&self) -> usize {
        let Self {
            value_to_points,
            value_to_points_container,
            deleted_value_to_points_container,
            point_to_values,
            sorted_keys,
            indexed_points: _,
            values_count: _,
            storage: _,
            cached_ram_usage_bytes: _,
        } = self;

        let sorted_keys_bytes = sorted_keys.as_ref().map_or(0, |keys| {
            keys.capacity() * size_of::<<N as MapIndexKey>::Owned>()
                + keys.iter().map(|k| N::owned_heap_bytes(k)).sum::<usize>()
        });

        let hashmap_entry_overhead = size_of::<u64>() + size_of::<usize>();
        let vtp_base_bytes: usize = value_to_points.capacity()
            * (size_of::<<N as MapIndexKey>::Owned>()
                + size_of::<ContainerSegment>()
                + hashmap_entry_overhead);
        // Account for heap-allocated key data (e.g., long strings)
        let vtp_heap_bytes: usize = value_to_points.keys().map(|k| N::owned_heap_bytes(k)).sum();
        let container_bytes = value_to_points_container.capacity() * size_of::<PointOffsetType>();
        let deleted_bytes = deleted_value_to_points_container
            .capacity()
            .div_ceil(u8::BITS as usize);
        vtp_base_bytes
            + vtp_heap_bytes
            + container_bytes
            + deleted_bytes
            + sorted_keys_bytes
            + point_to_values.ram_usage_bytes()
    }
}
