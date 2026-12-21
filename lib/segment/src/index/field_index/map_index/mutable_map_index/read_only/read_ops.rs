use std::borrow::{Borrow, Cow};
use std::sync::atomic::AtomicBool;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::super::read_ops::MapIndexRead;
use super::super::super::{IdIter, MapIndexKey};
use super::ReadOnlyAppendableMapIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::StorageType;

impl<'a, N: MapIndexKey + ?Sized + 'a, S: UniversalRead> MapIndexRead<'a, N>
    for ReadOnlyAppendableMapIndex<N, S>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool> {
        self.in_memory_index.check_values_any(idx, check_fn)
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
        self.in_memory_index.get_values(idx)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        self.in_memory_index.values_count(idx)
    }

    fn get_indexed_points(&self) -> usize {
        self.in_memory_index.get_indexed_points()
    }

    fn get_values_count(&self) -> usize {
        self.in_memory_index.get_values_count()
    }

    fn get_unique_values_count(&self) -> usize {
        self.in_memory_index.get_unique_values_count()
    }

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>> {
        self.in_memory_index.get_count_for_value(value)
    }

    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()> {
        self.in_memory_index.count_for_values_batch(values, f)
    }

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>> {
        self.in_memory_index.get_iterator(value)
    }

    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>> {
        self.in_memory_index.iter_for_values(values)
    }

    fn for_each_value(&self, f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()> {
        self.in_memory_index.for_each_value(f)
    }

    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.in_memory_index
            .for_each_count_per_value(deferred_internal_id, f)
    }

    fn for_each_value_map(
        &self,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.in_memory_index.for_each_value_map(f)
    }

    fn storage_type(&self) -> StorageType {
        // The on-disk format is Gridstore; the read-only-vs-mutable
        // distinction is not yet reflected in [`StorageType`].
        StorageType::Gridstore
    }

    fn ram_usage_bytes(&self) -> usize {
        self.in_memory_index.ram_usage_bytes()
    }

    fn telemetry_index_type(&self) -> &'static str {
        "read_only_appendable_map"
    }
}

impl<N: MapIndexKey + ?Sized, S: UniversalRead> ReadOnlyAppendableMapIndex<N, S>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub fn for_points_values(
        &self,
        points: impl Iterator<Item = PointOffsetType>,
        f: impl FnMut(PointOffsetType, &[<N as MapIndexKey>::Owned]),
    ) {
        self.in_memory_index.for_points_values(points, f);
    }
}
