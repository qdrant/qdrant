use std::borrow::{Borrow, Cow};

use blobstore::Blob;
use common::persisted_hashmap::Key;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::read_ops::MapIndexRead;
use super::super::{IdIter, MapIndexKey};
use super::ReadOnlyMapIndex;
use crate::common::operation_error::OperationResult;
use crate::index::payload_config::StorageType;

/// Dispatcher impl: forwards every [`MapIndexRead`] method to the active
/// variant. Helper methods (`match_cardinality`, `except_cardinality`,
/// `except_set`, `values_is_empty`) are picked up from the trait's default
/// impls — they only depend on the required methods, so no per-variant
/// dispatch is needed for them.
impl<'a, N: MapIndexKey + Key + ?Sized + 'a, S: UniversalRead> MapIndexRead<'a, N>
    for ReadOnlyMapIndex<N, S>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.check_values_any(idx, check_fn),
            ReadOnlyMapIndex::Immutable(index) => index.check_values_any(idx, check_fn),
            ReadOnlyMapIndex::OnDisk(index) => index.check_values_any(idx, check_fn),
        }
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&N) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
            ReadOnlyMapIndex::Immutable(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
            ReadOnlyMapIndex::OnDisk(index) => {
                index.for_each_matching_value(items, check_fn, on_match)
            }
        }
    }

    fn has_values(&self, idx: PointOffsetType) -> OperationResult<bool> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.has_values(idx),
            ReadOnlyMapIndex::Immutable(index) => index.has_values(idx),
            ReadOnlyMapIndex::OnDisk(index) => index.has_values(idx),
        }
    }

    fn is_single_valued(&self) -> bool {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.is_single_valued(),
            ReadOnlyMapIndex::Immutable(index) => index.is_single_valued(),
            ReadOnlyMapIndex::OnDisk(index) => index.is_single_valued(),
        }
    }

    fn get_values(
        &'a self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<impl Iterator<Item = Cow<'a, N>> + 'a>> {
        let values: Option<Box<dyn Iterator<Item = Cow<'a, N>> + 'a>> = match self {
            ReadOnlyMapIndex::Appendable(index) => {
                index.get_values(idx)?.map(|values| Box::new(values) as _)
            }
            ReadOnlyMapIndex::Immutable(index) => {
                index.get_values(idx)?.map(|values| Box::new(values) as _)
            }
            ReadOnlyMapIndex::OnDisk(index) => {
                index.get_values(idx)?.map(|values| Box::new(values) as _)
            }
        };
        Ok(values)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.values_count(idx),
            ReadOnlyMapIndex::Immutable(index) => index.values_count(idx),
            ReadOnlyMapIndex::OnDisk(index) => index.values_count(idx),
        }
    }

    fn get_indexed_points(&self) -> usize {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.get_indexed_points(),
            ReadOnlyMapIndex::Immutable(index) => index.get_indexed_points(),
            ReadOnlyMapIndex::OnDisk(index) => index.get_indexed_points(),
        }
    }

    fn get_values_count(&self) -> usize {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.get_values_count(),
            ReadOnlyMapIndex::Immutable(index) => index.get_values_count(),
            ReadOnlyMapIndex::OnDisk(index) => index.get_values_count(),
        }
    }

    fn get_unique_values_count(&self) -> usize {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.get_unique_values_count(),
            ReadOnlyMapIndex::Immutable(index) => index.get_unique_values_count(),
            ReadOnlyMapIndex::OnDisk(index) => index.get_unique_values_count(),
        }
    }

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.get_count_for_value(value),
            ReadOnlyMapIndex::Immutable(index) => index.get_count_for_value(value),
            ReadOnlyMapIndex::OnDisk(index) => index.get_count_for_value(value),
        }
    }

    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.count_for_values_batch(values, f),
            ReadOnlyMapIndex::Immutable(index) => index.count_for_values_batch(values, f),
            ReadOnlyMapIndex::OnDisk(index) => index.count_for_values_batch(values, f),
        }
    }

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.get_iterator(value),
            ReadOnlyMapIndex::Immutable(index) => index.get_iterator(value),
            ReadOnlyMapIndex::OnDisk(index) => index.get_iterator(value),
        }
    }

    fn for_each_value(&self, f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.for_each_value(f),
            ReadOnlyMapIndex::Immutable(index) => index.for_each_value(f),
            ReadOnlyMapIndex::OnDisk(index) => index.for_each_value(f),
        }
    }

    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => {
                index.for_each_count_per_value(deferred_internal_id, f)
            }
            ReadOnlyMapIndex::Immutable(index) => {
                index.for_each_count_per_value(deferred_internal_id, f)
            }
            ReadOnlyMapIndex::OnDisk(index) => {
                index.for_each_count_per_value(deferred_internal_id, f)
            }
        }
    }

    fn for_each_value_map(
        &self,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.for_each_value_map(f),
            ReadOnlyMapIndex::Immutable(index) => index.for_each_value_map(f),
            ReadOnlyMapIndex::OnDisk(index) => index.for_each_value_map(f),
        }
    }

    // Dispatch instead of using default impl, for on-disk impl to use batched reads
    fn for_values_map<V: Borrow<N>>(
        &self,
        values: impl Iterator<Item = V>,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.for_values_map(values, f),
            ReadOnlyMapIndex::Immutable(index) => index.for_values_map(values, f),
            ReadOnlyMapIndex::OnDisk(index) => index.for_values_map(values, f),
        }
    }

    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>> {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.iter_for_values(values),
            ReadOnlyMapIndex::Immutable(index) => index.iter_for_values(values),
            ReadOnlyMapIndex::OnDisk(index) => index.iter_for_values(values),
        }
    }

    fn for_each_value_skips_postings(&self) -> bool {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.for_each_value_skips_postings(),
            ReadOnlyMapIndex::Immutable(index) => index.for_each_value_skips_postings(),
            ReadOnlyMapIndex::OnDisk(index) => index.for_each_value_skips_postings(),
        }
    }

    fn storage_type(&self) -> StorageType {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.storage_type(),
            ReadOnlyMapIndex::Immutable(index) => index.storage_type(),
            ReadOnlyMapIndex::OnDisk(index) => index.storage_type(),
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.ram_usage_bytes(),
            ReadOnlyMapIndex::Immutable(index) => index.ram_usage_bytes(),
            ReadOnlyMapIndex::OnDisk(index) => index.ram_usage_bytes(),
        }
    }

    fn telemetry_index_type(&self) -> &'static str {
        match self {
            ReadOnlyMapIndex::Appendable(index) => index.telemetry_index_type(),
            ReadOnlyMapIndex::Immutable(index) => index.telemetry_index_type(),
            ReadOnlyMapIndex::OnDisk(index) => index.telemetry_index_type(),
        }
    }
}
