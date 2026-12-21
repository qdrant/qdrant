use std::ops::Bound;
use std::sync::atomic::AtomicBool;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::super::Encodable;
use super::super::super::numeric_index_read::NumericIndexRead;
use super::ReadOnlyAppendableNumericIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::histogram::Histogram;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::StorageType;

impl<T: Encodable + Numericable + Send + Sync + Default + StoredValue, S: UniversalRead>
    NumericIndexRead<T> for ReadOnlyAppendableNumericIndex<T, S>
where
    Vec<T>: Blob,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool> {
        Ok(self.in_memory_index.check_values_any(idx, check_fn))
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        _is_stopped: &AtomicBool,
        check_fn: impl Fn(&T) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        check_each_sequential(items, |idx| self.check_values_any(idx, &check_fn), on_match)
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = T> + '_>>> {
        Ok(self.in_memory_index.get_values(idx))
    }

    fn for_each_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, T),
    ) -> OperationResult<()> {
        self.in_memory_index.for_each_value(items, is_stopped, f)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        Ok(self.in_memory_index.values_count(idx))
    }

    fn total_unique_values_count(&self) -> OperationResult<usize> {
        Ok(self.in_memory_index.total_unique_values_count())
    }

    fn values_range<'a>(
        &'a self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        Ok(self.in_memory_index.values_range(start_bound, end_bound))
    }

    fn orderable_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + '_>
    {
        Ok(self
            .in_memory_index
            .orderable_values_range(start_bound, end_bound)
            .map(Ok))
    }

    fn get_histogram(&self) -> &Histogram<T> {
        self.in_memory_index.get_histogram()
    }

    fn get_points_count(&self) -> usize {
        self.in_memory_index.get_points_count()
    }

    fn get_max_values_per_point(&self) -> usize {
        self.in_memory_index.get_max_values_per_point()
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
        "read_only_appendable_numeric"
    }
}
