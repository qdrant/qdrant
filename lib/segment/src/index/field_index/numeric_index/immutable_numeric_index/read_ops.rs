use std::ops::Bound;
use std::sync::atomic::AtomicBool;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::Encodable;
use super::super::numeric_index_read::NumericIndexRead;
use super::ImmutableNumericIndex;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::field_index::histogram::Histogram;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::field_index::utils::check_each_sequential;
use crate::index::payload_config::{ImmutableLayout, StorageType};

impl<T, S> ImmutableNumericIndex<T, S>
where
    T: Encodable + Numericable + StoredValue + Default,
    S: UniversalRead,
{
    pub(super) fn compute_ram_usage_bytes(&self) -> usize {
        let Self {
            map,
            histogram,
            points_count: _,
            max_values_per_point: _,
            point_to_values,
            storage: _,
            cached_ram_usage_bytes: _,
        } = self;

        map.ram_usage_bytes() + histogram.ram_usage_bytes() + point_to_values.ram_usage_bytes()
    }
}

impl<T, S> NumericIndexRead<T> for ImmutableNumericIndex<T, S>
where
    Vec<T>: Blob,
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    S: UniversalRead,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool> {
        Ok(self.point_to_values.check_values_any(idx, |v| check_fn(v)))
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
        Ok(self
            .point_to_values
            .get_values(idx)
            .map(|iter| Box::new(iter.copied()) as Box<dyn Iterator<Item = T>>))
    }

    fn for_each_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        mut f: impl FnMut(U, T),
    ) -> OperationResult<()> {
        for (tag, idx) in items {
            check_process_stopped(is_stopped)?;
            let values = self.point_to_values.get_values(idx).into_iter().flatten();
            values.for_each(|value| f(tag, *value));
        }
        Ok(())
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        Ok(self.point_to_values.get_values_count(idx))
    }

    fn total_unique_values_count(&self) -> OperationResult<usize> {
        Ok(self.map.len())
    }

    fn values_range<'a>(
        &'a self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        Ok(self
            .map
            .values_range(start_bound, end_bound)
            .map(|Point { idx, .. }| idx))
    }

    fn orderable_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + '_>
    {
        Ok(self
            .map
            .values_range(start_bound, end_bound)
            .map(|Point { val, idx, .. }| Ok((val, idx))))
    }

    /// Cheap `O(log n)` boundary search over the precomputed sorted vector.
    fn values_range_size(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<usize> {
        let iterator = self.map.values_range(start_bound, end_bound);
        Ok(iterator.end_index - iterator.start_index)
    }

    fn get_histogram(&self) -> &Histogram<T> {
        &self.histogram
    }

    fn get_points_count(&self) -> usize {
        self.points_count
    }

    fn get_max_values_per_point(&self) -> usize {
        self.max_values_per_point
    }

    fn storage_type(&self) -> StorageType {
        StorageType::Mmap {
            layout: ImmutableLayout::Heap,
        }
    }

    /// Approximate RAM usage in bytes for in-memory structures (cached at construction).
    fn ram_usage_bytes(&self) -> usize {
        self.cached_ram_usage_bytes
    }

    fn telemetry_index_type(&self) -> &'static str {
        "immutable_numeric"
    }
}
