//! [`NumericIndexRead`] and [`PayloadFieldIndexRead`] impls for
//! [`ReadOnlyNumericIndex`], forwarding to the inner storage-variant enum.

use std::ops::Bound;
use std::sync::atomic::AtomicBool;

use blobstore::Blob;
use common::types::PointOffsetType;
use common::universal_io::{UniversalRead, UserData};

use super::super::numeric_index_read::NumericIndexRead;
use super::super::{Encodable, NumericIndexValue};
use super::ReadOnlyNumericIndex;
use crate::common::operation_error::OperationResult;
use crate::index::UniversalReadExt;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::histogram::Histogram;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::field_index::{
    CardinalityEstimation, PayloadBlockCondition, PayloadFieldIndexRead,
};
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::PointSink;
use crate::types::{FieldCondition, PayloadKeyType};

impl<T: Encodable + Numericable + StoredValue + Send + Sync + Default, P, S: UniversalRead>
    NumericIndexRead<T> for ReadOnlyNumericIndex<T, P, S>
where
    Vec<T>: Blob,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool> {
        self.inner.check_values_any(idx, check_fn)
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&T) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        self.inner
            .for_each_matching_value(items, check_fn, on_match)
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = T> + '_>>> {
        self.inner.get_values(idx)
    }

    fn for_each_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, T),
    ) -> OperationResult<()> {
        self.inner.for_each_value(items, is_stopped, f)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        self.inner.values_count(idx)
    }

    fn total_unique_values_count(&self) -> OperationResult<usize> {
        self.inner.total_unique_values_count()
    }

    fn values_range<'a>(
        &'a self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        self.inner.values_range(start_bound, end_bound)
    }

    fn push_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
        sink: &mut impl PointSink,
    ) -> OperationResult<()> {
        self.inner.push_values_range(start_bound, end_bound, sink)
    }

    fn values_range_bytes(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<Option<u64>> {
        self.inner.values_range_bytes(start_bound, end_bound)
    }

    fn orderable_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + '_>
    {
        self.inner.orderable_values_range(start_bound, end_bound)
    }

    fn get_histogram(&self) -> &Histogram<T> {
        self.inner.get_histogram()
    }

    fn get_points_count(&self) -> usize {
        self.inner.get_points_count()
    }

    fn get_max_values_per_point(&self) -> usize {
        self.inner.get_max_values_per_point()
    }

    fn storage_type(&self) -> StorageType {
        self.inner.storage_type()
    }

    fn ram_usage_bytes(&self) -> usize {
        self.inner.ram_usage_bytes()
    }

    fn telemetry_index_type(&self) -> &'static str {
        self.inner.telemetry_index_type()
    }
}

impl<T: NumericIndexValue, P, S: UniversalReadExt> PayloadFieldIndexRead
    for ReadOnlyNumericIndex<T, P, S>
where
    Vec<T>: Blob,
{
    fn count_indexed_points(&self) -> OperationResult<usize> {
        self.inner.count_indexed_points()
    }

    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>> {
        self.inner.filter(condition)
    }

    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool> {
        self.inner.filter_into(condition, sink)
    }

    fn list_bytes(&self, condition: &FieldCondition) -> OperationResult<Option<u64>> {
        self.inner.list_bytes(condition)
    }

    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        self.inner.estimate_cardinality(condition)
    }

    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()> {
        self.inner.for_each_payload_block(threshold, key, f)
    }

    fn condition_checker<'a>(
        &'a self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>> {
        self.inner.condition_checker(condition)
    }
}
