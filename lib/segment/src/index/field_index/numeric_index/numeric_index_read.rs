use std::ops::Bound;
use std::sync::atomic::AtomicBool;

use common::types::PointOffsetType;
use common::universal_io::UserData;

use super::Encodable;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::histogram::Histogram;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::payload_config::StorageType;
use crate::index::query_optimization::point_sink::{PointSink, push_all};
use crate::telemetry::PayloadIndexTelemetry;

/// Read-only operations supported by every numeric-index storage variant
/// ([`super::mutable_numeric_index::MutableNumericIndex`],
/// [`super::immutable_numeric_index::ImmutableNumericIndex`],
/// [`super::mmap_numeric_index::UniversalNumericIndex`]).
///
/// Signatures are unified across variants so the enum-level dispatcher in
/// [`NumericIndexInner`] can call them generically.
///
/// [`NumericIndexInner`]: super::NumericIndexInner
pub trait NumericIndexRead<T: Encodable + Numericable + Default + StoredValue> {
    /// Returns an error if the underlying mmap read fails, so a transient IO
    /// failure surfaces to the caller instead of being silently reported as
    /// "no match".
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool>;

    /// Batched counterpart of [`Self::check_values_any`].
    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&T) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()>;

    /// Values of point `idx`, `None` if it has none or is deleted.
    ///
    /// Returns an error if a read fails, rather than reporting the point as
    /// having no values.
    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = T> + '_>>>;

    /// Batched counterpart of [`Self::get_values`].
    fn for_each_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        f: impl FnMut(U, T),
    ) -> OperationResult<()>;

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>>;

    fn total_unique_values_count(&self) -> OperationResult<usize>;

    fn values_range<'a>(
        &'a self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a>;

    /// Pushes the points of [`Self::values_range`] into `sink`, in any order. A
    /// point of several values can repeat.
    fn push_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
        sink: &mut impl PointSink,
    ) -> OperationResult<()> {
        push_all(self.values_range(start_bound, end_bound)?, sink);
        Ok(())
    }

    /// Bytes to read from storage for the points of [`Self::values_range`],
    /// with the price of the requests. `None` if they are in RAM.
    fn values_range_bytes(
        &self,
        _start_bound: Bound<Point<T>>,
        _end_bound: Bound<Point<T>>,
    ) -> OperationResult<Option<u64>> {
        Ok(None)
    }

    /// Pairs of the range in ascending order, double-ended for descending.
    ///
    /// Each item is a result: a variant may read the range lazily, so a read
    /// can fail during iteration.
    fn orderable_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + '_>;

    /// Number of `(value, point)` pairs in the given range.
    ///
    /// The default counts [`Self::values_range`]; variants with a
    /// precomputed sorted container (`Immutable` / `Mmap`) override it with
    /// an `O(log n)` boundary search.
    fn values_range_size(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<usize> {
        Ok(self.values_range(start_bound, end_bound)?.count())
    }

    fn get_histogram(&self) -> &Histogram<T>;

    fn get_points_count(&self) -> usize;

    fn get_max_values_per_point(&self) -> usize;

    fn storage_type(&self) -> StorageType;

    fn ram_usage_bytes(&self) -> usize;

    /// Per-variant telemetry tag (e.g. `"mutable_numeric"`, `"mmap_numeric"`).
    /// Used by the default [`Self::get_telemetry_data`] to fill the
    /// `index_type` field. Mirrors [`MapIndexRead::telemetry_index_type`][1].
    ///
    /// [1]: crate::index::field_index::map_index::read_ops::MapIndexRead::telemetry_index_type
    fn telemetry_index_type(&self) -> &'static str;

    // Default-method helpers derived from the required methods above.

    fn values_is_empty(&self, idx: PointOffsetType) -> OperationResult<bool> {
        Ok(self.values_count(idx)?.unwrap_or(0) == 0)
    }

    fn get_telemetry_data(&self) -> PayloadIndexTelemetry {
        PayloadIndexTelemetry {
            field_name: None,
            points_count: self.get_points_count(),
            points_values_count: self.get_histogram().get_total_count(),
            histogram_bucket_size: Some(self.get_histogram().current_bucket_size()),
            index_type: self.telemetry_index_type(),
        }
    }
}
