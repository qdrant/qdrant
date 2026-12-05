use std::path::PathBuf;

use common::types::PointOffsetType;
use serde_json::Value;

use crate::common::Flusher;
use crate::common::operation_error::OperationResult;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition};
use crate::index::query_optimization::point_sink::PointSink;
use crate::json_path::JsonPath;
use crate::types::{FieldCondition, PayloadKeyType};

/// Read-only operations available on every payload field index.
///
/// Split out from [`PayloadFieldIndex`] so consumers that only need to
/// query the index (filtering, cardinality, payload-block iteration) can
/// be generic over `F: PayloadFieldIndexRead` without depending on
/// storage-lifecycle methods. Also a supertrait of
/// [`FieldIndexRead`](super::field_index_read::FieldIndexRead), so
/// `F: FieldIndexRead` consumers get these methods directly.
pub trait PayloadFieldIndexRead {
    /// Return number of points with at least one value indexed in here
    ///
    /// Fallible: an index whose backing data is materialized on demand (the
    /// read-only bool index) has to read it to count. See
    /// [`RoaringFlagsRead::get_bitmap`](crate::common::flags::roaring_flags::RoaringFlagsRead::get_bitmap).
    fn count_indexed_points(&self) -> OperationResult<usize>;

    /// Get iterator over points fitting given `condition`
    /// Return `None` if condition does not match the index type
    fn filter<'a>(
        &'a self,
        condition: &'a FieldCondition,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>>;

    /// Push the points fitting `condition` into `sink`.
    /// Returns `false`, pushing nothing, if the condition does not match the index type.
    ///
    /// The points are those of [`Self::filter`], but may come in any order and repeat. An
    /// index that can only read its posting lists inside a callback pushes from there,
    /// instead of collecting every point to return an iterator. Others push the points of
    /// [`Self::filter`] with [`push_filtered`](crate::index::query_optimization::point_sink::push_filtered).
    #[must_use = "`false` means the index did not handle the condition"]
    fn filter_into(
        &self,
        condition: &FieldCondition,
        sink: &mut impl PointSink,
    ) -> OperationResult<bool>
    where
        // Generic over the sink, so not callable through `dyn PayloadFieldIndex`.
        Self: Sized;

    /// Return estimation of amount of points which satisfy given condition.
    /// Returns `Ok(None)` if the condition does not match the index type
    fn estimate_cardinality(
        &self,
        condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>>;

    /// Estimate `condition` over the elements of this per-element index, before translating
    /// element offsets to points. Returns `None` for indexes that are not per-element.
    fn estimate_element_cardinality(
        &self,
        _condition: &FieldCondition,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        Ok(None)
    }

    /// The array key of this per-element index, if it is one.
    fn nested_array_key(&self) -> Option<&JsonPath> {
        None
    }

    /// Number of elements in the array of this per-element index, if it is one.
    fn nested_element_count(&self) -> Option<usize> {
        None
    }

    /// Convert a whole-filter estimation over the nested array to an estimation over
    /// points using array-wide bounds. Returns `None` for indexes that are not per-element.
    fn element_estimation_to_points(
        &self,
        _estimation: CardinalityEstimation,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        Ok(None)
    }

    /// Iterate conditions for payload blocks with minimum size of `threshold`
    /// Required for building HNSW index
    fn for_each_payload_block(
        &self,
        threshold: usize,
        key: PayloadKeyType,
        f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
    ) -> OperationResult<()>;

    /// Convert a field condition into a per-point checker closure, if this
    /// index can serve the condition.
    ///
    /// Returns `None` when the condition is not one this index understands.
    fn condition_checker<'a>(
        &'a self,
        _condition: &FieldCondition,
    ) -> OperationResult<Option<ConditionCheckerEnum<'a>>>;

    /// Index-aware check for conditions that need parameters held by
    /// the index (today: full-text tokenizers).
    ///
    /// Returns `Ok(None)` for index types that don't have such
    /// conditions, `Ok(Some(true))` if the condition is satisfied,
    /// `Ok(Some(false))` if it is not.
    fn special_check_condition(
        &self,
        _condition: &FieldCondition,
        _payload_value: &Value,
    ) -> OperationResult<Option<bool>> {
        Ok(None)
    }
}

/// Storage-lifecycle operations on top of [`PayloadFieldIndexRead`].
///
/// Owners of the index implement this; read-only consumers can depend on the
/// supertrait alone.
pub trait PayloadFieldIndex: PayloadFieldIndexRead {
    /// Remove db content or files of the current payload index
    fn wipe(self) -> OperationResult<()>;

    /// Return function that flushes all pending updates to disk.
    fn flusher(&self) -> Flusher;

    fn files(&self) -> Vec<PathBuf>;

    fn immutable_files(&self) -> Vec<PathBuf>;
}
