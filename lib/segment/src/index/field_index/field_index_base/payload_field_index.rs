use std::path::PathBuf;

use common::types::PointOffsetType;
use serde_json::Value;

use crate::common::Flusher;
use crate::common::operation_error::OperationResult;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition};
use crate::index::query_optimization::point_sink::PointSink;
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

    /// Whether every point holds at most one value in this index. `false` if unknown.
    ///
    /// Then a point holding a value a condition rejects holds no value it accepts, so the
    /// points a condition rejects are read without checking them (see
    /// [`materialize_plan`](crate::index::query_optimization::materialize_plan)).
    fn is_single_valued(&self) -> bool {
        false
    }

    /// Push every point of `0..total_points` that holds no value in this index into
    /// `sink`, read from memory. Deleted points may be pushed too.
    ///
    /// Returns `false`, pushing nothing, if the index can't tell from memory: its
    /// conditions are then never read as the points they reject.
    #[must_use = "`false` means the index can't list the points without values"]
    fn points_without_values_into(
        &self,
        _total_points: usize,
        _sink: &mut impl PointSink,
    ) -> OperationResult<bool>
    where
        Self: Sized,
    {
        Ok(false)
    }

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
