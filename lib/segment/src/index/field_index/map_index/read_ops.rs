use std::borrow::{Borrow, Cow};
use std::hash::{BuildHasher, Hash};

use blobstore::Blob;
use common::bitvec::BitVec;
use common::condition_checker::{CheckItem, ConditionChecker, Partitioner, Rest, Select};
use common::types::PointOffsetType;
use common::universal_io::UserData;
use fnv::FnvBuildHasher;
use indexmap::IndexSet;
use memchr::memmem::Finder;

use super::key::MapIndexKey;
use super::{IdIter, MapIndex};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::CardinalityEstimation;
use crate::index::field_index::stat_tools::number_of_selected_points;
use crate::index::payload_config::{IndexMutability, StorageType};
use crate::payload_storage::condition_checker::INDEXSET_ITER_THRESHOLD;
use crate::telemetry::PayloadIndexTelemetry;

/// How [`for_each_point_except`] reaches the points of the kept values.
#[derive(Clone, Copy)]
enum ExceptRead {
    /// Walk every value together with its posting.
    AllPostings,
    /// Walk the values, then look up the kept ones in one batch.
    KeptValues,
}

/// Calls `f` for every point of every value that is not in `excluded`.
fn for_each_point_except<'a, N, I, K, A>(
    index: &I,
    excluded: &IndexSet<K, A>,
    read: ExceptRead,
    mut f: impl FnMut(PointOffsetType),
) -> OperationResult<()>
where
    N: MapIndexKey + ?Sized + 'a,
    I: MapIndexRead<'a, N>,
    A: BuildHasher,
    K: Borrow<N> + Hash + Eq,
{
    match read {
        ExceptRead::AllPostings => index.for_each_value_map(|key, points| {
            if !excluded.contains(key.borrow()) {
                points.for_each(&mut f);
            }
            Ok(())
        }),
        ExceptRead::KeptValues => {
            let mut kept = Vec::new();
            index.for_each_value(|key| {
                if !excluded.contains(key.borrow()) {
                    kept.push(MapIndexKey::to_owned(key));
                }
                Ok(())
            })?;
            index.for_values_map(kept.iter().map(Borrow::borrow), |_, points| {
                points.for_each(&mut f);
                Ok(())
            })
        }
    }
}

/// Read-only operations supported by every map-index storage variant
/// ([`super::mutable_map_index::MutableMapIndex`],
/// [`super::immutable_map_index::ImmutableMapIndex`],
/// [`super::on_disk_map_index::OnDiskMapIndex`]).
///
/// Signatures are unified across variants so the enum-level dispatcher in
/// [`MapIndex`] can call them generically.
pub trait MapIndexRead<'a, N: MapIndexKey + ?Sized + 'a>: Sized {
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool>;

    /// Batched counterpart of [`Self::check_values_any`].
    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&N) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()>;

    fn get_values(
        &'a self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<impl Iterator<Item = Cow<'a, N>> + 'a>>;

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>>;

    fn get_indexed_points(&self) -> usize;

    fn get_values_count(&self) -> usize;

    fn get_unique_values_count(&self) -> usize;

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>>;

    /// Batched counterpart of [`Self::get_count_for_value`].
    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()>;

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>>;

    fn for_each_value(&self, f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()>;

    /// Whether [`Self::for_each_value`] reads the values without their postings.
    /// If not, it reads as much as [`Self::for_each_value_map`].
    fn for_each_value_skips_postings(&self) -> bool {
        true
    }

    /// Iterate `(value, count)` pairs.
    ///
    /// `deferred_internal_id` (mutable / mmap only) restricts the count to
    /// point IDs strictly less than the given value. The immutable variant
    /// does not support deferred filtering and asserts the argument is `None`.
    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()>;

    fn for_each_value_map(
        &self,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()>;

    fn storage_type(&self) -> StorageType;

    fn ram_usage_bytes(&self) -> usize;

    /// Per-variant telemetry tag (e.g. `"mutable_map"`, `"mmap_map"`,
    /// `"read_only_map"`). Used by the default [`Self::get_telemetry_data`]
    /// to fill the `index_type` field. Mirrors
    /// [`NullIndexRead::telemetry_index_type`][1].
    ///
    /// [1]: crate::index::field_index::null_index::NullIndexRead::telemetry_index_type
    fn telemetry_index_type(&self) -> &'static str;

    // Default-method helpers derived from the required methods above.
    //
    // Kept here (rather than as inherent methods on a single concrete type) so
    // that every `MapIndexRead<N>` impl — `MapIndex<N>`, `ReadOnlyMapIndex<N, S>`,
    // and the leaf variants — exposes them via the same call syntax.

    /// True if every currently indexed point holds exactly one indexed value.
    fn is_single_valued(&self) -> bool {
        let points_count = self.get_indexed_points();
        points_count > 0 && self.get_values_count() == points_count
    }

    /// Estimate the cardinality of pairwise-disjoint exact values on a single-valued
    /// map index using a single batched lookup.
    ///
    /// For on-disk indexes whose stored posting counts include runtime deletions
    /// (`get_values_count() > get_indexed_points()` while certified single-valued),
    /// converts the build-time posting sum into deletion-aware live bounds rather than
    /// treating it as an exact live count.
    fn estimate_disjoint_values<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
    ) -> OperationResult<CardinalityEstimation> {
        let mut raw_sum = 0usize;
        self.count_for_values_batch(values, |count| {
            raw_sum = raw_sum.saturating_add(count.unwrap_or(0));
        })?;
        let live_points = self.get_indexed_points();
        if live_points == 0 || raw_sum == 0 {
            return Ok(CardinalityEstimation::exact(0));
        }
        let build_points = self.get_values_count();
        if self.is_single_valued() && build_points > live_points {
            let deleted = build_points - live_points;
            let min = raw_sum.saturating_sub(deleted).min(live_points);
            let max = raw_sum.min(live_points);
            let exp = ((raw_sum as f64 * (live_points as f64 / build_points as f64)).round()
                as usize)
                .clamp(min, max);
            return Ok(CardinalityEstimation {
                primary_clauses: vec![],
                min,
                exp,
                max,
            });
        }
        Ok(CardinalityEstimation::exact(raw_sum.min(live_points)))
    }

    fn get_telemetry_data(&self) -> PayloadIndexTelemetry {
        PayloadIndexTelemetry {
            field_name: None,
            points_count: self.get_indexed_points(),
            points_values_count: self.get_values_count(),
            histogram_bucket_size: None,
            index_type: self.telemetry_index_type(),
        }
    }

    fn values_is_empty(&self, idx: PointOffsetType) -> OperationResult<bool> {
        Ok(self.values_count(idx)?.unwrap_or(0) == 0)
    }

    /// Use each value's posting of point ids, invoking `f` once per value.
    ///
    /// Order of invocations is not guaranteed.
    fn for_values_map<V: Borrow<N>>(
        &self,
        values: impl Iterator<Item = V>,
        mut f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        for value in values {
            let value = value.borrow();
            let mut ids = self.get_iterator(value)?;
            f(value, &mut ids)?;
        }
        Ok(())
    }

    /// Iterator over deduplicated points matching **any** of the given `values`.
    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>>;

    fn match_cardinality(&self, value: &N) -> OperationResult<CardinalityEstimation> {
        let values_count = self.get_count_for_value(value)?.unwrap_or(0);
        Ok(CardinalityEstimation::exact(values_count))
    }

    /// Estimates cardinality for `except` clause
    ///
    /// # Arguments
    ///
    /// * 'excluded' - distinct values, which are not considered as matching
    ///
    /// # Returns
    ///
    /// * `CardinalityEstimation` - estimation of cardinality
    fn except_cardinality<K, A>(
        &self,
        excluded: &IndexSet<K, A>,
    ) -> OperationResult<CardinalityEstimation>
    where
        A: BuildHasher,
        K: Borrow<N> + Hash + Eq,
    {
        // Minimal case: we exclude as many points as possible.
        // Only count excluded values that actually exist in this segment's index,
        // otherwise values present only in other segments would inflate the subtraction
        // against `get_unique_values_count()` and falsely collapse `max_values_per_point` to 0.
        // `excluded` is a set, so every value is counted at most once.
        let mut total_excluded_value_count = 0usize;
        let mut excluded_unique_values_count = 0usize;
        self.count_for_values_batch(excluded.iter().map(Borrow::borrow), |count| {
            if let Some(count) = count {
                excluded_unique_values_count += 1;
                total_excluded_value_count += count;
            }
        })?;

        debug_assert!(total_excluded_value_count <= self.get_values_count());
        debug_assert!(excluded_unique_values_count <= self.get_unique_values_count());

        let live_points = self.get_indexed_points();
        let build_points = self.get_values_count();
        let non_excluded_values_count = build_points.saturating_sub(total_excluded_value_count);
        let max_values_per_point = self
            .get_unique_values_count()
            .saturating_sub(excluded_unique_values_count);

        if live_points == 0 || non_excluded_values_count == 0 || max_values_per_point == 0 {
            debug_assert!(live_points == 0 || non_excluded_values_count == 0);
            return Ok(CardinalityEstimation::exact(0));
        }

        // For single-valued on-disk indexes whose stored posting counts include runtime
        // deletions (`build_points > live_points`), derive deletion-aware bounds directly
        // from the surviving build-time count instead of mixing build-time values with live
        // points via `div_ceil`.
        if self.is_single_valued() && build_points > live_points {
            let deleted = build_points - live_points;
            let min = non_excluded_values_count
                .saturating_sub(deleted)
                .min(live_points);
            let max = non_excluded_values_count.min(live_points);
            let exp = ((non_excluded_values_count as f64
                * (live_points as f64 / build_points as f64))
                .round() as usize)
                .clamp(min, max);
            return Ok(CardinalityEstimation {
                primary_clauses: vec![],
                min,
                exp,
                max,
            });
        }

        let min_not_excluded_by_values = non_excluded_values_count.div_ceil(max_values_per_point);

        let min =
            min_not_excluded_by_values.max(live_points.saturating_sub(total_excluded_value_count));

        let max = live_points.min(non_excluded_values_count);

        let exp = number_of_selected_points(live_points, non_excluded_values_count)
            .max(min)
            .min(max);

        Ok(CardinalityEstimation {
            primary_clauses: vec![],
            min,
            exp,
            max,
        })
    }

    fn except_set<K, A>(
        &'a self,
        excluded: &IndexSet<K, A>,
    ) -> OperationResult<Box<dyn Iterator<Item = PointOffsetType> + 'a>>
    where
        A: BuildHasher,
        K: Borrow<N> + Hash + Eq,
    {
        // Same rule as `posting_prefers_bits`: a bitset over the indexed points is cheaper
        // once the list of matching points would be as large.
        let mut excluded_values = 0;
        self.count_for_values_batch(excluded.iter().map(Borrow::borrow), |count| {
            excluded_values += count.unwrap_or(0);
        })?;
        let max_points = self.get_values_count().saturating_sub(excluded_values);
        let bitset_bytes = self.get_indexed_points().div_ceil(8);
        // Most postings are excluded: look the kept values up rather than read every posting,
        // unless the walk over the values reads every posting anyway.
        let read = if excluded_values > max_points && self.for_each_value_skips_postings() {
            ExceptRead::KeptValues
        } else {
            ExceptRead::AllPostings
        };

        let mut points = Vec::new();
        if max_points * size_of::<PointOffsetType>() >= bitset_bytes {
            let mut seen = BitVec::new();
            for_each_point_except(self, excluded, read, |point| {
                let idx = point as usize;
                if idx >= seen.len() {
                    // Grow geometrically: points usually arrive in ascending order.
                    seen.resize((idx + 1).max(2 * seen.len()), false);
                }
                if !seen.replace(idx, true) {
                    points.push(point);
                }
            })?;
        } else {
            let mut seen =
                ahash::HashSet::with_capacity_and_hasher(max_points, ahash::RandomState::new());
            for_each_point_except(self, excluded, read, |point| {
                if seen.insert(point) {
                    points.push(point);
                }
            })?;
        }
        Ok(Box::new(points.into_iter()))
    }

    /// Condition checker for [`crate::types::Match::Value`].
    fn match_value_checker(&'a self, value: impl Borrow<N>) -> MapConditionChecker<'a, N, Self> {
        MapConditionChecker {
            index: self,

            predicate: MapPredicate::Value(<N as MapIndexKey>::to_owned(value.borrow())),
        }
    }

    /// Condition checker for [`crate::types::Match::Prefix`].
    ///
    /// Checks a point's values through the forward index, so it works in
    /// every variant regardless of whether prefix structures were built.
    fn match_prefix_checker(&'a self, prefix: impl Borrow<N>) -> MapConditionChecker<'a, N, Self> {
        MapConditionChecker {
            index: self,

            predicate: MapPredicate::Prefix(<N as MapIndexKey>::to_owned(prefix.borrow())),
        }
    }

    /// Condition checker for [`crate::types::Match::Substring`].
    fn match_substring_checker(&'a self, substring: &str) -> MapConditionChecker<'a, N, Self> {
        MapConditionChecker {
            index: self,

            // Built once per condition, not once per checked value.
            predicate: MapPredicate::Substring(Box::new(Finder::new(substring).into_owned())),
        }
    }

    /// Condition checker for
    /// - [`crate::types::Match::Any`] (when `negate` is `false`),
    /// - [`crate::types::Match::Except`] (when `negate` is `true`).
    fn match_any_checker<K, A>(
        &'a self,
        list: IndexSet<K, A>,
        negate: bool,
    ) -> MapConditionChecker<'a, N, Self>
    where
        A: BuildHasher,
        K: Borrow<N> + Hash + Eq,
    {
        let scan = list.len() < INDEXSET_ITER_THRESHOLD;
        let list = list
            .iter()
            .map(|key| <N as MapIndexKey>::to_owned(key.borrow()))
            .collect();
        MapConditionChecker {
            index: self,

            predicate: if scan {
                MapPredicate::AnyScan { list, negate }
            } else {
                MapPredicate::AnyProbe { list, negate }
            },
        }
    }
}

/// Default implementation for [`MapIndexRead::count_for_values_batch`].
pub(super) fn default_count_for_values_batch<'a, 'v, N, T>(
    index: &T,
    values: impl Iterator<Item = &'v N>,
    mut f: impl FnMut(Option<usize>),
) -> OperationResult<()>
where
    N: MapIndexKey + ?Sized + 'a,
    T: MapIndexRead<'a, N>,
{
    for value in values {
        f(index.get_count_for_value(value)?);
    }
    Ok(())
}

impl<'a, N: MapIndexKey + ?Sized + 'a> MapIndexRead<'a, N> for MapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&N) -> bool,
    ) -> OperationResult<bool> {
        match self {
            MapIndex::Mutable(index) => index.check_values_any(idx, check_fn),
            MapIndex::Immutable(index) => index.check_values_any(idx, check_fn),
            MapIndex::OnDisk(index) => index.check_values_any(idx, check_fn),
        }
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&N) -> bool,
        on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.for_each_matching_value(items, check_fn, on_match),
            MapIndex::Immutable(index) => index.for_each_matching_value(items, check_fn, on_match),
            MapIndex::OnDisk(index) => index.for_each_matching_value(items, check_fn, on_match),
        }
    }

    fn get_values(
        &'a self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<impl Iterator<Item = Cow<'a, N>> + 'a>> {
        let values: Option<Box<dyn Iterator<Item = Cow<'a, N>> + 'a>> = match self {
            MapIndex::Mutable(index) => index.get_values(idx)?.map(|values| Box::new(values) as _),
            MapIndex::Immutable(index) => {
                index.get_values(idx)?.map(|values| Box::new(values) as _)
            }
            MapIndex::OnDisk(index) => index.get_values(idx)?.map(|values| Box::new(values) as _),
        };
        Ok(values)
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        match self {
            MapIndex::Mutable(index) => index.values_count(idx),
            MapIndex::Immutable(index) => index.values_count(idx),
            MapIndex::OnDisk(index) => index.values_count(idx),
        }
    }

    fn get_indexed_points(&self) -> usize {
        match self {
            MapIndex::Mutable(index) => index.get_indexed_points(),
            MapIndex::Immutable(index) => index.get_indexed_points(),
            MapIndex::OnDisk(index) => index.get_indexed_points(),
        }
    }

    fn get_values_count(&self) -> usize {
        match self {
            MapIndex::Mutable(index) => index.get_values_count(),
            MapIndex::Immutable(index) => index.get_values_count(),
            MapIndex::OnDisk(index) => index.get_values_count(),
        }
    }

    fn is_single_valued(&self) -> bool {
        match self {
            MapIndex::Mutable(index) => index.is_single_valued(),
            MapIndex::Immutable(index) => index.is_single_valued(),
            MapIndex::OnDisk(index) => index.is_single_valued(),
        }
    }

    fn get_unique_values_count(&self) -> usize {
        match self {
            MapIndex::Mutable(index) => index.get_unique_values_count(),
            MapIndex::Immutable(index) => index.get_unique_values_count(),
            MapIndex::OnDisk(index) => index.get_unique_values_count(),
        }
    }

    fn get_count_for_value(&self, value: &N) -> OperationResult<Option<usize>> {
        match self {
            MapIndex::Mutable(index) => index.get_count_for_value(value),
            MapIndex::Immutable(index) => index.get_count_for_value(value),
            MapIndex::OnDisk(index) => index.get_count_for_value(value),
        }
    }

    fn count_for_values_batch<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
        f: impl FnMut(Option<usize>),
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.count_for_values_batch(values, f),
            MapIndex::Immutable(index) => index.count_for_values_batch(values, f),
            MapIndex::OnDisk(index) => index.count_for_values_batch(values, f),
        }
    }

    fn get_iterator(&self, value: &N) -> OperationResult<IdIter<'_>> {
        match self {
            MapIndex::Mutable(index) => index.get_iterator(value),
            MapIndex::Immutable(index) => index.get_iterator(value),
            MapIndex::OnDisk(index) => index.get_iterator(value),
        }
    }

    fn for_each_value(&self, f: impl FnMut(&N) -> OperationResult<()>) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.for_each_value(f),
            MapIndex::Immutable(index) => index.for_each_value(f),
            MapIndex::OnDisk(index) => index.for_each_value(f),
        }
    }

    fn for_each_count_per_value(
        &self,
        deferred_internal_id: Option<PointOffsetType>,
        f: impl FnMut(&N, usize) -> OperationResult<()>,
    ) -> OperationResult<()> {
        // The immutable variant does not support deferred filtering — it
        // asserts the argument is `None`. Two reasons we don't implement it:
        //  - We don't have both deferred points and an immutable index.
        //  - It is not trivial (nor performant) to implement correct filtering
        //    for this index variant as it doesn't work well in combination
        //    with the way it handles deletions.
        match self {
            MapIndex::Mutable(index) => index.for_each_count_per_value(deferred_internal_id, f),
            MapIndex::Immutable(index) => index.for_each_count_per_value(deferred_internal_id, f),
            MapIndex::OnDisk(index) => index.for_each_count_per_value(deferred_internal_id, f),
        }
    }

    fn for_each_value_map(
        &self,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.for_each_value_map(f),
            MapIndex::Immutable(index) => index.for_each_value_map(f),
            MapIndex::OnDisk(index) => index.for_each_value_map(f),
        }
    }

    // Dispatch instead of using default impl, for on-disk impl to use batched reads
    fn for_values_map<V: Borrow<N>>(
        &self,
        values: impl Iterator<Item = V>,
        f: impl FnMut(&N, &mut dyn Iterator<Item = PointOffsetType>) -> OperationResult<()>,
    ) -> OperationResult<()> {
        match self {
            MapIndex::Mutable(index) => index.for_values_map(values, f),
            MapIndex::Immutable(index) => index.for_values_map(values, f),
            MapIndex::OnDisk(index) => index.for_values_map(values, f),
        }
    }

    fn iter_for_values<V: Borrow<N> + 'a>(
        &'a self,
        values: impl Iterator<Item = V> + 'a,
    ) -> OperationResult<IdIter<'a>> {
        match self {
            MapIndex::Mutable(index) => index.iter_for_values(values),
            MapIndex::Immutable(index) => index.iter_for_values(values),
            MapIndex::OnDisk(index) => index.iter_for_values(values),
        }
    }

    fn for_each_value_skips_postings(&self) -> bool {
        match self {
            MapIndex::Mutable(index) => index.for_each_value_skips_postings(),
            MapIndex::Immutable(index) => index.for_each_value_skips_postings(),
            MapIndex::OnDisk(index) => index.for_each_value_skips_postings(),
        }
    }

    fn storage_type(&self) -> StorageType {
        match self {
            MapIndex::Mutable(index) => index.storage_type(),
            MapIndex::Immutable(index) => index.storage_type(),
            MapIndex::OnDisk(index) => index.storage_type(),
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        match self {
            MapIndex::Mutable(index) => index.ram_usage_bytes(),
            MapIndex::Immutable(index) => index.ram_usage_bytes(),
            MapIndex::OnDisk(index) => index.ram_usage_bytes(),
        }
    }

    fn telemetry_index_type(&self) -> &'static str {
        match self {
            MapIndex::Mutable(_) => "mutable_map",
            MapIndex::Immutable(_) => "immutable_map",
            MapIndex::OnDisk(_) => "mmap_map",
        }
    }
}

impl<N: MapIndexKey + ?Sized> MapIndex<N>
where
    Vec<<N as MapIndexKey>::Owned>: Blob + Send + Sync,
{
    pub fn get_telemetry_data(&self) -> PayloadIndexTelemetry {
        PayloadIndexTelemetry {
            field_name: None,
            points_count: <Self as MapIndexRead<'_, N>>::get_indexed_points(self),
            points_values_count: <Self as MapIndexRead<'_, N>>::get_values_count(self),
            histogram_bucket_size: None,
            index_type: match self {
                MapIndex::Mutable(_) => "mutable_map",
                MapIndex::Immutable(_) => "immutable_map",
                MapIndex::OnDisk(_) => "mmap_map",
            },
        }
    }

    /// Convenience wrapper around [`MapIndexRead::is_single_valued`].
    pub fn is_single_valued(&self) -> bool {
        <Self as MapIndexRead<'_, N>>::is_single_valued(self)
    }

    /// Convenience wrapper around [`MapIndexRead::estimate_disjoint_values`].
    pub fn estimate_disjoint_values<'v>(
        &self,
        values: impl Iterator<Item = &'v N>,
    ) -> OperationResult<CardinalityEstimation> {
        <Self as MapIndexRead<'_, N>>::estimate_disjoint_values(self, values)
    }

    /// Convenience wrapper around [`MapIndexRead::values_count`] for callers
    /// outside this module who don't have the (`pub(super)`) trait in scope.
    pub fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize> {
        Ok(<Self as MapIndexRead<'_, N>>::values_count(self, idx)?.unwrap_or(0))
    }

    /// Convenience wrapper around [`MapIndexRead::values_is_empty`]; see
    /// [`Self::values_count`] for why.
    pub fn values_is_empty(&self, idx: PointOffsetType) -> OperationResult<bool> {
        <Self as MapIndexRead<'_, N>>::values_is_empty(self, idx)
    }

    /// Convenience wrapper around [`MapIndexRead::get_values`]; see
    /// [`Self::values_count`] for why.
    pub fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = Cow<'_, N>> + '_>>> {
        let values = <Self as MapIndexRead<'_, N>>::get_values(self, idx)?;
        Ok(values.map(|values| Box::new(values) as _))
    }

    /// Convenience wrapper around [`MapIndexRead::ram_usage_bytes`]; see
    /// [`Self::values_count`] for why.
    pub fn ram_usage_bytes(&self) -> usize {
        <Self as MapIndexRead<'_, N>>::ram_usage_bytes(self)
    }

    pub fn is_cold(&self) -> bool {
        match self {
            MapIndex::Mutable(_) => false,
            MapIndex::Immutable(_) => false,
            MapIndex::OnDisk(index) => index.is_cold(),
        }
    }

    pub fn get_mutability_type(&self) -> IndexMutability {
        match self {
            Self::Mutable(_) => IndexMutability::Mutable,
            Self::Immutable(_) => IndexMutability::Immutable,
            Self::OnDisk(_) => IndexMutability::Immutable,
        }
    }

    pub fn get_storage_type(&self) -> StorageType {
        match self {
            Self::Mutable(index) => index.storage_type(),
            Self::Immutable(index) => index.storage_type(),
            Self::OnDisk(index) => index.storage_type(),
        }
    }
}

pub struct MapConditionChecker<'a, N: MapIndexKey + ?Sized, T> {
    index: &'a T,
    predicate: MapPredicate<N>,
}

enum MapPredicate<N: MapIndexKey + ?Sized> {
    /// For [`crate::types::Match::Value`].
    Value(<N as MapIndexKey>::Owned),
    /// For [`crate::types::Match::Prefix`]; meaningful for string keys only
    /// ([`MapIndexKey::starts_with`] is constant `false` elsewhere).
    Prefix(<N as MapIndexKey>::Owned),
    /// For [`crate::types::Match::Substring`]; meaningful for string keys only
    /// ([`MapIndexKey::contains`] is constant `false` elsewhere).
    /// Boxed: a `Finder` is a few hundred bytes and would bloat every checker.
    Substring(Box<Finder<'static>>),
    /// For [`crate::types::Match::Any`] and [`crate::types::Match::Except`],
    /// Linear scan version.
    AnyScan {
        list: IndexSet<<N as MapIndexKey>::Owned, FnvBuildHasher>,
        negate: bool,
    },
    /// For [`crate::types::Match::Any`] and [`crate::types::Match::Except`],
    /// hash-probe version.
    AnyProbe {
        list: IndexSet<<N as MapIndexKey>::Owned, FnvBuildHasher>,
        negate: bool,
    },
}

impl<'a, N, T> ConditionChecker for MapConditionChecker<'a, N, T>
where
    N: MapIndexKey + ?Sized + 'a,
    T: MapIndexRead<'a, N>,
{
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.index
            .check_values_any(point_id, |value| self.matches(value))
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        _rest: Rest,
    ) -> OperationResult<usize> {
        let p = Partitioner::new(ids);
        self.index.for_each_matching_value(
            p.iter().map(|item| (item, item.point_id())),
            |value| self.matches(value),
            |item, matched| p.write(item, matched == select.is_match()),
        )?;
        Ok(p.finish())
    }
}

impl<'a, N: MapIndexKey + ?Sized + 'a, T> MapConditionChecker<'a, N, T> {
    /// The index whose values this checker reads.
    pub fn index(&self) -> &'a T {
        self.index
    }

    /// Whether a single indexed `value` satisfies this checker's predicate.
    fn matches(&self, value: &N) -> bool {
        match &self.predicate {
            MapPredicate::Value(expected) => value == expected.borrow(),
            MapPredicate::Prefix(prefix) => N::starts_with(value, prefix.borrow()),
            MapPredicate::Substring(finder) => N::contains(value, finder),
            MapPredicate::AnyScan { list, negate } => {
                list.iter().any(|key| key.borrow() == value) != *negate
            }
            MapPredicate::AnyProbe { list, negate } => list.contains(value) != *negate,
        }
    }
}
