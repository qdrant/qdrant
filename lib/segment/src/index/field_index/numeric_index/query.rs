//! Generic query helpers over [`NumericIndexRead`]: cardinality
//! estimation, filtering, payload-block iteration, condition checking,
//! and ordered range streaming.
//!
//! These free functions are written purely against the
//! [`NumericIndexRead`] interface, so every index variant — writable,
//! read-only, or the dispatch enums — can reuse the same query logic
//! without duplicating it.

use std::cmp::{max, min};
use std::ops::Bound;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::str::FromStr;

use blobstore::Blob;
use common::ambient::hw::HwMetric;
use common::condition_checker::{CheckItem, ConditionChecker, Partitioner, Rest, Select};
use common::types::PointOffsetType;
use itertools::Either;
use ordered_float::OrderedFloat;
use uuid::Uuid;

use super::numeric_index_read::NumericIndexRead;
use super::{Encodable, NumericIndexInner, ReadOnlyNumericIndexInner};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::UniversalReadExt;
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::field_index::stat_tools::estimate_multi_value_selection_cardinality;
use crate::index::field_index::utils::check_boundaries;
use crate::index::field_index::{CardinalityEstimation, PayloadBlockCondition, PrimaryCondition};
use crate::types::{
    FieldCondition, FloatPayloadType, IntPayloadType, Match, MatchValue, PayloadKeyType, Range,
    RangeInterface, UuidIntType, ValueVariants,
};

/// Histogram-driven cardinality estimation for a range condition.
pub(super) fn range_cardinality<T, I>(
    index: &I,
    range: &RangeInterface,
) -> OperationResult<CardinalityEstimation>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    let max_values_per_point = index.get_max_values_per_point();
    if max_values_per_point == 0 {
        return Ok(CardinalityEstimation::exact(0));
    }

    let range = match range {
        RangeInterface::Float(float_range) => T::from_f64_range(*float_range),
        RangeInterface::DateTime(datetime_range) => {
            datetime_range.map(|dt| T::from_u128(dt.timestamp() as u128))
        }
    };

    // Keep the tighter bound on each side, so a range carrying both `lt`+`lte`
    // (or both `gt`+`gte`) estimates over the same interval the `filter` path
    // scans. See `Range::as_index_key_bounds`.
    let lbound = match (range.lt, range.lte) {
        (Some(lt), Some(lte)) if lt <= lte => Excluded(lt),
        (_, Some(lte)) => Included(lte),
        (Some(lt), None) => Excluded(lt),
        (None, None) => Unbounded,
    };

    let gbound = match (range.gt, range.gte) {
        (Some(gt), Some(gte)) if gt >= gte => Excluded(gt),
        (_, Some(gte)) => Included(gte),
        (Some(gt), None) => Excluded(gt),
        (None, None) => Unbounded,
    };

    let histogram_estimation = index.get_histogram().estimate(gbound, lbound);
    let min_estimation = histogram_estimation.0;
    let max_estimation = histogram_estimation.2;

    let total_values = index.total_unique_values_count()?;
    // Note: max_values_per_point is never zero here because we check it above
    let expected_min = max(
        min_estimation / max_values_per_point,
        max(
            min(1, min_estimation),
            min_estimation.saturating_sub(total_values - index.get_points_count()),
        ),
    );
    let expected_max = min(index.get_points_count(), max_estimation);

    let estimation = estimate_multi_value_selection_cardinality(
        index.get_points_count(),
        total_values,
        histogram_estimation.1,
    )
    .round() as usize;

    Ok(CardinalityEstimation {
        primary_clauses: vec![],
        min: expected_min,
        exp: min(expected_max, max(estimation, expected_min)),
        max: expected_max,
    })
}

/// Estimate the number of points carrying exactly `value`.
pub(super) fn estimate_points<T, I>(index: &I, value: &T) -> OperationResult<usize>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    let start = Bound::Included(Point::new(*value, PointOffsetType::MIN));
    let end = Bound::Included(Point::new(*value, PointOffsetType::MAX));

    // We have to do 2 times binary search in mmap and immutable storage.
    HwMetric::PayloadIndexIoRead
        .bump(2 * ((index.total_unique_values_count()? as f32).log2().ceil() as usize));

    let range_size = index.values_range_size(start, end)?;
    if range_size == 0 {
        return Ok(0);
    }
    let avg_values_per_point =
        index.total_unique_values_count()? as f32 / index.get_points_count() as f32;
    Ok((range_size as f32 / avg_values_per_point).max(1.0).round() as usize)
}

/// The first second of a minute shares index keys with a possible preceding leap second.
/// When a range cuts through that second, fall back to the original payload if any
/// indexed values could be on the other side of the bound.
fn range_needs_payload_check<T, I>(index: &I, range: &RangeInterface) -> OperationResult<bool>
where
    T: Encodable + Numericable + StoredValue + Default,
    I: NumericIndexRead<T>,
{
    let RangeInterface::DateTime(range) = range else {
        return Ok(false);
    };

    const MICROS_PER_SECOND: i64 = 1_000_000;
    for (bound, split_after_bound) in [
        (range.gt, true),
        (range.gte, false),
        (range.lt, false),
        (range.lte, true),
    ] {
        let Some(bound) = bound else { continue };
        let timestamp = bound.timestamp();
        let second = timestamp.div_euclid(MICROS_PER_SECOND);
        if second.rem_euclid(60) != 0 {
            continue;
        }

        let second_start = second * MICROS_PER_SECOND;
        let second_end = second_start + MICROS_PER_SECOND;
        let cutoff = timestamp + i64::from(split_after_bound);
        // Leap-second values sort before all ordinary values in the shared
        // second. Only one side of the encoded cutoff can disagree with that
        // ordering, depending on which kind of value the bound represents.
        let (start, end) = if bound.0.timestamp_subsec_micros() >= MICROS_PER_SECOND as u32 {
            (second_start, cutoff)
        } else {
            (cutoff, second_end)
        };
        if start >= end {
            continue;
        }

        let start = Included(Point::new(
            T::from_u128(start as u128),
            PointOffsetType::MIN,
        ));
        let end = Excluded(Point::new(T::from_u128(end as u128), PointOffsetType::MIN));
        if index
            .orderable_values_range(start, end)?
            .next()
            .transpose()?
            .is_some()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Point iterator for a `match`/`range` field condition.
///
/// Returns `Ok(None)` when the condition is not one a numeric index can
/// serve.
pub(super) fn filter<'a, T, I>(
    index: &'a I,
    condition: &FieldCondition,
) -> OperationResult<Option<Box<dyn Iterator<Item = PointOffsetType> + 'a>>>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    if let Some(Match::Value(MatchValue {
        value: ValueVariants::String(keyword),
    })) = &condition.r#match
    {
        let keyword = keyword.as_str();

        if let Ok(uuid) = Uuid::from_str(keyword) {
            let value = T::from_u128(uuid.as_u128());
            let start = Bound::Included(Point::new(value, PointOffsetType::MIN));
            let end = Bound::Included(Point::new(value, PointOffsetType::MAX));
            return Ok(Some(Box::new(index.values_range(start, end)?)));
        }
    }

    let Some(range_cond) = condition.range.as_ref() else {
        return Ok(None);
    };
    if range_needs_payload_check::<T, _>(index, range_cond)? {
        return Ok(None);
    }

    let (start_bound, end_bound) = match range_cond {
        RangeInterface::Float(float_range) => T::from_f64_range(*float_range),
        RangeInterface::DateTime(datetime_range) => {
            datetime_range.map(|dt| T::from_u128(dt.timestamp() as u128))
        }
    }
    .as_index_key_bounds();

    // map.range
    // Panics if range start > end. Panics if range start == end and both bounds are Excluded.
    if !check_boundaries(&start_bound, &end_bound) {
        return Ok(Some(Box::new(std::iter::empty())));
    }

    Ok(Some(Box::new(index.values_range(start_bound, end_bound)?)))
}

/// Cardinality estimation for a `match`/`range` field condition.
pub(super) fn estimate_cardinality<T, I>(
    index: &I,
    condition: &FieldCondition,
) -> OperationResult<Option<CardinalityEstimation>>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    if let Some(Match::Value(MatchValue {
        value: ValueVariants::String(keyword),
    })) = &condition.r#match
    {
        let keyword = keyword.as_str();
        if let Ok(uuid) = Uuid::from_str(keyword) {
            let key = T::from_u128(uuid.as_u128());

            let estimated_count = estimate_points(index, &key)?;
            return Ok(Some(
                CardinalityEstimation::exact(estimated_count)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone()))),
            ));
        }
    }

    let Some(range) = condition.range.as_ref() else {
        return Ok(None);
    };
    if range_needs_payload_check::<T, _>(index, range)? {
        // A primary clause can answer a filter without checking each point's payload.
        return Ok(None);
    }
    let mut cardinality = range_cardinality(index, range)?;
    cardinality.push_primary_clause(PrimaryCondition::Condition(Box::new(condition.clone())));
    Ok(Some(cardinality))
}

/// Iterate histogram-balanced payload blocks of at least `threshold` size.
pub(super) fn for_each_payload_block<T, I>(
    index: &I,
    threshold: usize,
    key: PayloadKeyType,
    f: &mut dyn FnMut(PayloadBlockCondition) -> OperationResult<()>,
) -> OperationResult<()>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    let collect_blocks = || -> OperationResult<Vec<PayloadBlockCondition>> {
        let mut lower_bound = Unbounded;
        let mut pre_lower_bound: Option<Bound<T>> = None;
        let mut payload_conditions = Vec::new();

        let value_per_point =
            index.total_unique_values_count()? as f64 / index.get_points_count() as f64;
        let effective_threshold = (threshold as f64 * value_per_point) as usize;

        loop {
            let upper_bound = index
                .get_histogram()
                .get_range_by_size(lower_bound, effective_threshold / 2);

            if let Some(pre_lower_bound) = pre_lower_bound {
                let range = Range {
                    lt: match upper_bound {
                        Excluded(val) => Some(OrderedFloat(val.to_f64())),
                        Included(_) | Unbounded => None,
                    },
                    gt: match pre_lower_bound {
                        Excluded(val) => Some(OrderedFloat(val.to_f64())),
                        Included(_) | Unbounded => None,
                    },
                    gte: match pre_lower_bound {
                        Included(val) => Some(OrderedFloat(val.to_f64())),
                        Excluded(_) | Unbounded => None,
                    },
                    lte: match upper_bound {
                        Included(val) => Some(OrderedFloat(val.to_f64())),
                        Excluded(_) | Unbounded => None,
                    },
                };
                let cardinality = range_cardinality(index, &RangeInterface::Float(range))?;
                let condition = PayloadBlockCondition {
                    condition: FieldCondition::new_range(key.clone(), range),
                    cardinality: cardinality.exp,
                };

                payload_conditions.push(condition);
            } else if upper_bound == Unbounded {
                // One block covers all points
                payload_conditions.push(PayloadBlockCondition {
                    condition: FieldCondition::new_range(
                        key.clone(),
                        Range {
                            gte: None,
                            lte: None,
                            lt: None,
                            gt: None,
                        },
                    ),
                    cardinality: index.get_points_count(),
                });
            }

            pre_lower_bound = Some(lower_bound);

            lower_bound = match upper_bound {
                Included(val) => Excluded(val),
                Excluded(val) => Excluded(val),
                Unbounded => break,
            };
        }
        Ok(payload_conditions)
    };

    collect_blocks()?.into_iter().try_for_each(f)
}

/// Build a per-point checker for a `range` field condition, if the index can
/// serve it.
pub(super) fn condition_checker<'a, T, I>(
    index: &'a I,
    condition: &FieldCondition,
) -> OperationResult<Option<RangeConditionChecker<'a, I, T>>>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    // Destructure explicitly (no `..`) so a new field added to
    // `FieldCondition` forces this function to be revisited.
    let FieldCondition {
        key: _,
        r#match: _,
        range,
        geo_radius: _,
        geo_bounding_box: _,
        geo_polygon: _,
        values_count: _,
        is_empty: _,
        is_null: _,
    } = condition;

    let Some(range) = range.as_ref() else {
        return Ok(None);
    };
    if range_needs_payload_check::<T, _>(index, range)? {
        return Ok(None);
    }
    // Convert the range bounds into the index's storage type `T`.
    // `T::from_f64_range` / `T::from_u128` are total functions provided by
    // `Numericable`, so every numeric variant (Int / Float / Datetime /
    // Uuid) can serve any `RangeInterface` shape. For integer `T`, the
    // float-range conversion rounds each bound *away* from the matching
    // set so fractional bounds keep their `f64`-comparison semantics.
    let typed_range = match range {
        RangeInterface::Float(float_range) => T::from_f64_range(*float_range),
        RangeInterface::DateTime(datetime_range) => {
            datetime_range.map(|dt| T::from_u128(dt.timestamp() as u128))
        }
    };

    Ok(Some(RangeConditionChecker { index, typed_range }))
}

pub struct RangeConditionChecker<'a, I, T> {
    index: &'a I,
    typed_range: Range<T>,
}

impl<'a, I, T> RangeConditionChecker<'a, I, T> {
    /// The index whose values this checker reads.
    pub fn index(&self) -> &'a I {
        self.index
    }
}

impl<I, T> ConditionChecker for RangeConditionChecker<'_, I, T>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        self.index
            .check_values_any(point_id, |value| self.typed_range.check_range(*value))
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
            |value| self.typed_range.check_range(*value),
            |item, matched| p.write(item, matched == select.is_match()),
        )?;
        Ok(p.finish())
    }
}

pub trait NumericIndexValue: Encodable + Numericable + StoredValue + Send + Sync + Default
where
    Vec<Self>: Blob,
{
    fn condition_checker_writable<'a>(
        checker: RangeConditionChecker<'a, NumericIndexInner<Self>, Self>,
    ) -> ConditionCheckerEnum<'a>;

    fn condition_checker_read_only<'a, S: UniversalReadExt>(
        checker: RangeConditionChecker<'a, ReadOnlyNumericIndexInner<Self, S>, Self>,
    ) -> ConditionCheckerEnum<'a>;
}

impl NumericIndexValue for IntPayloadType {
    fn condition_checker_writable<'a>(
        checker: RangeConditionChecker<'a, NumericIndexInner<Self>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        ConditionCheckerEnum::NumericIntWritable(checker)
    }

    fn condition_checker_read_only<'a, S: UniversalReadExt>(
        checker: RangeConditionChecker<'a, ReadOnlyNumericIndexInner<Self, S>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        S::condition_checker_numeric_int(checker)
    }
}

impl NumericIndexValue for FloatPayloadType {
    fn condition_checker_writable<'a>(
        checker: RangeConditionChecker<'a, NumericIndexInner<Self>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        ConditionCheckerEnum::NumericFloatWritable(checker)
    }

    fn condition_checker_read_only<'a, S: UniversalReadExt>(
        checker: RangeConditionChecker<'a, ReadOnlyNumericIndexInner<Self, S>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        S::condition_checker_numeric_float(checker)
    }
}

impl NumericIndexValue for UuidIntType {
    fn condition_checker_writable<'a>(
        checker: RangeConditionChecker<'a, NumericIndexInner<Self>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        ConditionCheckerEnum::NumericUuidWritable(checker)
    }

    fn condition_checker_read_only<'a, S: UniversalReadExt>(
        checker: RangeConditionChecker<'a, ReadOnlyNumericIndexInner<Self, S>, Self>,
    ) -> ConditionCheckerEnum<'a> {
        S::condition_checker_numeric_uuid(checker)
    }
}

/// Stream `(value, point)` pairs of the given range in ascending order.
///
/// The iterator is double-ended, so callers can also walk it in
/// descending order.
pub(super) fn stream_range<'a, T, I>(
    index: &'a I,
    range: &RangeInterface,
) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + 'a>
where
    T: Encodable + Numericable + StoredValue + Send + Sync + Default,
    I: NumericIndexRead<T>,
{
    let range = match range {
        RangeInterface::Float(float_range) => T::from_f64_range(*float_range),
        RangeInterface::DateTime(datetime_range) => {
            datetime_range.map(|dt| T::from_u128(dt.timestamp() as u128))
        }
    };
    let (start_bound, end_bound) = range.as_index_key_bounds();

    // map.range
    // Panics if range start > end. Panics if range start == end and both bounds are Excluded.
    if !check_boundaries(&start_bound, &end_bound) {
        return Ok(Either::Left(std::iter::empty()));
    }

    Ok(Either::Right(
        index.orderable_values_range(start_bound, end_bound)?,
    ))
}
