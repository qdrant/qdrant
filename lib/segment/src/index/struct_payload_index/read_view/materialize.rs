//! Reading one field condition up front, as the points it accepts or rejects.
//!
//! See [`materialize_plan`](crate::index::query_optimization::materialize_plan) for the
//! choice and [`Materialized`] for how the sets merge.

use common::condition_checker::{ConditionChecker as _, Rest, Select};
use common::types::PointOffsetType;

use super::StructPayloadIndexReadView;
use super::materialization::{MaterializationHint, reads_posting_list};
use crate::common::operation_error::OperationResult;
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::{CardinalityEstimation, FieldIndexRead};
use crate::index::query_optimization::complement::rejected_values;
use crate::index::query_optimization::materialize_plan::{ConditionSizes, ExcludeSizes, Side};
use crate::index::query_optimization::materialized::Materialized;
use crate::index::query_optimization::point_set::{PointSet, PointSetBuilder, PointSetContext};
use crate::index::query_optimization::point_sink::PointSink as _;
use crate::payload_storage::PayloadStorageRead;
use crate::types::FieldCondition;
use crate::vector_storage::VectorStorageRead;

impl<P, I, V, F> StructPayloadIndexReadView<'_, P, I, V, F>
where
    P: PayloadStorageRead,
    I: IdTrackerRead,
    V: VectorStorageRead,
    F: FieldIndexRead,
{
    /// Read `condition` up front, as the points it accepts or the points it rejects,
    /// whichever is cheaper, if that costs less than checking the expected points through
    /// the index one by one (see [`ConditionSizes::choose`]).
    ///
    /// A primary condition, whose posting produced the checked points, is read up front
    /// only from a cold index, and only as the points it accepts: in RAM, checking its own
    /// candidates costs less than reading its posting again.
    pub(super) fn materialize(
        &self,
        condition: &FieldCondition,
        is_primary: bool,
        estimation: &CardinalityEstimation,
        hint: MaterializationHint<'_>,
    ) -> OperationResult<Option<Materialized>> {
        if !reads_posting_list(condition) {
            return Ok(None);
        }
        let Some(indexes) = self.field_indexes.get(&condition.key) else {
            return Ok(None);
        };
        let total_points = self.id_tracker.total_point_count();
        let context = hint.point_set_context(total_points);
        let rejected = if is_primary {
            None
        } else {
            rejected_values(condition)
        };
        for index in indexes {
            let cold_index = index.is_cold();
            if is_primary && !cold_index {
                continue;
            }
            if hint.expected_checks.posting_budget(cold_index).is_none() {
                continue;
            }
            let exclude = match &rejected {
                Some(rejected) => exclude_sizes(index, rejected, total_points)?,
                None => None,
            };
            let mut sizes = ConditionSizes {
                include: Some(estimation.exp),
                exclude,
            };
            if sizes.choose(hint.expected_checks, cold_index) == Some(Side::Exclude)
                && let (Some(rejected), Some(exclude)) = (&rejected, exclude)
            {
                if let Some(set) =
                    read_rejected(index, condition, rejected, exclude, total_points, context)?
                {
                    return Ok(Some(Materialized::Exclude(set)));
                }
                // The index can't list its points without values: the accepted side only.
                sizes.exclude = None;
            }
            if sizes.choose(hint.expected_checks, cold_index) == Some(Side::Include) {
                // Pushed straight into the set: an index that reads its postings in a
                // callback doesn't collect them for an iterator first.
                let mut builder = PointSetBuilder::for_posting(estimation.exp, context);
                if index.filter_into(condition, &mut builder)? {
                    return Ok(Some(Materialized::Include(builder.build())));
                }
            }
        }
        Ok(None)
    }
}

/// What reading the points `rejected` stand for costs in `index`, or `None` if the index
/// doesn't serve them.
fn exclude_sizes<F: FieldIndexRead>(
    index: &F,
    rejected: &[FieldCondition],
    total_points: usize,
) -> OperationResult<Option<ExcludeSizes>> {
    let mut rejected_postings = 0usize;
    for condition in rejected {
        let Some(estimation) = index.estimate_cardinality(condition)? else {
            return Ok(None);
        };
        rejected_postings = rejected_postings.saturating_add(estimation.exp);
    }
    Ok(Some(ExcludeSizes {
        rejected_postings,
        without_values: total_points.saturating_sub(index.count_indexed_points()?),
        scanned_points: total_points,
        recheck: !index.is_single_valued(),
    }))
}

/// The points `condition` rejects in `index`: those without a value, and those of the
/// postings of `rejected` that hold no value `condition` accepts.
///
/// `None` if the index can't list its points without values or doesn't serve `rejected`.
fn read_rejected<F: FieldIndexRead>(
    index: &F,
    condition: &FieldCondition,
    rejected: &[FieldCondition],
    sizes: ExcludeSizes,
    total_points: usize,
    context: PointSetContext,
) -> OperationResult<Option<PointSet>> {
    let mut builder = PointSetBuilder::for_posting(sizes.set_len(), context);
    if !index.points_without_values_into(total_points, &mut builder)? {
        return Ok(None);
    }
    if !sizes.recheck {
        // A point holds one value: in a rejected posting, it holds no accepted one.
        for condition in rejected {
            if !index.filter_into(condition, &mut builder)? {
                return Ok(None);
            }
        }
        return Ok(Some(builder.build()));
    }
    // A point of a rejected posting may also hold an accepted value: check each once, in
    // one batch, and keep those that don't match.
    let mut candidates: Vec<PointOffsetType> = Vec::with_capacity(sizes.rejected_postings);
    for condition in rejected {
        if !index.filter_into(condition, &mut candidates)? {
            return Ok(None);
        }
    }
    candidates.sort_unstable();
    candidates.dedup();
    let Some(checker) = index.condition_checker(condition)? else {
        return Ok(None);
    };
    let rejecting = checker.check_batched(&mut candidates, Select::NonMatches, Rest::Discard)?;
    builder.extend_from_slice(&candidates[..rejecting]);
    Ok(Some(builder.build()))
}
