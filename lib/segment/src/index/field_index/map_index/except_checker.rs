//! `match: except` checked against the points of its excluded values, read up front.
//!
//! See [`crate::index::query_optimization::except_plan`] for when the planner takes this.

use std::borrow::Borrow;

use common::types::PointOffsetType;

use super::key::MapIndexKey;
use super::read_ops::{MapConditionChecker, MapIndexRead, MapPredicate};
use crate::common::operation_error::OperationResult;
use crate::index::query_optimization::except_plan::ExceptSizes;
use crate::index::query_optimization::point_set::{PointSet, PointSetBuilder, PointSetContext};
use crate::index::query_optimization::point_sink::PointSink as _;

/// The points holding an excluded value of a `match: except`, read up front.
pub(super) struct ExcludedPoints {
    points: PointSet,
    /// Every point holds at most one value, so a point in `points` holds no other.
    single_valued: bool,
}

impl ExcludedPoints {
    /// Whether `point_id` matches, if that is known without reading its values:
    /// - not in the set: none of its values is excluded, so it matches if it has one;
    /// - in the set of a single-valued index: its only value is excluded.
    pub(super) fn decide<'a, N, T>(
        &self,
        index: &T,
        point_id: PointOffsetType,
    ) -> OperationResult<Option<bool>>
    where
        N: MapIndexKey + ?Sized + 'a,
        T: MapIndexRead<'a, N>,
    {
        let Self {
            points,
            single_valued,
        } = self;
        if !points.contains(point_id) {
            return index.has_values(point_id).map(Some);
        }
        Ok(single_valued.then_some(false))
    }
}

impl<'a, N, T> MapConditionChecker<'a, N, T>
where
    N: MapIndexKey + ?Sized + 'a,
    T: MapIndexRead<'a, N>,
{
    /// For a `match: except` checker: read the points of the excluded values up front,
    /// if `plan` accepts the sizes, into a set of the representation it returns.
    ///
    /// `cold` tells whether the index reads its values from cold storage.
    /// Returns `None` for any other checker, or when `plan` declines.
    pub(super) fn read_excluded(
        mut self,
        cold: bool,
        plan: &mut dyn FnMut(ExceptSizes) -> Option<PointSetContext>,
    ) -> OperationResult<Option<Self>> {
        let list = match &self.predicate {
            MapPredicate::AnyScan { list, negate: true }
            | MapPredicate::AnyProbe { list, negate: true } => list,
            MapPredicate::AnyScan {
                list: _,
                negate: false,
            }
            | MapPredicate::AnyProbe {
                list: _,
                negate: false,
            }
            | MapPredicate::Value(_)
            | MapPredicate::Prefix(_)
            | MapPredicate::Substring(_) => return Ok(None),
        };
        let index = self.index;

        let mut excluded_postings = 0;
        index.count_for_values_batch(list.iter().map(Borrow::borrow), |count| {
            excluded_postings += count.unwrap_or(0);
        })?;
        let single_valued = index.is_single_valued();
        let sizes = ExceptSizes {
            excluded_postings,
            kept_postings: index.get_values_count().saturating_sub(excluded_postings),
            rechecks_read_cold: cold && !single_valued,
        };
        let Some(context) = plan(sizes) else {
            return Ok(None);
        };

        let mut points = PointSetBuilder::for_posting(excluded_postings, context);
        index.for_values_map(
            list.iter().map(|value| -> &N { value.borrow() }),
            |_value, posting| {
                posting.for_each(|point| points.push(point));
                Ok(())
            },
        )?;
        self.excluded = Some(ExcludedPoints {
            points: points.build(),
            single_valued,
        });
        Ok(Some(self))
    }
}
