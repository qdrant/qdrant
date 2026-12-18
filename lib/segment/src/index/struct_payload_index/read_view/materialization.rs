//! Reading secondary conditions up front, into point sets.
//!
//! When the caller knows how many points it will check against a filter, a `match` or
//! `range` field condition is read up front if one of its sides is small relative to
//! that: the points it accepts, or the points it rejects (see
//! [`materialize_plan`](crate::index::query_optimization::materialize_plan)). All such
//! sets of one clause are then merged into a single [`Materialized`], so a clause pays for
//! at most one set, and that set is a sorted list unless a bitset is cheaper.

use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::CardinalityEstimation;
use crate::index::query_optimization::expected_checks::ExpectedChecks;
use crate::index::query_optimization::materialized::Materialized;
use crate::index::query_optimization::point_set::PointSetContext;
use crate::types::{Condition, FieldCondition};

/// What the caller of `optimize_filter` knows about how the filter will be used.
#[derive(Debug, Clone, Copy)]
pub struct MaterializationHint<'h> {
    /// How many points the caller will check against the filter, and how.
    pub expected_checks: ExpectedChecks,
    /// Estimation whose primary clauses produce the checked points, if any.
    pub primary: Option<&'h CardinalityEstimation>,
}

impl MaterializationHint<'_> {
    pub(super) fn is_primary(&self, condition: &Condition) -> bool {
        self.primary
            .is_some_and(|estimation| estimation.is_primary(condition))
    }

    /// The hint for the conditions checked after a set of `points` points in a `must`
    /// clause: only its points reach them, so batched consumers check at most that many.
    pub(super) fn narrowed_to(self, points: usize) -> Self {
        let Self {
            expected_checks,
            primary,
        } = self;
        let expected_checks = match expected_checks {
            ExpectedChecks::Batched { count } => ExpectedChecks::Batched {
                count: count.min(points),
            },
            // One at a time, as the walk meets them: no count to narrow.
            ExpectedChecks::Serial => ExpectedChecks::Serial,
        };
        Self {
            expected_checks,
            primary,
        }
    }

    pub(super) fn point_set_context(&self, total_points: usize) -> PointSetContext {
        PointSetContext {
            total_points,
            expected_checks: self.expected_checks.point_set_checks(total_points),
        }
    }
}

/// A condition converted for one clause: either a per-point checker or a set read up
/// front, which the clause merges with its other sets.
pub(super) enum ConvertedCondition<'b> {
    Checker(ConditionCheckerEnum<'b>),
    Materialized(Materialized),
}

/// How a clause combines its sets.
#[derive(Debug, Clone, Copy)]
pub(super) enum PostingMerge {
    /// `must`: a point must be accepted by every set.
    Intersection,
    /// `should` / `must_not`: a point must be accepted by at least one set.
    Union,
}

/// Split converted conditions (already in check order) into per-point checkers and one
/// merged set, placed first: it's a cheap check and, for `must`, the most selective.
pub(super) fn merge_postings<'b>(
    converted: Vec<ConvertedCondition<'b>>,
    merge: PostingMerge,
    context: Option<PointSetContext>,
) -> Vec<ConditionCheckerEnum<'b>> {
    let mut sets = Vec::new();
    let mut checkers = Vec::with_capacity(converted.len() + 1);
    checkers.push(None); // slot for the merged set
    for condition in converted {
        match condition {
            ConvertedCondition::Checker(checker) => checkers.push(Some(checker)),
            ConvertedCondition::Materialized(set) => sets.push(set),
        }
    }
    if let Some(context) = context
        && !sets.is_empty()
    {
        let set = match merge {
            PostingMerge::Intersection => Materialized::and_all(sets, context),
            PostingMerge::Union => Materialized::or_all(sets, context),
        };
        checkers[0] = Some(set.into_checker());
    }
    checkers.into_iter().flatten().collect()
}

/// Whether the index answers `condition` by reading posting lists or sorted values,
/// so that reading it up front costs about one sequential entry per match. Geo conditions
/// re-check every point of the matching geohash cells and `values_count` scans points,
/// so those stay per-point checks.
pub(super) fn reads_posting_list(condition: &FieldCondition) -> bool {
    let FieldCondition {
        key: _,
        r#match,
        range,
        geo_bounding_box,
        geo_radius,
        geo_polygon,
        values_count,
        is_empty,
        is_null,
    } = condition;
    (r#match.is_some() || range.is_some())
        && geo_bounding_box.is_none()
        && geo_radius.is_none()
        && geo_polygon.is_none()
        && values_count.is_none()
        && is_empty.is_none()
        && is_null.is_none()
}
