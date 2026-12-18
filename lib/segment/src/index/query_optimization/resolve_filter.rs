//! Resolving a filter to the offsets of the points it matches in one segment, so that several
//! searches check a point with a bit test or a binary search instead of the filter itself.
//!
//! Two places resolve a filter:
//! - a segment, for the searches of several groups of a batch (see [`share_filter`]);
//! - a vector index, for the query vectors of one search call (see
//!   [`resolve_for_query_vectors`]), because a graph or an inverted index search checks its
//!   filter once per query vector.
//!
//! [`share_filter`]: crate::entry::entry_point::ReadSegmentEntry::share_filter

use std::sync::atomic::AtomicBool;

use common::types::DeferredBehavior;
use uuid::Uuid;

use super::expected_checks::COLD_POSTING_TO_BATCHED_CHECKS_RATIO;
use super::filter_checks::{FilterChecks, worth_sharing};
use super::point_set::{PointSet, PointSetContext};
use super::resolved_points::{ResolvedPoints, contains_resolved_points};
use crate::common::check_stopped;
use crate::common::operation_error::OperationResult;
use crate::index::PayloadIndexRead;
use crate::index::field_index::{CardinalityEstimation, PrimaryCondition, ResolvedHasId};
use crate::types::{Condition, Filter, HasIdCondition};
use crate::utils::maybe_arc::MaybeArc;

/// `filter` resolved to the visible points of the segment of `payload_index`.
///
/// `total_point_count` is the segment's, it decides between a bitset and a list. Fails if
/// stopped: a stopped iteration ends early, and a partial set must never be handed out.
pub fn resolve_filter(
    payload_index: &impl PayloadIndexRead,
    total_point_count: usize,
    filter: &Filter,
    cardinality: &CardinalityEstimation,
    is_stopped: &AtomicBool,
    segment_uuid: Uuid,
) -> OperationResult<Filter> {
    // The visibility vector searches use
    let points = payload_index.iter_filtered_points(
        filter,
        cardinality,
        is_stopped,
        DeferredBehavior::VisibleOnly,
    )?;
    // Whether the set is a bitset or a list depends only on its density in the segment
    let context = PointSetContext::by_density(total_point_count);
    let points = PointSet::from_points(points, cardinality.exp, context);
    check_stopped(is_stopped)?;

    Ok(Filter::new_must(Condition::ResolvedPoints(
        ResolvedPoints::new(segment_uuid, points, cardinality),
    )))
}

/// `filter` resolved for the query vectors of one search call, if that is cheaper than the
/// search evaluating it as `checks` says.
///
/// A filter that already holds resolved points is never resolved again: its checks are already
/// cheap, which the cost model, counting every check the same, doesn't see.
///
/// The resolved filter must not leave the search call: it doesn't carry the segment's uuid,
/// which [`check_resolved_points`] has already checked against the original filter.
///
/// [`check_resolved_points`]: super::resolved_points::check_resolved_points
pub fn resolve_for_query_vectors(
    payload_index: &impl PayloadIndexRead,
    total_point_count: usize,
    filter: &Filter,
    cardinality: &CardinalityEstimation,
    checks: FilterChecks,
    is_stopped: &AtomicBool,
) -> OperationResult<Option<Filter>> {
    if contains_resolved_points(filter) {
        return Ok(None);
    }
    let materialization_cost = payload_index.materialization_cost(cardinality)?;
    let checks = if matches!(checks, FilterChecks::Lazy { expected_checks } if expected_checks > 0)
        && payload_index.lazy_checks_hit_disk(filter)
    {
        checks.with_lazy_weight(COLD_POSTING_TO_BATCHED_CHECKS_RATIO)
    } else {
        checks
    };
    if !worth_sharing(materialization_cost, [checks]) {
        return Ok(None);
    }
    resolve_filter(
        payload_index,
        total_point_count,
        filter,
        cardinality,
        is_stopped,
        Uuid::nil(),
    )
    .map(Some)
}

/// `filter` with each `must` [`HasIdCondition`] that `cardinality` has already resolved,
/// as one of its primary clauses, replaced by the offsets it resolved to. `None` if there is
/// no such condition.
///
/// Converting a `has_id` into a checker resolves its ids through the id tracker, once to
/// estimate it and once more for the checker, on top of the resolution the estimation of the
/// whole filter already made. With the offsets in their place the conversion reads nothing.
/// The replacement estimates as the `has_id` did, `exact` in its resolved count, so the
/// conditions of the filter keep their order.
///
/// Like [`resolve_for_query_vectors`], the result must not leave the search call.
pub fn substitute_resolved_has_ids(
    filter: &Filter,
    cardinality: &CardinalityEstimation,
    context: PointSetContext,
) -> Option<Filter> {
    let must = filter.must.as_ref()?;
    let resolved_offsets = |has_id: &HasIdCondition| {
        cardinality
            .primary_clauses
            .iter()
            .find_map(|primary| match &primary.condition {
                PrimaryCondition::Ids(resolved)
                    if same_ids(&resolved.point_ids, &has_id.has_id) =>
                {
                    Some(resolved)
                }
                PrimaryCondition::Ids(_)
                | PrimaryCondition::Condition(_)
                | PrimaryCondition::HasVector(_)
                | PrimaryCondition::Points(_) => None,
            })
    };
    let mut substituted = false;
    let must = must
        .iter()
        .map(|condition| match condition {
            Condition::HasId(has_id) => match resolved_offsets(has_id) {
                Some(ResolvedHasId {
                    resolved_point_offsets,
                    ..
                }) => {
                    substituted = true;
                    let count = resolved_point_offsets.len();
                    let points = PointSet::from_points(
                        resolved_point_offsets.iter().copied(),
                        count,
                        context,
                    );
                    Condition::ResolvedPoints(ResolvedPoints::new(
                        Uuid::nil(),
                        points,
                        &CardinalityEstimation::exact(count),
                    ))
                }
                None => condition.clone(),
            },
            Condition::Field(_)
            | Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::Filter(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => condition.clone(),
        })
        .collect();
    substituted.then(|| Filter {
        must: Some(must),
        ..filter.clone()
    })
}

/// Whether two id sets are the same, by pointer when both are shared, as the estimation's
/// is a clone of the condition's.
fn same_ids<T: PartialEq>(a: &MaybeArc<T>, b: &MaybeArc<T>) -> bool {
    match (a, b) {
        (MaybeArc::Arc(a), MaybeArc::Arc(b)) if std::sync::Arc::ptr_eq(a, b) => true,
        _ => **a == **b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::field_index::PrimaryClause;
    use crate::json_path::JsonPath;
    use crate::types::{FieldCondition, Match, PointIdType};

    fn has_id(ids: impl IntoIterator<Item = u64>) -> HasIdCondition {
        ids.into_iter().map(PointIdType::NumId).collect()
    }

    /// The estimation of a filter whose primary clause is `has_id`, resolved to `offsets`.
    fn resolved(has_id: &HasIdCondition, offsets: Vec<u32>) -> CardinalityEstimation {
        let count = offsets.len();
        CardinalityEstimation {
            primary_clauses: vec![PrimaryClause {
                condition: PrimaryCondition::Ids(ResolvedHasId {
                    point_ids: has_id.has_id.clone(),
                    resolved_point_offsets: offsets,
                }),
                exp: count,
            }],
            min: count,
            exp: count,
            max: count,
        }
    }

    fn field() -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new("color"),
            Match::new_value(crate::types::ValueVariants::String("red".to_string())),
        ))
    }

    fn context() -> PointSetContext {
        PointSetContext::by_density(5000)
    }

    #[test]
    fn test_substitutes_resolved_has_id() {
        // Small sets are not shared, large ones are: both are recognized.
        for ids in [vec![10, 50, 90], (0..2000).collect()] {
            let condition = has_id(ids.iter().copied());
            // Distinct offsets within the segment, in the hash order of the ids.
            let offsets: Vec<u32> = condition
                .has_id
                .iter()
                .map(|id| match id {
                    PointIdType::NumId(id) => *id as u32 * 2 + 1,
                    PointIdType::Uuid(_) => unreachable!(),
                })
                .collect();
            let mut expected = offsets.clone();
            expected.sort_unstable();
            let estimation = resolved(&condition, offsets);
            let filter = Filter {
                must: Some(vec![field(), Condition::HasId(condition)]),
                must_not: Some(vec![field()]),
                ..Default::default()
            };

            let substituted = substitute_resolved_has_ids(&filter, &estimation, context()).unwrap();

            let must = substituted.must.as_ref().unwrap();
            assert_eq!(must[0], field());
            let Condition::ResolvedPoints(points) = &must[1] else {
                panic!("has_id not substituted: {:?}", must[1]);
            };
            assert_eq!(points.points().iter().collect::<Vec<_>>(), expected);
            // Estimated as the `has_id`, so the conditions keep their order.
            let estimation = points.estimation();
            assert_eq!(
                (estimation.min, estimation.exp, estimation.max),
                (expected.len(), expected.len(), expected.len()),
            );
            assert_eq!(substituted.must_not, filter.must_not);
        }
    }

    #[test]
    fn test_keeps_unresolved_has_id() {
        let condition = has_id([1, 2, 3]);
        // The estimation resolved other ids.
        let estimation = resolved(&has_id([4, 5]), vec![0, 1]);
        let filter = Filter::new_must(Condition::HasId(condition.clone()));
        assert!(substitute_resolved_has_ids(&filter, &estimation, context()).is_none());

        // Not resolved at all.
        let filter = Filter::new_must(field());
        assert!(substitute_resolved_has_ids(&filter, &estimation, context()).is_none());

        // Only `must` conditions produce the points of a search.
        let estimation = resolved(&condition, vec![0, 1, 2]);
        let filter = Filter::new_must_not(Condition::HasId(condition));
        assert!(substitute_resolved_has_ids(&filter, &estimation, context()).is_none());
    }
}
