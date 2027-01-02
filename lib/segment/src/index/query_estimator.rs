//! Contains functions for estimating of how many points should be processed for a given filter query
//!
//! Filter query is used e.g. for determining how would be faster to process the query:
//! - use vector index or payload index first

use std::cmp::{max, min};
use std::collections::HashMap;

use indexmap::{IndexMap, IndexSet};
use itertools::Itertools;

use crate::common::operation_error::OperationResult;
use crate::index::field_index::{CardinalityEstimation, PrimaryClause, PrimaryCondition};
use crate::json_path::JsonPath;
use crate::types::{
    AnyVariants, Condition, FieldCondition, Filter, IntPayloadType, Match, MatchAny, MatchExcept,
    MatchValue, MinShould, ValueVariants,
};

/// Re-estimate cardinality based on number of available vectors
/// Assuming that deleted vectors are not correlated with the filter
///
/// # Arguments
///
/// * `estimation` - cardinality estimations of number of points selected by payload filter
/// * `available_vectors` - number of available vectors for the named vector storage
/// * `available_points` - number of available (non-deleted) points in the segment
///
/// # Result
///
/// * `CardinalityEstimation` - new cardinality estimation
pub fn adjust_to_available_vectors(
    estimation: CardinalityEstimation,
    available_vectors: usize,
    available_points: usize,
) -> CardinalityEstimation {
    if available_points == 0 || available_vectors == 0 {
        return CardinalityEstimation {
            primary_clauses: estimation.primary_clauses,
            min: 0,
            exp: 0,
            max: 0,
        };
    }
    let estimation = estimation.bounded_by(available_points);

    let number_of_deleted_vectors = available_points.saturating_sub(available_vectors);

    // It is possible, all deleted vectors are selected in worst case
    let mut min = estimation.min.saturating_sub(number_of_deleted_vectors);
    // Another extreme case - all deleted vectors are not selected
    let max = estimation.max.min(available_vectors).min(available_points);
    // Payload-index estimates can arrive with min > max; keep the interval well-formed
    // before clamping exp (usize::clamp panics on an inverted range).
    min = min.min(max);

    // Cap at 1.0: append-only clone-and-tombstone can leave available_vectors above
    // available_points (vector slots outlive the id-tracker count). Scaling above 1 would
    // inflate exp past max.
    let availability_prob = (available_vectors as f64 / available_points as f64).min(1.0);

    // Keep the postcondition even when the inputs are inconsistent (payload index counting
    // tombstones, or vectors > points under append-only). Release builds used to plan with
    // exp > max; clamp instead of only asserting.
    let exp = ((estimation.exp as f64 * availability_prob).round() as usize).clamp(min, max);

    debug_assert!(
        min <= exp,
        "estimation: {estimation:?}, available_vectors: {available_vectors}, available_points: {available_points}, min: {min}, exp: {exp}"
    );
    debug_assert!(
        exp <= max,
        "estimation: {estimation:?}, available_vectors: {available_vectors}, available_points: {available_points}, exp: {exp}, max: {max}"
    );

    CardinalityEstimation {
        primary_clauses: estimation.primary_clauses,
        min,
        exp,
        max,
    }
}

/// Re-estimate cardinality based on deferred points. Assuming that deferred points are not correlated with the filter
pub fn adjust_for_deferred_points(
    estimation: CardinalityEstimation,
    visible_points: usize,
    total_points: usize,
) -> CardinalityEstimation {
    if visible_points == 0 || total_points == 0 {
        return CardinalityEstimation {
            primary_clauses: estimation.primary_clauses,
            min: 0,
            exp: 0,
            max: 0,
        };
    }
    let estimation = estimation.bounded_by(total_points);

    let number_of_deferred_points = total_points.saturating_sub(visible_points);

    // It is possible, all deferred points are selected in worst case
    let mut min = estimation.min.saturating_sub(number_of_deferred_points);
    // Another extreme case - all deferred points are not selected
    let max = estimation.max.min(visible_points).min(total_points);
    min = min.min(max);

    let availability_prob = (visible_points as f64 / total_points as f64).min(1.0);

    let exp = ((estimation.exp as f64 * availability_prob).round() as usize).clamp(min, max);

    debug_assert!(
        min <= exp,
        "estimation: {estimation:?}, visible_points: {visible_points}, total_points: {total_points}, min: {min}, exp: {exp}"
    );
    debug_assert!(
        exp <= max,
        "estimation: {estimation:?}, visible_points: {visible_points}, total_points: {total_points}, exp: {exp}, max: {max}"
    );

    CardinalityEstimation {
        primary_clauses: estimation.primary_clauses,
        min,
        exp,
        max,
    }
}

/// Combine cardinality of multiple estimations in an OR fashion by using the complement rule.
/// Assumes that the estimations are independent.
///
/// Formula is  `(1 - ∏(1-pᵢ)) * total`:
/// * For each condition, it calculates the probability that an item does not match it: `1 - (x / total)`.
/// * It multiplies these probabilities to get the probability that an item matches none of the conditions.
/// * Subtracts this from 1 to get the probability that an item matches at least one condition.
/// * Multiplies this probability by the total number of items and rounds to get the expected count.
pub fn expected_should_estimation(estimations: impl Iterator<Item = usize>, total: usize) -> usize {
    if total == 0 {
        return 0;
    }

    let element_not_hit_prob: f64 = estimations
        .map(|x| 1.0 - (x as f64 / total as f64))
        .product();

    let element_hit_prob = 1.0 - element_not_hit_prob;

    (element_hit_prob * (total as f64)).round() as usize
}

pub fn combine_should_estimations(
    estimations: Vec<CardinalityEstimation>,
    total: usize,
) -> CardinalityEstimation {
    let min_estimation = estimations.iter().map(|x| x.min).max().unwrap_or(0);
    let exp_estimation = expected_should_estimation(estimations.iter().map(|x| x.exp), total);
    let max_estimation = min(estimations.iter().map(|x| x.max).sum(), total);

    let mut clauses: Vec<PrimaryClause> = vec![];
    for estimation in estimations {
        if estimation.primary_clauses.is_empty() {
            // If some branch is un-indexed - we can't make
            // any assumptions about the whole `should` clause
            clauses.clear();
            break;
        }
        clauses.extend(estimation.primary_clauses);
    }

    CardinalityEstimation {
        primary_clauses: clauses,
        min: min_estimation,
        exp: exp_estimation,
        max: max_estimation,
    }
}

/// Estimate cardinality for `min_should` (at least `min_count` conditions).
///
/// Returns zero immediately when `min_count` exceeds the number of
/// estimations, which matches filter semantics and avoids generating
/// impossible combinations.
pub fn combine_min_should_estimations(
    estimations: &[CardinalityEstimation],
    min_count: usize,
    total: usize,
) -> CardinalityEstimation {
    // `min_count` larger than the number of conditions can never be satisfied.
    if min_count > estimations.len() {
        return CardinalityEstimation::exact(0);
    }

    // Combine only the counts, and pick the primary clauses once. Cloning the clauses
    // into every combination multiplies the size of the conditions by the number of
    // combinations.
    let counts = estimations
        .iter()
        .map(|estimation| {
            let CardinalityEstimation {
                primary_clauses: _,
                min,
                exp,
                max,
            } = *estimation;
            CardinalityEstimation {
                primary_clauses: vec![],
                min,
                exp,
                max,
            }
        })
        .collect_vec();

    // The exact estimate enumerates every `C(N, min_count)` combination of
    // conditions. That count grows combinatorially, so a single `min_should` with
    // a few dozen conditions and a mid-range `min_count` would request a
    // pathologically large allocation (issue #7974). When there are too many
    // combinations, approximate instead of enumerating them.
    let CardinalityEstimation {
        primary_clauses: _,
        min,
        exp,
        max,
    } = if combinations_at_most(estimations.len(), min_count, MIN_SHOULD_MAX_COMBINATIONS) {
        /*
        | First estimate cardinality of intersections and then combine the estimations
        | ex) min_count : 2, # of estimations : 4
        | |(A ⋂ B) ∪ (A ⋂ C) ∪ (A ⋂ D) ∪ (B ⋂ C) ∪ (B ⋂ D) ∪ (C ⋂ D)|
         */
        let intersection_estimations = counts
            .iter()
            .combinations(min_count)
            .map(|intersection| {
                combine_must_estimations(intersection.into_iter().cloned().collect_vec(), total)
            })
            .collect_vec();
        combine_should_estimations(intersection_estimations, total)
    } else {
        approximate_min_should_estimations(counts, total)
    };

    CardinalityEstimation {
        primary_clauses: min_should_primary_clauses(estimations, min_count),
        min,
        exp,
        max,
    }
}

/// Primary clauses that select every point matching at least `min_count` of the conditions.
///
/// Gives the same clauses as taking the most selective indexed condition of every
/// combination, without enumerating the combinations, and lists each clause once.
fn min_should_primary_clauses(
    estimations: &[CardinalityEstimation],
    min_count: usize,
) -> Vec<PrimaryClause> {
    let mut indexed = estimations
        .iter()
        .filter(|estimation| !estimation.primary_clauses.is_empty())
        .collect_vec();

    // If `min_count` conditions are not indexed, a point can match only those, so there
    // is no primary selection.
    if estimations.len() - indexed.len() >= min_count {
        return vec![];
    }

    // An indexed condition is the most selective one of some combination if at least
    // `min_count - 1` other conditions can join it: the conditions that are not indexed
    // and the less selective indexed ones. That holds for the `n - min_count + 1` most
    // selective indexed conditions. The sort is stable, so ties keep their order, like
    // `min_by_key` in `combine_must_estimations`.
    indexed.sort_by_key(|estimation| estimation.exp);
    indexed
        .into_iter()
        .take(estimations.len() - min_count + 1)
        .flat_map(|estimation| estimation.primary_clauses.iter().cloned())
        .collect()
}

/// Maximum number of `min_should` condition combinations to enumerate exactly
/// before falling back to an approximation (see `combine_min_should_estimations`).
const MIN_SHOULD_MAX_COMBINATIONS: u128 = 100_000;

/// Maximum value-set work (`C(n, min_count) * total_certified_values`) allowed in
/// the certified same-field `min_should` enumerator before falling back to
/// `combine_min_should_estimations`.
const MIN_SHOULD_MAX_VALUE_WORK: u128 = 100_000;

/// Returns `Some(C(n, k))` when `C(n, k) <= limit`, or `None` if it exceeds `limit`.
///
/// The binomial coefficient is built up incrementally
/// (`C(n, i + 1) = C(n, i) * (n - i) / (i + 1)`), which stays exact at every
/// step, and short-circuits as soon as the running value exceeds `limit`.
fn bounded_combinations(n: usize, k: usize, limit: u128) -> Option<u128> {
    if k > n {
        // C(n, k) == 0, which is within any limit.
        return Some(0);
    }
    // C(n, k) == C(n, n - k); iterate over the smaller exponent.
    let k = k.min(n - k);
    let mut combinations: u128 = 1;
    for i in 0..k as u128 {
        combinations = combinations.saturating_mul(n as u128 - i) / (i + 1);
        if combinations > limit {
            return None;
        }
    }
    Some(combinations)
}

/// Returns `true` if `C(n, k) <= limit`, computed without overflowing.
fn combinations_at_most(n: usize, k: usize, limit: u128) -> bool {
    bounded_combinations(n, k, limit).is_some()
}

/// Conservative cardinality approximation for `min_should`, used when enumerating
/// every combination would be too expensive (see `MIN_SHOULD_MAX_COMBINATIONS`).
///
/// "At least `min_count` of N conditions" is a subset of "at least one of N" (the
/// union), so the union is a valid upper bound for `exp`/`max`. No non-zero lower
/// bound is claimed: requiring several matches can yield fewer points than any
/// single condition, so `min` is `0`.
fn approximate_min_should_estimations(
    estimations: Vec<CardinalityEstimation>,
    total: usize,
) -> CardinalityEstimation {
    let CardinalityEstimation {
        primary_clauses,
        min: _,
        exp,
        max,
    } = combine_should_estimations(estimations, total);
    CardinalityEstimation {
        primary_clauses,
        min: 0,
        exp,
        max,
    }
}

pub fn combine_must_estimations(
    estimations: Vec<CardinalityEstimation>,
    total: usize,
) -> CardinalityEstimation {
    let min_estimation = estimations
        .iter()
        .map(|x| x.min)
        .fold(total as i64, |acc, x| {
            max(0, acc + (x as i64) - (total as i64))
        }) as usize;

    let max_estimation = estimations.iter().map(|x| x.max).min().unwrap_or(total);

    let exp_estimation_prob: f64 = estimations
        .iter()
        .map(|x| (x.exp as f64) / (total as f64))
        .product();

    let exp_estimation = (exp_estimation_prob * (total as f64)).round() as usize;

    let clauses = estimations
        .into_iter()
        .filter(|x| !x.primary_clauses.is_empty())
        .min_by_key(|x| x.exp)
        .map(|x| x.primary_clauses)
        .unwrap_or_default();

    CardinalityEstimation {
        primary_clauses: clauses,
        min: min_estimation,
        exp: exp_estimation,
        max: max_estimation,
    }
}

/// Value domain for exact-match payload conditions whose per-point multiplicity
/// can be certified by a payload field index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExactMatchKind {
    Keyword,
    Integer,
    Bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum ExactValue {
    Keyword(String),
    Integer(IntPayloadType),
    Bool(bool),
}

impl ExactValue {
    fn into_match_condition(self, key: &JsonPath) -> Condition {
        let value = match self {
            ExactValue::Keyword(value) => ValueVariants::String(value),
            ExactValue::Integer(value) => ValueVariants::Integer(value),
            ExactValue::Bool(value) => ValueVariants::Bool(value),
        };
        Condition::Field(FieldCondition::new_match(
            key.clone(),
            Match::new_value(value),
        ))
    }
}

type ExactMatchEntry<'a> = (&'a Condition, IndexSet<ExactValue>);

enum ExactClause {
    In(IndexSet<ExactValue>),
    Except(IndexSet<ExactValue>),
}

/// Extract a pure exact-match clause (`Match::Value`, `Match::Any`, or `Match::Except`)
/// when no other constraint is set on the same `FieldCondition`.
fn extract_exact_match_clause(
    condition: &Condition,
) -> Option<(&JsonPath, ExactMatchKind, ExactClause)> {
    let field_condition = match condition {
        Condition::Field(field_condition) => field_condition,
        Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::Nested(_)
        | Condition::Filter(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => return None,
    };
    extract_exact_match_field_clause(field_condition)
}

fn extract_exact_match_field_clause(
    field_condition: &FieldCondition,
) -> Option<(&JsonPath, ExactMatchKind, ExactClause)> {
    let FieldCondition {
        key,
        r#match,
        range,
        geo_bounding_box,
        geo_radius,
        geo_polygon,
        values_count,
        is_empty,
        is_null,
    } = field_condition;
    if range.is_some()
        || geo_bounding_box.is_some()
        || geo_radius.is_some()
        || geo_polygon.is_some()
        || values_count.is_some()
        || is_empty.is_some()
        || is_null.is_some()
    {
        return None;
    }
    let r#match = r#match.as_ref()?;
    match r#match {
        Match::Value(MatchValue { value }) => {
            let (kind, exact) = match value {
                ValueVariants::String(s) => {
                    (ExactMatchKind::Keyword, ExactValue::Keyword(s.clone()))
                }
                ValueVariants::Integer(i) => (ExactMatchKind::Integer, ExactValue::Integer(*i)),
                ValueVariants::Bool(b) => (ExactMatchKind::Bool, ExactValue::Bool(*b)),
            };
            let mut values = IndexSet::with_capacity(1);
            values.insert(exact);
            Some((key, kind, ExactClause::In(values)))
        }
        Match::Any(MatchAny { any }) => {
            let (kind, values) = any_variants_to_exact_set(any);
            Some((key, kind, ExactClause::In(values)))
        }
        Match::Except(MatchExcept { except }) => {
            let (kind, values) = any_variants_to_exact_set(except);
            Some((key, kind, ExactClause::Except(values)))
        }
        Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_) => None,
    }
}

/// Checks whether every condition in `uncovered` (from a pure `should` or
/// `min_should(min_count = 1)` group `should_conditions`) is exactly covered by a
/// merged exact-match primary clause in `estimation`.
///
/// `estimate_should` merges same-field `Value`/`Any` clauses on certified single-valued
/// fields into one `Match::Any` primary clause for batched posting reads. A `(key, kind)`
/// group is covered when the union of all its `Value`/`Any` clauses in `should_conditions`
/// equals the value set of a single `Value`/`Any` primary clause.
pub(crate) fn merged_should_primary_clauses_cover(
    should_conditions: &[Condition],
    uncovered: &[&Condition],
    estimation: &CardinalityEstimation,
) -> bool {
    let mut needed_groups: IndexSet<(&JsonPath, ExactMatchKind)> = IndexSet::new();
    for &condition in uncovered {
        let Some((key, kind, ExactClause::In(_))) = extract_exact_match_clause(condition) else {
            return false;
        };
        needed_groups.insert((key, kind));
    }

    let mut group_unions: IndexMap<(&JsonPath, ExactMatchKind), IndexSet<ExactValue>> =
        IndexMap::with_capacity(needed_groups.len());
    for condition in should_conditions {
        if let Some((key, kind, ExactClause::In(values))) = extract_exact_match_clause(condition)
            && needed_groups.contains(&(key, kind))
        {
            group_unions.entry((key, kind)).or_default().extend(values);
        }
    }

    group_unions.into_iter().all(|((key, kind), union_values)| {
        estimation.primary_clauses.iter().any(|clause| {
            let PrimaryCondition::Condition(primary_field) = &clause.condition else {
                return false;
            };
            match extract_exact_match_field_clause(primary_field) {
                Some((primary_key, primary_kind, ExactClause::In(primary_values))) => {
                    primary_key == key && primary_kind == kind && primary_values == union_values
                }
                Some((_, _, ExactClause::Except(_))) | None => false,
            }
        })
    })
}

fn any_variants_to_exact_set(variants: &AnyVariants) -> (ExactMatchKind, IndexSet<ExactValue>) {
    match variants {
        AnyVariants::Strings(strings) => (
            ExactMatchKind::Keyword,
            strings.iter().cloned().map(ExactValue::Keyword).collect(),
        ),
        AnyVariants::Integers(integers) => (
            ExactMatchKind::Integer,
            integers.iter().copied().map(ExactValue::Integer).collect(),
        ),
    }
}

fn exact_set_to_any_variants(
    kind: ExactMatchKind,
    values: &IndexSet<ExactValue>,
) -> Option<AnyVariants> {
    match kind {
        ExactMatchKind::Keyword => {
            let strings = values
                .iter()
                .map(|value| match value {
                    ExactValue::Keyword(s) => s.clone(),
                    ExactValue::Integer(_) | ExactValue::Bool(_) => unreachable!(),
                })
                .collect();
            Some(AnyVariants::Strings(strings))
        }
        ExactMatchKind::Integer => {
            let integers = values
                .iter()
                .map(|value| match value {
                    ExactValue::Integer(i) => *i,
                    ExactValue::Keyword(_) | ExactValue::Bool(_) => unreachable!(),
                })
                .collect();
            Some(AnyVariants::Integers(integers))
        }
        ExactMatchKind::Bool => None,
    }
}

fn sorted_exact_values(values: &IndexSet<ExactValue>) -> Vec<ExactValue> {
    let mut key: Vec<ExactValue> = values.iter().cloned().collect();
    key.sort();
    key
}

/// Sum cardinalities of pairwise-disjoint exact values on a single-valued field.
///
/// For multi-value keyword/integer sets, uses the batched `sum_exact_values` path
/// when available and emits a single merged `Match::Any` primary clause so both
/// estimation and candidate iteration stay batched.
#[allow(clippy::too_many_arguments)]
fn sum_disjoint_values<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    key: &JsonPath,
    kind: ExactMatchKind,
    values: IndexSet<ExactValue>,
    total: usize,
    collect_primary_clauses: bool,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    if values.is_empty() {
        return Ok(CardinalityEstimation::exact(0));
    }

    if let Some(any_variants) = exact_set_to_any_variants(kind, &values)
        && let Some(estimation) = sum_exact_values(key, &any_variants)?
    {
        let mut estimation = estimation.bounded_by(total);
        if collect_primary_clauses {
            let r#match = if values.len() == 1 {
                match values.into_iter().next().unwrap() {
                    ExactValue::Keyword(s) => Match::new_value(ValueVariants::String(s)),
                    ExactValue::Integer(i) => Match::new_value(ValueVariants::Integer(i)),
                    ExactValue::Bool(b) => Match::new_value(ValueVariants::Bool(b)),
                }
            } else {
                Match::Any(MatchAny { any: any_variants })
            };
            estimation.primary_clauses = vec![PrimaryClause {
                condition: PrimaryCondition::Condition(Box::new(FieldCondition::new_match(
                    key.clone(),
                    r#match,
                ))),
                exp: estimation.exp,
            }];
        } else {
            estimation.primary_clauses.clear();
        }
        return Ok(estimation);
    }

    if values.len() == 1 {
        let value = values.into_iter().next().unwrap();
        let condition = value.into_match_condition(key);
        let mut estimation = estimate_condition(
            estimator,
            is_single_valued,
            sum_exact_values,
            &condition,
            total,
        )?;
        if !collect_primary_clauses {
            estimation.primary_clauses.clear();
        }
        return Ok(estimation);
    }

    let merged_any = collect_primary_clauses
        .then(|| exact_set_to_any_variants(kind, &values))
        .flatten();

    let mut min_sum = 0usize;
    let mut exp_sum = 0usize;
    let mut max_sum = 0usize;
    let mut primary_clauses = Vec::new();
    let mut all_indexed = collect_primary_clauses;

    for value in values {
        let condition = value.into_match_condition(key);
        let estimation = estimate_condition(
            estimator,
            is_single_valued,
            sum_exact_values,
            &condition,
            total,
        )?;
        min_sum = min_sum.saturating_add(estimation.min);
        exp_sum = exp_sum.saturating_add(estimation.exp);
        max_sum = max_sum.saturating_add(estimation.max);
        if all_indexed {
            if estimation.primary_clauses.is_empty() {
                primary_clauses.clear();
                all_indexed = false;
            } else if merged_any.is_none() {
                primary_clauses.extend(estimation.primary_clauses);
            }
        }
    }

    let exp = exp_sum.min(total);
    if all_indexed && let Some(any_variants) = merged_any {
        primary_clauses = vec![PrimaryClause {
            condition: PrimaryCondition::Condition(Box::new(FieldCondition::new_match(
                key.clone(),
                Match::Any(MatchAny { any: any_variants }),
            ))),
            exp,
        }];
    }

    Ok(CardinalityEstimation {
        primary_clauses,
        min: min_sum.min(total),
        exp,
        max: max_sum.min(total),
    })
}

struct ExactFieldGroup<'a> {
    must_in: Vec<(&'a Condition, IndexSet<ExactValue>)>,
    must_except: Vec<(&'a Condition, IndexSet<ExactValue>)>,
    must_not_in: Vec<(&'a Condition, IndexSet<ExactValue>)>,
}

impl<'a> ExactFieldGroup<'a> {
    fn new() -> Self {
        Self {
            must_in: Vec::new(),
            must_except: Vec::new(),
            must_not_in: Vec::new(),
        }
    }

    fn total_conditions(&self) -> usize {
        self.must_in.len() + self.must_except.len() + self.must_not_in.len()
    }
}

/// Flatten pure conjunction sub-filters (`must` + `must_not` without `should` / `min_should`)
/// so same-field clauses nested inside `must` are combined together.
fn collect_conjuncts<'a>(
    filter: &'a Filter,
    must_out: &mut Vec<&'a Condition>,
    must_not_out: &mut Vec<&'a Condition>,
) {
    if let Some(conditions) = &filter.must {
        for condition in conditions {
            match condition {
                Condition::Filter(inner)
                    if inner.should.as_ref().is_none_or(Vec::is_empty)
                        && inner.min_should.is_none() =>
                {
                    collect_conjuncts(inner, must_out, must_not_out);
                }
                Condition::Filter(_)
                | Condition::Field(_)
                | Condition::IsEmpty(_)
                | Condition::IsNull(_)
                | Condition::HasId(_)
                | Condition::HasVector(_)
                | Condition::Slice(_)
                | Condition::Nested(_)
                | Condition::CustomIdChecker(_)
                | Condition::ResolvedPoints(_) => must_out.push(condition),
            }
        }
    }
    if let Some(conditions) = &filter.must_not {
        must_not_out.extend(conditions.iter());
    }
}

/// Estimate a single condition, bounded by `total`.
///
/// The combinators below treat `estimation / total` as a probability, so they only keep
/// `min <= exp <= max` when every input is within `total`. A field index can estimate above
/// `total`: under append-only deletion it still counts tombstoned points until the segment is
/// rebuilt, while `total` only counts available points.
fn estimate_condition<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    condition: &Condition,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    match condition {
        Condition::Filter(filter) => estimate_filter_with_single_valued(
            estimator,
            is_single_valued,
            sum_exact_values,
            filter,
            total,
        ),
        Condition::Field(_)
        | Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::Nested(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => {
            estimator(condition).map(|estimation| estimation.bounded_by(total))
        }
    }
}

pub fn estimate_filter<F>(
    estimator: &F,
    filter: &Filter,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
{
    let never_single_valued = |_: &JsonPath, _: ExactMatchKind| Ok(false);
    let no_batch_sum = |_: &JsonPath, _: &AnyVariants| Ok(None);
    estimate_filter_with_single_valued(
        estimator,
        &never_single_valued,
        &no_batch_sum,
        filter,
        total,
    )
}

/// Estimate filter cardinality while accounting for exact-match dependencies on fields
/// certified as single-valued by `is_single_valued`.
///
/// Multi-valued fields (`is_single_valued` returning `false`) continue to use the
/// independence assumption, except for exact contradictions (`must ⊆ must_not`) which
/// hold regardless of field multiplicity.
pub fn estimate_filter_with_single_valued<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    filter: &Filter,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut must_conditions = Vec::new();
    let mut must_not_conditions = Vec::new();
    collect_conjuncts(filter, &mut must_conditions, &mut must_not_conditions);

    let mut extra_estimations = Vec::new();
    match &filter.should {
        Some(conditions) if !conditions.is_empty() => {
            extra_estimations.push(estimate_should(
                estimator,
                is_single_valued,
                sum_exact_values,
                conditions,
                total,
            )?);
        }
        Some(_) | None => {}
    }
    if let Some(MinShould {
        conditions,
        min_count,
    }) = &filter.min_should
    {
        extra_estimations.push(estimate_min_should(
            estimator,
            is_single_valued,
            sum_exact_values,
            conditions,
            *min_count,
            total,
        )?);
    }

    estimate_conjunction(
        estimator,
        is_single_valued,
        sum_exact_values,
        &must_conditions,
        &must_not_conditions,
        extra_estimations,
        total,
    )
}

#[allow(clippy::too_many_arguments)]
fn estimate_conjunction<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    must_conditions: &[&Condition],
    must_not_conditions: &[&Condition],
    mut estimations: Vec<CardinalityEstimation>,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut groups: IndexMap<(&JsonPath, ExactMatchKind), ExactFieldGroup<'_>> = IndexMap::new();

    for &condition in must_conditions {
        match extract_exact_match_clause(condition) {
            Some((key, kind, ExactClause::In(values))) => {
                groups
                    .entry((key, kind))
                    .or_insert_with(ExactFieldGroup::new)
                    .must_in
                    .push((condition, values));
            }
            Some((key, kind, ExactClause::Except(values))) => {
                groups
                    .entry((key, kind))
                    .or_insert_with(ExactFieldGroup::new)
                    .must_except
                    .push((condition, values));
            }
            None => {
                estimations.push(estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?);
            }
        }
    }

    for &condition in must_not_conditions {
        match extract_exact_match_clause(condition) {
            Some((key, kind, ExactClause::In(values))) => {
                groups
                    .entry((key, kind))
                    .or_insert_with(ExactFieldGroup::new)
                    .must_not_in
                    .push((condition, values));
            }
            // `must_not: [except(...)]` also matches points where the field is absent,
            // so keep its standard inverted leaf estimate.
            Some((_, _, ExactClause::Except(_))) | None => {
                let estimation = estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?;
                estimations.push(invert_estimation(&estimation, total));
            }
        }
    }

    for ((key, kind), group) in groups {
        if group.total_conditions() == 1 {
            if let Some((condition, _)) =
                group.must_in.first().or_else(|| group.must_except.first())
            {
                estimations.push(estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?);
            } else if let Some((condition, _)) = group.must_not_in.first() {
                let estimation = estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?;
                estimations.push(invert_estimation(&estimation, total));
            }
            continue;
        }

        let mut must_not_values: IndexSet<ExactValue> = IndexSet::new();
        for (_, values) in &group.must_not_in {
            must_not_values.extend(values.iter().cloned());
        }

        // Universal contradiction: if every allowed value of any positive `must` clause is
        // excluded by `must_not`, no point can match even if the field is multi-valued.
        let universal_contradiction = group.must_in.iter().any(|(_, values)| {
            !values.is_empty() && values.iter().all(|value| must_not_values.contains(value))
        });

        if universal_contradiction {
            let primary_clauses = most_selective_primary_clauses(
                estimator,
                is_single_valued,
                sum_exact_values,
                &group,
                total,
            )?;
            estimations.push(CardinalityEstimation {
                primary_clauses,
                min: 0,
                exp: 0,
                max: 0,
            });
            continue;
        }

        if !is_single_valued(key, kind)? {
            for (condition, _) in group.must_in.iter().chain(group.must_except.iter()) {
                estimations.push(estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?);
            }
            for (condition, _) in &group.must_not_in {
                let estimation = estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?;
                estimations.push(invert_estimation(&estimation, total));
            }
            continue;
        }

        let group_estimation = estimate_single_valued_group(
            estimator,
            is_single_valued,
            sum_exact_values,
            key,
            kind,
            group,
            must_not_values,
            total,
        )?;
        estimations.push(group_estimation);
    }

    Ok(combine_must_estimations(estimations, total))
}

fn most_selective_primary_clauses<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    group: &ExactFieldGroup<'_>,
    total: usize,
) -> OperationResult<Vec<PrimaryClause>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut best: Option<(usize, Vec<PrimaryClause>)> = None;
    for (condition, _) in group.must_in.iter().chain(group.must_except.iter()) {
        let estimation = estimate_condition(
            estimator,
            is_single_valued,
            sum_exact_values,
            condition,
            total,
        )?;
        if estimation.primary_clauses.is_empty() {
            continue;
        }
        let replace = match &best {
            None => true,
            Some((best_exp, _)) => estimation.exp < *best_exp,
        };
        if replace {
            best = Some((estimation.exp, estimation.primary_clauses));
        }
    }
    Ok(best.map(|(_, clauses)| clauses).unwrap_or_default())
}

#[allow(clippy::too_many_arguments)]
fn estimate_single_valued_group<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    key: &JsonPath,
    kind: ExactMatchKind,
    group: ExactFieldGroup<'_>,
    must_not_values: IndexSet<ExactValue>,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut all_excluded = must_not_values;
    for (_, values) in &group.must_except {
        all_excluded.extend(values.iter().cloned());
    }

    if !group.must_in.is_empty() {
        let mut iter = group.must_in.iter();
        let mut surviving: IndexSet<ExactValue> = iter
            .next()
            .map(|(_, values)| values.clone())
            .unwrap_or_default();
        for (_, values) in iter {
            surviving.retain(|value| values.contains(value));
        }
        surviving.retain(|value| !all_excluded.contains(value));

        if surviving.is_empty() {
            let primary_clauses = most_selective_primary_clauses(
                estimator,
                is_single_valued,
                sum_exact_values,
                &group,
                total,
            )?;
            return Ok(CardinalityEstimation {
                primary_clauses,
                min: 0,
                exp: 0,
                max: 0,
            });
        }

        return sum_disjoint_values(
            estimator,
            is_single_valued,
            sum_exact_values,
            key,
            kind,
            surviving,
            total,
            true,
        );
    }

    if !group.must_except.is_empty()
        && let Some(any_variants) = exact_set_to_any_variants(kind, &all_excluded)
    {
        let merged_except = Condition::Field(FieldCondition::new_match(
            key.clone(),
            Match::Except(MatchExcept {
                except: any_variants,
            }),
        ));
        return estimate_condition(
            estimator,
            is_single_valued,
            sum_exact_values,
            &merged_except,
            total,
        );
    }

    // Only `must_not` exact-match clauses on this single-valued field: the excluded value
    // sets are pairwise disjoint, so sum their cardinalities before inverting against `total`.
    let excluded_estimation = sum_disjoint_values(
        estimator,
        is_single_valued,
        sum_exact_values,
        key,
        kind,
        all_excluded,
        total,
        false,
    )?;
    Ok(invert_estimation(&excluded_estimation, total))
}

fn estimate_should<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    conditions: &[Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    let mut exact_groups: IndexMap<(&JsonPath, ExactMatchKind), Vec<ExactMatchEntry<'_>>> =
        IndexMap::new();
    let mut should_estimations = Vec::with_capacity(conditions.len());

    for condition in conditions {
        match extract_exact_match_clause(condition) {
            Some((key, kind, ExactClause::In(values))) => {
                exact_groups
                    .entry((key, kind))
                    .or_default()
                    .push((condition, values));
            }
            Some((_, _, ExactClause::Except(_))) | None => {
                should_estimations.push(estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?);
            }
        }
    }

    for ((key, kind), entries) in exact_groups {
        if entries.len() < 2 || !is_single_valued(key, kind)? {
            for (condition, _) in entries {
                should_estimations.push(estimate_condition(
                    estimator,
                    is_single_valued,
                    sum_exact_values,
                    condition,
                    total,
                )?);
            }
            continue;
        }

        let mut union_values: IndexSet<ExactValue> = IndexSet::new();
        for (_, values) in entries {
            union_values.extend(values);
        }
        should_estimations.push(sum_disjoint_values(
            estimator,
            is_single_valued,
            sum_exact_values,
            key,
            kind,
            union_values,
            total,
            true,
        )?);
    }

    Ok(combine_should_estimations(should_estimations, total))
}

fn estimate_min_should<F, S, B>(
    estimator: &F,
    is_single_valued: &S,
    sum_exact_values: &B,
    conditions: &[Condition],
    min_count: usize,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
    B: Fn(&JsonPath, &AnyVariants) -> OperationResult<Option<CardinalityEstimation>>,
{
    if min_count > conditions.len() {
        return Ok(CardinalityEstimation::exact(0));
    }
    if min_count == 1 {
        return estimate_should(
            estimator,
            is_single_valued,
            sum_exact_values,
            conditions,
            total,
        );
    }

    let individual: Vec<_> = conditions
        .iter()
        .map(|condition| {
            estimate_condition(
                estimator,
                is_single_valued,
                sum_exact_values,
                condition,
                total,
            )
        })
        .collect::<OperationResult<_>>()?;

    let parsed_clauses: Vec<_> = conditions.iter().map(extract_exact_match_clause).collect();

    let mut field_counts: IndexMap<(&JsonPath, ExactMatchKind), usize> = IndexMap::new();
    for (key, kind, _) in parsed_clauses.iter().flatten() {
        *field_counts.entry((*key, *kind)).or_insert(0) += 1;
    }

    // Only shared fields certified as single-valued can differ from independence
    // (min_should combinations contain only positive conditions, so universal
    // `must ⊆ must_not` contradictions cannot arise here).
    let mut certified_shared_fields: IndexSet<(&JsonPath, ExactMatchKind)> = IndexSet::new();
    for ((key, kind), count) in field_counts {
        if count >= 2 && is_single_valued(key, kind)? {
            certified_shared_fields.insert((key, kind));
        }
    }

    if certified_shared_fields.is_empty() {
        return Ok(combine_min_should_estimations(
            &individual,
            min_count,
            total,
        ));
    }

    let total_certified_values: u128 = parsed_clauses
        .iter()
        .flatten()
        .filter(|(key, kind, _)| certified_shared_fields.contains(&(*key, *kind)))
        .map(|(_, _, clause)| match clause {
            ExactClause::In(values) | ExactClause::Except(values) => values.len() as u128,
        })
        .sum();

    let within_budget =
        bounded_combinations(conditions.len(), min_count, MIN_SHOULD_MAX_COMBINATIONS).is_some_and(
            |combinations| {
                combinations.saturating_mul(total_certified_values) <= MIN_SHOULD_MAX_VALUE_WORK
            },
        );

    if !within_budget {
        return Ok(combine_min_should_estimations(
            &individual,
            min_count,
            total,
        ));
    }

    let mut subset_cache: HashMap<
        (&JsonPath, ExactMatchKind, Vec<ExactValue>),
        CardinalityEstimation,
    > = HashMap::new();
    let mut except_cache: HashMap<
        (&JsonPath, ExactMatchKind, Vec<ExactValue>),
        CardinalityEstimation,
    > = HashMap::new();

    let mut intersection_estimations = Vec::new();
    for combo in (0..conditions.len()).combinations(min_count) {
        let mut combo_estimations = Vec::with_capacity(min_count);
        let mut certified_groups: IndexMap<(&JsonPath, ExactMatchKind), Vec<usize>> =
            IndexMap::new();

        for idx in combo {
            if let Some((key, kind, _)) = &parsed_clauses[idx]
                && certified_shared_fields.contains(&(*key, *kind))
            {
                certified_groups.entry((*key, *kind)).or_default().push(idx);
            } else {
                let est = &individual[idx];
                combo_estimations.push(CardinalityEstimation {
                    primary_clauses: Vec::new(),
                    min: est.min,
                    exp: est.exp,
                    max: est.max,
                });
            }
        }

        for ((key, kind), indices) in certified_groups {
            if indices.len() == 1 {
                let est = &individual[indices[0]];
                combo_estimations.push(CardinalityEstimation {
                    primary_clauses: Vec::new(),
                    min: est.min,
                    exp: est.exp,
                    max: est.max,
                });
                continue;
            }

            let mut must_in: Vec<(usize, &IndexSet<ExactValue>)> = Vec::new();
            let mut all_excluded: IndexSet<ExactValue> = IndexSet::new();
            for idx in indices {
                match parsed_clauses[idx].as_ref().unwrap() {
                    (_, _, ExactClause::In(values)) => must_in.push((idx, values)),
                    (_, _, ExactClause::Except(values)) => {
                        all_excluded.extend(values.iter().cloned());
                    }
                }
            }

            let group_est = if !must_in.is_empty() {
                let mut iter = must_in.iter();
                let mut surviving: IndexSet<ExactValue> = iter
                    .next()
                    .map(|(_, values)| (*values).clone())
                    .unwrap_or_default();
                for (_, values) in iter {
                    surviving.retain(|value| values.contains(value));
                }
                surviving.retain(|value| !all_excluded.contains(value));

                if surviving.is_empty() {
                    CardinalityEstimation::exact(0)
                } else {
                    let cache_key = (key, kind, sorted_exact_values(&surviving));
                    if let Some(cached) = subset_cache.get(&cache_key) {
                        cached.clone()
                    } else {
                        let singleton_idx = if surviving.len() == 1 {
                            must_in
                                .iter()
                                .find(|(_, values)| values.len() == 1)
                                .map(|&(idx, _)| idx)
                        } else {
                            None
                        };
                        let est = if let Some(idx) = singleton_idx {
                            if let Some(any_variants) = exact_set_to_any_variants(kind, &surviving)
                                && let Some(estimation) = sum_exact_values(key, &any_variants)?
                            {
                                let mut estimation = estimation.bounded_by(total);
                                estimation.primary_clauses.clear();
                                estimation
                            } else {
                                let est = &individual[idx];
                                CardinalityEstimation {
                                    primary_clauses: Vec::new(),
                                    min: est.min,
                                    exp: est.exp,
                                    max: est.max,
                                }
                            }
                        } else {
                            sum_disjoint_values(
                                estimator,
                                is_single_valued,
                                sum_exact_values,
                                key,
                                kind,
                                surviving,
                                total,
                                false,
                            )?
                        };
                        subset_cache.insert(cache_key, est.clone());
                        est
                    }
                }
            } else if let Some(any_variants) = exact_set_to_any_variants(kind, &all_excluded) {
                let cache_key = (key, kind, sorted_exact_values(&all_excluded));
                if let Some(cached) = except_cache.get(&cache_key) {
                    cached.clone()
                } else {
                    let merged_except = Condition::Field(FieldCondition::new_match(
                        key.clone(),
                        Match::Except(MatchExcept {
                            except: any_variants,
                        }),
                    ));
                    let est = estimate_condition(
                        estimator,
                        is_single_valued,
                        sum_exact_values,
                        &merged_except,
                        total,
                    )?;
                    let stripped = CardinalityEstimation {
                        primary_clauses: Vec::new(),
                        min: est.min,
                        exp: est.exp,
                        max: est.max,
                    };
                    except_cache.insert(cache_key, stripped.clone());
                    stripped
                }
            } else {
                CardinalityEstimation::exact(0)
            };

            combo_estimations.push(group_est);
        }

        let combined = combine_must_estimations(combo_estimations, total);
        intersection_estimations.push(CardinalityEstimation {
            primary_clauses: Vec::new(),
            min: combined.min,
            exp: combined.exp,
            max: combined.max,
        });
    }

    let CardinalityEstimation {
        primary_clauses: _,
        min,
        exp,
        max,
    } = combine_should_estimations(intersection_estimations, total);

    Ok(CardinalityEstimation {
        primary_clauses: min_should_primary_clauses(&individual, min_count),
        min,
        exp,
        max,
    })
}

pub fn invert_estimation(
    estimation: &CardinalityEstimation,
    total: usize,
) -> CardinalityEstimation {
    CardinalityEstimation {
        primary_clauses: vec![],
        min: total.saturating_sub(estimation.max),
        exp: total.saturating_sub(estimation.exp),
        max: total.saturating_sub(estimation.min),
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

    use super::*;
    use crate::index::field_index::{PrimaryCondition, ResolvedHasId};
    use crate::json_path::JsonPath;
    use crate::types::{FieldCondition, HasIdCondition};

    const TOTAL: usize = 1000;

    fn test_condition(key: &str) -> Condition {
        Condition::Field(FieldCondition {
            key: JsonPath::new(key),
            r#match: None,
            range: None,
            geo_bounding_box: None,
            geo_radius: None,
            values_count: None,
            is_empty: None,
            geo_polygon: None,
            is_null: None,
        })
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "estimate_filter expects an OperationResult"
    )]
    fn test_estimator(condition: &Condition) -> OperationResult<CardinalityEstimation> {
        Ok(match condition {
            Condition::Filter(_) => panic!("unexpected Filter"),
            Condition::Nested(_) => panic!("unexpected Nested"),
            Condition::CustomIdChecker(_) => panic!("unexpected CustomIdChecker"),
            Condition::ResolvedPoints(_) => panic!("unexpected ResolvedPoints"),
            Condition::Slice(_) => panic!("unexpected Slice"),
            Condition::Field(field) => match field.key.to_string().as_str() {
                "color" => CardinalityEstimation {
                    primary_clauses: vec![],
                    min: 100,
                    exp: 200,
                    max: 300,
                }
                .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone()))),
                "size" => CardinalityEstimation {
                    primary_clauses: vec![],
                    min: 100,
                    exp: 100,
                    max: 100,
                }
                .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone()))),
                "price" => CardinalityEstimation {
                    primary_clauses: vec![],
                    min: 10,
                    exp: 15,
                    max: 20,
                }
                .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone()))),
                _ => CardinalityEstimation::unknown(TOTAL),
            },
            Condition::HasId(has_id) => CardinalityEstimation {
                primary_clauses: vec![],
                min: has_id.has_id.len(),
                exp: has_id.has_id.len(),
                max: has_id.has_id.len(),
            }
            .with_primary_clause(PrimaryCondition::Ids(ResolvedHasId {
                point_ids: has_id.has_id.clone(),
                resolved_point_offsets: has_id
                    .has_id
                    .iter()
                    .map(|id| id.to_string().parse().unwrap())
                    .collect(),
            })),
            Condition::IsEmpty(condition) => CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            }
            .with_primary_clause(PrimaryCondition::Condition(Box::new(
                FieldCondition::new_is_empty(condition.is_empty.key.clone(), true),
            ))),
            Condition::IsNull(condition) => CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            }
            .with_primary_clause(PrimaryCondition::Condition(Box::new(
                FieldCondition::new_is_null(condition.is_null.key.clone(), true),
            ))),
            Condition::HasVector(condition) => CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            }
            .with_primary_clause(PrimaryCondition::HasVector(condition.has_vector.clone())),
        })
    }

    #[test]
    fn simple_query_estimation_test() {
        let query = Filter::new_must(test_condition("color"));
        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.exp, 200);
        assert!(!estimation.primary_clauses.is_empty());
    }

    #[test]
    fn must_estimation_query_test() {
        let query = Filter {
            should: None,
            min_should: None,
            must: Some(vec![
                test_condition("color"),
                test_condition("size"),
                test_condition("un-indexed"),
            ]),
            must_not: None,
        };

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 1);
        match &estimation.primary_clauses[0].condition {
            PrimaryCondition::Condition(field) => assert_eq!(&field.key.to_string(), "size"),
            _ => panic!(),
        }
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn should_estimation_query_test() {
        let query = Filter {
            should: Some(vec![test_condition("color"), test_condition("size")]),
            min_should: None,
            must: None,
            must_not: None,
        };

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 2);
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn another_should_estimation_query_test() {
        let query = Filter {
            should: Some(vec![
                test_condition("color"),
                test_condition("size"),
                test_condition("un-indexed"),
            ]),
            min_should: None,
            must: None,
            must_not: None,
        };

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 0);
        eprintln!("estimation = {estimation:#?}");
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn min_should_estimation_query_test() {
        let query = Filter::new_min_should(MinShould {
            conditions: vec![test_condition("color"), test_condition("size")],
            min_count: 1,
        });
        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 2);
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn another_min_should_estimation_query_test() {
        let query = Filter::new_min_should(MinShould {
            conditions: vec![
                test_condition("color"),
                test_condition("size"),
                test_condition("price"),
            ],
            min_count: 2,
        });

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        // Every pair has `size` or `price` as its most selective condition.
        assert_eq!(estimation.primary_clauses.len(), 2);
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn combine_min_should_min_count_above_len_returns_exact_zero() {
        let total = 1_000usize;
        let estimations = vec![
            CardinalityEstimation::exact(10),
            CardinalityEstimation::exact(20),
        ];

        let estimation = combine_min_should_estimations(&estimations, estimations.len() + 1, total);
        assert_eq!(estimation, CardinalityEstimation::exact(0));
    }

    #[test]
    fn min_should_large_combination_count_is_approximated() {
        // Regression for #7974: C(64, 32) is astronomically large. Enumerating it
        // used to overflow `Vec`'s capacity and panic; it must now be approximated.
        let total = 1_000usize;
        let estimations: Vec<CardinalityEstimation> =
            (0..64).map(|_| CardinalityEstimation::exact(1)).collect();

        let estimation = combine_min_should_estimations(&estimations, 32, total);

        // Conservative approximation: no non-zero lower bound, union as upper bound.
        assert_eq!(estimation.min, 0);
        assert_eq!(estimation.max, estimations.len()); // min(sum of maxes, total)
        assert!(estimation.exp <= estimation.max);
    }

    #[test]
    fn combinations_at_most_is_overflow_safe_and_exact() {
        // Small, exact cases.
        assert!(combinations_at_most(5, 2, 100)); // C(5, 2) = 10
        assert!(combinations_at_most(10, 5, 252)); // C(10, 5) = 252
        assert!(!combinations_at_most(10, 5, 251)); // just below
        // Degenerate exponents.
        assert!(combinations_at_most(64, 0, 1)); // C(n, 0) = 1
        assert!(combinations_at_most(64, 64, 1)); // C(n, n) = 1
        assert!(combinations_at_most(5, 6, 0)); // C(n, k) = 0 when k > n
        assert!(combinations_at_most(0, 1, 0)); // also safe for n = 0
        // Astronomically large counts must not overflow and must report "too big".
        assert!(!combinations_at_most(60, 20, MIN_SHOULD_MAX_COMBINATIONS)); // ~4.2e15
        assert!(!combinations_at_most(64, 32, MIN_SHOULD_MAX_COMBINATIONS)); // ~1.8e18
    }

    #[test]
    fn min_should_large_combination_count_approximation_keeps_primary_clauses_consistent() {
        // Same explosive count as the regression above, but with INDEXED conditions
        // (non-empty primary_clauses). The approximation must keep a zero lower bound
        // and the primary clauses the exact path would pick: the 64 - 32 + 1 most
        // selective conditions.
        let total = 1_000usize;
        let estimations: Vec<CardinalityEstimation> = (0..64)
            .map(|i| {
                let Condition::Field(field) = test_condition(&format!("field_{i}")) else {
                    unreachable!()
                };
                CardinalityEstimation::exact(1)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(field)))
            })
            .collect();

        let estimation = combine_min_should_estimations(&estimations, 32, total);

        assert_eq!(estimation.min, 0);
        assert!(estimation.max <= total);
        assert!(estimation.exp <= estimation.max);
        assert_eq!(estimation.primary_clauses.len(), 64 - 32 + 1);
    }

    #[test]
    fn min_should_primary_clauses_match_enumeration() {
        // Compare with taking the clauses of every combination, over all small shapes:
        // every mix of indexed and not indexed conditions, with ties in `exp`.
        let total = 1_000usize;
        for n in 1..=6usize {
            for not_indexed_mask in 0..(1u32 << n) {
                let estimations = (0..n)
                    .map(|i| {
                        let exp = (i * 37 % 4) * 100 + 50;
                        let estimation = CardinalityEstimation {
                            primary_clauses: vec![],
                            min: exp / 2,
                            exp,
                            max: exp * 2,
                        };
                        if not_indexed_mask & (1 << i) != 0 {
                            return estimation;
                        }
                        let Condition::Field(field) = test_condition(&format!("field_{i}")) else {
                            unreachable!()
                        };
                        estimation.with_primary_clause(PrimaryCondition::Condition(Box::new(field)))
                    })
                    .collect_vec();

                for min_count in 1..=n {
                    let enumerated =
                        combine_min_should_estimations_exact(&estimations, min_count, total);
                    let estimation = combine_min_should_estimations(&estimations, min_count, total);
                    let case = format!("n={n} not_indexed={not_indexed_mask:b} k={min_count}");

                    assert_eq!(estimation.min, enumerated.min, "{case}");
                    assert_eq!(estimation.exp, enumerated.exp, "{case}");
                    assert_eq!(estimation.max, enumerated.max, "{case}");

                    // Same clauses, each listed once.
                    let mut distinct: Vec<&PrimaryClause> = vec![];
                    for clause in &enumerated.primary_clauses {
                        if !distinct.contains(&clause) {
                            distinct.push(clause);
                        }
                    }
                    assert_eq!(estimation.primary_clauses.len(), distinct.len(), "{case}");
                    for clause in &estimation.primary_clauses {
                        assert!(distinct.contains(&clause), "{case}");
                    }
                }
            }
        }
    }

    #[test]
    fn min_should_lists_each_primary_clause_once() {
        // 18 indexed conditions, at least 9: 48,620 combinations, below the threshold.
        // Enumerating clauses would list one per combination.
        let total = 1_000usize;
        let estimations = (0..18)
            .map(|i| {
                let Condition::Field(field) = test_condition(&format!("field_{i}")) else {
                    unreachable!()
                };
                CardinalityEstimation::exact(10 + i)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(field)))
            })
            .collect_vec();

        let estimation = combine_min_should_estimations(&estimations, 9, total);

        assert_eq!(estimation.primary_clauses.len(), 18 - 9 + 1);
    }

    /// Exact `min_should` estimation by brute-force enumeration (mirrors the
    /// path used below the threshold), to differentially check the approximation.
    fn combine_min_should_estimations_exact(
        estimations: &[CardinalityEstimation],
        min_count: usize,
        total: usize,
    ) -> CardinalityEstimation {
        if min_count > estimations.len() {
            return CardinalityEstimation::exact(0);
        }
        let intersection_estimations = estimations
            .iter()
            .combinations(min_count)
            .map(|intersection| {
                combine_must_estimations(intersection.into_iter().cloned().collect_vec(), total)
            })
            .collect_vec();
        combine_should_estimations(intersection_estimations, total)
    }

    fn assert_envelope(approx: &CardinalityEstimation, exact: &CardinalityEstimation) {
        // Note: `approx.max >= exact.max` does NOT hold in general (the union is not
        // an upper bound on the exact min_should `max`, e.g. n=4/k=2: 3800 > 3200),
        // so it is intentionally not asserted. The properties that do hold:
        assert!(
            approx.exp >= exact.exp,
            "exp {} < {}",
            approx.exp,
            exact.exp
        );
        assert!(
            approx.min <= exact.min,
            "min {} > {}",
            approx.min,
            exact.min
        );
        assert!(
            exact.min <= exact.exp && exact.exp <= exact.max,
            "exact inconsistent"
        );
        assert!(
            approx.min <= approx.exp && approx.exp <= approx.max,
            "approx inconsistent"
        );
    }

    fn est(min: usize, exp: usize, max: usize) -> CardinalityEstimation {
        CardinalityEstimation {
            primary_clauses: vec![],
            min,
            exp,
            max,
        }
    }

    #[test]
    fn min_should_approx_envelopes_exact_across_shapes() {
        let total = 5_000;
        let cases: Vec<(Vec<CardinalityEstimation>, usize)> = vec![
            (
                vec![est(0, 100, 100), est(0, 100, 100), est(0, 100, 100)],
                2,
            ), // disjoint
            (
                vec![est(0, 400, 500), est(0, 350, 500), est(0, 300, 500)],
                2,
            ), // overlapping
            (
                vec![est(50, 100, 150), est(50, 100, 150), est(50, 100, 150)],
                2,
            ), // identical
            (
                vec![
                    CardinalityEstimation::exact(0),
                    CardinalityEstimation::exact(100),
                    CardinalityEstimation::exact(50),
                ],
                2,
            ),
            (vec![est(10, 100, 200), est(20, 150, 300)], 1), // min_count=1
            (vec![est(10, 100, 200), est(20, 150, 300)], 2), // min_count=N
            (vec![est(50, 200, 300)], 1),                    // single
            (
                vec![
                    est(100, 500, 1000),
                    est(50, 200, 5000),
                    est(0, 100, 5000),
                    est(200, 1000, 2000),
                ],
                3,
            ),
            (
                vec![est(0, 900, 1000), est(0, 950, 1000), est(0, 800, 1000)],
                2,
            ), // near total
            (
                vec![
                    CardinalityEstimation::exact(0),
                    CardinalityEstimation::exact(0),
                    est(100, 500, 700),
                ],
                2,
            ),
        ];
        for (estimations, min_count) in cases {
            let exact = combine_min_should_estimations_exact(&estimations, min_count, total);
            let approx = approximate_min_should_estimations(estimations, total);
            assert_envelope(&approx, &exact);
            assert!(approx.max <= total);
            assert_eq!(approx.min, 0);
        }
    }

    #[test]
    fn min_should_approx_envelopes_exact_grid() {
        let total = 5_000;
        for (n, min_count) in [(4usize, 2usize), (6, 3), (8, 4), (10, 5), (12, 6), (15, 7)] {
            let estimations: Vec<CardinalityEstimation> = (0..n)
                .map(|i| {
                    est(
                        (i * 50).min(200),
                        (i * 100 + 200).min(total),
                        (i * 200 + 500).min(total),
                    )
                })
                .collect();
            let exact = combine_min_should_estimations_exact(&estimations, min_count, total);
            let approx = approximate_min_should_estimations(estimations, total);
            assert_envelope(&approx, &exact);
        }
    }

    #[test]
    fn combinations_threshold_boundary_matches_design() {
        assert!(!combinations_at_most(25, 12, MIN_SHOULD_MAX_COMBINATIONS)); // ~5.2M
        assert!(!combinations_at_most(20, 10, MIN_SHOULD_MAX_COMBINATIONS)); // ~184k
        assert!(combinations_at_most(15, 7, MIN_SHOULD_MAX_COMBINATIONS)); // ~6.4k
        assert!(combinations_at_most(10, 5, MIN_SHOULD_MAX_COMBINATIONS)); // 252
    }

    #[test]
    fn min_should_with_min_count_same_as_condition_count_is_equivalent_to_must() {
        let conditions = vec![
            test_condition("color"),
            test_condition("size"),
            test_condition("price"),
        ];
        let min_should_query = Filter::new_min_should(MinShould {
            conditions: conditions.clone(),
            min_count: 3,
        });

        let estimation = estimate_filter(&test_estimator, &min_should_query, TOTAL).unwrap();

        let must_query = Filter {
            should: None,
            min_should: None,
            must: Some(conditions),
            must_not: None,
        };

        let expected_estimation = estimate_filter(&test_estimator, &must_query, TOTAL).unwrap();

        assert_eq!(
            estimation.primary_clauses,
            expected_estimation.primary_clauses
        );
        assert_eq!(estimation.max, expected_estimation.max);
        assert_eq!(estimation.exp, expected_estimation.exp);
        assert_eq!(estimation.min, expected_estimation.min);
    }

    #[test]
    fn complex_estimation_query_test() {
        let query = Filter {
            should: Some(vec![
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![test_condition("color"), test_condition("size")]),
                    must_not: None,
                }),
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![test_condition("price"), test_condition("size")]),
                    must_not: None,
                }),
            ]),
            min_should: None,
            must: None,
            must_not: Some(vec![Condition::HasId(HasIdCondition {
                has_id: [1, 2, 3, 4, 5].into_iter().map(u64::into).collect(),
            })]),
        };

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 2);
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn another_complex_estimation_query_test() {
        let query = Filter {
            should: None,
            min_should: None,
            must: Some(vec![
                Condition::Filter(Filter {
                    must: None,
                    should: Some(vec![test_condition("color"), test_condition("size")]),
                    min_should: None,
                    must_not: None,
                }),
                Condition::Filter(Filter {
                    must: None,
                    should: Some(vec![test_condition("price"), test_condition("size")]),
                    min_should: None,
                    must_not: None,
                }),
            ]),
            must_not: Some(vec![Condition::HasId(HasIdCondition {
                has_id: [1, 2, 3, 4, 5].into_iter().map(u64::into).collect(),
            })]),
        };

        let estimation = estimate_filter(&test_estimator, &query, TOTAL).unwrap();
        assert_eq!(estimation.primary_clauses.len(), 2);
        estimation
            .primary_clauses
            .iter()
            .for_each(|x| match &x.condition {
                PrimaryCondition::Condition(field) => {
                    assert!(["price", "size"].contains(&field.key.to_string().as_str()))
                }
                _ => panic!("Should not go here"),
            });
        assert!(estimation.max <= TOTAL);
        assert!(estimation.exp <= estimation.max);
        assert!(estimation.min <= estimation.exp);
    }

    #[test]
    fn test_combine_must_estimations() {
        let estimations = vec![CardinalityEstimation {
            primary_clauses: vec![],
            min: 12,
            exp: 12,
            max: 12,
        }];

        let res = combine_must_estimations(estimations, 10_000);
        eprintln!("res = {res:#?}");
    }

    #[test]
    fn test_adjust_to_available_vectors() {
        let estimation = CardinalityEstimation {
            primary_clauses: vec![],
            min: 0,
            exp: 64,
            max: 100,
        };

        let new_estimation = adjust_to_available_vectors(estimation, 50, 200);

        assert_eq!(new_estimation.min, 0);
        assert_eq!(new_estimation.exp, 16);
        assert_eq!(new_estimation.max, 50);
    }

    /// A payload index that still counts tombstoned points (append-only
    /// deletion) estimates above the available points; the adjustment must
    /// still return `min <= exp <= max`, within the available points. The
    /// numbers are those of a model testing run that tripped the debug
    /// assertion.
    #[test]
    fn test_adjust_estimation_above_available_points() {
        let estimation = CardinalityEstimation {
            primary_clauses: vec![],
            min: 10,
            exp: 30,
            max: 40,
        };

        let adjusted = adjust_to_available_vectors(estimation.clone(), 70, 22);
        assert!(adjusted.min <= adjusted.exp && adjusted.exp <= adjusted.max);
        assert_eq!(adjusted.max, 22);
        assert_eq!(adjusted.exp, 22);

        // Fewer vectors than points: scaled from the bounded estimate.
        let adjusted = adjust_to_available_vectors(estimation.clone(), 11, 22);
        assert!(adjusted.min <= adjusted.exp && adjusted.exp <= adjusted.max);
        assert_eq!(adjusted.max, 11);
        assert_eq!(adjusted.exp, 11);

        let adjusted = adjust_for_deferred_points(estimation, 11, 22);
        assert!(adjusted.min <= adjusted.exp && adjusted.exp <= adjusted.max);
        assert_eq!(adjusted.max, 11);
        assert_eq!(adjusted.exp, 11);
    }

    /// A field index that still counts tombstoned points (append-only deletion) can estimate
    /// a condition above the available points. Combining such estimates must still yield
    /// `min <= exp <= max`. Unbounded, this `must` gave `min: 25, exp: 24, max: 20`.
    #[test]
    fn test_condition_estimates_above_total() {
        const SMALL_TOTAL: usize = 25;
        let estimator = |condition: &Condition| -> OperationResult<CardinalityEstimation> {
            let Condition::Field(field) = condition else {
                panic!("unexpected condition {condition:?}");
            };
            let count = match field.key.to_string().as_str() {
                "over" => 30,
                "under" => 20,
                key => panic!("unexpected key {key}"),
            };
            Ok(CardinalityEstimation::exact(count))
        };
        let conditions = vec![test_condition("over"), test_condition("under")];
        let must = Filter {
            should: None,
            min_should: None,
            must: Some(conditions.clone()),
            must_not: None,
        };
        let should = Filter {
            should: Some(conditions),
            min_should: None,
            must: None,
            must_not: None,
        };

        for query in [must, should] {
            let estimation = estimate_filter(&estimator, &query, SMALL_TOTAL).unwrap();
            assert!(
                estimation.min <= estimation.exp && estimation.exp <= estimation.max,
                "{estimation:?}",
            );
            assert!(estimation.max <= SMALL_TOTAL, "{estimation:?}");
        }
    }

    /// Live `harness_edge_verify` failure (seed 3989159445767383720): after append-only
    /// clone-and-tombstone churn, `available_vectors` exceeded `available_points`, and the
    /// payload-side estimate arrived with `exp > max`. Adjustment must still return a
    /// well-formed triple instead of tripping the debug assert.
    #[test]
    fn test_adjust_vectors_above_points_with_inverted_estimate() {
        let estimation = CardinalityEstimation {
            primary_clauses: vec![],
            min: 0,
            exp: 5,
            max: 4,
        };

        let adjusted = adjust_to_available_vectors(estimation, 100, 33);
        assert!(adjusted.min <= adjusted.exp && adjusted.exp <= adjusted.max);
        assert_eq!(adjusted.max, 4);
        assert_eq!(adjusted.exp, 4);
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "estimate_filter_with_single_valued expects an OperationResult"
    )]
    fn exact_match_test_estimator(condition: &Condition) -> OperationResult<CardinalityEstimation> {
        let Condition::Field(field) = condition else {
            panic!("unexpected condition {condition:?}");
        };
        let key = field.key.to_string();
        let est = match &field.r#match {
            Some(Match::Value(MatchValue {
                value: ValueVariants::String(val),
            })) => {
                let count = match (key.as_str(), val.as_str()) {
                    ("kw" | "tags", "red") => 250,
                    ("kw" | "tags", "blue") => 250,
                    ("kw" | "tags", "green") => 250,
                    ("kw" | "tags", "yellow") => 250,
                    ("cat", "x") => 500,
                    ("cat", "y") => 500,
                    _ => 0,
                };
                CardinalityEstimation::exact(count)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone())))
            }
            Some(Match::Any(MatchAny {
                any: AnyVariants::Strings(vals),
            })) => {
                let ests: Vec<_> = vals
                    .iter()
                    .map(|val| {
                        let c = Condition::Field(FieldCondition::new_match(
                            field.key.clone(),
                            Match::from(val.clone()),
                        ));
                        exact_match_test_estimator(&c).unwrap()
                    })
                    .collect();
                combine_should_estimations(ests, TOTAL)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone())))
            }
            Some(Match::Except(MatchExcept {
                except: AnyVariants::Strings(vals),
            })) => {
                let excluded: usize = vals
                    .iter()
                    .map(|val| {
                        let c = Condition::Field(FieldCondition::new_match(
                            field.key.clone(),
                            Match::from(val.clone()),
                        ));
                        exact_match_test_estimator(&c).unwrap().exp
                    })
                    .sum();
                CardinalityEstimation::exact(TOTAL.saturating_sub(excluded))
            }
            _ => CardinalityEstimation::unknown(TOTAL),
        };
        Ok(est)
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "estimate_filter_with_single_valued expects an OperationResult"
    )]
    fn single_valued_kw(key: &JsonPath, kind: ExactMatchKind) -> OperationResult<bool> {
        Ok(key.to_string() == "kw" && kind == ExactMatchKind::Keyword)
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "estimate_filter_with_single_valued expects an OperationResult"
    )]
    fn no_batch_sum(
        _key: &JsonPath,
        _values: &AnyVariants,
    ) -> OperationResult<Option<CardinalityEstimation>> {
        Ok(None)
    }

    #[test]
    fn single_valued_same_field_conjunction_and_disjunction() {
        let kw = |v: &str| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::from(v.to_string()),
            ))
        };
        let kw_any = |vs: &[&str]| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::new_any(AnyVariants::Strings(
                    vs.iter().map(|s| (*s).to_string()).collect(),
                )),
            ))
        };
        let kw_except = |vs: &[&str]| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::Except(MatchExcept {
                    except: AnyVariants::Strings(vs.iter().map(|s| (*s).to_string()).collect()),
                }),
            ))
        };

        // must(red) + must_not(blue) -> 250 (not 250 * 0.75 = 188)
        let f = Filter {
            must: Some(vec![kw("red")]),
            must_not: Some(vec![kw("blue")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 250);
        assert_eq!(est.min, 250);
        assert_eq!(est.max, 250);

        // Nested must filter flattened into outer conjunction:
        // must([Filter { must: [red] }]) + must_not([blue]) -> 250
        let nested_conj = Filter {
            must: Some(vec![Condition::Filter(Filter {
                must: Some(vec![kw("red")]),
                ..Default::default()
            })]),
            must_not: Some(vec![kw("blue")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &nested_conj,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 250);

        // must(any[red, blue, green]) + must_not(green) -> 250 + 250 = 500
        let f_any = Filter {
            must: Some(vec![kw_any(&["red", "blue", "green"])]),
            must_not: Some(vec![kw("green")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_any,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 500);
        assert_eq!(est.primary_clauses.len(), 1);
        assert_eq!(est.primary_clauses[0].exp, 500);

        // must(except[red]) + must_not(blue) -> except[red, blue] = 500
        let f_except = Filter {
            must: Some(vec![kw_except(&["red"])]),
            must_not: Some(vec![kw("blue")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_except,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 500);

        // must(red) + must_not(any[]) -> 250
        let f_empty_not = Filter {
            must: Some(vec![kw("red")]),
            must_not: Some(vec![kw_any(&[])]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_empty_not,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 250);

        // must(any[]) + must_not(blue) -> 0
        let f_empty_must = Filter {
            must: Some(vec![kw_any(&[])]),
            must_not: Some(vec![kw("blue")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_empty_must,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 0);

        // should(red, blue) -> 500 (not 438)
        let f_should = Filter {
            should: Some(vec![kw("red"), kw("blue")]),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_should,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 500);
    }

    #[test]
    fn single_valued_min_should_eliminates_disjoint_pairs() {
        let kw = |v: &str| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::from(v.to_string()),
            ))
        };
        let cat_x = Condition::Field(FieldCondition::new_match(
            JsonPath::new("cat"),
            Match::from("x".to_string()),
        ));

        // Pairs: (red, blue) = 0, (red, cat=x) = 125, (blue, cat=x) = 125.
        // Combining [0, 125, 125] via OR: 1000 * (1 - 0.875^2) = 234.
        // Under independence (red, blue) would be 63, pushing result up to ~283.
        let f = Filter {
            min_should: Some(MinShould {
                conditions: vec![kw("red"), kw("blue"), cat_x],
                min_count: 2,
            }),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 234);

        // min_count == 1 is equivalent to `should`: disjoint single-valued terms sum (500, not 438).
        let f_min1 = Filter {
            min_should: Some(MinShould {
                conditions: vec![kw("red"), kw("blue")],
                min_count: 1,
            }),
            ..Default::default()
        };
        let est_min1 = estimate_filter_with_single_valued(
            &exact_match_test_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &f_min1,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est_min1.exp, 500);
    }

    #[test]
    fn single_valued_tombstoned_counts_keep_invariant_bounds() {
        const SMALL_TOTAL: usize = 4;
        let estimator = |condition: &Condition| -> OperationResult<CardinalityEstimation> {
            let Condition::Field(field) = condition else {
                panic!("unexpected condition {condition:?}");
            };
            let count = match &field.r#match {
                Some(Match::Value(MatchValue {
                    value: ValueVariants::String(v),
                })) => match v.as_str() {
                    "red" => 3,
                    "blue" => 4,
                    _ => 0,
                },
                _ => 0,
            };
            Ok(CardinalityEstimation::exact(count))
        };

        let kw = |v: &str| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::from(v.to_string()),
            ))
        };

        for filter in [
            Filter {
                must: Some(vec![kw("red")]),
                must_not: Some(vec![kw("blue")]),
                ..Default::default()
            },
            Filter {
                must_not: Some(vec![kw("red"), kw("blue")]),
                ..Default::default()
            },
            Filter {
                should: Some(vec![kw("red"), kw("blue")]),
                ..Default::default()
            },
        ] {
            let est = estimate_filter_with_single_valued(
                &estimator,
                &single_valued_kw,
                &no_batch_sum,
                &filter,
                SMALL_TOTAL,
            )
            .unwrap();
            assert!(
                est.min <= est.exp && est.exp <= est.max && est.max <= SMALL_TOTAL,
                "{est:?}"
            );
        }
    }

    #[test]
    fn single_valued_large_any_stays_batched_for_estimation_and_primary_clause() {
        use std::cell::Cell;

        let leaf_calls = Cell::new(0usize);
        let batch_calls = Cell::new(0usize);
        let estimator = |condition: &Condition| -> OperationResult<CardinalityEstimation> {
            leaf_calls.set(leaf_calls.get() + 1);
            exact_match_test_estimator(condition)
        };
        let batch_sum = |key: &JsonPath,
                         values: &AnyVariants|
         -> OperationResult<Option<CardinalityEstimation>> {
            batch_calls.set(batch_calls.get() + 1);
            if key.to_string() != "kw" {
                return Ok(None);
            }
            let AnyVariants::Strings(strings) = values else {
                return Ok(None);
            };
            let sum = strings
                .iter()
                .map(|v| match v.as_str() {
                    "red" | "blue" | "green" | "yellow" => 250,
                    _ => 0,
                })
                .sum();
            Ok(Some(CardinalityEstimation::exact(sum)))
        };

        let filter = Filter {
            must: Some(vec![Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::Any(MatchAny {
                    any: AnyVariants::Strings(
                        ["red", "blue", "green"]
                            .into_iter()
                            .map(String::from)
                            .collect(),
                    ),
                }),
            ))]),
            must_not: Some(vec![Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::from("missing".to_string()),
            ))]),
            ..Default::default()
        };

        let est = estimate_filter_with_single_valued(
            &estimator,
            &single_valued_kw,
            &batch_sum,
            &filter,
            TOTAL,
        )
        .unwrap();

        assert_eq!(est.exp, 750);
        assert_eq!(
            leaf_calls.get(),
            0,
            "batched sum should avoid per-value leaf estimation"
        );
        assert_eq!(batch_calls.get(), 1, "expected one batched count lookup");
        assert_eq!(
            est.primary_clauses.len(),
            1,
            "surviving Any values should emit one merged Match::Any primary clause: {:?}",
            est.primary_clauses
        );
        assert_eq!(est.primary_clauses[0].exp, 750);
        match &est.primary_clauses[0].condition {
            PrimaryCondition::Condition(cond) => match &cond.r#match {
                Some(Match::Any(MatchAny {
                    any: AnyVariants::Strings(vals),
                })) => assert_eq!(vals.len(), 3),
                other => panic!("expected merged Match::Any primary clause, got {other:?}"),
            },
            other => panic!("expected Condition primary clause, got {other:?}"),
        }
    }

    #[test]
    fn min_should_reuses_leaf_estimates_across_combinations() {
        use std::cell::Cell;

        let make_conditions = |field: &str, count: usize| -> Vec<Condition> {
            (0..count)
                .map(|i| {
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new(field),
                        Match::from(format!("v{i}")),
                    ))
                })
                .collect()
        };

        // 1. Uncertified shared field: skips combination loop completely (10 calls, not 10 + C(10,5)*5).
        let uncertified_calls = Cell::new(0usize);
        let uncertified_estimator =
            |_condition: &Condition| -> OperationResult<CardinalityEstimation> {
                uncertified_calls.set(uncertified_calls.get() + 1);
                Ok(CardinalityEstimation::exact(100))
            };
        let uncertified_filter = Filter {
            min_should: Some(MinShould {
                conditions: make_conditions("tags", 10),
                min_count: 5,
            }),
            ..Default::default()
        };
        let _est = estimate_filter_with_single_valued(
            &uncertified_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &uncertified_filter,
            TOTAL,
        )
        .unwrap();
        assert_eq!(
            uncertified_calls.get(),
            10,
            "uncertified min_should must not re-estimate leaves per combination"
        );

        // 2. Certified shared field: distinct values yield 0 without re-estimating leaves across C(10,5)=252 combos.
        let certified_calls = Cell::new(0usize);
        let certified_estimator =
            |_condition: &Condition| -> OperationResult<CardinalityEstimation> {
                certified_calls.set(certified_calls.get() + 1);
                Ok(CardinalityEstimation::exact(100))
            };
        let certified_filter = Filter {
            min_should: Some(MinShould {
                conditions: make_conditions("kw", 10),
                min_count: 5,
            }),
            ..Default::default()
        };
        let est = estimate_filter_with_single_valued(
            &certified_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &certified_filter,
            TOTAL,
        )
        .unwrap();
        assert_eq!(est.exp, 0);
        assert_eq!(
            certified_calls.get(),
            10,
            "certified min_should must reuse leaf estimates across combinations"
        );
    }

    #[test]
    fn min_should_value_work_budget_falls_back_for_large_multi_value_clauses() {
        use std::cell::Cell;

        let make_any_conditions = |count: usize, values_per_clause: usize| -> Vec<Condition> {
            (0..count)
                .map(|_| {
                    let values = (0..values_per_clause).map(|v| format!("v{v}")).collect();
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new("kw"),
                        Match::new_any(AnyVariants::Strings(values)),
                    ))
                })
                .collect()
        };

        let make_except_conditions = |count: usize, values_per_clause: usize| -> Vec<Condition> {
            (0..count)
                .map(|c| {
                    let values = (0..values_per_clause)
                        .map(|v| format!("c{c}_v{v}"))
                        .collect();
                    Condition::Field(FieldCondition::new_match(
                        JsonPath::new("kw"),
                        Match::new_except(AnyVariants::Strings(values)),
                    ))
                })
                .collect()
        };

        // 12 clauses * 200 values = 2,400 values; C(12, 4) = 495 -> work = 1,188,000 > budget,
        // even though 495 << MIN_SHOULD_MAX_COMBINATIONS (100,000).
        for (label, conditions) in [
            ("large Any", make_any_conditions(12, 200)),
            ("large disjoint Except", make_except_conditions(12, 200)),
        ] {
            let calls = Cell::new(0usize);
            let estimator = |_condition: &Condition| -> OperationResult<CardinalityEstimation> {
                calls.set(calls.get() + 1);
                Ok(CardinalityEstimation::exact(200))
            };
            let filter = Filter {
                min_should: Some(MinShould {
                    conditions,
                    min_count: 4,
                }),
                ..Default::default()
            };
            let est = estimate_filter_with_single_valued(
                &estimator,
                &single_valued_kw,
                &no_batch_sum,
                &filter,
                TOTAL,
            )
            .unwrap();
            let expected = combine_min_should_estimations(
                &vec![CardinalityEstimation::exact(200); 12],
                4,
                TOTAL,
            );
            assert_eq!(
                calls.get(),
                12,
                "{label}: fallback must only estimate each leaf once"
            );
            assert_eq!(est.min, expected.min, "{label}: min mismatch");
            assert_eq!(est.exp, expected.exp, "{label}: exp mismatch");
            assert_eq!(est.max, expected.max, "{label}: max mismatch");
        }
    }

    #[test]
    fn min_should_singleton_uses_batch_callback_and_caches_or_reuses_leaf() {
        use std::cell::Cell;

        let kw_val = |v: &str| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::from(v.to_string()),
            ))
        };
        let kw_any = |vals: &[&str]| {
            Condition::Field(FieldCondition::new_match(
                JsonPath::new("kw"),
                Match::new_any(AnyVariants::Strings(
                    vals.iter().map(|s| (*s).to_string()).collect(),
                )),
            ))
        };

        // Three clauses whose pairwise intersections (0,1), (0,2), (1,2) all collapse to
        // singleton `red` (first two include the `Value(red)` leaf).
        let filter = Filter {
            min_should: Some(MinShould {
                conditions: vec![
                    kw_val("red"),
                    kw_any(&["red", "blue"]),
                    kw_any(&["red", "green"]),
                ],
                min_count: 2,
            }),
            ..Default::default()
        };

        // 1. With a deletion-aware batch callback, the singleton shortcut must consult and
        //    cache it rather than copying the stale leaf count (`min = 100`).
        let batch_calls = Cell::new(0usize);
        let stale_leaf_estimator =
            |condition: &Condition| -> OperationResult<CardinalityEstimation> {
                let Condition::Field(field) = condition else {
                    panic!("unexpected condition {condition:?}");
                };
                Ok(match &field.r#match {
                    Some(Match::Value(_)) => CardinalityEstimation::exact(100),
                    Some(Match::Any(_)) => CardinalityEstimation {
                        primary_clauses: vec![],
                        min: 0,
                        exp: 150,
                        max: 200,
                    },
                    _ => CardinalityEstimation::exact(0),
                })
            };
        let deletion_aware_batch = |key: &JsonPath,
                                    values: &AnyVariants|
         -> OperationResult<Option<CardinalityEstimation>> {
            batch_calls.set(batch_calls.get() + 1);
            assert_eq!(key.to_string(), "kw");
            let AnyVariants::Strings(vals) = values else {
                return Ok(None);
            };
            assert_eq!(vals.len(), 1);
            assert!(vals.contains("red"));
            Ok(Some(CardinalityEstimation {
                primary_clauses: vec![],
                min: 0,
                exp: 75,
                max: 100,
            }))
        };

        let est = estimate_filter_with_single_valued(
            &stale_leaf_estimator,
            &single_valued_kw,
            &deletion_aware_batch,
            &filter,
            300,
        )
        .unwrap();
        assert_eq!(
            est.min, 0,
            "singleton intersection must use deletion-aware lower bound: {est:?}"
        );
        assert_eq!(
            batch_calls.get(),
            1,
            "singleton deletion-aware estimate should be cached across combinations"
        );

        // 2. When the batch callback returns `None`, reuse the leaf estimate without extra
        //    leaf-estimator calls.
        let leaf_calls = Cell::new(0usize);
        let counting_estimator =
            |condition: &Condition| -> OperationResult<CardinalityEstimation> {
                leaf_calls.set(leaf_calls.get() + 1);
                stale_leaf_estimator(condition)
            };
        let _est = estimate_filter_with_single_valued(
            &counting_estimator,
            &single_valued_kw,
            &no_batch_sum,
            &filter,
            300,
        )
        .unwrap();
        assert_eq!(
            leaf_calls.get(),
            3,
            "fallback without batch callback must keep leaf-call count at initial 3"
        );
    }
}
