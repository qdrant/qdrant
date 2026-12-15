//! Contains functions for estimating of how many points should be processed for a given filter query
//!
//! Filter query is used e.g. for determining how would be faster to process the query:
//! - use vector index or payload index first

use std::cmp::{max, min};

use ahash::AHashMap;
use fnv::FnvBuildHasher;
use indexmap::IndexSet;
use itertools::Itertools;

use crate::common::operation_error::OperationResult;
use crate::index::field_index::{CardinalityEstimation, PrimaryCondition};
use crate::json_path::JsonPath;
use crate::types::{
    AnyVariants, Condition, FieldCondition, Filter, IntPayloadType, Match, MatchAny, MatchValue,
    MinShould, ValueVariants,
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
    estimations: &[CardinalityEstimation],
    total: usize,
) -> CardinalityEstimation {
    let mut clauses: Vec<PrimaryCondition> = vec![];
    for estimation in estimations {
        if estimation.primary_clauses.is_empty() {
            // If some branch is un-indexed - we can't make
            // any assumptions about the whole `should` clause
            clauses = vec![];
            break;
        }
        clauses.append(&mut estimation.primary_clauses.clone());
    }
    let expected_count = expected_should_estimation(estimations.iter().map(|x| x.exp), total);
    CardinalityEstimation {
        primary_clauses: clauses,
        min: estimations.iter().map(|x| x.min).max().unwrap_or(0),
        exp: expected_count,
        max: min(estimations.iter().map(|x| x.max).sum(), total),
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
    // Prevent pathological allocation paths in combinations(min_count)
    if min_count > estimations.len() {
        return CardinalityEstimation::exact(0);
    }

    /*
    | First estimate cardinality of intersections and then combine the estimations
    | ex) min_count : 2, # of estimations : 4
    | |(A ⋂ B) ∪ (A ⋂ C) ∪ (A ⋂ D) ∪ (B ⋂ C) ∪ (B ⋂ D) ∪ (C ⋂ D)|
     */
    let intersection_estimations = estimations
        .iter()
        .combinations(min_count)
        .map(|intersection| {
            combine_must_estimations(&intersection.into_iter().cloned().collect_vec(), total)
        })
        .collect_vec();

    combine_should_estimations(&intersection_estimations, total)
}

pub fn combine_must_estimations(
    estimations: &[CardinalityEstimation],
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
        .iter()
        .filter(|x| !x.primary_clauses.is_empty())
        .min_by_key(|x| x.exp)
        .map(|x| x.primary_clauses.clone())
        .unwrap_or_default();

    CardinalityEstimation {
        primary_clauses: clauses,
        min: min_estimation,
        exp: exp_estimation,
        max: max_estimation,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExactMatchKind {
    Strings,
    Integers,
    Bools,
}

#[derive(Clone, PartialEq, Eq)]
enum ExactMatchValues {
    Strings(IndexSet<String, FnvBuildHasher>),
    Integers(IndexSet<IntPayloadType, FnvBuildHasher>),
    Bools(Vec<bool>),
}

impl ExactMatchValues {
    fn from_condition(condition: &Condition) -> Option<(&JsonPath, Self)> {
        let field = match condition {
            Condition::Field(field) => field,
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
        } = field;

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

        let values = match r#match.as_ref()? {
            Match::Value(MatchValue { value }) => match value {
                ValueVariants::String(s) => Self::Strings([s.clone()].into_iter().collect()),
                ValueVariants::Integer(i) => Self::Integers([*i].into_iter().collect()),
                ValueVariants::Bool(b) => Self::Bools(vec![*b]),
            },
            Match::Any(MatchAny { any }) => match any {
                AnyVariants::Strings(set) => Self::Strings(set.clone()),
                AnyVariants::Integers(set) => Self::Integers(set.clone()),
            },
            Match::Text(_)
            | Match::TextAny(_)
            | Match::Phrase(_)
            | Match::Prefix(_)
            | Match::Substring(_)
            | Match::Except(_) => return None,
        };

        Some((key, values))
    }

    fn kind(&self) -> ExactMatchKind {
        match self {
            Self::Strings(_) => ExactMatchKind::Strings,
            Self::Integers(_) => ExactMatchKind::Integers,
            Self::Bools(_) => ExactMatchKind::Bools,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Strings(set) => set.len(),
            Self::Integers(set) => set.len(),
            Self::Bools(vec) => vec.len(),
        }
    }

    fn same_variant(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Strings(_), Self::Strings(_))
                | (Self::Integers(_), Self::Integers(_))
                | (Self::Bools(_), Self::Bools(_))
        )
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Strings(set) => set.is_empty(),
            Self::Integers(set) => set.is_empty(),
            Self::Bools(vec) => vec.is_empty(),
        }
    }

    fn is_subset_of(&self, other: &Self) -> Option<bool> {
        match (self, other) {
            (Self::Strings(a), Self::Strings(b)) => Some(a.is_subset(b)),
            (Self::Integers(a), Self::Integers(b)) => Some(a.is_subset(b)),
            (Self::Bools(a), Self::Bools(b)) => Some(a.iter().all(|v| b.contains(v))),
            (Self::Strings(_), Self::Integers(_) | Self::Bools(_))
            | (Self::Integers(_), Self::Strings(_) | Self::Bools(_))
            | (Self::Bools(_), Self::Strings(_) | Self::Integers(_)) => None,
        }
    }

    fn intersect_with(&mut self, other: &Self) -> bool {
        match (self, other) {
            (Self::Strings(a), Self::Strings(b)) => {
                a.retain(|v| b.contains(v));
                true
            }
            (Self::Integers(a), Self::Integers(b)) => {
                a.retain(|v| b.contains(v));
                true
            }
            (Self::Bools(a), Self::Bools(b)) => {
                a.retain(|v| b.contains(v));
                true
            }
            (Self::Strings(_), Self::Integers(_) | Self::Bools(_))
            | (Self::Integers(_), Self::Strings(_) | Self::Bools(_))
            | (Self::Bools(_), Self::Strings(_) | Self::Integers(_)) => false,
        }
    }

    fn union_with(&mut self, other: &Self) -> bool {
        match (self, other) {
            (Self::Strings(a), Self::Strings(b)) => {
                a.extend(b.iter().cloned());
                true
            }
            (Self::Integers(a), Self::Integers(b)) => {
                a.extend(b.iter().copied());
                true
            }
            (Self::Bools(a), Self::Bools(b)) => {
                for &v in b {
                    if !a.contains(&v) {
                        a.push(v);
                    }
                }
                true
            }
            (Self::Strings(_), Self::Integers(_) | Self::Bools(_))
            | (Self::Integers(_), Self::Strings(_) | Self::Bools(_))
            | (Self::Bools(_), Self::Strings(_) | Self::Integers(_)) => false,
        }
    }

    fn difference_with(&mut self, other: &Self) -> bool {
        match (self, other) {
            (Self::Strings(a), Self::Strings(b)) => {
                a.retain(|v| !b.contains(v));
                true
            }
            (Self::Integers(a), Self::Integers(b)) => {
                a.retain(|v| !b.contains(v));
                true
            }
            (Self::Bools(a), Self::Bools(b)) => {
                a.retain(|v| !b.contains(v));
                true
            }
            (Self::Strings(_), Self::Integers(_) | Self::Bools(_))
            | (Self::Integers(_), Self::Strings(_) | Self::Bools(_))
            | (Self::Bools(_), Self::Strings(_) | Self::Integers(_)) => false,
        }
    }

    fn single_value_conditions(&self, key: &JsonPath) -> Vec<Condition> {
        match self {
            Self::Strings(set) => set
                .iter()
                .map(|s| {
                    Condition::Field(FieldCondition::new_match(
                        key.clone(),
                        Match::new_value(ValueVariants::String(s.clone())),
                    ))
                })
                .collect(),
            Self::Integers(set) => set
                .iter()
                .map(|&i| {
                    Condition::Field(FieldCondition::new_match(
                        key.clone(),
                        Match::new_value(ValueVariants::Integer(i)),
                    ))
                })
                .collect(),
            Self::Bools(vec) => vec
                .iter()
                .map(|&b| {
                    Condition::Field(FieldCondition::new_match(
                        key.clone(),
                        Match::new_value(ValueVariants::Bool(b)),
                    ))
                })
                .collect(),
        }
    }
}

fn estimate_disjoint_values<F, S>(
    estimator: &F,
    is_single_valued: &S,
    key: &JsonPath,
    values: &ExactMatchValues,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let mut min_sum = 0usize;
    let mut exp_sum = 0usize;
    let mut max_sum = 0usize;
    for cond in values.single_value_conditions(key) {
        let est = estimate_condition_with_field_info(estimator, is_single_valued, &cond, total)?;
        min_sum = min_sum.saturating_add(est.min);
        exp_sum = exp_sum.saturating_add(est.exp);
        max_sum = max_sum.saturating_add(est.max);
    }
    Ok(CardinalityEstimation {
        primary_clauses: vec![],
        min: min_sum.min(total),
        exp: exp_sum.min(total),
        max: max_sum.min(total),
    })
}

fn best_primary_clauses_for_conditions<F, S>(
    estimator: &F,
    is_single_valued: &S,
    conditions: &[Condition],
    indices: &[usize],
    total: usize,
) -> OperationResult<Vec<PrimaryCondition>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let mut best: Option<(usize, Vec<PrimaryCondition>)> = None;
    for &idx in indices {
        let est = estimate_condition_with_field_info(
            estimator,
            is_single_valued,
            &conditions[idx],
            total,
        )?;
        if !est.primary_clauses.is_empty()
            && best
                .as_ref()
                .is_none_or(|(best_exp, _)| est.exp < *best_exp)
        {
            best = Some((est.exp, est.primary_clauses));
        }
    }
    Ok(best.map(|(_, clauses)| clauses).unwrap_or_default())
}

/// Estimate a single condition, bounded by `total`.
///
/// The combinators below treat `estimation / total` as a probability, so they only keep
/// `min <= exp <= max` when every input is within `total`. A field index can estimate above
/// `total`: under append-only deletion it still counts tombstoned points until the segment is
/// rebuilt, while `total` only counts available points.
fn estimate_condition_with_field_info<F, S>(
    estimator: &F,
    is_single_valued: &S,
    condition: &Condition,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    match condition {
        Condition::Filter(filter) => {
            estimate_filter_with_field_info(estimator, is_single_valued, filter, total)
        }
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
    estimate_filter_with_field_info(estimator, &never_single_valued, filter, total)
}

pub fn estimate_filter_with_field_info<F, S>(
    estimator: &F,
    is_single_valued: &S,
    filter: &Filter,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let must = filter.must.as_deref().unwrap_or(&[]);
    let must_not = filter.must_not.as_deref().unwrap_or(&[]);

    // Group pure exact-match conditions across `must` and `must_not` by key so
    // dependent conditions on the same field (contradictions or single-valued
    // mutually exclusive values) are resolved once instead of assuming independence.
    let mut keys_in_order: Vec<&JsonPath> = Vec::new();
    let mut must_groups: AHashMap<&JsonPath, Vec<(usize, ExactMatchValues)>> = AHashMap::new();
    let mut must_not_groups: AHashMap<&JsonPath, Vec<(usize, ExactMatchValues)>> = AHashMap::new();

    for (idx, cond) in must.iter().enumerate() {
        if let Some((key, values)) = ExactMatchValues::from_condition(cond) {
            if !must_groups.contains_key(key) && !must_not_groups.contains_key(key) {
                keys_in_order.push(key);
            }
            must_groups.entry(key).or_default().push((idx, values));
        }
    }
    for (idx, cond) in must_not.iter().enumerate() {
        if let Some((key, values)) = ExactMatchValues::from_condition(cond) {
            if !must_groups.contains_key(key) && !must_not_groups.contains_key(key) {
                keys_in_order.push(key);
            }
            must_not_groups.entry(key).or_default().push((idx, values));
        }
    }

    let mut consumed_must = vec![false; must.len()];
    let mut consumed_must_not = vec![false; must_not.len()];
    let mut filter_estimations: Vec<CardinalityEstimation> = vec![];

    for key in keys_in_order {
        let must_group = must_groups.get(key).map(Vec::as_slice).unwrap_or(&[]);
        let must_not_group = must_not_groups.get(key).map(Vec::as_slice).unwrap_or(&[]);
        if must_group.len() + must_not_group.len() < 2 {
            continue;
        }

        let Some((_, first_values)) = must_group.first().or_else(|| must_not_group.first()) else {
            continue;
        };
        if !must_group
            .iter()
            .chain(must_not_group.iter())
            .all(|(_, v)| v.same_variant(first_values))
        {
            continue;
        }

        let union_not = must_not_group.first().map(|(_, v)| {
            let mut acc = v.clone();
            for (_, next) in &must_not_group[1..] {
                acc.union_with(next);
            }
            acc
        });

        let must_indices: Vec<usize> = must_group.iter().map(|&(idx, _)| idx).collect();

        // A point must hold at least one value from each `must` MatchAny/MatchValue;
        // if every allowed value of any `must` condition is excluded by `must_not`,
        // the filter is empty even for multi-valued arrays.
        if let Some(excluded) = &union_not
            && !must_group.is_empty()
            && must_group
                .iter()
                .any(|(_, m)| m.is_subset_of(excluded) == Some(true))
        {
            for &idx in &must_indices {
                consumed_must[idx] = true;
            }
            for &(idx, _) in must_not_group {
                consumed_must_not[idx] = true;
            }
            let primary_clauses = best_primary_clauses_for_conditions(
                estimator,
                is_single_valued,
                must,
                &must_indices,
                total,
            )?;
            filter_estimations.push(CardinalityEstimation {
                primary_clauses,
                min: 0,
                exp: 0,
                max: 0,
            });
            continue;
        }

        if !is_single_valued(key, first_values.kind())? {
            continue;
        }

        for &idx in &must_indices {
            consumed_must[idx] = true;
        }
        for &(idx, _) in must_not_group {
            consumed_must_not[idx] = true;
        }

        if !must_group.is_empty() {
            let mut surviving = must_group[0].1.clone();
            for (_, next) in &must_group[1..] {
                surviving.intersect_with(next);
            }
            if let Some(excluded) = &union_not {
                surviving.difference_with(excluded);
            }

            if surviving.is_empty() {
                let primary_clauses = best_primary_clauses_for_conditions(
                    estimator,
                    is_single_valued,
                    must,
                    &must_indices,
                    total,
                )?;
                filter_estimations.push(CardinalityEstimation {
                    primary_clauses,
                    min: 0,
                    exp: 0,
                    max: 0,
                });
            } else if surviving.len() == 1
                && let Some(&(orig_idx, _)) = must_group.iter().find(|(_, v)| v == &surviving)
            {
                filter_estimations.push(estimate_condition_with_field_info(
                    estimator,
                    is_single_valued,
                    &must[orig_idx],
                    total,
                )?);
            } else {
                let mut est =
                    estimate_disjoint_values(estimator, is_single_valued, key, &surviving, total)?;
                est.primary_clauses = best_primary_clauses_for_conditions(
                    estimator,
                    is_single_valued,
                    must,
                    &must_indices,
                    total,
                )?;
                filter_estimations.push(est);
            }
        } else if let Some(excluded) = &union_not {
            let union_est =
                estimate_disjoint_values(estimator, is_single_valued, key, excluded, total)?;
            filter_estimations.push(invert_estimation(&union_est, total));
        }
    }

    let remaining_must: Vec<&Condition> = must
        .iter()
        .enumerate()
        .filter(|&(idx, _)| !consumed_must[idx])
        .map(|(_, cond)| cond)
        .collect();
    if !remaining_must.is_empty() {
        filter_estimations.push(estimate_must(
            estimator,
            is_single_valued,
            &remaining_must,
            total,
        )?);
    }

    if let Some(conditions) = &filter.should
        && !conditions.is_empty()
    {
        filter_estimations.push(estimate_should(
            estimator,
            is_single_valued,
            conditions,
            total,
        )?);
    }
    if let Some(MinShould {
        conditions,
        min_count,
    }) = &filter.min_should
    {
        filter_estimations.push(estimate_min_should(
            estimator,
            is_single_valued,
            conditions,
            *min_count,
            total,
        )?);
    }

    let remaining_must_not: Vec<&Condition> = must_not
        .iter()
        .enumerate()
        .filter(|&(idx, _)| !consumed_must_not[idx])
        .map(|(_, cond)| cond)
        .collect();
    if !remaining_must_not.is_empty() {
        filter_estimations.push(estimate_must_not(
            estimator,
            is_single_valued,
            &remaining_must_not,
            total,
        )?);
    }

    Ok(combine_must_estimations(&filter_estimations, total))
}

fn estimate_should<F, S>(
    estimator: &F,
    is_single_valued: &S,
    conditions: &[Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let mut keys_in_order: Vec<&JsonPath> = Vec::new();
    let mut groups: AHashMap<&JsonPath, Vec<(usize, ExactMatchValues)>> = AHashMap::new();
    for (idx, cond) in conditions.iter().enumerate() {
        if let Some((key, values)) = ExactMatchValues::from_condition(cond) {
            if !groups.contains_key(key) {
                keys_in_order.push(key);
            }
            groups.entry(key).or_default().push((idx, values));
        }
    }

    let mut consumed = vec![false; conditions.len()];
    let mut should_estimations: Vec<CardinalityEstimation> = Vec::new();

    for key in keys_in_order {
        let group = &groups[key];
        if group.len() < 2 {
            continue;
        }
        let first = &group[0].1;
        if !group.iter().all(|(_, v)| v.same_variant(first)) {
            continue;
        }
        if !is_single_valued(key, first.kind())? {
            continue;
        }

        let mut union = first.clone();
        for (_, next) in &group[1..] {
            union.union_with(next);
        }

        let mut primary_clauses = Vec::new();
        let mut all_indexed = true;
        for &(idx, _) in group {
            consumed[idx] = true;
            let mut orig_est = estimate_condition_with_field_info(
                estimator,
                is_single_valued,
                &conditions[idx],
                total,
            )?;
            if orig_est.primary_clauses.is_empty() {
                all_indexed = false;
            } else if all_indexed {
                primary_clauses.append(&mut orig_est.primary_clauses);
            }
        }
        if !all_indexed {
            primary_clauses.clear();
        }

        let mut est = estimate_disjoint_values(estimator, is_single_valued, key, &union, total)?;
        est.primary_clauses = primary_clauses;
        should_estimations.push(est);
    }

    for (idx, cond) in conditions.iter().enumerate() {
        if !consumed[idx] {
            should_estimations.push(estimate_condition_with_field_info(
                estimator,
                is_single_valued,
                cond,
                total,
            )?);
        }
    }

    Ok(combine_should_estimations(&should_estimations, total))
}

fn estimate_min_should<F, S>(
    estimator: &F,
    is_single_valued: &S,
    conditions: &[Condition],
    min_count: usize,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let estimate = |x| estimate_condition_with_field_info(estimator, is_single_valued, x, total);
    let min_should_estimations: OperationResult<Vec<_>> = conditions.iter().map(estimate).collect();
    Ok(combine_min_should_estimations(
        &min_should_estimations?,
        min_count,
        total,
    ))
}

fn estimate_must<F, S>(
    estimator: &F,
    is_single_valued: &S,
    conditions: &[&Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let estimate =
        |x: &&Condition| estimate_condition_with_field_info(estimator, is_single_valued, x, total);
    let must_estimations: OperationResult<Vec<_>> = conditions.iter().map(estimate).collect();
    Ok(combine_must_estimations(&must_estimations?, total))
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

fn estimate_must_not<F, S>(
    estimator: &F,
    is_single_valued: &S,
    conditions: &[&Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    S: Fn(&JsonPath, ExactMatchKind) -> OperationResult<bool>,
{
    let estimate = |x: &&Condition| -> OperationResult<_> {
        let estimation = estimate_condition_with_field_info(estimator, is_single_valued, x, total)?;
        Ok(invert_estimation(&estimation, total))
    };
    let must_not_estimations: OperationResult<Vec<_>> = conditions.iter().map(estimate).collect();
    Ok(combine_must_estimations(&must_not_estimations?, total))
}

#[cfg(test)]
mod tests {
    #![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

    use super::*;
    use crate::index::field_index::ResolvedHasId;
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
                    primary_clauses: vec![PrimaryCondition::Condition(Box::new(field.clone()))],
                    min: 100,
                    exp: 200,
                    max: 300,
                },
                "size" => CardinalityEstimation {
                    primary_clauses: vec![PrimaryCondition::Condition(Box::new(field.clone()))],
                    min: 100,
                    exp: 100,
                    max: 100,
                },
                "price" => CardinalityEstimation {
                    primary_clauses: vec![PrimaryCondition::Condition(Box::new(field.clone()))],
                    min: 10,
                    exp: 15,
                    max: 20,
                },
                _ => CardinalityEstimation::unknown(TOTAL),
            },
            Condition::HasId(has_id) => CardinalityEstimation {
                primary_clauses: vec![PrimaryCondition::Ids(ResolvedHasId {
                    point_ids: has_id.has_id.clone(),
                    resolved_point_offsets: has_id
                        .has_id
                        .iter()
                        .map(|id| id.to_string().parse().unwrap())
                        .collect(),
                })],
                min: has_id.has_id.len(),
                exp: has_id.has_id.len(),
                max: has_id.has_id.len(),
            },
            Condition::IsEmpty(condition) => CardinalityEstimation {
                primary_clauses: vec![PrimaryCondition::Condition(Box::new(
                    FieldCondition::new_is_empty(condition.is_empty.key.clone(), true),
                ))],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            },
            Condition::IsNull(condition) => CardinalityEstimation {
                primary_clauses: vec![PrimaryCondition::Condition(Box::new(
                    FieldCondition::new_is_null(condition.is_null.key.clone(), true),
                ))],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            },
            Condition::HasVector(condition) => CardinalityEstimation {
                primary_clauses: vec![PrimaryCondition::HasVector(condition.has_vector.clone())],
                min: 0,
                exp: TOTAL / 2,
                max: TOTAL,
            },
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
        match &estimation.primary_clauses[0] {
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
        assert_eq!(estimation.primary_clauses.len(), 3);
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
        estimation.primary_clauses.iter().for_each(|x| match x {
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

        let res = combine_must_estimations(&estimations, 10_000);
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

    fn kw_eq(key: &str, value: &str) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_value(ValueVariants::String(value.to_string())),
        ))
    }

    fn kw_any(key: &str, values: &[&str]) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_any(AnyVariants::Strings(
                values.iter().map(|v| (*v).to_string()).collect(),
            )),
        ))
    }

    fn int_eq(key: &str, value: IntPayloadType) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_value(ValueVariants::Integer(value)),
        ))
    }

    #[expect(
        clippy::unnecessary_wraps,
        reason = "estimate_filter expects an OperationResult"
    )]
    fn same_field_test_estimator(condition: &Condition) -> OperationResult<CardinalityEstimation> {
        let Condition::Field(field) = condition else {
            panic!("unexpected condition {condition:?}");
        };
        let count = match (field.key.to_string().as_str(), &field.r#match) {
            (
                "kw",
                Some(Match::Value(MatchValue {
                    value: ValueVariants::String(v),
                })),
            ) => match v.as_str() {
                "red" => 130,
                "blue" => 120,
                "green" => 125,
                "yellow" => 125,
                _ => 0,
            },
            (
                "kw",
                Some(Match::Any(MatchAny {
                    any: AnyVariants::Strings(vs),
                })),
            ) => {
                let mut est = vs
                    .iter()
                    .map(|v| match v.as_str() {
                        "red" => 130,
                        "blue" => 120,
                        "green" => 125,
                        "yellow" => 125,
                        _ => 0,
                    })
                    .sum::<usize>();
                // Deliberately report something distinct to detect unintended Any bypass
                est = est.min(500);
                return Ok(CardinalityEstimation::exact(est)
                    .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone()))));
            }
            (
                "cat",
                Some(Match::Value(MatchValue {
                    value: ValueVariants::String(v),
                })),
            ) => match v.as_str() {
                "x" => 250,
                "y" => 250,
                _ => 0,
            },
            (
                "kw",
                Some(Match::Value(MatchValue {
                    value: ValueVariants::Integer(i),
                })),
            ) => match i {
                1 => 100,
                2 => 100,
                _ => 0,
            },
            _ => 0,
        };
        Ok(CardinalityEstimation::exact(count)
            .with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone()))))
    }

    #[test]
    fn single_valued_same_field_must_and_must_not() {
        const N: usize = 500;
        let single_kw = |key: &JsonPath, kind: ExactMatchKind| {
            Ok(key.to_string() == "kw" && kind == ExactMatchKind::Strings)
        };

        // must(kw=red) AND must_not(kw=blue) == red (130), not 130 * (380/500) = 99
        let filter = Filter {
            must: Some(vec![kw_eq("kw", "red")]),
            must_not: Some(vec![kw_eq("kw", "blue")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!(est.min, 130);
        assert_eq!(est.exp, 130);
        assert_eq!(est.max, 130);
        assert_eq!(est.primary_clauses.len(), 1);
        assert!(est.is_primary(&kw_eq("kw", "red")));

        // must(kw in [red, blue]) AND must_not(kw=blue) == red (130)
        let filter = Filter {
            must: Some(vec![kw_any("kw", &["red", "blue"])]),
            must_not: Some(vec![kw_eq("kw", "blue")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!(est.min, 130);
        assert_eq!(est.exp, 130);
        assert_eq!(est.max, 130);
        assert!(!est.primary_clauses.is_empty());

        // must(kw in [red, blue]) AND must_not(kw=green) == disjoint sum 130 + 120 = 250
        let filter = Filter {
            must: Some(vec![kw_any("kw", &["red", "blue"])]),
            must_not: Some(vec![kw_eq("kw", "green")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!(est.min, 250);
        assert_eq!(est.exp, 250);
        assert_eq!(est.max, 250);

        // must(kw=red) AND must(kw=blue) == 0 with smallest primary clause preserved
        let filter = Filter {
            must: Some(vec![kw_eq("kw", "red"), kw_eq("kw", "blue")]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!((est.min, est.exp, est.max), (0, 0, 0));
        assert!(est.is_primary(&kw_eq("kw", "blue")));

        // must_not(kw=red) AND must_not(kw=blue) == 500 - (130 + 120) = 250
        let filter = Filter {
            must: None,
            must_not: Some(vec![kw_eq("kw", "red"), kw_eq("kw", "blue")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!((est.min, est.exp, est.max), (250, 250, 250));

        // should(kw=red, kw=blue) == 130 + 120 = 250 with both primary clauses
        let filter = Filter {
            must: None,
            must_not: None,
            should: Some(vec![kw_eq("kw", "red"), kw_eq("kw", "blue")]),
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!((est.min, est.exp, est.max), (250, 250, 250));
        assert!(est.is_primary(&kw_eq("kw", "red")));
        assert!(est.is_primary(&kw_eq("kw", "blue")));
    }

    #[test]
    fn multi_valued_and_cross_field_preserve_independence() {
        const N: usize = 500;
        let multi_valued = |_: &JsonPath, _: ExactMatchKind| Ok(false);

        // Multi-valued field: must(kw=red) AND must_not(kw=blue) preserves independence
        let filter = Filter {
            must: Some(vec![kw_eq("kw", "red")]),
            must_not: Some(vec![kw_eq("kw", "blue")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &multi_valued, &filter, N)
                .unwrap();
        // round(130/500 * 380/500 * 500) = 99
        assert_eq!(est.exp, 99);

        // Multi-valued exact contradiction: must(kw=red) AND must_not(kw=red) == 0
        let filter = Filter {
            must: Some(vec![kw_eq("kw", "red")]),
            must_not: Some(vec![kw_eq("kw", "red")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &multi_valued, &filter, N)
                .unwrap();
        assert_eq!((est.min, est.exp, est.max), (0, 0, 0));
        assert!(est.is_primary(&kw_eq("kw", "red")));

        // Multi-valued MatchAny fully covered by multiple must_not == 0
        let filter = Filter {
            must: Some(vec![kw_any("kw", &["red", "blue"])]),
            must_not: Some(vec![kw_eq("kw", "red"), kw_eq("kw", "blue")]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &multi_valued, &filter, N)
                .unwrap();
        assert_eq!((est.min, est.exp, est.max), (0, 0, 0));
        assert!(!est.primary_clauses.is_empty());

        // Cross-field must(kw=red) AND must(cat=x) preserves independence: 130 * 250 / 500 = 65
        let single_kw = |key: &JsonPath, kind: ExactMatchKind| {
            Ok(key.to_string() == "kw" && kind == ExactMatchKind::Strings)
        };
        let filter = Filter {
            must: Some(vec![kw_eq("kw", "red"), kw_eq("cat", "x")]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        assert_eq!(est.exp, 65);

        // Type-safe ExactMatchKind: single-valued Strings on "kw" must not mark Integers on "kw" single-valued
        let filter = Filter {
            must: Some(vec![int_eq("kw", 1)]),
            must_not: Some(vec![int_eq("kw", 2)]),
            should: None,
            min_should: None,
        };
        let est =
            estimate_filter_with_field_info(&same_field_test_estimator, &single_kw, &filter, N)
                .unwrap();
        // Independence: 100 * 400 / 500 = 80 (not collapsed to 100)
        assert_eq!(est.exp, 80);
    }
}
