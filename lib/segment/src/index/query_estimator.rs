//! Contains functions for estimating of how many points should be processed for a given filter query
//!
//! Filter query is used e.g. for determining how would be faster to process the query:
//! - use vector index or payload index first

use std::cmp::{Ordering, max, min};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::slice::from_ref;

use ahash::{AHashMap, AHashSet};
use fnv::FnvBuildHasher;
use indexmap::{IndexMap, IndexSet};
use itertools::Itertools;
use uuid::Uuid;

use crate::common::operation_error::OperationResult;
use crate::index::field_index::{
    BoolSet, CardinalityEstimation, ExactMatchIndex, ExactMatchKind, ExactMatchValues,
    PrimaryClause, PrimaryCondition, ResolvedHasId,
};
use crate::json_path::JsonPath;
use crate::types::{
    AnyVariants, Condition, FieldCondition, Filter, IntPayloadType, Match, MatchAny, MatchExcept,
    MatchValue, MinShould, ValueVariants,
};
use crate::utils::maybe_arc::MaybeArc;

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

#[derive(Clone, Copy, PartialEq, Eq)]
struct FieldConditionKey<'a>(&'a FieldCondition);

fn hash_unordered_set<T: Hash, H: Hasher>(set: &IndexSet<T, FnvBuildHasher>, state: &mut H) {
    set.len().hash(state);
    let mut xor = 0u64;
    let mut sum = 0u64;
    for item in set {
        let mut item_hasher = DefaultHasher::new();
        item.hash(&mut item_hasher);
        let item_hash = item_hasher.finish();
        xor ^= item_hash;
        sum = sum.wrapping_add(item_hash);
    }
    xor.hash(state);
    sum.hash(state);
}

fn hash_any_variants_order_independent<H: Hasher>(variants: &AnyVariants, state: &mut H) {
    std::mem::discriminant(variants).hash(state);
    match variants {
        AnyVariants::Strings(set) => hash_unordered_set(set, state),
        AnyVariants::Integers(set) => hash_unordered_set(set, state),
    }
}

fn hash_match_order_independent<H: Hasher>(cond_match: &Match, state: &mut H) {
    std::mem::discriminant(cond_match).hash(state);
    match cond_match {
        Match::Value(value) => value.hash(state),
        Match::Text(text) => text.hash(state),
        Match::TextAny(text_any) => text_any.hash(state),
        Match::Phrase(phrase) => phrase.hash(state),
        Match::Prefix(prefix) => prefix.hash(state),
        Match::Substring(substring) => substring.hash(state),
        Match::Any(MatchAny { any }) => hash_any_variants_order_independent(any, state),
        Match::Except(MatchExcept { except }) => hash_any_variants_order_independent(except, state),
    }
}

impl Hash for FieldConditionKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Destructure explicitly (no `..`) so new fields on `FieldCondition` are hashed too.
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
        } = self.0;
        key.hash(state);
        match r#match {
            Some(cond_match) => {
                1u8.hash(state);
                hash_match_order_independent(cond_match, state);
            }
            None => 0u8.hash(state),
        }
        range.hash(state);
        geo_bounding_box.hash(state);
        geo_radius.hash(state);
        geo_polygon.hash(state);
        values_count.hash(state);
        is_empty.hash(state);
        is_null.hash(state);
    }
}

#[derive(Default)]
struct PrimaryClauseDeduper<'a> {
    conditions: AHashSet<FieldConditionKey<'a>>,
    has_vectors: AHashSet<&'a str>,
    other: Vec<&'a PrimaryCondition>,
}

impl<'a> PrimaryClauseDeduper<'a> {
    #[must_use]
    fn is_new(&mut self, condition: &'a PrimaryCondition) -> bool {
        match condition {
            PrimaryCondition::Condition(field) => {
                self.conditions.insert(FieldConditionKey(field.as_ref()))
            }
            PrimaryCondition::HasVector(name) => self.has_vectors.insert(name.as_str()),
            PrimaryCondition::Ids(_) | PrimaryCondition::Points(_) => {
                if self.other.contains(&condition) {
                    false
                } else {
                    self.other.push(condition);
                    true
                }
            }
        }
    }
}

fn dedup_primary_clauses_in_place(clauses: &mut Vec<PrimaryClause>) {
    let mut keep = Vec::with_capacity(clauses.len());
    {
        let mut deduper = PrimaryClauseDeduper::default();
        for clause in clauses.iter() {
            keep.push(deduper.is_new(&clause.condition));
        }
    }
    let mut idx = 0;
    clauses.retain(|_| {
        let kept = keep[idx];
        idx += 1;
        kept
    });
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
    if clauses.len() > 1 {
        dedup_primary_clauses_in_place(&mut clauses);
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

/// Maximum number of exact-match value/set checks allowed while pruning mixed
/// `min_should` combinations before falling back to conservative estimation.
const MIN_SHOULD_MAX_VALUE_WORK: usize = 100_000;

/// Returns `true` if `C(n, k) <= limit`, computed without overflowing.
///
/// The binomial coefficient is built up incrementally
/// (`C(n, i + 1) = C(n, i) * (n - i) / (i + 1)`), which stays exact at every
/// step, and short-circuits as soon as the running value exceeds `limit`.
fn combinations_at_most(n: usize, k: usize, limit: u128) -> bool {
    if k > n {
        // C(n, k) == 0, which is within any limit.
        return true;
    }
    // C(n, k) == C(n, n - k); iterate over the smaller exponent.
    let k = k.min(n - k);
    let mut combinations: u128 = 1;
    for i in 0..k as u128 {
        combinations = combinations.saturating_mul(n as u128 - i) / (i + 1);
        if combinations > limit {
            return false;
        }
    }
    true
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RawExactMatchValuesRef<'a> {
    String(&'a str),
    Strings(&'a IndexSet<String, FnvBuildHasher>),
    Integer(IntPayloadType),
    Integers(&'a IndexSet<IntPayloadType, FnvBuildHasher>),
    Bool(bool),
}

impl RawExactMatchValuesRef<'_> {
    #[must_use]
    fn is_empty(self) -> bool {
        match self {
            RawExactMatchValuesRef::String(_)
            | RawExactMatchValuesRef::Integer(_)
            | RawExactMatchValuesRef::Bool(_) => false,
            RawExactMatchValuesRef::Strings(set) => set.is_empty(),
            RawExactMatchValuesRef::Integers(set) => set.is_empty(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct RawExactMatch<'a> {
    key: &'a JsonPath,
    kind: ExactMatchKind,
    values: RawExactMatchValuesRef<'a>,
}

type ExactMatchKey<'f> = (&'f JsonPath, ExactMatchKind);

struct ExactMatchGroup<'f> {
    index: Option<ExactMatchIndex>,
    must: Vec<(&'f Condition, ExactMatchValues)>,
    should: Vec<(&'f Condition, ExactMatchValues)>,
    min_should_one: Vec<(&'f Condition, ExactMatchValues)>,
    min_should_threshold: Option<(&'f [Condition], usize, ExactMatchValues)>,
    must_not: Vec<(&'f Condition, ExactMatchValues)>,
}

impl ExactMatchGroup<'_> {
    fn new(index: Option<ExactMatchIndex>) -> Self {
        Self {
            index,
            must: Vec::new(),
            should: Vec::new(),
            min_should_one: Vec::new(),
            min_should_threshold: None,
            must_not: Vec::new(),
        }
    }
}

struct EstimationContext<'a, 'f, F, I, S> {
    estimator: &'a F,
    exact_match_index: &'a I,
    sum_exact_match_values: &'a S,
    index_cache: AHashMap<ExactMatchKey<'f>, Option<ExactMatchIndex>>,
}

impl<'f, F, I, S> EstimationContext<'_, 'f, F, I, S>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    fn get_exact_match_index(
        &mut self,
        key: &'f JsonPath,
        kind: ExactMatchKind,
    ) -> OperationResult<Option<ExactMatchIndex>> {
        if let Some(cached) = self.index_cache.get(&(key, kind)) {
            return Ok(*cached);
        }
        let fetched = (self.exact_match_index)(key, kind)?;
        self.index_cache.insert((key, kind), fetched);
        Ok(fetched)
    }

    fn estimate_leaf(
        &self,
        condition: &Condition,
        total: usize,
    ) -> OperationResult<CardinalityEstimation> {
        (self.estimator)(condition).map(|estimation| estimation.bounded_by(total))
    }

    fn sum_exact_match_values(
        &self,
        key: &JsonPath,
        values: &ExactMatchValues,
    ) -> OperationResult<Option<usize>> {
        (self.sum_exact_match_values)(key, values)
    }
}

#[must_use]
fn empty_contradiction_estimation() -> CardinalityEstimation {
    CardinalityEstimation::exact(0).with_primary_clause(PrimaryCondition::Ids(ResolvedHasId {
        point_ids: MaybeArc::no_arc(AHashSet::new()),
        resolved_point_offsets: Vec::new(),
    }))
}

#[must_use]
fn filter_contains_custom_id_checker(filter: &Filter) -> bool {
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    let min_should_conditions = min_should.as_ref().map(
        |MinShould {
             conditions,
             min_count: _,
         }| conditions.as_slice(),
    );
    [
        should.as_deref(),
        min_should_conditions,
        must.as_deref(),
        must_not.as_deref(),
    ]
    .into_iter()
    .flatten()
    .flatten()
    .any(contains_custom_id_checker)
}

#[must_use]
fn contains_custom_id_checker(condition: &Condition) -> bool {
    match condition {
        Condition::CustomIdChecker(_) => true,
        Condition::Filter(filter) => filter_contains_custom_id_checker(filter),
        Condition::Nested(nested) => filter_contains_custom_id_checker(nested.filter()),
        Condition::Field(_)
        | Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::ResolvedPoints(_) => false,
    }
}

#[must_use]
fn extract_exact_match(condition: &Condition) -> Option<RawExactMatch<'_>> {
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

    // Destructure explicitly (no `..`) so a new field on `FieldCondition` forces review.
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

    let (kind, values) = match r#match.as_ref()? {
        Match::Value(MatchValue { value }) => match value {
            ValueVariants::String(s) => (
                ExactMatchKind::Strings,
                RawExactMatchValuesRef::String(s.as_str()),
            ),
            ValueVariants::Integer(i) => (
                ExactMatchKind::Integers,
                RawExactMatchValuesRef::Integer(*i),
            ),
            ValueVariants::Bool(b) => (ExactMatchKind::Bools, RawExactMatchValuesRef::Bool(*b)),
        },
        Match::Any(MatchAny { any }) => match any {
            AnyVariants::Strings(set) => (
                ExactMatchKind::Strings,
                RawExactMatchValuesRef::Strings(set),
            ),
            AnyVariants::Integers(set) => (
                ExactMatchKind::Integers,
                RawExactMatchValuesRef::Integers(set),
            ),
        },
        Match::Text(_)
        | Match::TextAny(_)
        | Match::Phrase(_)
        | Match::Prefix(_)
        | Match::Substring(_)
        | Match::Except(_) => return None,
    };

    Some(RawExactMatch { key, kind, values })
}

#[must_use]
fn is_empty_exact_match(condition: &Condition) -> bool {
    extract_exact_match(condition).is_some_and(|raw| raw.values.is_empty())
}

#[must_use]
fn pure_exact_match_key(conditions: &[Condition]) -> Option<ExactMatchKey<'_>> {
    let first = extract_exact_match(conditions.first()?)?;
    for condition in &conditions[1..] {
        let next = extract_exact_match(condition)?;
        if next.key != first.key || next.kind != first.kind {
            return None;
        }
    }
    Some((first.key, first.kind))
}

#[must_use]
fn singleton_set<T: Eq + Hash>(value: T) -> IndexSet<T, FnvBuildHasher> {
    let mut set = IndexSet::with_capacity_and_hasher(1, FnvBuildHasher::default());
    set.insert(value);
    set
}

#[must_use]
fn canonicalize_values(
    raw: RawExactMatchValuesRef<'_>,
    index: Option<ExactMatchIndex>,
) -> Option<ExactMatchValues> {
    if let Some(ExactMatchIndex::Uuid { multiplicity: _ }) = index {
        let uuids = match raw {
            RawExactMatchValuesRef::String(s) => singleton_set(Uuid::parse_str(s).ok()?.as_u128()),
            RawExactMatchValuesRef::Strings(strings) => {
                let mut set =
                    IndexSet::with_capacity_and_hasher(strings.len(), FnvBuildHasher::default());
                for s in strings {
                    set.insert(Uuid::parse_str(s).ok()?.as_u128());
                }
                set
            }
            RawExactMatchValuesRef::Integer(_)
            | RawExactMatchValuesRef::Integers(_)
            | RawExactMatchValuesRef::Bool(_) => return None,
        };
        return Some(ExactMatchValues::Uuids(uuids));
    }
    Some(match raw {
        RawExactMatchValuesRef::String(s) => ExactMatchValues::Strings(singleton_set(s.to_owned())),
        RawExactMatchValuesRef::Strings(set) => ExactMatchValues::Strings(set.clone()),
        RawExactMatchValuesRef::Integer(i) => ExactMatchValues::Integers(singleton_set(i)),
        RawExactMatchValuesRef::Integers(set) => ExactMatchValues::Integers(set.clone()),
        RawExactMatchValuesRef::Bool(b) => ExactMatchValues::Bools(BoolSet::from_value(b)),
    })
}

macro_rules! match_exact_match_pair {
    (($lhs:expr, $rhs:expr), |$a:ident, $b:ident| $set_op:expr, |$ba:ident, $bb:ident| $bool_op:expr, $mismatch:expr $(,)?) => {
        match ($lhs, $rhs) {
            (ExactMatchValues::Strings($a), ExactMatchValues::Strings($b)) => $set_op,
            (ExactMatchValues::Integers($a), ExactMatchValues::Integers($b)) => $set_op,
            (ExactMatchValues::Uuids($a), ExactMatchValues::Uuids($b)) => $set_op,
            (ExactMatchValues::Bools($ba), ExactMatchValues::Bools($bb)) => $bool_op,
            (
                ExactMatchValues::Strings(_),
                ExactMatchValues::Integers(_)
                | ExactMatchValues::Uuids(_)
                | ExactMatchValues::Bools(_),
            )
            | (
                ExactMatchValues::Integers(_),
                ExactMatchValues::Strings(_)
                | ExactMatchValues::Uuids(_)
                | ExactMatchValues::Bools(_),
            )
            | (
                ExactMatchValues::Uuids(_),
                ExactMatchValues::Strings(_)
                | ExactMatchValues::Integers(_)
                | ExactMatchValues::Bools(_),
            )
            | (
                ExactMatchValues::Bools(_),
                ExactMatchValues::Strings(_)
                | ExactMatchValues::Integers(_)
                | ExactMatchValues::Uuids(_),
            ) => $mismatch,
        }
    };
}

#[must_use]
fn consume_work(work_budget: &mut usize) -> bool {
    if *work_budget == 0 {
        return false;
    }
    *work_budget -= 1;
    true
}

impl ExactMatchValues {
    #[must_use]
    fn len(&self) -> usize {
        match self {
            ExactMatchValues::Strings(set) => set.len(),
            ExactMatchValues::Integers(set) => set.len(),
            ExactMatchValues::Uuids(set) => set.len(),
            ExactMatchValues::Bools(set) => match set {
                BoolSet::Empty => 0,
                BoolSet::FalseOnly | BoolSet::TrueOnly => 1,
                BoolSet::Both => 2,
            },
        }
    }

    #[must_use]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    fn is_subset_of(&self, other: &Self) -> bool {
        match_exact_match_pair!(
            (self, other),
            |a, b| a.iter().all(|v| b.contains(v)),
            |a, b| a.is_subset_of(*b),
            false
        )
    }

    #[must_use]
    fn union_with(&mut self, other: &Self) -> bool {
        match_exact_match_pair!(
            (self, other),
            |a, b| {
                a.extend(b.iter().cloned());
                true
            },
            |a, b| {
                *a = a.union(*b);
                true
            },
            false
        )
    }

    #[must_use]
    fn intersect_with(&mut self, other: &Self) -> bool {
        match_exact_match_pair!(
            (self, other),
            |a, b| {
                a.retain(|v| b.contains(v));
                true
            },
            |a, b| {
                *a = a.intersection(*b);
                true
            },
            false
        )
    }

    #[must_use]
    fn is_subset_of_union(&self, excluded: &[&Self], work_budget: &mut usize) -> bool {
        if excluded.is_empty() || *work_budget == 0 {
            return false;
        }
        macro_rules! check_subset {
            ($a:expr, $variant:ident, $other1:ident, $other2:ident) => {{
                for e in excluded {
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match e {
                        ExactMatchValues::$variant(_) => {}
                        ExactMatchValues::$other1(_)
                        | ExactMatchValues::$other2(_)
                        | ExactMatchValues::Bools(_) => return false,
                    }
                }
                for v in $a {
                    let mut found = false;
                    for e in excluded {
                        if !consume_work(work_budget) {
                            return false;
                        }
                        match e {
                            ExactMatchValues::$variant(b) => {
                                if b.contains(v) {
                                    found = true;
                                    break;
                                }
                            }
                            ExactMatchValues::$other1(_)
                            | ExactMatchValues::$other2(_)
                            | ExactMatchValues::Bools(_) => return false,
                        }
                    }
                    if !found {
                        return false;
                    }
                }
                true
            }};
        }
        match self {
            ExactMatchValues::Strings(a) => check_subset!(a, Strings, Integers, Uuids),
            ExactMatchValues::Integers(a) => check_subset!(a, Integers, Strings, Uuids),
            ExactMatchValues::Uuids(a) => check_subset!(a, Uuids, Strings, Integers),
            ExactMatchValues::Bools(a) => {
                let mut union = BoolSet::Empty;
                for e in excluded {
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match e {
                        ExactMatchValues::Bools(b) => union = union.union(*b),
                        ExactMatchValues::Strings(_)
                        | ExactMatchValues::Integers(_)
                        | ExactMatchValues::Uuids(_) => return false,
                    }
                }
                a.is_subset_of(union)
            }
        }
    }

    #[must_use]
    fn intersection_minus_union_is_empty(
        must: &[&Self],
        excluded: &[&Self],
        work_budget: &mut usize,
    ) -> bool {
        if *work_budget == 0 {
            return false;
        }
        let Some((min_idx, &smallest)) = must.iter().enumerate().min_by_key(|(_, vals)| vals.len())
        else {
            return false;
        };
        macro_rules! check_diff_empty {
            ($smallest_set:expr, $variant:ident, $other1:ident, $other2:ident) => {{
                for (idx, item) in must.iter().enumerate() {
                    if idx == min_idx {
                        continue;
                    }
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match item {
                        ExactMatchValues::$variant(_) => {}
                        ExactMatchValues::$other1(_)
                        | ExactMatchValues::$other2(_)
                        | ExactMatchValues::Bools(_) => return false,
                    }
                }
                for item in excluded {
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match item {
                        ExactMatchValues::$variant(_) => {}
                        ExactMatchValues::$other1(_)
                        | ExactMatchValues::$other2(_)
                        | ExactMatchValues::Bools(_) => return false,
                    }
                }
                for v in $smallest_set {
                    let mut in_all_must = true;
                    for (idx, item) in must.iter().enumerate() {
                        if idx == min_idx {
                            continue;
                        }
                        if !consume_work(work_budget) {
                            return false;
                        }
                        match item {
                            ExactMatchValues::$variant(s) => {
                                if !s.contains(v) {
                                    in_all_must = false;
                                    break;
                                }
                            }
                            ExactMatchValues::$other1(_)
                            | ExactMatchValues::$other2(_)
                            | ExactMatchValues::Bools(_) => return false,
                        }
                    }
                    if !in_all_must {
                        continue;
                    }
                    let mut in_excluded = false;
                    for item in excluded {
                        if !consume_work(work_budget) {
                            return false;
                        }
                        match item {
                            ExactMatchValues::$variant(s) => {
                                if s.contains(v) {
                                    in_excluded = true;
                                    break;
                                }
                            }
                            ExactMatchValues::$other1(_)
                            | ExactMatchValues::$other2(_)
                            | ExactMatchValues::Bools(_) => return false,
                        }
                    }
                    if !in_excluded {
                        return false;
                    }
                }
                true
            }};
        }
        match smallest {
            ExactMatchValues::Strings(a) => check_diff_empty!(a, Strings, Integers, Uuids),
            ExactMatchValues::Integers(a) => check_diff_empty!(a, Integers, Strings, Uuids),
            ExactMatchValues::Uuids(a) => check_diff_empty!(a, Uuids, Strings, Integers),
            ExactMatchValues::Bools(first_set) => {
                let mut acc = *first_set;
                for (idx, item) in must.iter().enumerate() {
                    if idx == min_idx {
                        continue;
                    }
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match item {
                        ExactMatchValues::Bools(s) => acc = acc.intersection(*s),
                        ExactMatchValues::Strings(_)
                        | ExactMatchValues::Integers(_)
                        | ExactMatchValues::Uuids(_) => return false,
                    }
                }
                for item in excluded {
                    if !consume_work(work_budget) {
                        return false;
                    }
                    match item {
                        ExactMatchValues::Bools(s) => acc = acc.difference(*s),
                        ExactMatchValues::Strings(_)
                        | ExactMatchValues::Integers(_)
                        | ExactMatchValues::Uuids(_) => return false,
                    }
                }
                acc.is_empty()
            }
        }
    }

    #[must_use]
    fn subtract(&mut self, excluded: &Self) -> bool {
        match_exact_match_pair!(
            (self, excluded),
            |a, b| {
                a.retain(|v| !b.contains(v));
                true
            },
            |a, b| {
                *a = a.difference(*b);
                true
            },
            false
        )
    }
}

#[must_use]
fn combine_exact_match_values<'a>(
    items: impl IntoIterator<Item = &'a ExactMatchValues>,
    mut combine: impl FnMut(&mut ExactMatchValues, &ExactMatchValues) -> bool,
) -> Option<ExactMatchValues> {
    let mut iter = items.into_iter();
    let mut acc = iter.next()?.clone();
    for values in iter {
        if !combine(&mut acc, values) {
            return None;
        }
    }
    Some(acc)
}

#[must_use]
fn union_all<'a>(
    items: impl IntoIterator<Item = &'a ExactMatchValues>,
) -> Option<ExactMatchValues> {
    combine_exact_match_values(items, ExactMatchValues::union_with)
}

#[must_use]
fn intersect_all<'a>(
    items: impl IntoIterator<Item = &'a ExactMatchValues>,
) -> Option<ExactMatchValues> {
    combine_exact_match_values(items, ExactMatchValues::intersect_with)
}

#[must_use]
fn field_condition_for_values(key: &JsonPath, values: &ExactMatchValues) -> Option<FieldCondition> {
    let cond_match = match values {
        ExactMatchValues::Strings(set) => match set.len() {
            0 => return None,
            1 => Match::new_value(ValueVariants::String(set[0].clone())),
            2.. => Match::new_any(AnyVariants::Strings(set.clone())),
        },
        ExactMatchValues::Integers(set) => match set.len() {
            0 => return None,
            1 => Match::new_value(ValueVariants::Integer(set[0])),
            2.. => Match::new_any(AnyVariants::Integers(set.clone())),
        },
        ExactMatchValues::Uuids(set) => match set.len() {
            0 => return None,
            1 => Match::new_value(ValueVariants::String(Uuid::from_u128(set[0]).to_string())),
            2.. => {
                let strings = set
                    .iter()
                    .map(|&uuid| Uuid::from_u128(uuid).to_string())
                    .collect();
                Match::new_any(AnyVariants::Strings(strings))
            }
        },
        ExactMatchValues::Bools(BoolSet::FalseOnly) => Match::new_value(ValueVariants::Bool(false)),
        ExactMatchValues::Bools(BoolSet::TrueOnly) => Match::new_value(ValueVariants::Bool(true)),
        ExactMatchValues::Bools(BoolSet::Empty | BoolSet::Both) => return None,
    };
    Some(FieldCondition::new_match(key.clone(), cond_match))
}

#[derive(Clone, Copy)]
enum DedupDirection {
    /// For `must`: if `other <= vals`, `other` implies `vals`, so drop `vals`.
    KeepSmaller,
    /// For `should`/`must_not`: if `vals <= other`, `other` covers `vals`, so drop `vals`.
    KeepLarger,
}

#[derive(Default)]
struct SingletonSet<'a> {
    strings: AHashSet<&'a str>,
    integers: AHashSet<IntPayloadType>,
    uuids: AHashSet<u128>,
    bools: AHashSet<BoolSet>,
}

impl<'a> SingletonSet<'a> {
    fn insert_singleton(&mut self, values: &'a ExactMatchValues) -> bool {
        match values {
            ExactMatchValues::Strings(set) => {
                if let Some(value) = set.first() {
                    self.strings.insert(value.as_str())
                } else {
                    false
                }
            }
            ExactMatchValues::Integers(set) => {
                if let Some(&value) = set.first() {
                    self.integers.insert(value)
                } else {
                    false
                }
            }
            ExactMatchValues::Uuids(set) => {
                if let Some(&value) = set.first() {
                    self.uuids.insert(value)
                } else {
                    false
                }
            }
            ExactMatchValues::Bools(set) => self.bools.insert(*set),
        }
    }

    fn insert_all(&mut self, values: &'a ExactMatchValues) {
        match values {
            ExactMatchValues::Strings(set) => {
                self.strings.extend(set.iter().map(String::as_str));
            }
            ExactMatchValues::Integers(set) => {
                self.integers.extend(set.iter().copied());
            }
            ExactMatchValues::Uuids(set) => {
                self.uuids.extend(set.iter().copied());
            }
            ExactMatchValues::Bools(set) => {
                if set.has_false() {
                    self.bools.insert(BoolSet::FalseOnly);
                }
                if set.has_true() {
                    self.bools.insert(BoolSet::TrueOnly);
                }
            }
        }
    }

    #[must_use]
    fn contains_singleton(&self, values: &ExactMatchValues) -> bool {
        match values {
            ExactMatchValues::Strings(set) => set
                .first()
                .is_some_and(|value| self.strings.contains(value.as_str())),
            ExactMatchValues::Integers(set) => set
                .first()
                .is_some_and(|value| self.integers.contains(value)),
            ExactMatchValues::Uuids(set) => {
                set.first().is_some_and(|value| self.uuids.contains(value))
            }
            ExactMatchValues::Bools(set) => self.bools.contains(set),
        }
    }

    #[must_use]
    fn intersects(&self, values: &ExactMatchValues) -> bool {
        match values {
            ExactMatchValues::Strings(set) => set
                .iter()
                .any(|value| self.strings.contains(value.as_str())),
            ExactMatchValues::Integers(set) => {
                set.iter().any(|value| self.integers.contains(value))
            }
            ExactMatchValues::Uuids(set) => set.iter().any(|value| self.uuids.contains(value)),
            ExactMatchValues::Bools(set) => {
                (set.has_false() && self.bools.contains(&BoolSet::FalseOnly))
                    || (set.has_true() && self.bools.contains(&BoolSet::TrueOnly))
            }
        }
    }
}

/// Maximum number of pairwise multi-value subsumption checks per exact-match group.
const MAX_SUBSUMPTION_CHECKS: usize = 4_096;

/// Drops redundant exact-match conditions according to `direction`.
/// On equal sets, keeps the first occurrence.
fn dedup_exact_match_group(
    items: &mut Vec<(&Condition, ExactMatchValues)>,
    direction: DedupDirection,
) {
    let len = items.len();
    if len <= 1 {
        return;
    }

    let mut keep = vec![true; len];
    {
        let mut seen_singletons = SingletonSet::default();
        let mut empty_indices = Vec::new();
        let mut singleton_indices = Vec::new();
        let mut multi_indices = Vec::new();

        for (idx, (_, vals)) in items.iter().enumerate() {
            match vals.len() {
                0 => empty_indices.push(idx),
                1 => {
                    if seen_singletons.insert_singleton(vals) {
                        singleton_indices.push(idx);
                    } else {
                        keep[idx] = false;
                    }
                }
                2.. => multi_indices.push(idx),
            }
        }

        if !empty_indices.is_empty() {
            match direction {
                DedupDirection::KeepSmaller => {
                    let first_empty = empty_indices[0];
                    keep.fill(false);
                    keep[first_empty] = true;
                    singleton_indices.clear();
                    multi_indices.clear();
                }
                DedupDirection::KeepLarger => {
                    let has_non_empty = !singleton_indices.is_empty() || !multi_indices.is_empty();
                    let skip = usize::from(!has_non_empty);
                    for &idx in &empty_indices[skip..] {
                        keep[idx] = false;
                    }
                }
            }
        }

        if !multi_indices.is_empty() {
            match direction {
                DedupDirection::KeepLarger => {
                    let mut multi_union = SingletonSet::default();
                    for &idx in &multi_indices {
                        multi_union.insert_all(&items[idx].1);
                    }
                    for &idx in &singleton_indices {
                        if multi_union.contains_singleton(&items[idx].1) {
                            keep[idx] = false;
                        }
                    }
                }
                DedupDirection::KeepSmaller => {
                    for &idx in &multi_indices {
                        if seen_singletons.intersects(&items[idx].1) {
                            keep[idx] = false;
                        }
                    }
                }
            }

            multi_indices.retain(|&idx| keep[idx]);

            let mut active_multi: Vec<usize> = Vec::new();
            let mut checks_remaining = MAX_SUBSUMPTION_CHECKS;
            'outer: for idx in multi_indices {
                let vals = &items[idx].1;
                let mut pos = 0;
                while pos < active_multi.len() {
                    if checks_remaining == 0 {
                        break 'outer;
                    }
                    checks_remaining -= 1;
                    let other_idx = active_multi[pos];
                    let other = &items[other_idx].1;
                    match vals.len().cmp(&other.len()) {
                        Ordering::Equal => {
                            if vals == other {
                                // `active_multi` only holds earlier indices (`other_idx < idx`).
                                keep[idx] = false;
                                break;
                            }
                        }
                        Ordering::Less => {
                            if vals.is_subset_of(other) {
                                match direction {
                                    DedupDirection::KeepLarger => {
                                        keep[idx] = false;
                                        break;
                                    }
                                    DedupDirection::KeepSmaller => {
                                        keep[other_idx] = false;
                                        active_multi.swap_remove(pos);
                                        continue;
                                    }
                                }
                            }
                        }
                        Ordering::Greater => {
                            if other.is_subset_of(vals) {
                                match direction {
                                    DedupDirection::KeepSmaller => {
                                        keep[idx] = false;
                                        break;
                                    }
                                    DedupDirection::KeepLarger => {
                                        keep[other_idx] = false;
                                        active_multi.swap_remove(pos);
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    pos += 1;
                }
                if keep[idx] {
                    active_multi.push(idx);
                }
            }
        }
    }

    let mut idx = 0;
    items.retain(|_| {
        let kept = keep[idx];
        idx += 1;
        kept
    });
}

fn count_exact_match_keys<'f>(
    counts: &mut IndexMap<ExactMatchKey<'f>, usize, FnvBuildHasher>,
    conditions: impl IntoIterator<Item = &'f Condition>,
) {
    for condition in conditions {
        if let Some(raw) = extract_exact_match(condition) {
            *counts.entry((raw.key, raw.kind)).or_insert(0) += 1;
        }
    }
}

fn build_exact_match_groups<'f, G, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    key_counts: IndexMap<ExactMatchKey<'f>, usize, FnvBuildHasher>,
    mut make_group: impl FnMut(Option<ExactMatchIndex>) -> G,
) -> OperationResult<IndexMap<ExactMatchKey<'f>, G, FnvBuildHasher>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let mut groups = IndexMap::with_hasher(FnvBuildHasher::default());
    for ((key, kind), count) in key_counts {
        if count >= 2 {
            let index = ctx.get_exact_match_index(key, kind)?;
            groups.insert((key, kind), make_group(index));
        }
    }
    Ok(groups)
}

fn push_grouped_condition<'f>(
    condition: &'f Condition,
    groups: &mut IndexMap<ExactMatchKey<'f>, ExactMatchGroup<'f>, FnvBuildHasher>,
    insert: impl FnOnce(&mut ExactMatchGroup<'f>, (&'f Condition, ExactMatchValues)),
) -> bool {
    if let Some(raw) = extract_exact_match(condition)
        && let Some(group) = groups.get_mut(&(raw.key, raw.kind))
        && let Some(values) = canonicalize_values(raw.values, group.index)
    {
        insert(group, (condition, values));
        return true;
    }
    false
}

/// Iteratively flattens conjunctive `Condition::Filter` wrappers (no `should` and no
/// `min_should`) from `must` into flat `must` and `must_not` lists, preserving original order.
#[must_use]
fn flatten_conjunctive_clauses<'a>(
    must: &'a [Condition],
    must_not: &'a [Condition],
) -> (Vec<&'a Condition>, Vec<&'a Condition>) {
    let mut flat_must = Vec::with_capacity(must.len());
    let mut flat_must_not: Vec<&'a Condition> = must_not.iter().collect();
    let mut stack: Vec<&'a Condition> = must.iter().rev().collect();

    while let Some(condition) = stack.pop() {
        match condition {
            Condition::Filter(inner) => {
                let Filter {
                    should,
                    min_should,
                    must: inner_must,
                    must_not: inner_must_not,
                } = inner;
                if should.is_none() && min_should.is_none() {
                    if let Some(inner_must_not) = inner_must_not {
                        flat_must_not.extend(inner_must_not.iter());
                    }
                    if let Some(inner_must) = inner_must {
                        stack.extend(inner_must.iter().rev());
                    }
                    continue;
                }
                flat_must.push(condition);
            }
            Condition::Field(_)
            | Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_) => flat_must.push(condition),
        }
    }

    (flat_must, flat_must_not)
}

#[must_use]
fn has_identical_contradiction(must: &[&Condition], must_not: &[&Condition]) -> bool {
    if must.is_empty() || must_not.is_empty() {
        return false;
    }
    let must_set: AHashSet<&Condition> = must
        .iter()
        .copied()
        .filter(|condition| !contains_custom_id_checker(condition))
        .collect();
    must_not
        .iter()
        .copied()
        .any(|condition| !contains_custom_id_checker(condition) && must_set.contains(condition))
}

fn collect_deduped_primary_clauses<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &[(&'f Condition, ExactMatchValues)],
    total: usize,
) -> OperationResult<Vec<PrimaryClause>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let mut clauses = Vec::new();
    for (condition, _) in conditions {
        let est = estimate_condition_with_exact_match(ctx, condition, total)?;
        if est.primary_clauses.is_empty() {
            return Ok(Vec::new());
        }
        clauses.extend(est.primary_clauses);
    }
    dedup_primary_clauses_in_place(&mut clauses);
    Ok(clauses)
}

/// Estimate a single condition, bounded by `total`.
///
/// The combinators below treat `estimation / total` as a probability, so they only keep
/// `min <= exp <= max` when every input is within `total`. A field index can estimate above
/// `total`: under append-only deletion it still counts tombstoned points until the segment is
/// rebuilt, while `total` only counts available points.
fn estimate_condition_with_exact_match<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    condition: &'f Condition,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    match condition {
        Condition::Filter(filter) => estimate_filter_in_context(ctx, filter, total),
        Condition::Field(field_condition) => {
            if let Some(raw) = extract_exact_match(condition) {
                let is_multi_value = match raw.values {
                    RawExactMatchValuesRef::Strings(set) => set.len() >= 2,
                    RawExactMatchValuesRef::Integers(set) => set.len() >= 2,
                    RawExactMatchValuesRef::String(_)
                    | RawExactMatchValuesRef::Integer(_)
                    | RawExactMatchValuesRef::Bool(_) => false,
                };
                if is_multi_value
                    && let Some(index) = ctx.get_exact_match_index(raw.key, raw.kind)?
                    && index.is_single_valued()
                    && let Some(values) = canonicalize_values(raw.values, Some(index))
                    && let Some(sum) = ctx.sum_exact_match_values(raw.key, &values)?
                {
                    return Ok(CardinalityEstimation::exact(sum)
                        .bounded_by(total)
                        .with_primary_clause(PrimaryCondition::Condition(Box::new(
                            field_condition.clone(),
                        ))));
                }
            }
            ctx.estimate_leaf(condition, total)
        }
        Condition::IsEmpty(_)
        | Condition::IsNull(_)
        | Condition::HasId(_)
        | Condition::HasVector(_)
        | Condition::Slice(_)
        | Condition::Nested(_)
        | Condition::CustomIdChecker(_)
        | Condition::ResolvedPoints(_) => ctx.estimate_leaf(condition, total),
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
    let no_exact_match_index = |_key: &JsonPath, _kind: ExactMatchKind| Ok(None);
    let no_exact_match_sum = |_key: &JsonPath, _values: &ExactMatchValues| Ok(None);
    estimate_filter_with_exact_match(
        estimator,
        &no_exact_match_index,
        &no_exact_match_sum,
        filter,
        total,
    )
}

pub fn estimate_filter_with_exact_match<F, I, S>(
    estimator: &F,
    exact_match_index: &I,
    sum_exact_match_values: &S,
    filter: &Filter,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let mut ctx = EstimationContext {
        estimator,
        exact_match_index,
        sum_exact_match_values,
        index_cache: AHashMap::new(),
    };
    estimate_filter_in_context(&mut ctx, filter, total)
}

fn estimate_filter_in_context<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    filter: &'f Filter,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let Filter {
        should,
        min_should,
        must,
        must_not,
    } = filter;
    if should.as_ref().is_some_and(Vec::is_empty) {
        return Ok(empty_contradiction_estimation());
    }
    let raw_must = must.as_deref().unwrap_or(&[]);
    let raw_should = should.as_deref().unwrap_or(&[]);
    let raw_must_not = must_not.as_deref().unwrap_or(&[]);

    let (flat_must, flat_must_not) = flatten_conjunctive_clauses(raw_must, raw_must_not);
    estimate_filter_parts(
        ctx,
        &flat_must,
        raw_should,
        min_should.as_ref(),
        &flat_must_not,
        total,
    )
}

#[must_use]
fn parse_pure_exact_match_conditions(
    conditions: &[Condition],
    index: Option<ExactMatchIndex>,
) -> Option<Vec<(&Condition, ExactMatchValues)>> {
    let mut parsed = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let raw = extract_exact_match(condition)?;
        let values = canonicalize_values(raw.values, index)?;
        parsed.push((condition, values));
    }
    Some(parsed)
}

fn estimate_should_refs<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &[&'f Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let should_estimations: OperationResult<Vec<_>> = conditions
        .iter()
        .map(|&condition| estimate_condition_with_exact_match(ctx, condition, total))
        .collect();
    Ok(combine_should_estimations(should_estimations?, total))
}

fn estimate_filter_parts<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    flat_must: &[&'f Condition],
    raw_should: &'f [Condition],
    min_should: Option<&'f MinShould>,
    flat_must_not: &[&'f Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let (raw_should, paired_min_should_one, remaining_min_should) = match min_should {
        Some(MinShould {
            conditions,
            min_count: 1,
        }) if raw_should.is_empty() && !conditions.is_empty() => {
            (conditions.as_slice(), None, None)
        }
        Some(MinShould {
            conditions,
            min_count: 1,
        }) if !raw_should.is_empty() && !conditions.is_empty() => {
            (raw_should, Some(conditions.as_slice()), min_should)
        }
        Some(_) | None => (raw_should, None, min_should),
    };

    if has_identical_contradiction(flat_must, flat_must_not) {
        return Ok(empty_contradiction_estimation());
    }
    if flat_must.iter().copied().any(is_empty_exact_match) {
        return Ok(empty_contradiction_estimation());
    }
    if !raw_should.is_empty() && raw_should.iter().all(is_empty_exact_match) {
        return Ok(empty_contradiction_estimation());
    }
    if paired_min_should_one.is_some_and(|conds| conds.iter().all(is_empty_exact_match)) {
        return Ok(empty_contradiction_estimation());
    }

    let pure_should_key = pure_exact_match_key(raw_should);
    let pure_min_should_one_key = paired_min_should_one.and_then(pure_exact_match_key);

    let pure_threshold_min_should = remaining_min_should.and_then(|ms| {
        (ms.min_count > 1 && ms.min_count <= ms.conditions.len()).then(|| {
            pure_exact_match_key(&ms.conditions)
                .map(|key_kind| (key_kind, ms.conditions.as_slice(), ms.min_count))
        })?
    });

    let mut key_counts: IndexMap<ExactMatchKey<'f>, usize, FnvBuildHasher> =
        IndexMap::with_hasher(FnvBuildHasher::default());
    count_exact_match_keys(&mut key_counts, flat_must.iter().copied());
    count_exact_match_keys(
        &mut key_counts,
        flat_must_not
            .iter()
            .copied()
            .filter(|&c| !is_empty_exact_match(c)),
    );
    if let Some((should_key, should_kind)) = pure_should_key {
        *key_counts.entry((should_key, should_kind)).or_insert(0) += raw_should.len();
    }
    if let Some(min_should_one_conds) = paired_min_should_one
        && let Some((ms1_key, ms1_kind)) = pure_min_should_one_key
    {
        *key_counts.entry((ms1_key, ms1_kind)).or_insert(0) += min_should_one_conds.len();
    }
    if let Some((ms_key_kind, _, _)) = pure_threshold_min_should {
        *key_counts.entry(ms_key_kind).or_insert(0) += 1;
    }

    // Only look up index metadata for keys with >= 2 interacting exact-match conditions,
    // avoiding eager bitmap materialization on single-condition filters (e.g. ReadOnlyBoolIndex).
    let mut groups = build_exact_match_groups(ctx, key_counts, ExactMatchGroup::new)?;

    let mut residual_must: Vec<&'f Condition> = Vec::new();
    for &condition in flat_must {
        if !push_grouped_condition(condition, &mut groups, |group, item| group.must.push(item)) {
            residual_must.push(condition);
        }
    }

    let mut should_consumed = false;
    if let Some((should_key, should_kind)) = pure_should_key
        && let Some(group) = groups.get_mut(&(should_key, should_kind))
        && let Some(parsed_should) = parse_pure_exact_match_conditions(raw_should, group.index)
    {
        group.should = parsed_should;
        should_consumed = true;
    }

    let mut min_should_one_consumed = false;
    if let Some(min_should_one_conds) = paired_min_should_one
        && let Some((ms1_key, ms1_kind)) = pure_min_should_one_key
        && let Some(group) = groups.get_mut(&(ms1_key, ms1_kind))
        && let Some(parsed_min_should_one) =
            parse_pure_exact_match_conditions(min_should_one_conds, group.index)
    {
        group.min_should_one = parsed_min_should_one;
        min_should_one_consumed = true;
    }

    let mut min_should_threshold_consumed = false;
    if let Some(((ms_key, ms_kind), ms_conditions, ms_min_count)) = pure_threshold_min_should
        && let Some(group) = groups.get_mut(&(ms_key, ms_kind))
        && group.index.is_some_and(ExactMatchIndex::is_single_valued)
        && let Some(qualifying) =
            pure_single_valued_min_should_values(ctx, ms_key, ms_kind, ms_conditions, ms_min_count)?
    {
        if qualifying.is_empty() {
            return Ok(empty_contradiction_estimation());
        }
        group.min_should_threshold = Some((ms_conditions, ms_min_count, qualifying));
        min_should_threshold_consumed = true;
    }

    let mut residual_must_not: Vec<&'f Condition> = Vec::new();
    for &condition in flat_must_not {
        if is_empty_exact_match(condition) {
            continue;
        }
        if !push_grouped_condition(condition, &mut groups, |group, item| {
            group.must_not.push(item);
        }) {
            residual_must_not.push(condition);
        }
    }

    let mut filter_estimations: Vec<CardinalityEstimation> = Vec::new();
    let mut fallback_should_conditions: Vec<&'f Condition> = Vec::new();
    let mut fallback_min_should_conditions: Vec<&'f Condition> = Vec::new();
    let mut fallback_min_should_threshold: Option<(&'f [Condition], usize)> = None;

    for ((key, _kind), mut group) in groups {
        group.must_not.retain(|(_, vals)| !vals.is_empty());
        let group_owns_should = !group.should.is_empty();
        group.should.retain(|(_, vals)| !vals.is_empty());
        let group_owns_min_should_one = !group.min_should_one.is_empty();
        group.min_should_one.retain(|(_, vals)| !vals.is_empty());

        dedup_exact_match_group(&mut group.must, DedupDirection::KeepSmaller);
        dedup_exact_match_group(&mut group.should, DedupDirection::KeepLarger);
        dedup_exact_match_group(&mut group.min_should_one, DedupDirection::KeepLarger);
        dedup_exact_match_group(&mut group.must_not, DedupDirection::KeepLarger);

        if (group_owns_should && group.should.is_empty())
            || (group_owns_min_should_one && group.min_should_one.is_empty())
        {
            return Ok(empty_contradiction_estimation());
        }

        let excluded_union = union_all(group.must_not.iter().map(|(_, vals)| vals));
        let should_union = if group_owns_should {
            union_all(group.should.iter().map(|(_, vals)| vals))
        } else {
            None
        };
        let min_should_one_union = if group_owns_min_should_one {
            union_all(group.min_should_one.iter().map(|(_, vals)| vals))
        } else {
            None
        };
        if let Some(excluded) = &excluded_union {
            // Universal contradiction: `must` requires a value in `M`, while `must_not` excludes
            // every value in `E` with `M <= E`. Valid for multi-valued and unindexed fields too.
            if group
                .must
                .iter()
                .any(|(_, vals)| vals.is_subset_of(excluded))
            {
                return Ok(empty_contradiction_estimation());
            }
            if should_union
                .as_ref()
                .is_some_and(|union| union.is_subset_of(excluded))
            {
                return Ok(empty_contradiction_estimation());
            }
            if min_should_one_union
                .as_ref()
                .is_some_and(|union| union.is_subset_of(excluded))
            {
                return Ok(empty_contradiction_estimation());
            }
        }

        let is_single_valued = group.index.is_some_and(ExactMatchIndex::is_single_valued);
        if is_single_valued
            && (!group.must.is_empty()
                || !group.should.is_empty()
                || group_owns_min_should_one
                || group.min_should_threshold.is_some())
        {
            let mut narrowed_by_min_should = false;
            let surviving = if !group.must.is_empty() {
                intersect_all(group.must.iter().map(|(_, vals)| vals)).and_then(|mut acc| {
                    if group_owns_should {
                        let union = should_union.as_ref()?;
                        if !acc.intersect_with(union) {
                            return None;
                        }
                    }
                    if group_owns_min_should_one {
                        let union = min_should_one_union.as_ref()?;
                        if !acc.intersect_with(union) {
                            return None;
                        }
                    }
                    if let Some((_, _, qualifying)) = &group.min_should_threshold {
                        let before_len = acc.len();
                        if !acc.intersect_with(qualifying) {
                            return None;
                        }
                        narrowed_by_min_should |= acc.len() < before_len;
                    }
                    Some(acc)
                })
            } else if group_owns_should {
                should_union.and_then(|mut acc| {
                    if group_owns_min_should_one {
                        let union = min_should_one_union.as_ref()?;
                        let before_len = acc.len();
                        if !acc.intersect_with(union) {
                            return None;
                        }
                        narrowed_by_min_should = acc.len() < before_len;
                    }
                    if let Some((_, _, qualifying)) = &group.min_should_threshold {
                        let before_len = acc.len();
                        if !acc.intersect_with(qualifying) {
                            return None;
                        }
                        narrowed_by_min_should |= acc.len() < before_len;
                    }
                    Some(acc)
                })
            } else if group_owns_min_should_one {
                min_should_one_union.and_then(|mut acc| {
                    if let Some((_, _, qualifying)) = &group.min_should_threshold {
                        let before_len = acc.len();
                        if !acc.intersect_with(qualifying) {
                            return None;
                        }
                        narrowed_by_min_should = acc.len() < before_len;
                    }
                    Some(acc)
                })
            } else {
                group
                    .min_should_threshold
                    .as_ref()
                    .map(|(_, _, qualifying)| qualifying.clone())
            };
            let surviving = surviving.and_then(|mut acc| match &excluded_union {
                Some(excluded) => acc.subtract(excluded).then_some(acc),
                None => Some(acc),
            });

            if let Some(surviving) = surviving {
                if surviving.is_empty() {
                    return Ok(empty_contradiction_estimation());
                }
                if let Some(sum) = ctx.sum_exact_match_values(key, &surviving)? {
                    let mut estimation = CardinalityEstimation::exact(sum).bounded_by(total);
                    let primary_clauses = if !group.must.is_empty() || !group.should.is_empty() {
                        surviving_primary_clauses(
                            ctx,
                            key,
                            &group.must,
                            &group.should,
                            excluded_union.is_some() || narrowed_by_min_should,
                            &surviving,
                            estimation.exp,
                            total,
                        )?
                    } else if group_owns_min_should_one {
                        surviving_primary_clauses(
                            ctx,
                            key,
                            &group.must,
                            &group.min_should_one,
                            excluded_union.is_some() || narrowed_by_min_should,
                            &surviving,
                            estimation.exp,
                            total,
                        )?
                    } else if let Some((ms_conditions, ms_min_count, _)) =
                        group.min_should_threshold
                    {
                        let estimations: OperationResult<Vec<_>> = ms_conditions
                            .iter()
                            .map(|condition| {
                                estimate_condition_with_exact_match(ctx, condition, total)
                            })
                            .collect();
                        let mut clauses = min_should_primary_clauses(&estimations?, ms_min_count);
                        dedup_primary_clauses_in_place(&mut clauses);
                        clauses
                    } else {
                        Vec::new()
                    };
                    estimation.primary_clauses = primary_clauses;
                    filter_estimations.push(estimation);
                    continue;
                }
            }
        } else if is_single_valued
            && group.must_not.len() >= 2
            && let Some(excluded) = &excluded_union
            && let Some(sum) = ctx.sum_exact_match_values(key, excluded)?
        {
            let excluded_estimation = CardinalityEstimation::exact(sum).bounded_by(total);
            filter_estimations.push(invert_estimation(&excluded_estimation, total));
            continue;
        }

        // Multi-valued, unindexed, single `must_not`, variant mismatch, or `sum -> Ok(None)` fallback.
        for (condition, _) in group.must {
            residual_must.push(condition);
        }
        for (condition, _) in group.should {
            fallback_should_conditions.push(condition);
        }
        for (condition, _) in group.min_should_one {
            fallback_min_should_conditions.push(condition);
        }
        if let Some((ms_conditions, ms_min_count, _)) = group.min_should_threshold {
            fallback_min_should_threshold = Some((ms_conditions, ms_min_count));
        }
        for (condition, _) in group.must_not {
            residual_must_not.push(condition);
        }
    }

    if !residual_must.is_empty() {
        filter_estimations.push(estimate_must_refs(ctx, &residual_must, total)?);
    }
    if !raw_should.is_empty() && !should_consumed {
        filter_estimations.push(estimate_should_with_exact_match(ctx, raw_should, total)?);
    } else if !fallback_should_conditions.is_empty() {
        filter_estimations.push(estimate_should_refs(
            ctx,
            &fallback_should_conditions,
            total,
        )?);
    }
    if min_should_one_consumed {
        if !fallback_min_should_conditions.is_empty() {
            filter_estimations.push(estimate_should_refs(
                ctx,
                &fallback_min_should_conditions,
                total,
            )?);
        }
    } else if min_should_threshold_consumed {
        if let Some((ms_conditions, ms_min_count)) = fallback_min_should_threshold {
            filter_estimations.push(estimate_min_should_with_exact_match(
                ctx,
                ms_conditions,
                ms_min_count,
                total,
            )?);
        }
    } else if let Some(MinShould {
        conditions,
        min_count,
    }) = remaining_min_should
    {
        filter_estimations.push(estimate_min_should_with_exact_match(
            ctx, conditions, *min_count, total,
        )?);
    }
    if !residual_must_not.is_empty() {
        filter_estimations.push(estimate_must_not_refs(ctx, &residual_must_not, total)?);
    }

    Ok(combine_must_estimations(filter_estimations, total))
}

#[expect(
    clippy::too_many_arguments,
    reason = "exact-match surviving primary-clause helper takes the group state directly"
)]
fn surviving_primary_clauses<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    key: &JsonPath,
    must: &[(&'f Condition, ExactMatchValues)],
    should: &[(&'f Condition, ExactMatchValues)],
    has_excluded: bool,
    surviving: &ExactMatchValues,
    surviving_exp: usize,
    total: usize,
) -> OperationResult<Vec<PrimaryClause>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let source = if must.is_empty() { should } else { must };
    if let Some((exact_cond, _)) = source.iter().find(|(_, vals)| vals == surviving) {
        return Ok(estimate_condition_with_exact_match(ctx, exact_cond, total)?.primary_clauses);
    }
    if must.is_empty() && !has_excluded {
        return collect_deduped_primary_clauses(ctx, should, total);
    }
    let source_provides_primary = if must.is_empty() {
        let mut all_indexed = !should.is_empty();
        for (condition, _) in should {
            if estimate_condition_with_exact_match(ctx, condition, total)?
                .primary_clauses
                .is_empty()
            {
                all_indexed = false;
                break;
            }
        }
        all_indexed
    } else {
        !estimate_condition_with_exact_match(ctx, must[0].0, total)?
            .primary_clauses
            .is_empty()
    };
    if !source_provides_primary {
        return Ok(Vec::new());
    }
    Ok(field_condition_for_values(key, surviving)
        .map(|field_condition| {
            vec![PrimaryClause {
                condition: PrimaryCondition::Condition(Box::new(field_condition)),
                exp: surviving_exp,
            }]
        })
        .unwrap_or_default())
}

fn estimate_should_with_exact_match<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &'f [Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let mut key_counts: IndexMap<ExactMatchKey<'f>, usize, FnvBuildHasher> =
        IndexMap::with_hasher(FnvBuildHasher::default());
    count_exact_match_keys(
        &mut key_counts,
        conditions.iter().filter(|&c| !is_empty_exact_match(c)),
    );
    let mut groups = build_exact_match_groups(ctx, key_counts, ExactMatchGroup::new)?;

    let mut should_estimations: Vec<CardinalityEstimation> = Vec::new();
    for condition in conditions {
        if is_empty_exact_match(condition) {
            continue;
        }
        if !push_grouped_condition(condition, &mut groups, |group, item| {
            group.should.push(item)
        }) {
            should_estimations.push(estimate_condition_with_exact_match(ctx, condition, total)?);
        }
    }

    for ((key, _kind), mut group) in groups {
        if group.should.is_empty() {
            continue;
        }
        dedup_exact_match_group(&mut group.should, DedupDirection::KeepLarger);
        if group.should.len() >= 2
            && group.index.is_some_and(ExactMatchIndex::is_single_valued)
            && let Some(union) = union_all(group.should.iter().map(|(_, vals)| vals))
            && let Some(sum) = ctx.sum_exact_match_values(key, &union)?
        {
            let mut estimation = CardinalityEstimation::exact(sum).bounded_by(total);
            estimation.primary_clauses =
                collect_deduped_primary_clauses(ctx, &group.should, total)?;
            should_estimations.push(estimation);
            continue;
        }
        for (condition, _) in group.should {
            should_estimations.push(estimate_condition_with_exact_match(ctx, condition, total)?);
        }
    }

    if should_estimations.is_empty() {
        return Ok(empty_contradiction_estimation());
    }
    Ok(combine_should_estimations(should_estimations, total))
}

fn estimate_must_with_exact_match<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &'f [Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let (flat_must, flat_must_not) = flatten_conjunctive_clauses(conditions, &[]);
    estimate_filter_parts(ctx, &flat_must, &[], None, &flat_must_not, total)
}

fn pure_single_valued_min_should_values<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    key: &'f JsonPath,
    kind: ExactMatchKind,
    conditions: &'f [Condition],
    min_count: usize,
) -> OperationResult<Option<ExactMatchValues>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    fn select_frequent<T: Eq + Hash>(
        sets: impl IntoIterator<Item = impl IntoIterator<Item = T>>,
        min_count: usize,
    ) -> IndexSet<T, FnvBuildHasher> {
        let mut counts: AHashMap<T, usize> = AHashMap::new();
        for set in sets {
            for value in set {
                *counts.entry(value).or_insert(0) += 1;
            }
        }
        counts
            .into_iter()
            .filter_map(|(value, freq)| (freq >= min_count).then_some(value))
            .collect()
    }

    let Some(index) = ctx.get_exact_match_index(key, kind)? else {
        return Ok(None);
    };
    if !index.is_single_valued() {
        return Ok(None);
    }

    let mut parsed = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let Some(raw) = extract_exact_match(condition) else {
            return Ok(None);
        };
        let Some(values) = canonicalize_values(raw.values, Some(index)) else {
            return Ok(None);
        };
        parsed.push(values);
    }

    let qualifying = match index {
        ExactMatchIndex::Keyword { multiplicity: _ } => {
            let selected = select_frequent(
                parsed.iter().filter_map(|values| match values {
                    ExactMatchValues::Strings(set) => Some(set.iter().map(String::as_str)),
                    ExactMatchValues::Integers(_)
                    | ExactMatchValues::Uuids(_)
                    | ExactMatchValues::Bools(_) => None,
                }),
                min_count,
            );
            ExactMatchValues::Strings(selected.into_iter().map(str::to_owned).collect())
        }
        ExactMatchIndex::Integer { multiplicity: _ } => {
            ExactMatchValues::Integers(select_frequent(
                parsed.iter().filter_map(|values| match values {
                    ExactMatchValues::Integers(set) => Some(set.iter().copied()),
                    ExactMatchValues::Strings(_)
                    | ExactMatchValues::Uuids(_)
                    | ExactMatchValues::Bools(_) => None,
                }),
                min_count,
            ))
        }
        ExactMatchIndex::Uuid { multiplicity: _ } => ExactMatchValues::Uuids(select_frequent(
            parsed.iter().filter_map(|values| match values {
                ExactMatchValues::Uuids(set) => Some(set.iter().copied()),
                ExactMatchValues::Strings(_)
                | ExactMatchValues::Integers(_)
                | ExactMatchValues::Bools(_) => None,
            }),
            min_count,
        )),
        ExactMatchIndex::Bool { multiplicity: _ } => {
            let mut false_freq = 0usize;
            let mut true_freq = 0usize;
            for values in &parsed {
                if let ExactMatchValues::Bools(set) = values {
                    if set.has_false() {
                        false_freq += 1;
                    }
                    if set.has_true() {
                        true_freq += 1;
                    }
                }
            }
            ExactMatchValues::Bools(BoolSet::from_flags(
                false_freq >= min_count,
                true_freq >= min_count,
            ))
        }
    };

    Ok(Some(qualifying))
}

fn estimate_pure_single_valued_min_should<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    key: &'f JsonPath,
    kind: ExactMatchKind,
    conditions: &'f [Condition],
    min_count: usize,
    total: usize,
) -> OperationResult<Option<CardinalityEstimation>>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let Some(qualifying) =
        pure_single_valued_min_should_values(ctx, key, kind, conditions, min_count)?
    else {
        return Ok(None);
    };

    if qualifying.is_empty() {
        return Ok(Some(empty_contradiction_estimation()));
    }

    let Some(sum) = ctx.sum_exact_match_values(key, &qualifying)? else {
        return Ok(None);
    };

    let estimations: OperationResult<Vec<_>> = conditions
        .iter()
        .map(|condition| estimate_condition_with_exact_match(ctx, condition, total))
        .collect();
    let mut estimation = CardinalityEstimation::exact(sum).bounded_by(total);
    let mut primary_clauses = min_should_primary_clauses(&estimations?, min_count);
    dedup_primary_clauses_in_place(&mut primary_clauses);
    estimation.primary_clauses = primary_clauses;
    Ok(Some(estimation))
}

struct PrecomputedExactEntry {
    key_id: usize,
    values: ExactMatchValues,
}

struct PrecomputedBranch<'f> {
    has_empty_must: bool,
    // Pre-filtered with `!contains_custom_id_checker(c)` so the combo loop makes zero
    // recursive `contains_custom_id_checker` calls while keeping per-condition precision.
    general_must: Vec<&'f Condition>,
    general_must_not: Vec<&'f Condition>,
    exact_must: Vec<PrecomputedExactEntry>,
    exact_must_not: Vec<PrecomputedExactEntry>,
}

struct ComboScratch<'b, 'f> {
    general_must_set: AHashSet<&'f Condition>,
    must_by_key: Vec<Vec<&'b ExactMatchValues>>,
    must_not_by_key: Vec<Vec<&'b ExactMatchValues>>,
    touched_keys: Vec<usize>,
}

fn partition_branch_conditions<'f>(
    conditions: &[&'f Condition],
    groups: &IndexMap<ExactMatchKey<'f>, (usize, Option<ExactMatchIndex>), FnvBuildHasher>,
) -> (Vec<&'f Condition>, Vec<PrecomputedExactEntry>) {
    let mut general = Vec::new();
    let mut exact = Vec::new();
    for &condition in conditions {
        if is_empty_exact_match(condition) {
            continue;
        }
        if let Some(raw) = extract_exact_match(condition)
            && let Some(&(key_id, index)) = groups.get(&(raw.key, raw.kind))
            && let Some(values) = canonicalize_values(raw.values, index)
        {
            exact.push(PrecomputedExactEntry { key_id, values });
            continue;
        }
        if !contains_custom_id_checker(condition) {
            general.push(condition);
        }
    }
    (general, exact)
}

fn push_combo_entry<'b>(
    touched_keys: &mut Vec<usize>,
    target: &mut [Vec<&'b ExactMatchValues>],
    other: &[Vec<&'b ExactMatchValues>],
    entry: &'b PrecomputedExactEntry,
) {
    if target[entry.key_id].is_empty() && other[entry.key_id].is_empty() {
        touched_keys.push(entry.key_id);
    }
    target[entry.key_id].push(&entry.values);
}

#[must_use]
fn branch_combination_is_impossible<'b, 'f>(
    branches: &'b [PrecomputedBranch<'f>],
    key_metas: &[Option<ExactMatchIndex>],
    combo: &[usize],
    scratch: &mut ComboScratch<'b, 'f>,
    work_budget: &mut usize,
) -> bool {
    let mut any_general_must = false;
    let mut any_general_must_not = false;
    for &idx in combo {
        let branch = &branches[idx];
        if branch.has_empty_must {
            return true;
        }
        any_general_must |= !branch.general_must.is_empty();
        any_general_must_not |= !branch.general_must_not.is_empty();
    }

    if *work_budget == 0 {
        return false;
    }

    if any_general_must && any_general_must_not {
        scratch.general_must_set.clear();
        for &idx in combo {
            for &cond in &branches[idx].general_must {
                if !consume_work(work_budget) {
                    return false;
                }
                scratch.general_must_set.insert(cond);
            }
        }
        for &idx in combo {
            for &cond in &branches[idx].general_must_not {
                if !consume_work(work_budget) {
                    return false;
                }
                if scratch.general_must_set.contains(cond) {
                    return true;
                }
            }
        }
    }

    let mut exact_entries = 0usize;
    for &idx in combo {
        let branch = &branches[idx];
        exact_entries = exact_entries
            .saturating_add(branch.exact_must.len())
            .saturating_add(branch.exact_must_not.len());
    }
    if exact_entries >= *work_budget {
        *work_budget = 0;
        return false;
    }
    *work_budget -= exact_entries;

    for &idx in combo {
        let branch = &branches[idx];
        for entry in &branch.exact_must {
            push_combo_entry(
                &mut scratch.touched_keys,
                &mut scratch.must_by_key,
                &scratch.must_not_by_key,
                entry,
            );
        }
        for entry in &branch.exact_must_not {
            push_combo_entry(
                &mut scratch.touched_keys,
                &mut scratch.must_not_by_key,
                &scratch.must_by_key,
                entry,
            );
        }
    }

    let mut impossible = false;
    for key_id in scratch.touched_keys.drain(..) {
        let must_vals = &scratch.must_by_key[key_id];
        let must_not_vals = &scratch.must_not_by_key[key_id];
        if !impossible && !must_vals.is_empty() && *work_budget > 0 {
            impossible = (!must_not_vals.is_empty()
                && must_vals
                    .iter()
                    .any(|vals| vals.is_subset_of_union(must_not_vals, work_budget)))
                || (must_vals.len() >= 2
                    && key_metas[key_id].is_some_and(ExactMatchIndex::is_single_valued)
                    && ExactMatchValues::intersection_minus_union_is_empty(
                        must_vals,
                        must_not_vals,
                        work_budget,
                    ));
        }
        scratch.must_by_key[key_id].clear();
        scratch.must_not_by_key[key_id].clear();
    }

    impossible
}

fn estimate_min_should_with_exact_match<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &'f [Condition],
    min_count: usize,
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    if min_count > conditions.len() {
        return Ok(empty_contradiction_estimation());
    }
    if min_count == 0 {
        return Ok(CardinalityEstimation::exact(total));
    }
    if min_count == 1 {
        return estimate_should_with_exact_match(ctx, conditions, total);
    }
    if min_count == conditions.len() {
        return estimate_must_with_exact_match(ctx, conditions, total);
    }

    if let Some((key, kind)) = pure_exact_match_key(conditions)
        && let Some(estimation) =
            estimate_pure_single_valued_min_should(ctx, key, kind, conditions, min_count, total)?
    {
        return Ok(estimation);
    }

    let estimations: OperationResult<Vec<_>> = conditions
        .iter()
        .map(|condition| estimate_condition_with_exact_match(ctx, condition, total))
        .collect();
    let estimations = estimations?;

    if !combinations_at_most(conditions.len(), min_count, MIN_SHOULD_MAX_COMBINATIONS) {
        return Ok(combine_min_should_estimations(
            &estimations,
            min_count,
            total,
        ));
    }

    let raw_branches: Vec<(Vec<&'f Condition>, Vec<&'f Condition>, bool)> = conditions
        .iter()
        .map(|condition| {
            let (must, must_not) = flatten_conjunctive_clauses(from_ref(condition), &[]);
            let has_empty_must = must.iter().copied().any(is_empty_exact_match);
            (must, must_not, has_empty_must)
        })
        .collect();
    let has_potential_interaction = {
        let mut seen_keys: AHashSet<ExactMatchKey<'f>> = AHashSet::new();
        let mut duplicate_key = false;
        let mut has_must_not_or_empty = false;
        for (must, must_not, has_empty_must) in &raw_branches {
            if *has_empty_must || must_not.iter().any(|&c| !is_empty_exact_match(c)) {
                has_must_not_or_empty = true;
            }
            for &cond in must {
                if let Some(raw) = extract_exact_match(cond)
                    && !seen_keys.insert((raw.key, raw.kind))
                {
                    duplicate_key = true;
                }
            }
        }
        duplicate_key || has_must_not_or_empty
    };

    if !has_potential_interaction {
        return Ok(combine_min_should_estimations(
            &estimations,
            min_count,
            total,
        ));
    }

    let mut key_counts: IndexMap<ExactMatchKey<'f>, usize, FnvBuildHasher> =
        IndexMap::with_hasher(FnvBuildHasher::default());
    for (must, must_not, has_empty_must) in &raw_branches {
        if *has_empty_must {
            continue;
        }
        count_exact_match_keys(&mut key_counts, must.iter().copied());
        count_exact_match_keys(
            &mut key_counts,
            must_not
                .iter()
                .copied()
                .filter(|&c| !is_empty_exact_match(c)),
        );
    }

    let mut key_metas = Vec::new();
    let groups = build_exact_match_groups(ctx, key_counts, |index| {
        let key_id = key_metas.len();
        key_metas.push(index);
        (key_id, index)
    })?;

    let branches: Vec<PrecomputedBranch<'f>> = raw_branches
        .into_iter()
        .map(|(must, must_not, has_empty_must)| {
            if has_empty_must {
                return PrecomputedBranch {
                    has_empty_must: true,
                    general_must: Vec::new(),
                    general_must_not: Vec::new(),
                    exact_must: Vec::new(),
                    exact_must_not: Vec::new(),
                };
            }
            let (general_must, exact_must) = partition_branch_conditions(&must, &groups);
            let (general_must_not, exact_must_not) =
                partition_branch_conditions(&must_not, &groups);
            PrecomputedBranch {
                has_empty_must: false,
                general_must,
                general_must_not,
                exact_must,
                exact_must_not,
            }
        })
        .collect();

    let counts: Vec<CardinalityEstimation> = estimations
        .iter()
        .map(|estimation| CardinalityEstimation {
            primary_clauses: Vec::new(),
            min: estimation.min,
            exp: estimation.exp,
            max: estimation.max,
        })
        .collect();

    let mut scratch = ComboScratch {
        general_must_set: AHashSet::new(),
        must_by_key: vec![Vec::new(); key_metas.len()],
        must_not_by_key: vec![Vec::new(); key_metas.len()],
        touched_keys: Vec::new(),
    };
    let mut intersection_estimations = Vec::new();
    let mut work_budget = MIN_SHOULD_MAX_VALUE_WORK;
    for combo in (0..conditions.len()).combinations(min_count) {
        if branch_combination_is_impossible(
            &branches,
            &key_metas,
            &combo,
            &mut scratch,
            &mut work_budget,
        ) {
            continue;
        }
        let combo_counts = combo.into_iter().map(|idx| counts[idx].clone()).collect();
        intersection_estimations.push(combine_must_estimations(combo_counts, total));
    }

    if intersection_estimations.is_empty() {
        return Ok(empty_contradiction_estimation());
    }

    let CardinalityEstimation {
        primary_clauses: _,
        min,
        exp,
        max,
    } = combine_should_estimations(intersection_estimations, total);
    Ok(CardinalityEstimation {
        primary_clauses: min_should_primary_clauses(&estimations, min_count),
        min,
        exp,
        max,
    })
}

fn estimate_must_refs<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &[&'f Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let must_estimations: OperationResult<Vec<_>> = conditions
        .iter()
        .map(|&condition| estimate_condition_with_exact_match(ctx, condition, total))
        .collect();
    Ok(combine_must_estimations(must_estimations?, total))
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

fn estimate_must_not_refs<'f, F, I, S>(
    ctx: &mut EstimationContext<'_, 'f, F, I, S>,
    conditions: &[&'f Condition],
    total: usize,
) -> OperationResult<CardinalityEstimation>
where
    F: Fn(&Condition) -> OperationResult<CardinalityEstimation>,
    I: Fn(&JsonPath, ExactMatchKind) -> OperationResult<Option<ExactMatchIndex>>,
    S: Fn(&JsonPath, &ExactMatchValues) -> OperationResult<Option<usize>>,
{
    let must_not_estimations: OperationResult<Vec<_>> = conditions
        .iter()
        .map(|&condition| {
            let estimation = estimate_condition_with_exact_match(ctx, condition, total)?;
            Ok(invert_estimation(&estimation, total))
        })
        .collect();
    Ok(combine_must_estimations(must_not_estimations?, total))
}

#[cfg(test)]
mod tests {
    #![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

    use std::cell::Cell;
    use std::sync::Arc;

    use super::*;
    use crate::index::field_index::{PrimaryCondition, ResolvedHasId, ValueMultiplicity};
    use crate::json_path::JsonPath;
    use crate::types::{
        CustomIdCheckerCondition, ExtendedPointId, FieldCondition, HasIdCondition, UuidIntType,
    };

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

    fn match_str(key: &str, value: &str) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_value(ValueVariants::String(value.to_string())),
        ))
    }

    fn match_any_str(key: &str, values: &[&str]) -> Condition {
        let set: IndexSet<String, FnvBuildHasher> =
            values.iter().map(|s| (*s).to_string()).collect();
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_any(AnyVariants::Strings(set)),
        ))
    }

    fn match_int(key: &str, value: IntPayloadType) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_value(ValueVariants::Integer(value)),
        ))
    }

    fn match_any_int(key: &str, values: &[IntPayloadType]) -> Condition {
        let set: IndexSet<IntPayloadType, FnvBuildHasher> = values.iter().copied().collect();
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_any(AnyVariants::Integers(set)),
        ))
    }

    fn match_bool(key: &str, value: bool) -> Condition {
        Condition::Field(FieldCondition::new_match(
            JsonPath::new(key),
            Match::new_value(ValueVariants::Bool(value)),
        ))
    }

    fn assert_well_formed(estimation: &CardinalityEstimation, total: usize) {
        assert!(
            estimation.min <= estimation.exp
                && estimation.exp <= estimation.max
                && estimation.max <= total,
            "invalid cardinality bounds for total={total}: {estimation:?}",
        );
    }

    fn assert_empty_contradiction(estimation: &CardinalityEstimation) {
        assert_eq!((estimation.min, estimation.exp, estimation.max), (0, 0, 0));
        assert_eq!(estimation.primary_clauses.len(), 1);
        match &estimation.primary_clauses[0].condition {
            PrimaryCondition::Ids(ids) => {
                assert!(ids.point_ids.is_empty());
                assert!(ids.resolved_point_offsets.is_empty());
            }
            other => panic!("expected empty PrimaryCondition::Ids, got {other:?}"),
        }
    }

    #[derive(Clone)]
    struct MockExactIndex {
        meta: ExactMatchIndex,
        str_counts: AHashMap<String, usize>,
        int_counts: AHashMap<IntPayloadType, usize>,
        uuid_counts: AHashMap<UuidIntType, usize>,
        false_count: usize,
        true_count: usize,
        return_none_on_sum: bool,
        attach_primary: bool,
    }

    impl MockExactIndex {
        fn keyword(multiplicity: ValueMultiplicity, counts: &[(&str, usize)]) -> Self {
            Self {
                meta: ExactMatchIndex::Keyword { multiplicity },
                str_counts: counts.iter().map(|(k, v)| ((*k).to_string(), *v)).collect(),
                int_counts: AHashMap::new(),
                uuid_counts: AHashMap::new(),
                false_count: 0,
                true_count: 0,
                return_none_on_sum: false,
                attach_primary: true,
            }
        }

        fn integer(multiplicity: ValueMultiplicity, counts: &[(IntPayloadType, usize)]) -> Self {
            Self {
                meta: ExactMatchIndex::Integer { multiplicity },
                str_counts: AHashMap::new(),
                int_counts: counts.iter().copied().collect(),
                uuid_counts: AHashMap::new(),
                false_count: 0,
                true_count: 0,
                return_none_on_sum: false,
                attach_primary: true,
            }
        }

        fn uuid(multiplicity: ValueMultiplicity, counts: &[(&str, usize)]) -> Self {
            Self {
                meta: ExactMatchIndex::Uuid { multiplicity },
                str_counts: AHashMap::new(),
                int_counts: AHashMap::new(),
                uuid_counts: counts
                    .iter()
                    .map(|(s, c)| (Uuid::parse_str(s).unwrap().as_u128(), *c))
                    .collect(),
                false_count: 0,
                true_count: 0,
                return_none_on_sum: false,
                attach_primary: true,
            }
        }

        fn bool_idx(
            multiplicity: ValueMultiplicity,
            false_count: usize,
            true_count: usize,
        ) -> Self {
            Self {
                meta: ExactMatchIndex::Bool { multiplicity },
                str_counts: AHashMap::new(),
                int_counts: AHashMap::new(),
                uuid_counts: AHashMap::new(),
                false_count,
                true_count,
                return_none_on_sum: false,
                attach_primary: true,
            }
        }

        fn estimate_field(&self, field: &FieldCondition) -> CardinalityEstimation {
            let count = match field.r#match.as_ref() {
                Some(Match::Value(MatchValue { value })) => match value {
                    ValueVariants::String(s) => match self.meta {
                        ExactMatchIndex::Keyword { multiplicity: _ } => {
                            self.str_counts.get(s).copied().unwrap_or(0)
                        }
                        ExactMatchIndex::Uuid { multiplicity: _ } => Uuid::parse_str(s)
                            .ok()
                            .and_then(|u| self.uuid_counts.get(&u.as_u128()).copied())
                            .unwrap_or(0),
                        ExactMatchIndex::Integer { multiplicity: _ }
                        | ExactMatchIndex::Bool { multiplicity: _ } => 0,
                    },
                    ValueVariants::Integer(i) => self.int_counts.get(i).copied().unwrap_or(0),
                    ValueVariants::Bool(b) => {
                        if *b {
                            self.true_count
                        } else {
                            self.false_count
                        }
                    }
                },
                Some(Match::Any(MatchAny { any })) => match any {
                    AnyVariants::Strings(set) => match self.meta {
                        ExactMatchIndex::Keyword { multiplicity: _ } => set
                            .iter()
                            .map(|s| self.str_counts.get(s).copied().unwrap_or(0))
                            .fold(0usize, usize::saturating_add),
                        ExactMatchIndex::Uuid { multiplicity: _ } => set
                            .iter()
                            .filter_map(|s| Uuid::parse_str(s).ok())
                            .map(|u| self.uuid_counts.get(&u.as_u128()).copied().unwrap_or(0))
                            .fold(0usize, usize::saturating_add),
                        ExactMatchIndex::Integer { multiplicity: _ }
                        | ExactMatchIndex::Bool { multiplicity: _ } => 0,
                    },
                    AnyVariants::Integers(set) => set
                        .iter()
                        .map(|i| self.int_counts.get(i).copied().unwrap_or(0))
                        .fold(0usize, usize::saturating_add),
                },
                _ => return CardinalityEstimation::unknown(100),
            };
            let est = CardinalityEstimation::exact(count);
            if self.attach_primary {
                est.with_primary_clause(PrimaryCondition::Condition(Box::new(field.clone())))
            } else {
                est
            }
        }

        fn sum(&self, values: &ExactMatchValues) -> Option<usize> {
            if !self.meta.is_single_valued() || self.return_none_on_sum {
                return None;
            }
            match (self.meta, values) {
                (
                    ExactMatchIndex::Keyword { multiplicity: _ },
                    ExactMatchValues::Strings(strings),
                ) => Some(
                    strings
                        .iter()
                        .map(|s| self.str_counts.get(s).copied().unwrap_or(0))
                        .fold(0usize, usize::saturating_add),
                ),
                (
                    ExactMatchIndex::Integer { multiplicity: _ },
                    ExactMatchValues::Integers(integers),
                ) => Some(
                    integers
                        .iter()
                        .map(|i| self.int_counts.get(i).copied().unwrap_or(0))
                        .fold(0usize, usize::saturating_add),
                ),
                (ExactMatchIndex::Uuid { multiplicity: _ }, ExactMatchValues::Uuids(uuids)) => {
                    Some(
                        uuids
                            .iter()
                            .map(|u| self.uuid_counts.get(u).copied().unwrap_or(0))
                            .fold(0usize, usize::saturating_add),
                    )
                }
                (ExactMatchIndex::Bool { multiplicity: _ }, ExactMatchValues::Bools(bools)) => {
                    let mut total = 0usize;
                    if bools.has_false() {
                        total = total.saturating_add(self.false_count);
                    }
                    if bools.has_true() {
                        total = total.saturating_add(self.true_count);
                    }
                    Some(total)
                }
                _ => None,
            }
        }
    }

    fn run_with_mocks(
        indexes: &[(&str, MockExactIndex)],
        filter: &Filter,
        total: usize,
    ) -> (CardinalityEstimation, usize) {
        let map: AHashMap<String, MockExactIndex> = indexes
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        let meta_calls = Cell::new(0usize);
        let estimator = |condition: &Condition| -> OperationResult<CardinalityEstimation> {
            match condition {
                Condition::Field(field) => {
                    if let Some(mock) = map.get(&field.key.to_string()) {
                        Ok(mock.estimate_field(field))
                    } else {
                        Ok(CardinalityEstimation::unknown(total))
                    }
                }
                Condition::IsNull(_) | Condition::IsEmpty(_) => {
                    Ok(CardinalityEstimation::unknown(total))
                }
                Condition::CustomIdChecker(checker) => Ok(checker.0.estimate_cardinality(total)),
                other => panic!("unexpected leaf condition: {other:?}"),
            }
        };
        let exact_match_index =
            |key: &JsonPath, kind: ExactMatchKind| -> OperationResult<Option<ExactMatchIndex>> {
                meta_calls.set(meta_calls.get() + 1);
                let Some(mock) = map.get(&key.to_string()) else {
                    return Ok(None);
                };
                Ok(match (mock.meta, kind) {
                    (ExactMatchIndex::Keyword { multiplicity }, ExactMatchKind::Strings) => {
                        Some(ExactMatchIndex::Keyword { multiplicity })
                    }
                    (ExactMatchIndex::Uuid { multiplicity }, ExactMatchKind::Strings) => {
                        Some(ExactMatchIndex::Uuid { multiplicity })
                    }
                    (ExactMatchIndex::Integer { multiplicity }, ExactMatchKind::Integers) => {
                        Some(ExactMatchIndex::Integer { multiplicity })
                    }
                    (ExactMatchIndex::Bool { multiplicity }, ExactMatchKind::Bools) => {
                        Some(ExactMatchIndex::Bool { multiplicity })
                    }
                    (
                        ExactMatchIndex::Keyword { multiplicity: _ }
                        | ExactMatchIndex::Uuid { multiplicity: _ },
                        ExactMatchKind::Integers | ExactMatchKind::Bools,
                    )
                    | (
                        ExactMatchIndex::Integer { multiplicity: _ },
                        ExactMatchKind::Strings | ExactMatchKind::Bools,
                    )
                    | (
                        ExactMatchIndex::Bool { multiplicity: _ },
                        ExactMatchKind::Strings | ExactMatchKind::Integers,
                    ) => None,
                })
            };
        let sum_exact_match_values =
            |key: &JsonPath, values: &ExactMatchValues| -> OperationResult<Option<usize>> {
                Ok(map.get(&key.to_string()).and_then(|mock| mock.sum(values)))
            };
        let est = estimate_filter_with_exact_match(
            &estimator,
            &exact_match_index,
            &sum_exact_match_values,
            filter,
            total,
        )
        .unwrap();
        assert_well_formed(&est, total);
        (est, meta_calls.get())
    }

    #[test]
    fn single_valued_must_and_must_not() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("active", 100), ("deleted", 300), ("archived", 100)],
        );
        let filter = Filter {
            must: Some(vec![match_str("status", "active")]),
            must_not: Some(vec![match_str("status", "deleted")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("status", idx)], &filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));
        assert_eq!(est.primary_clauses.len(), 1);
    }

    #[test]
    fn single_valued_disjoint_must_is_zero() {
        let idx =
            MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 100), ("b", 200)]);
        let filter = Filter {
            must: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &filter, 500);
        assert_empty_contradiction(&est);
    }

    #[test]
    fn single_valued_match_any_minus_must_not() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 50), ("b", 350), ("c", 100)],
        );
        let filter = Filter {
            must: Some(vec![match_any_str("k", &["a", "b", "c"])]),
            must_not: Some(vec![match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(150)));
        assert_eq!(est.primary_clauses.len(), 1);
        assert_eq!(est.primary_clauses[0].exp, 150);

        let int_idx = MockExactIndex::integer(
            ValueMultiplicity::SingleValued,
            &[(1, 40), (2, 200), (3, 60)],
        );
        let int_filter = Filter {
            must: Some(vec![match_any_int("i", &[1, 2, 3])]),
            must_not: Some(vec![match_int("i", 2)]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("i", int_idx)], &int_filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));
        assert_eq!(est.primary_clauses.len(), 1);
        assert_eq!(est.primary_clauses[0].exp, 100);
    }

    #[test]
    fn single_valued_multiple_must_not() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 150), ("c", 100)],
        );
        // 150 points lack `k` altogether.
        let filter = Filter {
            must: None,
            must_not: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(250)));

        // All 500 points excluded via single-valued bool index.
        let bool_idx = MockExactIndex::bool_idx(ValueMultiplicity::SingleValued, 200, 300);
        let bool_filter = Filter {
            must: None,
            must_not: Some(vec![match_bool("flag", false), match_bool("flag", true)]),
            should: None,
            min_should: None,
        };
        let (bool_est, _) = run_with_mocks(&[("flag", bool_idx)], &bool_filter, 500);
        assert!(bool_est.equals_min_exp_max(&CardinalityEstimation::exact(0)));
    }

    #[test]
    fn single_valued_should_union_and_dedup_primary_clauses() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 150), ("c", 50)],
        );
        // Disjoint with duplicate branch: primary_clauses must not double `a`.
        let dup_filter = Filter {
            should: Some(vec![
                match_str("k", "a"),
                match_str("k", "a"),
                match_str("k", "b"),
            ]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &dup_filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(250)));
        assert_eq!(est.primary_clauses.len(), 2);

        // Overlapping Match::Any sets.
        let overlap_filter = Filter {
            should: Some(vec![
                match_any_str("k", &["a", "b"]),
                match_any_str("k", &["b", "c"]),
            ]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &overlap_filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(300)));
        assert_eq!(est.primary_clauses.len(), 2);

        // Subsumed branch keeps only the larger condition's primary clause.
        let subsumed_filter = Filter {
            should: Some(vec![match_any_str("k", &["a", "b"]), match_str("k", "a")]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &subsumed_filter, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(250)));
        assert_eq!(est.primary_clauses.len(), 1);
    }

    #[test]
    fn single_valued_must_and_pure_should() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 80), ("b", 120), ("c", 200)],
        );
        let intersecting = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            should: Some(vec![match_str("k", "b"), match_str("k", "c")]),
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &intersecting, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(120)));

        let disjoint = Filter {
            must: Some(vec![match_str("k", "a")]),
            should: Some(vec![match_str("k", "b"), match_str("k", "c")]),
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &disjoint, 500);
        assert_empty_contradiction(&est);
    }

    #[test]
    fn should_and_must_not_pure_and_mixed() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 200), ("c", 50)],
        );
        let other = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 50)]);

        let pure_sub = Filter {
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must_not: Some(vec![match_str("k", "a")]),
            must: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &pure_sub, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(200)));

        let pure_zero = Filter {
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must_not: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &pure_zero, 500);
        assert_empty_contradiction(&est);

        // Mixed-field should stays independent of must_not.
        let mixed = Filter {
            should: Some(vec![match_str("k", "a"), match_int("other", 1)]),
            must_not: Some(vec![match_str("k", "a")]),
            must: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx), ("other", other)], &mixed, 500);
        assert!(est.exp > 0 && est.exp < 500);
    }

    #[test]
    fn min_should_exact_and_large_n64_k32() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 150), ("c", 200)],
        );
        let other = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 50)]);

        // min_count > len
        let over = Filter::new_min_should(MinShould {
            conditions: vec![match_str("k", "a")],
            min_count: 2,
        });
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &over, 500);
        assert_empty_contradiction(&est);

        // min_count == 0
        let zero = Filter::new_min_should(MinShould {
            conditions: vec![match_str("k", "a")],
            min_count: 0,
        });
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &zero, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(500)));

        // min_count == 1 -> should
        let one = Filter::new_min_should(MinShould {
            conditions: vec![match_str("k", "a"), match_str("k", "b")],
            min_count: 1,
        });
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &one, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(250)));

        // min_count == len -> must (disjoint single-valued)
        let all = Filter::new_min_should(MinShould {
            conditions: vec![match_str("k", "a"), match_str("k", "b")],
            min_count: 2,
        });
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &all, 500);
        assert_empty_contradiction(&est);

        // Pure same-field single-valued n=64, k=32 (exact frequency sum, no panic).
        let mut conds = Vec::with_capacity(64);
        for _ in 0..32 {
            conds.push(match_any_str("k", &["a", "b"]));
        }
        for _ in 0..31 {
            conds.push(match_str("k", "c"));
        }
        conds.push(match_str("k", "b"));
        // Frequencies: a=32, b=33, c=31 -> qualifying = {a, b} -> 250.
        let large_pure = Filter::new_min_should(MinShould {
            conditions: conds,
            min_count: 32,
        });
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &large_pure, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(250)));

        // Mixed-field n=64, k=32 falls back safely without panic.
        let mut mixed_conds: Vec<Condition> = (0..63).map(|_| match_str("k", "a")).collect();
        mixed_conds.push(match_int("other", 1));
        let large_mixed = Filter::new_min_should(MinShould {
            conditions: mixed_conds,
            min_count: 32,
        });
        let (est, _) = run_with_mocks(
            &[("k", idx.clone()), ("other", other.clone())],
            &large_mixed,
            500,
        );
        assert_eq!(est.min, 0);

        // Mixed-field 1 < k < len short-circuits disjoint single-valued pair and Filter contradiction.
        let mixed_small = Filter::new_min_should(MinShould {
            conditions: vec![
                match_str("k", "a"),
                match_str("k", "b"),
                match_int("other", 1),
            ],
            min_count: 2,
        });
        let (est, _) = run_with_mocks(
            &[("k", idx.clone()), ("other", other.clone())],
            &mixed_small,
            500,
        );
        // Only {a, other} (exp=10, max=50) and {b, other} (exp=15, max=50) survive.
        assert_eq!(est.min, 0);
        assert_eq!(est.max, 100);
        assert_eq!(est.exp, 25);

        let mixed_contradiction = Filter::new_min_should(MinShould {
            conditions: vec![
                Condition::Filter(Filter::new_must(match_str("k", "a"))),
                Condition::Filter(Filter::new_must_not(match_any_str("k", &["a", "b"]))),
                match_int("other", 1),
            ],
            min_count: 2,
        });
        let (est, _) = run_with_mocks(&[("k", idx), ("other", other)], &mixed_contradiction, 500);
        // {a, not([a,b])} is contradicted; {a, other} (exp=10) and {not([a,b]), other} (exp=25) survive.
        assert_eq!(est.max, 100);
        assert_eq!(est.exp, 35);
    }

    #[test]
    fn min_should_empty_must_not_does_not_prune_or_lookup_metadata() {
        let idx = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 100)]);
        let other = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 50)]);
        let third = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(2, 50)]);
        let filter = Filter::new_min_should(MinShould {
            conditions: vec![
                Condition::Filter(Filter {
                    must: Some(vec![match_str("k", "a")]),
                    must_not: Some(vec![match_any_str("k", &[])]),
                    should: None,
                    min_should: None,
                }),
                match_int("other", 1),
                match_int("third", 2),
            ],
            min_count: 2,
        });
        let (est, meta_calls) = run_with_mocks(
            &[("k", idx), ("other", other), ("third", third)],
            &filter,
            500,
        );
        assert_eq!(meta_calls, 0);
        let expected = combine_min_should_estimations(
            &[
                CardinalityEstimation::exact(100),
                CardinalityEstimation::exact(50),
                CardinalityEstimation::exact(50),
            ],
            2,
            500,
        );
        assert_eq!(
            (est.min, est.exp, est.max),
            (expected.min, expected.exp, expected.max)
        );
    }

    #[test]
    fn multi_valued_stays_independent() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::PotentiallyMultiValued,
            &[("a", 200), ("b", 200)],
        );
        // must: [k in [a, b]] + must_not: [k = a] must NOT simplify on multi-valued.
        let filter = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            must_not: Some(vec![match_str("k", "a")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &filter, 500);
        // Independent: min(400, 500) * (300/500) = 240, NOT exact(200).
        assert_eq!(est.exp, 240);

        let disjoint_must = Filter {
            must: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &disjoint_must, 500);
        assert_eq!(est.exp, 80);

        let should = Filter {
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &should, 500);
        assert_eq!(est.exp, 320);
    }

    #[test]
    fn universal_contradictions_and_subsumptions() {
        #[derive(Debug)]
        struct DummyChecker;
        impl CustomIdCheckerCondition for DummyChecker {
            fn estimate_cardinality(&self, points: usize) -> CardinalityEstimation {
                CardinalityEstimation::exact(points / 2)
            }
            fn check(&self, _point_id: ExtendedPointId) -> bool {
                true
            }
        }

        let mv = MockExactIndex::keyword(
            ValueMultiplicity::PotentiallyMultiValued,
            &[("a", 200), ("b", 200)],
        );

        // Identical non-CustomIdChecker condition in must and must_not -> 0.
        let identical = Filter {
            must: Some(vec![Condition::IsNull(crate::types::IsNullCondition {
                is_null: crate::types::PayloadField {
                    key: JsonPath::new("x"),
                },
            })]),
            must_not: Some(vec![Condition::IsNull(crate::types::IsNullCondition {
                is_null: crate::types::PayloadField {
                    key: JsonPath::new("x"),
                },
            })]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[], &identical, 500);
        assert_empty_contradiction(&est);

        // Identical CustomIdChecker Arc is excluded from contradiction short-circuiting.
        let checker =
            Condition::CustomIdChecker(crate::types::CustomIdChecker(Arc::new(DummyChecker)));
        let custom_filter = Filter {
            must: Some(vec![checker.clone()]),
            must_not: Some(vec![checker]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[], &custom_filter, 500);
        assert_eq!(est.exp, 125);

        // Multi-valued subset contradiction: must <= union(must_not) -> 0.
        let must_subset = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            must_not: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", mv.clone())], &must_subset, 500);
        assert_empty_contradiction(&est);

        // Multi-valued pure-same-field should <= union(must_not) -> 0.
        let should_subset = Filter {
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must_not: Some(vec![match_any_str("k", &["a", "b", "c"])]),
            must: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", mv.clone())], &should_subset, 500);
        assert_empty_contradiction(&est);

        // Multi-valued subsumption in must keeps only stronger condition `a`.
        let must_subsumed = Filter {
            must: Some(vec![match_str("k", "a"), match_any_str("k", &["a", "b"])]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", mv.clone())], &must_subsumed, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(200)));

        // Multi-valued subsumption in must_not keeps only stronger exclusion `[a, b]`.
        let must_not_subsumed = Filter {
            must_not: Some(vec![match_str("k", "a"), match_any_str("k", &["a", "b"])]),
            must: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", mv)], &must_not_subsumed, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));
    }

    #[test]
    fn uuid_canonicalization_and_invalid_bailout() {
        let lower = "550e8400-e29b-41d4-a716-446655440000";
        let upper = "550E8400-E29B-41D4-A716-446655440000";
        let simple = "550e8400e29b41d4a716446655440000";
        let other = "660e8400-e29b-41d4-a716-446655440000";

        // Multi-valued UuidMap still detects canonical contradiction across case/format.
        let uuid_mv = MockExactIndex::uuid(
            ValueMultiplicity::PotentiallyMultiValued,
            &[(lower, 100), (other, 100)],
        );
        let contradiction = Filter {
            must: Some(vec![match_str("u", lower)]),
            must_not: Some(vec![match_str("u", upper)]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("u", uuid_mv)], &contradiction, 500);
        assert_empty_contradiction(&est);

        // KeywordIndex stays case-sensitive: different case strings are disjoint on single-valued.
        let kw_sv = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[(lower, 100), (upper, 100)],
        );
        let (est, _) = run_with_mocks(&[("u", kw_sv)], &contradiction, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));

        // Single-valued UuidMap subtracts canonical UUID correctly.
        let uuid_sv = MockExactIndex::uuid(
            ValueMultiplicity::SingleValued,
            &[(lower, 100), (other, 200)],
        );
        let subtract = Filter {
            must: Some(vec![match_any_str("u", &[simple, other])]),
            must_not: Some(vec![match_str("u", upper)]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("u", uuid_sv.clone())], &subtract, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(200)));

        // Invalid UUID in any condition bails out safely instead of panicking.
        let invalid = Filter {
            must: Some(vec![match_any_str("u", &[lower, "not-a-uuid"])]),
            must_not: Some(vec![match_str("u", other)]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("u", uuid_sv)], &invalid, 500);
        assert_eq!(est.exp, 60);
    }

    #[test]
    fn conjunctive_filter_flattening() {
        let idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 200), ("c", 200)],
        );
        let nested = Filter {
            must: Some(vec![Condition::Filter(Filter {
                must: Some(vec![Condition::Filter(Filter::new_must(match_str(
                    "k", "a",
                )))]),
                must_not: Some(vec![match_str("k", "b")]),
                should: None,
                min_should: None,
            })]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &nested, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));

        // Non-conjunctive Filter (has `should`) is evaluated recursively, not flattened.
        let non_conj = Filter {
            must: Some(vec![
                match_str("k", "a"),
                Condition::Filter(Filter {
                    must: None,
                    must_not: None,
                    should: Some(vec![match_str("k", "b"), match_str("k", "c")]),
                    min_should: None,
                }),
            ]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &non_conj, 500);
        // Inner `should` yields 400 independently; combined with `a` (100): 80.
        assert_eq!(est.exp, 80);
    }

    #[test]
    fn empty_should_filter_is_preserved_as_contradiction() {
        let idx = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 50), ("b", 50)]);

        // Empty `should` (`Some([])`) matches no points and must not be flattened away.
        let nested_empty_should = Filter {
            must: Some(vec![
                match_str("k", "a"),
                Condition::Filter(Filter {
                    should: Some(vec![]),
                    min_should: None,
                    must: Some(vec![match_str("k", "a")]),
                    must_not: None,
                }),
            ]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &nested_empty_should, 100);
        assert_empty_contradiction(&est);

        // Standalone empty `should` (including alongside `min_should`) is also a contradiction.
        let standalone_empty_should = Filter {
            should: Some(vec![]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "a")],
                min_count: 1,
            }),
            must: Some(vec![match_str("k", "a")]),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &standalone_empty_should, 100);
        assert_empty_contradiction(&est);

        // Negating an empty-`should` filter matches all points.
        let negated_empty_should = Filter {
            should: None,
            min_should: None,
            must: None,
            must_not: Some(vec![Condition::Filter(Filter {
                should: Some(vec![]),
                min_should: None,
                must: Some(vec![match_str("k", "a")]),
                must_not: None,
            })]),
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &negated_empty_should, 100);
        assert_eq!((est.min, est.exp, est.max), (100, 100, 100));
        assert!(est.primary_clauses.is_empty());

        // Wrapper with `should: None` still flattens so duplicate `k=a` merges to exact 50.
        let nested_none_should = Filter {
            must: Some(vec![
                match_str("k", "a"),
                Condition::Filter(Filter {
                    should: None,
                    min_should: None,
                    must: Some(vec![match_str("k", "a")]),
                    must_not: None,
                }),
            ]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx)], &nested_none_should, 100);
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));
    }

    #[test]
    fn mixed_kind_and_non_exact_conditions_are_excluded() {
        let kw = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("1", 100)]);
        let int_idx = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 200)]);

        // Same key, different kind (Strings vs Integers) must not interact.
        let mixed_kind = Filter {
            must: Some(vec![match_str("k", "1")]),
            must_not: Some(vec![match_int("k", 1)]),
            should: None,
            min_should: None,
        };
        let (est, meta_calls) = run_with_mocks(&[("k", kw.clone())], &mixed_kind, 500);
        assert_eq!(meta_calls, 0);
        // kw has no integer count for 1 (0 -> inverted 500), so independent result is 100.
        assert_eq!(est.exp, 100);

        // Match::Except and FieldCondition with extra fields (e.g. `range`) are excluded.
        let except_set: IndexSet<String, FnvBuildHasher> = ["1".to_string()].into_iter().collect();
        let with_except = Filter {
            must: Some(vec![match_str("k", "1")]),
            must_not: Some(vec![Condition::Field(FieldCondition::new_match(
                JsonPath::new("k"),
                Match::new_except(AnyVariants::Strings(except_set)),
            ))]),
            should: None,
            min_should: None,
        };
        let (est, meta_calls) = run_with_mocks(&[("k", kw.clone())], &with_except, 500);
        assert_eq!(meta_calls, 0);
        // Match::Except returns unknown(100) in mock (exp=50 -> inverted 450) -> 100 * 450/500 = 90.
        assert_eq!(est.exp, 90);

        let mut extra_field = FieldCondition::new_match(
            JsonPath::new("k"),
            Match::new_value(ValueVariants::Integer(1)),
        );
        extra_field.range = Some(crate::types::RangeInterface::Float(crate::types::Range {
            lt: None,
            gt: None,
            gte: Some(ordered_float::OrderedFloat(0.0)),
            lte: None,
        }));
        let with_extra = Filter {
            must: Some(vec![Condition::Field(extra_field)]),
            must_not: Some(vec![match_int("k", 1)]),
            should: None,
            min_should: None,
        };
        let (est, meta_calls) = run_with_mocks(&[("k", int_idx)], &with_extra, 500);
        assert_eq!(meta_calls, 0);
        assert_well_formed(&est, 500);
    }

    #[test]
    fn empty_any_zero_total_and_tombstone_overcount_bounds() {
        let idx =
            MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 800), ("b", 400)]);

        let empty_must = Filter::new_must(match_any_str("k", &[]));
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &empty_must, 500);
        assert_empty_contradiction(&est);

        let empty_should = Filter::new_should(match_any_str("k", &[]));
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &empty_should, 500);
        assert_empty_contradiction(&est);

        let should_with_empty = Filter {
            should: Some(vec![match_any_str("k", &[]), match_str("k", "b")]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &should_with_empty, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(400)));

        let empty_must_not = Filter::new_must_not(match_any_str("k", &[]));
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &empty_must_not, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(500)));

        // total = 0 stays bounded at 0.
        let non_empty = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            must_not: Some(vec![match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &non_empty, 0);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(0)));

        // Tombstoned overcount (sum=800 > total=500) is clamped cleanly to 500.
        let (est, _) = run_with_mocks(&[("k", idx)], &non_empty, 500);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(500)));
    }

    #[test]
    fn cross_field_independence_and_lazy_metadata_lookup() {
        let k1 = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 100)]);
        let k2 = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("b", 200)]);

        // Single-condition filter must not query exact_match_index at all.
        let single = Filter::new_must(match_str("k1", "a"));
        let (est, meta_calls) = run_with_mocks(&[("k1", k1.clone())], &single, 500);
        assert_eq!(meta_calls, 0);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(100)));

        // Cross-field filter must not query exact_match_index and stays independent.
        let cross = Filter {
            must: Some(vec![match_str("k1", "a")]),
            must_not: Some(vec![match_str("k2", "b")]),
            should: None,
            min_should: None,
        };
        let (est, meta_calls) = run_with_mocks(&[("k1", k1), ("k2", k2)], &cross, 500);
        assert_eq!(meta_calls, 0);
        assert_eq!(est.exp, 60);
    }

    #[test]
    fn sum_returning_none_falls_back_cleanly() {
        let mut idx = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 100), ("b", 200), ("c", 50)],
        );
        idx.return_none_on_sum = true;

        // must + must_not fallback
        let must_must_not = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            must_not: Some(vec![match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &must_must_not, 500);
        assert_eq!(est.exp, 180);

        // must_not + must_not fallback
        let must_nots = Filter {
            must: None,
            must_not: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &must_nots, 500);
        assert_eq!(est.exp, 240);

        // should + should fallback
        let shoulds = Filter {
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("k", idx.clone())], &shoulds, 500);
        assert_eq!(est.exp, 260);

        // pure same-field min_should fallback
        let min_should = Filter::new_min_should(MinShould {
            conditions: vec![
                match_any_str("k", &["a", "b"]),
                match_any_str("k", &["b", "c"]),
                match_any_str("k", &["a", "c"]),
            ],
            min_count: 2,
        });
        let (est, _) = run_with_mocks(&[("k", idx)], &min_should, 500);
        assert_well_formed(&est, 500);
    }

    #[test]
    fn preserves_first_seen_json_path_order() {
        let mut first = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 50)]);
        let mut second = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 50)]);
        // Same exp (50): tie-breaker in combine_must_estimations keeps the first-seen key.
        first.attach_primary = true;
        second.attach_primary = true;

        let filter = Filter {
            must: Some(vec![match_int("z_first", 1), match_str("a_second", "a")]),
            must_not: Some(vec![match_int("z_first", 2), match_str("a_second", "b")]),
            should: None,
            min_should: None,
        };
        let (est, _) = run_with_mocks(&[("a_second", first), ("z_first", second)], &filter, 500);
        // Cross-field independence: 50 * 50 / 500 = 5, max = 50, tie breaks to first-seen `z_first`.
        assert_eq!((est.min, est.exp, est.max), (0, 5, 50));
        assert_eq!(est.primary_clauses.len(), 1);
        match &est.primary_clauses[0].condition {
            PrimaryCondition::Condition(field) => assert_eq!(field.key.to_string(), "z_first"),
            other => panic!("expected Condition primary clause, got {other:?}"),
        }
    }

    #[test]
    fn min_should_min_count_one_groups_with_must_not_and_keeps_should_conjunction() {
        let bool_idx = MockExactIndex::bool_idx(ValueMultiplicity::SingleValued, 50, 50);
        let filter = Filter {
            must: None,
            should: None,
            min_should: Some(MinShould {
                conditions: vec![match_bool("flag", true), match_bool("flag", false)],
                min_count: 1,
            }),
            must_not: Some(vec![match_bool("flag", false)]),
        };
        let (est, _) = run_with_mocks(&[("flag", bool_idx)], &filter, 100);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(50)));

        // Same-field single-valued `should` and `min_should(min_count: 1)` intersect exactly.
        let kw = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 20), ("b", 30), ("c", 50)],
        );
        let both = Filter {
            must: None,
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "b"), match_str("k", "c")],
                min_count: 1,
            }),
            must_not: Some(vec![match_str("k", "a")]),
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &both, 100);
        // ({a, b} & {b, c}) \ {a} = {b} = 30.
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(30)));
        assert_eq!(est.primary_clauses.len(), 1);
        assert_eq!(est.primary_clauses[0].exp, 30);

        // Identical sets on `should` and `min_should(min_count: 1)` yield exact union, not product.
        let identical = Filter {
            must: None,
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "a"), match_str("k", "b")],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &identical, 100);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(50)));
        assert_eq!(est.primary_clauses.len(), 2);

        // Narrowing `should` without `must_not` emits the surviving intersection primary clause.
        let narrowed = Filter {
            must: None,
            should: Some(vec![
                match_str("k", "a"),
                match_str("k", "b"),
                match_str("k", "c"),
            ]),
            min_should: Some(MinShould {
                conditions: vec![
                    match_str("k", "b"),
                    match_str("k", "c"),
                    match_str("k", "d"),
                ],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &narrowed, 100);
        assert!(est.equals_min_exp_max(&CardinalityEstimation::exact(80)));
        assert_eq!(est.primary_clauses.len(), 1);
        match &est.primary_clauses[0].condition {
            PrimaryCondition::Condition(field) => match &field.r#match {
                Some(Match::Any(MatchAny {
                    any: AnyVariants::Strings(set),
                })) => {
                    let vals: Vec<&str> = set.iter().map(String::as_str).collect();
                    assert_eq!(vals, vec!["b", "c"]);
                }
                other => panic!("expected Match::Any([b, c]), got {other:?}"),
            },
            other => panic!("expected Condition primary clause, got {other:?}"),
        }

        // Disjoint single-valued `should` and `min_should(min_count: 1)` contradict.
        let disjoint = Filter {
            must: None,
            should: Some(vec![match_str("k", "a")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "b")],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &disjoint, 100);
        assert_empty_contradiction(&est);

        // Multi-valued fields fall back to independent combination instead of intersecting.
        let kw_multi = MockExactIndex::keyword(
            ValueMultiplicity::PotentiallyMultiValued,
            &[("a", 20), ("b", 30), ("c", 50)],
        );
        let (est, _) = run_with_mocks(&[("k", kw_multi)], &both, 100);
        assert_ne!(est.exp, 30);

        // Mixed fields fall back to independent combination.
        let other = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("x", 50)]);
        let mixed = Filter {
            must: None,
            should: Some(vec![match_str("k", "a"), match_str("k", "b")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("other", "x")],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone()), ("other", other)], &mixed, 100);
        // `should` yields {a, b} = 50; `min_should` yields {x} = 50; product = 25.
        assert_eq!(est.exp, 25);

        // `sum -> Ok(None)` falls back to independent combination (not exact 50).
        let mut kw_no_sum = MockExactIndex::keyword(
            ValueMultiplicity::SingleValued,
            &[("a", 20), ("b", 30), ("c", 50)],
        );
        kw_no_sum.return_none_on_sum = true;
        let (est, _) = run_with_mocks(&[("k", kw_no_sum)], &identical, 100);
        // Both fall back to independent OR: 1 - (0.8 * 0.7) = 0.44; 44 * 44 / 100 = 19.
        assert_eq!(est.exp, 19);

        // Empty `min_should` with `min_count: 1` remains an empty contradiction.
        let empty = Filter::new_min_should(MinShould {
            conditions: Vec::new(),
            min_count: 1,
        });
        let (est, _) = run_with_mocks(&[("k", kw)], &empty, 100);
        assert_empty_contradiction(&est);
    }

    #[test]
    fn min_should_threshold_combines_with_same_field_must_and_must_not() {
        let kw = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 50), ("b", 50)]);
        // `must: k=a` AND `min_should: 2 of [k=a, k=a, k=b]` -> `{a} & {a} = 50`.
        let same_must = Filter {
            must: Some(vec![match_str("k", "a")]),
            should: None,
            min_should: Some(MinShould {
                conditions: vec![
                    match_str("k", "a"),
                    match_str("k", "a"),
                    match_str("k", "b"),
                ],
                min_count: 2,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &same_must, 100);
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));
        assert_eq!(est.primary_clauses.len(), 1);

        // `must: k=b` AND `min_should: 2 of [k=a, k=a, k=b]` -> `{b} & {a} = 0`.
        let disjoint_must = Filter {
            must: Some(vec![match_str("k", "b")]),
            should: None,
            min_should: Some(MinShould {
                conditions: vec![
                    match_str("k", "a"),
                    match_str("k", "a"),
                    match_str("k", "b"),
                ],
                min_count: 2,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &disjoint_must, 100);
        assert_empty_contradiction(&est);

        // `must: k in [a, b]` narrowed to `{a}` emits `k=a`, not superset `k in [a, b]`.
        let narrowed = Filter {
            must: Some(vec![match_any_str("k", &["a", "b"])]),
            should: None,
            min_should: Some(MinShould {
                conditions: vec![
                    match_str("k", "a"),
                    match_str("k", "a"),
                    match_str("k", "b"),
                ],
                min_count: 2,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &narrowed, 100);
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));
        assert_eq!(est.primary_clauses.len(), 1);
        let Condition::Field(expected_fc) = match_str("k", "a") else {
            panic!("expected Field condition");
        };
        assert_eq!(
            est.primary_clauses[0].condition,
            PrimaryCondition::Condition(Box::new(expected_fc))
        );

        // `must_not: k=a` AND `min_should: 2 of [k=a, k=a, k=b, k=b]` -> `{a, b} \ {a} = 50`.
        let with_must_not = Filter {
            must: None,
            should: None,
            min_should: Some(MinShould {
                conditions: vec![
                    match_str("k", "a"),
                    match_str("k", "a"),
                    match_str("k", "b"),
                    match_str("k", "b"),
                ],
                min_count: 2,
            }),
            must_not: Some(vec![match_str("k", "a")]),
        };
        let (est, _) = run_with_mocks(&[("k", kw.clone())], &with_must_not, 100);
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));

        // `sum -> Ok(None)` falls back cleanly without double-counting.
        let mut kw_no_sum =
            MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("a", 50), ("b", 50)]);
        kw_no_sum.return_none_on_sum = true;
        let (est, _) = run_with_mocks(&[("k", kw_no_sum)], &same_must, 100);
        assert_ne!(est.exp, 50);

        // Standalone threshold `min_should` with no same-field condition performs 1 lookup only.
        let mut kw_multi = MockExactIndex::keyword(
            ValueMultiplicity::PotentiallyMultiValued,
            &[("a", 50), ("b", 50)],
        );
        kw_multi.attach_primary = true;
        let (est, _) = run_with_mocks(&[("k", kw_multi)], &same_must, 100);
        assert_ne!(est.exp, 50);

        // `must: k=a` + `should: other=x` + `min_should(min_count: 1): [k=a, k=b]` combines `k` cleanly.
        let other = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &[("x", 50)]);
        let cross_should_ms1 = Filter {
            must: Some(vec![match_str("k", "a")]),
            should: Some(vec![match_str("other", "x")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "a"), match_str("k", "b")],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(
            &[("k", kw.clone()), ("other", other.clone())],
            &cross_should_ms1,
            100,
        );
        assert_eq!(est.exp, 25);

        let cross_should_ms1_disjoint = Filter {
            must: Some(vec![match_str("k", "a")]),
            should: Some(vec![match_str("other", "x")]),
            min_should: Some(MinShould {
                conditions: vec![match_str("k", "b")],
                min_count: 1,
            }),
            must_not: None,
        };
        let (est, _) = run_with_mocks(
            &[("k", kw), ("other", other)],
            &cross_should_ms1_disjoint,
            100,
        );
        assert_empty_contradiction(&est);
    }

    #[test]
    fn min_should_mixed_value_work_budget_bounds_large_sets() {
        let mut kw_counts = Vec::with_capacity(17 * 1_000);
        let mut branches = Vec::with_capacity(18);
        let owned_strings: Vec<Vec<String>> = (0..17)
            .map(|b| (0..1_000).map(|i| format!("b{b}_v{i}")).collect())
            .collect();
        for values in &owned_strings {
            let refs: Vec<&str> = values.iter().map(String::as_str).collect();
            branches.push(match_any_str("k", &refs));
            for v in values {
                kw_counts.push((v.as_str(), 1usize));
            }
        }
        branches.push(match_int("other", 1));

        let kw = MockExactIndex::keyword(ValueMultiplicity::SingleValued, &kw_counts);
        let other = MockExactIndex::integer(ValueMultiplicity::SingleValued, &[(1, 5_000)]);
        let filter = Filter::new_min_should(MinShould {
            conditions: branches,
            min_count: 9,
        });
        let (est, _) = run_with_mocks(&[("k", kw), ("other", other)], &filter, 20_000);
        // Budget exhaustion keeps unexamined combinations conservatively instead of returning 0.
        assert!(
            est.exp > 0 || est.max > 0,
            "expected conservative estimate: {est:?}"
        );
        assert!(!est.equals_min_exp_max(&CardinalityEstimation::exact(0)));

        // `intersection_minus_union_is_empty` iterates over the smallest set in `must`.
        let large: ExactMatchValues = ExactMatchValues::Integers((0..10_000).collect());
        let small: ExactMatchValues = ExactMatchValues::Integers(singleton_set(9_999));
        let excluded: ExactMatchValues = ExactMatchValues::Integers(singleton_set(9_999));
        let mut budget = 10usize;
        assert!(ExactMatchValues::intersection_minus_union_is_empty(
            &[&large, &small],
            &[&excluded],
            &mut budget,
        ));
        assert!(budget > 0);
    }

    #[test]
    fn min_should_general_condition_work_budget_bounds_large_branches() {
        let large_must: Vec<Condition> = (0..1_000)
            .map(|i| {
                Condition::IsNull(crate::types::IsNullCondition {
                    is_null: crate::types::PayloadField {
                        key: JsonPath::new(&format!("k{i}")),
                    },
                })
            })
            .collect();
        let mut branches = Vec::with_capacity(18);
        branches.push(Condition::Filter(Filter {
            must: Some(large_must),
            should: None,
            min_should: None,
            must_not: None,
        }));
        branches.push(Condition::Filter(Filter::new_must_not(Condition::IsNull(
            crate::types::IsNullCondition {
                is_null: crate::types::PayloadField {
                    key: JsonPath::new("other"),
                },
            },
        ))));
        for i in 2..18 {
            branches.push(Condition::IsNull(crate::types::IsNullCondition {
                is_null: crate::types::PayloadField {
                    key: JsonPath::new(&format!("b{i}")),
                },
            }));
        }

        let filter = Filter::new_min_should(MinShould {
            conditions: branches,
            min_count: 9,
        });
        let est = estimate_filter(
            &|_| Ok(CardinalityEstimation::exact(5_000)),
            &filter,
            10_000,
        )
        .unwrap();
        assert!(
            est.exp > 0 || est.max > 0,
            "expected conservative estimate: {est:?}"
        );
        assert!(!est.equals_min_exp_max(&CardinalityEstimation::exact(0)));

        // Direct check: exhausting the budget on general conditions returns false conservatively
        // and leaves `touched_keys` untouched; exhausting on exact entries also leaves it clean.
        let general_conds: Vec<Condition> = (0..10)
            .map(|i| {
                Condition::IsNull(crate::types::IsNullCondition {
                    is_null: crate::types::PayloadField {
                        key: JsonPath::new(&format!("g{i}")),
                    },
                })
            })
            .collect();
        let exact_entry = PrecomputedExactEntry {
            key_id: 0,
            values: ExactMatchValues::Integers(singleton_set(1)),
        };
        let test_branches = vec![
            PrecomputedBranch {
                has_empty_must: false,
                general_must: general_conds.iter().collect(),
                general_must_not: Vec::new(),
                exact_must: Vec::new(),
                exact_must_not: Vec::new(),
            },
            PrecomputedBranch {
                has_empty_must: false,
                general_must: Vec::new(),
                general_must_not: vec![&general_conds[0]],
                exact_must: Vec::new(),
                exact_must_not: Vec::new(),
            },
            PrecomputedBranch {
                has_empty_must: false,
                general_must: Vec::new(),
                general_must_not: Vec::new(),
                exact_must: vec![exact_entry],
                exact_must_not: Vec::new(),
            },
        ];
        let mut scratch = ComboScratch {
            general_must_set: AHashSet::new(),
            must_by_key: vec![Vec::new()],
            must_not_by_key: vec![Vec::new()],
            touched_keys: Vec::new(),
        };
        let mut budget = 5;
        assert!(!branch_combination_is_impossible(
            &test_branches,
            &[None],
            &[0, 1],
            &mut scratch,
            &mut budget,
        ));
        assert_eq!(budget, 0);
        assert!(scratch.touched_keys.is_empty());

        let mut exact_budget = 1;
        assert!(!branch_combination_is_impossible(
            &test_branches,
            &[None],
            &[2],
            &mut scratch,
            &mut exact_budget,
        ));
        assert_eq!(exact_budget, 0);
        assert!(scratch.touched_keys.is_empty());
        assert!(scratch.must_by_key[0].is_empty());
    }

    #[test]
    fn dedup_exact_match_group_singleton_fast_path_and_subsumption() {
        // Large distinct singletons plus duplicates preserve first-seen order in O(N).
        let owned_conds: Vec<Condition> = (0..5_000)
            .map(|i| match_str("k", &format!("v{i}")))
            .collect();
        let mut items: Vec<(&Condition, ExactMatchValues)> = Vec::with_capacity(5_500);
        for (i, cond) in owned_conds.iter().enumerate() {
            items.push((
                cond,
                ExactMatchValues::Strings(singleton_set(format!("v{i}"))),
            ));
            if i % 10 == 0 {
                items.push((
                    cond,
                    ExactMatchValues::Strings(singleton_set(format!("v{i}"))),
                ));
            }
        }
        dedup_exact_match_group(&mut items, DedupDirection::KeepLarger);
        assert_eq!(items.len(), 5_000);
        for (i, (_, vals)) in items.iter().enumerate() {
            assert_eq!(
                vals,
                &ExactMatchValues::Strings(singleton_set(format!("v{i}")))
            );
        }

        // Mixed singleton and multi-value subsumption in both directions.
        let c_a = match_str("k", "a");
        let c_b = match_str("k", "b");
        let c_c = match_str("k", "c");
        let c_ab = match_any_str("k", &["a", "b"]);
        let c_abc = match_any_str("k", &["a", "b", "c"]);
        let c_cd = match_any_str("k", &["c", "d"]);

        let vals_a = ExactMatchValues::Strings(singleton_set("a".to_string()));
        let vals_b = ExactMatchValues::Strings(singleton_set("b".to_string()));
        let vals_c = ExactMatchValues::Strings(singleton_set("c".to_string()));
        let vals_ab =
            ExactMatchValues::Strings(["a", "b"].into_iter().map(str::to_string).collect());
        let vals_abc =
            ExactMatchValues::Strings(["a", "b", "c"].into_iter().map(str::to_string).collect());
        let vals_cd =
            ExactMatchValues::Strings(["c", "d"].into_iter().map(str::to_string).collect());

        let mut keep_larger = vec![
            (&c_a, vals_a.clone()),
            (&c_a, vals_a.clone()),
            (&c_ab, vals_ab.clone()),
            (&c_ab, vals_ab.clone()),
            (&c_abc, vals_abc.clone()),
            (&c_c, vals_c.clone()),
        ];
        dedup_exact_match_group(&mut keep_larger, DedupDirection::KeepLarger);
        assert_eq!(keep_larger.len(), 1);
        assert_eq!(keep_larger[0].1, vals_abc);

        let mut keep_smaller = vec![
            (&c_ab, vals_ab.clone()),
            (&c_a, vals_a.clone()),
            (&c_a, vals_a.clone()),
            (&c_abc, vals_abc.clone()),
            (&c_cd, vals_cd.clone()),
            (&c_b, vals_b.clone()),
        ];
        dedup_exact_match_group(&mut keep_smaller, DedupDirection::KeepSmaller);
        assert_eq!(keep_smaller.len(), 3);
        assert_eq!(keep_smaller[0].1, vals_a);
        assert_eq!(keep_smaller[1].1, vals_cd);
        assert_eq!(keep_smaller[2].1, vals_b);

        // BoolSet singleton <-> Both subsumption.
        let b_true = match_bool("flag", true);
        let b_false = match_bool("flag", false);
        let mut bool_larger = vec![
            (&b_true, ExactMatchValues::Bools(BoolSet::TrueOnly)),
            (&b_false, ExactMatchValues::Bools(BoolSet::Both)),
            (&b_false, ExactMatchValues::Bools(BoolSet::FalseOnly)),
        ];
        dedup_exact_match_group(&mut bool_larger, DedupDirection::KeepLarger);
        assert_eq!(bool_larger.len(), 1);
        assert_eq!(bool_larger[0].1, ExactMatchValues::Bools(BoolSet::Both));

        let mut bool_smaller = vec![
            (&b_false, ExactMatchValues::Bools(BoolSet::Both)),
            (&b_true, ExactMatchValues::Bools(BoolSet::TrueOnly)),
            (&b_true, ExactMatchValues::Bools(BoolSet::TrueOnly)),
        ];
        dedup_exact_match_group(&mut bool_smaller, DedupDirection::KeepSmaller);
        assert_eq!(bool_smaller.len(), 1);
        assert_eq!(
            bool_smaller[0].1,
            ExactMatchValues::Bools(BoolSet::TrueOnly)
        );

        // Empty set handling in both directions.
        let c_empty = match_any_str("k", &[]);
        let vals_empty =
            ExactMatchValues::Strings(IndexSet::with_hasher(FnvBuildHasher::default()));
        let mut empty_smaller = vec![
            (&c_a, vals_a.clone()),
            (&c_empty, vals_empty.clone()),
            (&c_empty, vals_empty.clone()),
        ];
        dedup_exact_match_group(&mut empty_smaller, DedupDirection::KeepSmaller);
        assert_eq!(empty_smaller.len(), 1);
        assert_eq!(empty_smaller[0].1, vals_empty);

        let mut empty_larger = vec![(&c_empty, vals_empty.clone()), (&c_a, vals_a.clone())];
        dedup_exact_match_group(&mut empty_larger, DedupDirection::KeepLarger);
        assert_eq!(empty_larger.len(), 1);
        assert_eq!(empty_larger[0].1, vals_a);

        // Many multi-value sets stay bounded while still deduplicating singletons.
        let mut bounded: Vec<(&Condition, ExactMatchValues)> = Vec::new();
        for i in 0..100i64 {
            bounded.push((
                &c_a,
                ExactMatchValues::Integers([i, i + 1_000].into_iter().collect()),
            ));
        }
        bounded.push((&c_a, ExactMatchValues::Integers(singleton_set(5_000))));
        bounded.push((&c_a, ExactMatchValues::Integers(singleton_set(5_000))));
        dedup_exact_match_group(&mut bounded, DedupDirection::KeepLarger);
        assert_eq!(bounded.len(), 101);

        // Dropped singleton-subsumed multi-value sets are compacted before pairwise dedup,
        // and equal surviving sets keep their first-seen condition without burning the budget.
        let c_x = match_str("k", "x");
        let vals_x = ExactMatchValues::Strings(singleton_set("x".to_string()));
        let dropped_conds: Vec<Condition> = (0..1_000)
            .map(|i| match_any_str("k", &["x", &format!("d{i}")]))
            .collect();
        let yz_conds: Vec<Condition> = (0..4_000)
            .map(|_| match_any_str("k", &["y", "z"]))
            .collect();
        let vals_yz =
            ExactMatchValues::Strings(["y", "z"].into_iter().map(str::to_string).collect());
        let mut compacted: Vec<(&Condition, ExactMatchValues)> = Vec::with_capacity(5_001);
        compacted.push((&c_x, vals_x.clone()));
        for (i, cond) in dropped_conds.iter().enumerate() {
            let vals =
                ExactMatchValues::Strings(["x".to_string(), format!("d{i}")].into_iter().collect());
            compacted.push((cond, vals));
        }
        for cond in &yz_conds {
            compacted.push((cond, vals_yz.clone()));
        }
        dedup_exact_match_group(&mut compacted, DedupDirection::KeepSmaller);
        assert_eq!(compacted.len(), 2);
        assert_eq!(compacted[0].1, vals_x);
        assert_eq!(compacted[1].1, vals_yz);
        assert!(std::ptr::eq(compacted[1].0, &yz_conds[0]));
    }

    #[test]
    fn combine_should_estimations_dedup_preserves_order_and_fallback() {
        let field_a = FieldCondition::new_match(
            JsonPath::new("a"),
            Match::new_value(ValueVariants::String("x".to_string())),
        );
        let field_b = FieldCondition::new_match(
            JsonPath::new("b"),
            Match::new_value(ValueVariants::String("y".to_string())),
        );
        let clause_a = PrimaryCondition::Condition(Box::new(field_a.clone()));
        let clause_b = PrimaryCondition::Condition(Box::new(field_b.clone()));
        let clause_vec = PrimaryCondition::HasVector("dense".to_string());
        let clause_ids = PrimaryCondition::Ids(ResolvedHasId {
            point_ids: MaybeArc::no_arc([ExtendedPointId::NumId(1)].into_iter().collect()),
            resolved_point_offsets: vec![1],
        });

        let estimations = vec![
            CardinalityEstimation::exact(10).with_primary_clause(clause_b.clone()),
            CardinalityEstimation::exact(20).with_primary_clause(clause_vec.clone()),
            CardinalityEstimation::exact(10).with_primary_clause(clause_b.clone()),
            CardinalityEstimation::exact(30).with_primary_clause(clause_ids.clone()),
            CardinalityEstimation::exact(20).with_primary_clause(clause_vec.clone()),
            CardinalityEstimation::exact(40).with_primary_clause(clause_a.clone()),
            CardinalityEstimation::exact(30).with_primary_clause(clause_ids.clone()),
            CardinalityEstimation::exact(40).with_primary_clause(clause_a.clone()),
        ];
        let combined = combine_should_estimations(estimations.clone(), 1_000);
        let conditions: Vec<&PrimaryCondition> = combined
            .primary_clauses
            .iter()
            .map(|c| &c.condition)
            .collect();
        assert_eq!(
            conditions,
            vec![&clause_b, &clause_vec, &clause_ids, &clause_a]
        );

        // If any branch lacks primary clauses, fall back to full scan (empty clauses).
        let mut with_unindexed = estimations;
        with_unindexed.push(CardinalityEstimation::exact(50));
        let combined = combine_should_estimations(with_unindexed, 1_000);
        assert!(combined.primary_clauses.is_empty());

        // Large distinct-field `should` deduplicates cleanly in O(N).
        let mut many = Vec::with_capacity(5_500);
        for i in 0..5_000 {
            let field = FieldCondition::new_match(
                JsonPath::new(&format!("f{i}")),
                Match::new_value(ValueVariants::Integer(i)),
            );
            let est = CardinalityEstimation::exact(1)
                .with_primary_clause(PrimaryCondition::Condition(Box::new(field)));
            if i % 10 == 0 {
                many.push(est.clone());
            }
            many.push(est);
        }
        let combined = combine_should_estimations(many, 10_000);
        assert_eq!(combined.primary_clauses.len(), 5_000);

        // Set-valued `Match::Any` and `Match::Except` deduplicate regardless of insertion order,
        // keeping the first clause's order and preserving the full-scan fallback.
        let any_12 = FieldCondition::new_match(
            JsonPath::new("k"),
            Match::new_any(AnyVariants::Integers([1, 2].into_iter().collect())),
        );
        let any_21 = FieldCondition::new_match(
            JsonPath::new("k"),
            Match::new_any(AnyVariants::Integers([2, 1].into_iter().collect())),
        );
        let except_34 = FieldCondition::new_match(
            JsonPath::new("m"),
            Match::new_except(AnyVariants::Integers([3, 4].into_iter().collect())),
        );
        let except_43 = FieldCondition::new_match(
            JsonPath::new("m"),
            Match::new_except(AnyVariants::Integers([4, 3].into_iter().collect())),
        );
        let reordered = vec![
            CardinalityEstimation::exact(10)
                .with_primary_clause(PrimaryCondition::Condition(Box::new(any_12))),
            CardinalityEstimation::exact(10)
                .with_primary_clause(PrimaryCondition::Condition(Box::new(any_21))),
            CardinalityEstimation::exact(20)
                .with_primary_clause(PrimaryCondition::Condition(Box::new(except_34))),
            CardinalityEstimation::exact(20)
                .with_primary_clause(PrimaryCondition::Condition(Box::new(except_43))),
        ];
        let combined = combine_should_estimations(reordered.clone(), 1_000);
        assert_eq!(combined.primary_clauses.len(), 2);
        match &combined.primary_clauses[0].condition {
            PrimaryCondition::Condition(field) => match &field.r#match {
                Some(Match::Any(MatchAny {
                    any: AnyVariants::Integers(set),
                })) => {
                    let vals: Vec<IntPayloadType> = set.iter().copied().collect();
                    assert_eq!(vals, vec![1, 2]);
                }
                other => panic!("expected Match::Any([1, 2]), got {other:?}"),
            },
            other => panic!("expected Condition primary clause, got {other:?}"),
        }
        match &combined.primary_clauses[1].condition {
            PrimaryCondition::Condition(field) => match &field.r#match {
                Some(Match::Except(MatchExcept {
                    except: AnyVariants::Integers(set),
                })) => {
                    let vals: Vec<IntPayloadType> = set.iter().copied().collect();
                    assert_eq!(vals, vec![3, 4]);
                }
                other => panic!("expected Match::Except([3, 4]), got {other:?}"),
            },
            other => panic!("expected Condition primary clause, got {other:?}"),
        }
        let mut reordered_with_unindexed = reordered;
        reordered_with_unindexed.push(CardinalityEstimation::exact(5));
        let combined = combine_should_estimations(reordered_with_unindexed, 1_000);
        assert!(combined.primary_clauses.is_empty());
    }
}
