//! Building blocks for group-by queries, shared between the full server implementation
//! (multi-request group filling in `collection`) and the single-request edge implementation,
//! so both interpret group keys and shape candidate queries identically.

pub mod aggregator;
mod driver;

use ahash::AHashMap;
use fnv::FnvBuildHasher;
use indexmap::IndexSet;
use segment::data_types::groups::GroupId;
use segment::json_path::JsonPath;
use segment::types::{
    AnyVariants, Condition, FieldCondition, Filter, Match, PointIdType, ScoredPoint,
    WithPayloadInterface,
};
use serde_json::Value;

pub use self::aggregator::GroupsAggregator;
pub use self::driver::{GroupByDriver, RequestBudget};
use crate::query::{ShardPrefetch, ShardQueryRequest};

#[derive(PartialEq, Debug)]
pub enum AggregatorError {
    BadKeyType,
    KeyNotFound,
}

/// A group of points that share the same value of the `group_by` field.
#[derive(Debug, Clone)]
pub struct Group {
    pub hits: Vec<ScoredPoint>,
    pub key: GroupId,
}

impl Group {
    pub fn hydrate_from(&mut self, map: &AHashMap<PointIdType, ScoredPoint>) {
        self.hits.iter_mut().for_each(|hit| {
            if let Some(point) = map.get(&hit.id) {
                hit.payload.clone_from(&point.payload);
                hit.vector.clone_from(&point.vector);
            }
        });
    }
}

/// Make `group_by` field selector work with as `with_payload`.
fn group_by_to_payload_selector(group_by: &JsonPath) -> WithPayloadInterface {
    WithPayloadInterface::Fields(vec![group_by.wildcard_indices()])
}

/// Merge an extra filter into an optional existing one.
fn merge_filter(target: &mut Option<Filter>, extra: Filter) {
    *target = Some(match target.take() {
        Some(filter) => filter.merge_owned(extra),
        None => extra,
    });
}

/// Rewrite a base scoring query into the query used to fetch group candidates: restrict it to
/// points that carry the `group_by` field, fetch `limit` candidates with only the `group_by`
/// payload, and scale nested prefetch limits by `group_size` so enough candidates survive
/// every rescoring stage.
fn shape_candidates_query(
    query: &mut ShardQueryRequest,
    group_by: &JsonPath,
    limit: usize,
    group_size: usize,
) {
    query.limit = limit;
    query.offset = 0;
    query
        .prefetches
        .iter_mut()
        .for_each(|prefetch| increase_limit_for_group(prefetch, group_size));

    let key_not_empty = Filter::new_must_not(Condition::IsEmpty(group_by.clone().into()));
    merge_filter(&mut query.filter, key_not_empty);

    query.with_payload = group_by_to_payload_selector(group_by);
}

fn increase_limit_for_group(shard_prefetch: &mut ShardPrefetch, group_size: usize) {
    shard_prefetch.limit = shard_prefetch.limit.saturating_mul(group_size);
    shard_prefetch.prefetches.iter_mut().for_each(|prefetch| {
        increase_limit_for_group(prefetch, group_size);
    });
}

/// Builds a condition that keeps points with at least one group key not in `values`,
/// so requests after the first skip groups that are already full.
///
/// `Match::Except` only matches values of its own type: `except` over integers
/// is false for a point whose key is a string, and the other way round. Group
/// keys can be integers or strings, so this is the union of
/// - one `except` per key type that has full groups, for points with a key
///   of that type outside the full groups (also when the point has several keys);
/// - "no key in a full group", for points whose keys are of a type with no full
///   groups.
///
/// Returns `None` if `values` holds no integer or string keys.
fn except_on(path: &JsonPath, values: &[Value]) -> Option<Condition> {
    let any_variants = values_to_any_variants(values);
    if any_variants.is_empty() {
        return None;
    }

    let in_full_groups = any_variants
        .iter()
        .map(|any_variants| {
            Condition::Field(FieldCondition::new_match(
                path.clone(),
                Match::new_any(any_variants.clone()),
            ))
        })
        .collect();

    let mut should: Vec<Condition> = any_variants
        .into_iter()
        .map(|any_variants| {
            Condition::Field(FieldCondition::new_match(
                path.clone(),
                Match::new_except(any_variants),
            ))
        })
        .collect();
    should.push(Condition::Filter(Filter {
        should: None,
        min_should: None,
        must: None,
        must_not: Some(in_full_groups),
    }));

    Some(Condition::Filter(Filter {
        should: Some(should),
        min_should: None,
        must: None,
        must_not: None,
    }))
}

/// Uses the set of values to create Match::Any's, if possible
fn match_on(path: &JsonPath, values: &[Value]) -> Vec<Condition> {
    values_to_any_variants(values)
        .into_iter()
        .map(|any_variants| {
            Condition::Field(FieldCondition::new_match(
                path.clone(),
                Match::new_any(any_variants),
            ))
        })
        .collect()
}

fn values_to_any_variants(values: &[Value]) -> Vec<AnyVariants> {
    let mut any_variants = Vec::new();

    // gather int values
    let ints: IndexSet<_, FnvBuildHasher> = values.iter().filter_map(|v| v.as_i64()).collect();

    if !ints.is_empty() {
        any_variants.push(AnyVariants::Integers(ints));
    }

    // gather string values
    let strs: IndexSet<_, FnvBuildHasher> = values
        .iter()
        .filter_map(|v| v.as_str().map(Into::into))
        .collect();

    if !strs.is_empty() {
        any_variants.push(AnyVariants::Strings(strs));
    }

    any_variants
}

#[cfg(test)]
mod tests {
    use segment::payload_storage::condition_checker::ValueChecker;
    use segment::payload_storage::query_checker::check_filter;
    use serde_json::json;

    use super::*;

    #[test]
    fn test_increase_limit_for_group_saturates() {
        let prefetch = |limit, prefetches| ShardPrefetch {
            prefetches,
            query: None,
            limit,
            params: None,
            filter: None,
            score_threshold: None,
        };
        let mut root = prefetch(usize::MAX / 2, vec![prefetch(10, vec![])]);

        increase_limit_for_group(&mut root, 3);

        assert_eq!(root.limit, usize::MAX);
        assert_eq!(root.prefetches[0].limit, 30);
    }

    /// Whether `payload` passes the filter built by [`except_on`], evaluated
    /// with the payload check (no index).
    fn passes(full_groups: &[Value], payload: Value) -> bool {
        let path: JsonPath = "g".parse().unwrap();
        let Some(condition) = except_on(&path, full_groups) else {
            return true;
        };
        let payload = json!({ "g": payload });
        let payload = payload.as_object().unwrap();
        let checker = |condition: &Condition| match condition {
            Condition::Field(field) => {
                let values = field.key.value_get(payload);
                if values.is_empty() {
                    field.check_empty()
                } else {
                    values.iter().any(|value| field.check(value))
                }
            }
            other @ (Condition::IsEmpty(_)
            | Condition::IsNull(_)
            | Condition::HasId(_)
            | Condition::HasVector(_)
            | Condition::Slice(_)
            | Condition::Nested(_)
            | Condition::Filter(_)
            | Condition::CustomIdChecker(_)
            | Condition::ResolvedPoints(_)) => panic!("unexpected condition {other:?}"),
        };
        check_filter(&checker, &Filter::new_must(condition))
    }

    #[test]
    fn except_on_single_type() {
        let full = [json!(1), json!(2)];
        assert!(!passes(&full, json!(1)));
        assert!(!passes(&full, json!([1, 2])));
        assert!(passes(&full, json!(3)));
        assert!(passes(&full, json!([1, 3])));

        let full = [json!("a")];
        assert!(!passes(&full, json!("a")));
        assert!(passes(&full, json!("b")));
        assert!(passes(&full, json!(["a", "b"])));
    }

    /// Keys of a type with no full group must not be excluded, now that
    /// `except` over one type never matches values of the other (#11750).
    #[test]
    fn except_on_mixed_types() {
        let full = [json!(1)];
        assert!(passes(&full, json!("a")));
        assert!(passes(&full, json!(2)));
        assert!(!passes(&full, json!(1)));

        let full = [json!("a")];
        assert!(passes(&full, json!(1)));
        assert!(!passes(&full, json!("a")));

        let full = [json!(1), json!("a")];
        assert!(!passes(&full, json!(1)));
        assert!(!passes(&full, json!("a")));
        assert!(!passes(&full, json!([1, "a"])));
        assert!(passes(&full, json!(2)));
        assert!(passes(&full, json!("b")));
        assert!(passes(&full, json!([1, "b"])));
        assert!(passes(&full, json!(["a", 2])));
    }

    #[test]
    fn except_on_no_keys() {
        assert!(except_on(&"g".parse().unwrap(), &[json!(true)]).is_none());
    }
}
