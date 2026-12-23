use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::collections::hash_map::Entry;

use ahash::{AHashMap, AHashSet};
use itertools::Itertools;
use segment::data_types::groups::GroupId;
use segment::json_path::JsonPath;
use segment::spaces::tools::{peek_top_largest_iterable, peek_top_smallest_iterable};
use segment::types::{ExtendedPointId, Order, PayloadContainer, PointIdType, ScoredPoint};
use serde_json::Value;

use super::{AggregatorError, Group};

/// Avoid excessive memory allocation and allocation failures when a client supplies a huge
/// `limit` (number of groups) or `group_size`. Mirrors `SearchResultAggregator` and
/// `FixedLengthPriorityQueue`. See issue #8406.
const LARGEST_REASONABLE_ALLOCATION_SIZE: usize = 1_048_576;

type Hits = AHashMap<PointIdType, ScoredPoint>;
pub struct GroupsAggregator {
    groups: AHashMap<GroupId, Hits>,
    max_group_size: usize,
    grouped_by: JsonPath,
    max_groups: usize,
    full_groups: AHashSet<GroupId>,
    group_best_scores: AHashMap<GroupId, ScoredPoint>,
    all_ids: AHashSet<ExtendedPointId>,
    order: Option<Order>,
}

impl GroupsAggregator {
    pub fn new(
        groups: usize,
        group_size: usize,
        grouped_by: JsonPath,
        order: Option<Order>,
    ) -> Self {
        // Cap the eagerly reserved capacity: `groups` and `group_size` come straight from the
        // client request and are otherwise unbounded, so reserving on the raw values can abort
        // the process (allocation failure) or trigger a capacity-overflow panic. `group_size`
        // is multiplied with `saturating_mul` to avoid the multiply itself wrapping.
        Self {
            groups: AHashMap::with_capacity(groups.min(LARGEST_REASONABLE_ALLOCATION_SIZE)),
            max_group_size: group_size,
            grouped_by,
            max_groups: groups,
            full_groups: AHashSet::with_capacity(groups.min(LARGEST_REASONABLE_ALLOCATION_SIZE)),
            group_best_scores: AHashMap::with_capacity(
                groups.min(LARGEST_REASONABLE_ALLOCATION_SIZE),
            ),
            all_ids: AHashSet::with_capacity(
                groups
                    .saturating_mul(group_size)
                    .min(LARGEST_REASONABLE_ALLOCATION_SIZE),
            ),
            order,
        }
    }

    /// Adds a point to the group that corresponds based on the group_by field, assumes that the point has the group_by field
    fn add_point(&mut self, point: &ScoredPoint) -> Result<(), AggregatorError> {
        // extract all values from the group_by field
        let payload_values: Vec<_> = point
            .payload
            .as_ref()
            .map(|p| {
                p.get_value(&self.grouped_by)
                    .into_iter()
                    .flat_map(|v| match v {
                        Value::Array(arr) => arr.iter().collect(),
                        Value::Null
                        | Value::Bool(_)
                        | Value::Number(_)
                        | Value::String(_)
                        | Value::Object(_) => vec![v],
                    })
                    .collect()
            })
            .ok_or(AggregatorError::KeyNotFound)?;

        let unique_group_keys: Vec<_> =
            itertools::process_results(payload_values.into_iter().map(GroupId::try_from), |iter| {
                iter.unique().collect()
            })
            .map_err(|_| AggregatorError::BadKeyType)?;

        for group_key in unique_group_keys {
            let group = self.groups.entry(group_key.clone()).or_insert_with(|| {
                AHashMap::with_capacity(self.max_group_size.min(LARGEST_REASONABLE_ALLOCATION_SIZE))
            });

            let entry = group.entry(point.id);

            // if the point is already in the group, check if it has newer version
            match entry {
                Entry::Occupied(mut o) => {
                    if o.get().version < point.version {
                        o.insert(point.clone());
                    }
                }
                Entry::Vacant(v) => {
                    v.insert(point.clone());
                    self.all_ids.insert(point.id);
                }
            }

            if group.len() == self.max_group_size {
                self.full_groups.insert(group_key.clone());
            }

            // Insert score if better than the group best score
            self.group_best_scores
                .entry(group_key.clone())
                .and_modify(|other_score| {
                    let ordering = match self.order {
                        Some(Order::LargeBetter) => point.cmp(other_score),
                        Some(Order::SmallBetter) => (*other_score).cmp(point),
                        None => Ordering::Equal, // No order can mean random sampling.
                    };
                    if ordering == Ordering::Greater {
                        *other_score = point.clone();
                    }
                })
                .or_insert_with(|| point.clone());
        }
        Ok(())
    }

    /// Adds multiple points to the group that they correspond to based on the group_by field, assumes that the points always have the grouped_by field, else it just ignores them
    pub fn add_points(&mut self, points: &[ScoredPoint]) {
        for point in points {
            match self.add_point(point) {
                Ok(()) | Err(AggregatorError::KeyNotFound | AggregatorError::BadKeyType) => {
                    // Ignore points without a usable group_by value, but remember that they were
                    // already fetched. Otherwise subsequent requests keep retrieving the same
                    // rejected points and can exhaust the request budget before reaching any
                    // valid group. See issue #11368.
                    self.all_ids.insert(point.id);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.groups.len()
    }

    /// Return `max_groups` number of keys of the groups with the best score
    fn best_group_keys(&self) -> Vec<GroupId> {
        let mut pairs: Vec<_> = self.group_best_scores.iter().collect();

        pairs.sort_unstable_by(|(_, score1), (_, score2)| match self.order {
            Some(Order::LargeBetter) => score2.cmp(score1),
            Some(Order::SmallBetter) => score1.cmp(score2),
            None => Ordering::Equal,
        });

        pairs
            .iter()
            .take(self.max_groups)
            .map(|(k, _)| (*k).clone())
            .collect()
    }

    /// Gets the keys of the groups that have less than the max group size
    pub fn keys_of_unfilled_best_groups(&self) -> Vec<Value> {
        let best_group_keys: AHashSet<_> = self.best_group_keys().into_iter().collect();
        best_group_keys
            .difference(&self.full_groups)
            .cloned()
            .map_into()
            .collect()
    }

    /// Gets the keys of the groups that have reached the max group size
    pub fn keys_of_filled_groups(&self) -> Vec<Value> {
        self.full_groups.iter().cloned().map_into().collect()
    }

    /// Gets the amount of best groups that have reached the max group size
    pub fn len_of_filled_best_groups(&self) -> usize {
        let best_group_keys: AHashSet<_> = self.best_group_keys().into_iter().collect();
        best_group_keys.intersection(&self.full_groups).count()
    }

    /// Gets the ids of the points that have already been processed, including the ones that
    /// could not be added to any group.
    pub fn ids(&self) -> &AHashSet<ExtendedPointId> {
        &self.all_ids
    }

    /// Returns the best groups sorted by their best hit. The hits are sorted too.
    pub fn distill(mut self) -> Vec<Group> {
        let best_groups = self.best_group_keys();
        let mut groups = Vec::with_capacity(best_groups.len());

        for group_key in best_groups {
            let mut group = self.groups.remove(&group_key).unwrap();
            let scored_points_iter = group.drain().map(|(_, hit)| hit);
            let hits = match self.order {
                Some(Order::LargeBetter) => {
                    peek_top_largest_iterable(scored_points_iter, self.max_group_size)
                }
                Some(Order::SmallBetter) => {
                    peek_top_smallest_iterable(scored_points_iter, self.max_group_size)
                }
                None => {
                    // No query order → the schema documents that the
                    // no-query path returns points ordered by their IDs
                    // (qdrant/qdrant#10371). The HashMap iteration order
                    // above is non-deterministic, so we have to retain
                    // only the smallest `max_group_size` IDs while
                    // draining (avoiding O(n) storage and O(n log n)
                    // sort when the tie pool is much larger than
                    // `group_size`) and then sort the retained points
                    // by ID for determinism.
                    //
                    // The max-heap pops the largest id when full, so
                    // the retained N are the smallest ids in the
                    // tie pool — same set the previous
                    // collect+sort+truncate produced, in O(n log k).
                    //
                    // `max_group_size` is client-controlled and not
                    // capped in `new()` (mirrors `limit` in
                    // `SearchResultAggregator`), so we cap the heap
                    // preallocation with `LARGEST_REASONABLE_ALLOCATION_SIZE`
                    // and use `saturating_add(1)` to avoid the
                    // `usize::MAX + 1` overflow path.
                    let heap_capacity = self
                        .max_group_size
                        .min(LARGEST_REASONABLE_ALLOCATION_SIZE)
                        .saturating_add(1);
                    let mut retained: BinaryHeap<(PointIdType, ScoredPoint)> =
                        BinaryHeap::with_capacity(heap_capacity);
                    for hit in scored_points_iter {
                        retained.push((hit.id, hit));
                        if retained.len() > self.max_group_size {
                            retained.pop();
                        }
                    }
                    let mut points: Vec<ScoredPoint> =
                        retained.into_iter().map(|(_, hit)| hit).collect();
                    points.sort_unstable_by_key(|p| p.id);
                    points
                }
            };
            groups.push(Group {
                hits,
                key: group_key,
            });
        }

        groups
    }
}

#[cfg(test)]
mod unit_tests {

    use common::types::ScoreType;
    use segment::payload_json;
    use serde_json::json;

    use super::*;

    fn point(idx: u64, score: ScoreType, payloads: Value) -> ScoredPoint {
        ScoredPoint {
            id: idx.into(),
            version: 0,
            score,
            payload: Some(payload_json! { "docId": payloads }),
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        }
    }

    fn empty_point(idx: u64, score: ScoreType) -> ScoredPoint {
        ScoredPoint {
            id: idx.into(),
            version: 0,
            score,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        }
    }

    #[test]
    fn test_group_with_multiple_payload_values() {
        let scored_points = vec![
            point(1, 0.99, json!(["a", "a"])),
            point(2, 0.85, json!(["a", "b"])),
            point(3, 0.75, json!("b")),
        ];

        let mut aggregator =
            GroupsAggregator::new(3, 2, "docId".parse().unwrap(), Some(Order::LargeBetter));
        for point in &scored_points {
            aggregator.add_point(point).unwrap();
        }

        let result = aggregator.distill();

        assert_eq!(result.len(), 2);

        assert_eq!(result[0].hits.len(), 2);
        assert_eq!(result[0].hits[0].id, 1.into());
        assert_eq!(result[0].hits[1].id, 2.into());

        assert_eq!(result[1].hits.len(), 2);
        assert_eq!(result[1].hits[0].id, 2.into());
        assert_eq!(result[1].hits[1].id, 3.into());
    }

    /// Regression for qdrant/qdrant#10371: with no query order (`order: None`),
    /// the no-query path documented as "returns points ordered by their IDs"
    /// must produce identical group members across repeated `distill()` calls
    /// even when the tie pool exceeds `group_size`. Without the sort, the
    /// HashMap iteration order is non-deterministic and `take(group_size)`
    /// picks an arbitrary subset on every call.
    #[test]
    fn test_no_query_order_is_deterministic_on_truncation() {
        // 8 points all in one group with payloads, with `group_size` (3) below
        // the tie pool (8), so the truncation step is the face of the bug.
        let scored_points: Vec<ScoredPoint> = (1..=8).map(|i| point(i, 0.5, json!("g"))).collect();

        // Run `distill` ten times against freshly-built aggregators; the
        // members of the (only) group must be identical across runs.
        let first_signature: Vec<u64> = {
            let mut aggregator = GroupsAggregator::new(1, 3, "docId".parse().unwrap(), None);
            for p in &scored_points {
                aggregator.add_point(p).unwrap();
            }
            let result = aggregator.distill();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].hits.len(), 3);
            result[0]
                .hits
                .iter()
                .map(|h| match h.id {
                    ExtendedPointId::NumId(n) => n,
                    _ => panic!("expected NumId"),
                })
                .collect()
        };

        for _ in 0..10 {
            let mut aggregator = GroupsAggregator::new(1, 3, "docId".parse().unwrap(), None);
            for p in &scored_points {
                aggregator.add_point(p).unwrap();
            }
            let result = aggregator.distill();
            assert_eq!(result.len(), 1);
            let signature: Vec<u64> = result[0]
                .hits
                .iter()
                .map(|h| match h.id {
                    ExtendedPointId::NumId(n) => n,
                    _ => panic!("expected NumId"),
                })
                .collect();
            assert_eq!(
                signature, first_signature,
                "group member selection must be deterministic"
            );
        }

        // The deterministic order must be ascending point IDs (matches the
        // schema doc: "returns points ordered by their IDs").
        let expected: Vec<u64> = vec![1, 2, 3];
        assert_eq!(first_signature, expected);
    }

    /// Regression for the bounded-selection perf in `distill`'s `order: None`
    /// arm. When the tie pool is much larger than `group_size`, the previous
    /// `collect() → sort → truncate` path was O(n) memory and O(n log n)
    /// sort. The bounded max-heap (BinaryHeap of `(id, hit)` capped at
    /// `group_size + 1`) drops the largest id on overflow, so the retained
    /// N are the smallest ids in the tie pool in O(n log k) time and O(k)
    /// memory.
    #[test]
    fn test_no_query_order_large_tie_pool_keeps_smallest_ids() {
        // 100k tie-pool points, max_group_size = 10. With the old
        // collect+sort+truncate, this would allocate 100k ScoredPoints
        // and sort them; the bounded selection keeps only 10.
        const POOL: u64 = 100_000;
        const GROUP_SIZE: usize = 10;
        let scored_points: Vec<ScoredPoint> =
            (1..=POOL).map(|i| point(i, 0.5, json!("g"))).collect();

        // Build the aggregator once, then call distill() multiple times
        // to also re-verify determinism at scale.
        let first_signature: Vec<u64> = {
            let mut aggregator =
                GroupsAggregator::new(1, GROUP_SIZE, "docId".parse().unwrap(), None);
            for p in &scored_points {
                aggregator.add_point(p).unwrap();
            }
            let result = aggregator.distill();
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].hits.len(), GROUP_SIZE);
            result[0]
                .hits
                .iter()
                .map(|h| match h.id {
                    ExtendedPointId::NumId(n) => n,
                    _ => panic!("expected NumId"),
                })
                .collect()
        };

        // The retained ids must be the smallest N in the pool, in
        // ascending order — same set the previous collect+sort+truncate
        // produced, in O(n log k) instead of O(n log n).
        let expected: Vec<u64> = (1..=GROUP_SIZE as u64).collect();
        assert_eq!(first_signature, expected);

        // Determinism at scale: rebuild the aggregator 5 times, same
        // outcome each time.
        for _ in 0..5 {
            let mut aggregator =
                GroupsAggregator::new(1, GROUP_SIZE, "docId".parse().unwrap(), None);
            for p in &scored_points {
                aggregator.add_point(p).unwrap();
            }
            let result = aggregator.distill();
            let signature: Vec<u64> = result[0]
                .hits
                .iter()
                .map(|h| match h.id {
                    ExtendedPointId::NumId(n) => n,
                    _ => panic!("expected NumId"),
                })
                .collect();
            assert_eq!(signature, expected);
        }
    }

    struct Case {
        point: ScoredPoint,
        key: Value,
        group_size: usize,
        groups_count: usize,
        expected_result: Result<(), AggregatorError>,
    }

    impl Case {
        fn new(
            key: Value,
            group_size: usize,
            groups_count: usize,
            expected_result: Result<(), AggregatorError>,
            point: ScoredPoint,
        ) -> Self {
            Self {
                point,
                key,
                group_size,
                groups_count,
                expected_result,
            }
        }
    }

    #[test]
    fn it_adds_single_points() {
        let mut aggregator =
            GroupsAggregator::new(4, 3, "docId".parse().unwrap(), Some(Order::LargeBetter));

        // cases
        #[rustfmt::skip]
        [
            Case::new(json!("a"), 1, 1, Ok(()), point(1, 0.99, json!("a"))),
            Case::new(json!("a"), 1, 1, Ok(()), point(1, 0.97, json!("a"))), // should not add it because it already has a point with the same id
            Case::new(json!("a"), 2, 2, Ok(()), point(2, 0.81, json!(["a", "b"]))), // to both groups
            Case::new(json!("b"), 2, 2, Ok(()), point(3, 0.84, json!("b"))), // check that `b` of size 2
            Case::new(json!("a"), 3, 2, Ok(()), point(4, 0.9, json!("a"))), // grow beyond the max groups, as we sort later
            Case::new(json!(3), 1, 3, Ok(()), point(5, 0.4, json!(3))),     // check that `3` of size 2
            Case::new(json!("d"), 1, 4, Ok(()), point(6, 0.3, json!("d"))),
            Case::new(json!("a"), 4, 4, Ok(()), point(100, 0.31, json!("a"))), // small score 'a'
            Case::new(json!("a"), 5, 4, Ok(()), point(101, 0.32, json!("a"))), // small score 'a'
            Case::new(json!("a"), 6, 4, Ok(()), point(102, 0.33, json!("a"))), // small score 'a'
            Case::new(json!("a"), 7, 4, Ok(()), point(103, 0.34, json!("a"))), // small score 'a'
            Case::new(json!("a"), 8, 4, Ok(()), point(104, 0.35, json!("a"))), // small score 'a'
            Case::new(json!("a"), 9, 4, Ok(()), point(105, 0.36, json!("a"))), // small score 'a'
            Case::new(json!("b"), 3, 4, Ok(()), point(7, 1.0, json!("b"))),
            Case::new(json!("false"), 0, 4, Err(AggregatorError::BadKeyType), point(8, 1.0, json!(false))),
            Case::new(json!("none"), 0, 4, Err(AggregatorError::KeyNotFound), empty_point(9, 1.0)),
            Case::new(json!(3), 2, 4, Ok(()), point(10, 0.6, json!(3))),
            Case::new(json!(3), 3, 4, Ok(()), point(11, 0.1, json!(3))),
        ]
        .into_iter()
        .enumerate()
        .for_each(|(case_idx, case)| {
            let result = aggregator.add_point(&case.point);

            assert_eq!(result, case.expected_result, "case {case_idx}");

            assert_eq!(aggregator.len(), case.groups_count, "case {case_idx}");

            let key = &GroupId::try_from(&case.key).unwrap();
            if case.group_size > 0 {
                assert_eq!(
                    aggregator.groups.get(key).unwrap().len(),
                    case.group_size,
                    "case {case_idx}"
                );
            } else {
                assert!(!aggregator.groups.contains_key(key), "case {case_idx}");
            }
        });

        // assert final groups
        assert_eq!(aggregator.full_groups.len(), 3);

        assert_eq!(aggregator.keys_of_unfilled_best_groups(), vec![json!("d")]);

        assert_eq!(aggregator.len_of_filled_best_groups(), 3);

        let groups = aggregator.distill();

        #[rustfmt::skip]
        let expected_groups = vec![
            (
                GroupId::from("b"),
                vec![
                    empty_point(7, 1.0),
                    empty_point(3, 0.84),
                    empty_point(2, 0.81),
                ],
            ),
            (
                GroupId::from("a"),
                vec![
                    empty_point(1, 0.99),
                    empty_point(4, 0.9),
                    empty_point(2, 0.81)
                ],
            ),
            (
                GroupId::try_from(&json!(3)).unwrap(),
                vec![
                    empty_point(10, 0.6),
                    empty_point(5, 0.4),
                    empty_point(11, 0.1),
                ],
            ),
            (
                GroupId::from("d"),
                vec![
                    empty_point(6, 0.3),
                ],
            ),
        ];

        for ((expected_key, expected_group_points), group) in
            expected_groups.into_iter().zip(groups)
        {
            assert_eq!(expected_key, group.key);
            let expected_id_score: Vec<_> = expected_group_points
                .into_iter()
                .map(|x| (x.id, x.score))
                .collect();
            let group_id_score: Vec<_> = group.hits.into_iter().map(|x| (x.id, x.score)).collect();
            assert_eq!(expected_id_score, group_id_score);
        }
    }

    #[test]
    fn test_aggregate_less_groups() {
        let mut aggregator =
            GroupsAggregator::new(3, 2, "docId".parse().unwrap(), Some(Order::LargeBetter));

        // cases
        [
            point(1, 0.99, json!("a")),
            point(1, 0.97, json!("a")), // should not add it because it already has a point with the same id
            point(2, 0.81, json!(["a", "b"])), // to both groups
            point(3, 0.84, json!("b")), // check that `b` of size 2
            point(4, 0.9, json!("a")),  // grow beyond the max groups, as we sort later
            point(5, 0.4, json!(3)),    // check that `3` of size 2
            point(6, 0.3, json!("d")),
            point(100, 0.31, json!("a")), // small score 'a'
            point(101, 0.32, json!("a")), // small score 'a'
            point(102, 0.33, json!("a")), // small score 'a'
            point(103, 0.34, json!("a")), // small score 'a'
            point(104, 0.35, json!("a")), // small score 'a'
            point(105, 0.36, json!("a")), // small score 'a'
            point(7, 1.0, json!("b")),
            point(10, 0.6, json!(3)),
            point(11, 0.1, json!(3)),
        ]
        .iter()
        .for_each(|point| {
            aggregator.add_point(point).unwrap();
        });

        let groups = aggregator.distill();

        #[rustfmt::skip]
        let expected_groups = vec![
            (
                GroupId::from("b"),
                vec![
                    empty_point(7, 1.0),
                    empty_point(3, 0.84),
                ],
            ),
            (
                GroupId::from("a"),
                vec![
                    empty_point(1, 0.99),
                    empty_point(4, 0.9),
                ],
            ),
            (
                GroupId::try_from(&json!(3)).unwrap(),
                vec![
                    empty_point(10, 0.6),
                    empty_point(5, 0.4),
                ],
            ),
        ];
        for ((key, expected_group_points), group) in expected_groups.into_iter().zip(groups) {
            assert_eq!(key, group.key);
            let expected_id_score: Vec<_> = expected_group_points
                .into_iter()
                .map(|x| (x.id, x.score))
                .collect();
            let group_id_score: Vec<_> = group.hits.into_iter().map(|x| (x.id, x.score)).collect();
            assert_eq!(expected_id_score, group_id_score);
        }
    }

    /// Regression test for issue #8406: a client-supplied huge `limit` (number of groups) and
    /// `group_size` must not abort the process or panic through an oversized `with_capacity`
    /// reservation, both when constructing the aggregator and when the first point creates a
    /// per-group map.
    #[test]
    fn test_large_groups_and_group_size_do_not_panic() {
        let mut aggregator = GroupsAggregator::new(
            usize::MAX,
            usize::MAX,
            "docId".parse().unwrap(),
            Some(Order::LargeBetter),
        );

        // Also exercise the per-group allocation path in `add_point`.
        aggregator.add_point(&point(1, 0.5, json!("a"))).unwrap();
    }
}
