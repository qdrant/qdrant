use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::{hash, vec};

use common::math::is_close;
use common::types::ScoreType;
use itertools::Itertools;
use segment::data_types::facets::{FacetResponse, FacetValue, FacetValueHit};
use segment::data_types::groups::GroupId;
use segment::json_path::JsonPath;
use segment::types::{
    Payload, PayloadContainer as _, PayloadSelector, ScoredPoint, WithPayload, WithPayloadInterface,
};
use shard::query::ShardQueryRequest;
use shard::retrieve::record_internal::RecordInternal;
use tinyvec::TinyVec;

use crate::common::transpose_iterator::transposed_iter;
use crate::operations::types::CountResult;
use crate::operations::universal_query::shard_query::ShardQueryResponse;

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ResolveCondition {
    All,
    Majority,
}

impl ResolveCondition {
    fn resolution_count(&self, num_replicas: usize) -> usize {
        match self {
            Self::All => num_replicas,
            Self::Majority => num_replicas / 2 + 1,
        }
    }
}

pub trait Resolve: Default + Sized {
    fn resolve(responses: Vec<Self>, condition: ResolveCondition) -> Self;
}

impl Resolve for CountResult {
    fn resolve(records: Vec<Self>, condition: ResolveCondition) -> Self {
        match condition {
            ResolveCondition::All => Self {
                count: records
                    .iter()
                    .map(|result| result.count)
                    .min()
                    .unwrap_or_default(),
            },
            ResolveCondition::Majority => {
                let mut counts = records
                    .iter()
                    .map(|result| result.count)
                    .collect::<Vec<_>>();
                counts.sort_unstable();
                let middle = counts.len() / 2;
                Self {
                    count: counts.get(middle).copied().unwrap_or_default(),
                }
            }
        }
    }
}

impl Resolve for FacetResponse {
    /// Resolve the counts for each value using the CountResult implementation
    fn resolve(responses: Vec<Self>, condition: ResolveCondition) -> Self {
        let num_replicas = responses.len();
        let resolution_count = condition.resolution_count(num_replicas);

        // Example responses:
        // [
        //   {
        //     hits: [
        //       { value: "a", count: 20 },
        //       { value: "b": count: 15 }
        //     ]
        //   },
        //   {
        //     hits: [
        //       { value: "a", count: 21 },
        //       { value: "b": count: 13 }
        //     ]
        //   },
        // ]

        let resolved_counts: HashMap<_, _> = responses
            .into_iter()
            .flat_map(|FacetResponse { hits }| hits)
            // Collect all hits into a Hashmap of {value -> Vec<CountResult>}
            .fold(
                HashMap::new(),
                |mut map: HashMap<FacetValue, Vec<CountResult>>, hit| {
                    map.entry(hit.value)
                        .or_insert_with(|| Vec::with_capacity(num_replicas))
                        .push(CountResult { count: hit.count });
                    map
                },
            )
            .into_iter()
            // Filter out values that don't appear in enough replicas
            .filter(|(_, counts)| counts.len() >= resolution_count)
            // Resolve the counts with the CountResult implementation
            .map(|(value, counts)| {
                let count = CountResult::resolve(counts, condition).count;

                (value, count)
            })
            .collect();

        // Build the hits from the resolved counts, instead of merging the replicas' lists in
        // order: replicas may list hits in different orders (e.g. local exact facet is ordered by
        // value, while remote responses are ordered by count), so the merge could drop values.
        //
        // Sort like `FacetResponse::top_hits`: by count descending, then by value ascending.
        let resolved_hits = resolved_counts
            .into_iter()
            .map(|(value, count)| FacetValueHit { value, count })
            .sorted_unstable_by(|a, b| b.cmp(a))
            .collect();

        // resolved_hits for ResolveCondition::All:
        // [
        //  { value: "a", count: 20 },
        //  { value: "b", count: 13 }
        // ]

        FacetResponse {
            hits: resolved_hits,
        }
    }
}

impl Resolve for Vec<RecordInternal> {
    fn resolve(records: Vec<Self>, condition: ResolveCondition) -> Self {
        Resolver::resolve(records, |record| record.id, record_eq, condition)
    }
}

impl Resolve for Vec<Vec<ScoredPoint>> {
    fn resolve(batches: Vec<Self>, condition: ResolveCondition) -> Self {
        // batches: <replica_id, <batch_id, ScoredPoints>>
        // transpose to <batch_id, <replica_id, ScoredPoints>>

        let batches = transposed_iter(batches);

        batches
            .map(|points| Resolver::resolve(points, |point| point.id, scored_point_eq, condition))
            .collect()
    }
}

impl Resolve for Vec<ShardQueryResponse> {
    fn resolve(batches: Vec<Self>, condition: ResolveCondition) -> Self {
        // batches: <replica_id, <batch_id, ShardQueryResponse>>
        // transpose to <batch_id, <replica_id, ShardQueryResponse>>

        let batches = transposed_iter(batches);

        batches
            .into_iter()
            .map(|shard_responses| Resolve::resolve(shard_responses, condition))
            .collect()
    }
}

pub fn resolve_records(
    records: Vec<Vec<RecordInternal>>,
    condition: ResolveCondition,
    with_payload: &WithPayload,
) -> Vec<RecordInternal> {
    if let Some(key) = single_wildcard_group_key(with_payload) {
        Resolver::resolve(
            records,
            |record| record.id,
            |this, other| record_eq_group(this, other, key),
            condition,
        )
    } else {
        Resolve::resolve(records, condition)
    }
}

pub fn resolve_query_batches(
    batches: Vec<Vec<ShardQueryResponse>>,
    condition: ResolveCondition,
    requests: &[ShardQueryRequest],
) -> Vec<ShardQueryResponse> {
    transposed_iter(batches)
        .zip(requests)
        .map(|(shard_responses, request)| {
            let group_key = request
                .payload_from_index
                .then(|| single_wildcard_group_key_from_interface(&request.with_payload))
                .flatten();
            if let Some(key) = group_key {
                transposed_iter(shard_responses)
                    .map(|points| {
                        Resolver::resolve(
                            points,
                            |point| point.id,
                            |this, other| scored_point_eq_group(this, other, key),
                            condition,
                        )
                    })
                    .collect()
            } else {
                Resolve::resolve(shard_responses, condition)
            }
        })
        .collect()
}

fn single_wildcard_group_key(with_payload: &WithPayload) -> Option<&JsonPath> {
    if !with_payload.from_index {
        return None;
    }
    let Some(PayloadSelector::Include(include)) = &with_payload.payload_selector else {
        return None;
    };
    let [key] = include.include.as_slice() else {
        return None;
    };
    (*key == key.wildcard_indices()).then_some(key)
}

fn single_wildcard_group_key_from_interface(
    with_payload: &WithPayloadInterface,
) -> Option<&JsonPath> {
    let fields = match with_payload {
        WithPayloadInterface::Fields(fields) => fields.as_slice(),
        WithPayloadInterface::Selector(PayloadSelector::Include(include)) => {
            include.include.as_slice()
        }
        WithPayloadInterface::Bool(_) | WithPayloadInterface::Selector(_) => return None,
    };
    let [key] = fields else {
        return None;
    };
    (*key == key.wildcard_indices()).then_some(key)
}

fn record_eq(this: &RecordInternal, other: &RecordInternal) -> bool {
    this.id == other.id
        && this.order_value == other.order_value
        && this.vector == other.vector
        && payload_eq(&this.payload, &other.payload)
}

fn record_eq_group(this: &RecordInternal, other: &RecordInternal, key: &JsonPath) -> bool {
    this.id == other.id
        && this.order_value == other.order_value
        && this.vector == other.vector
        && payload_eq_group(&this.payload, &other.payload, key)
}

fn scored_point_eq(this: &ScoredPoint, other: &ScoredPoint) -> bool {
    this.id == other.id
        && score_eq(this.score, other.score)
        && this.order_value == other.order_value
        && this.vector == other.vector
        && payload_eq(&this.payload, &other.payload)
}

/// Whether two replicas computed the same score, up to rounding.
///
/// The last bits of a score depend on the order of the floating point operations, which differs
/// between CPU architectures and may differ between Qdrant versions.
fn score_eq(this: ScoreType, other: ScoreType) -> bool {
    // Infinite scores are equal, but not close
    this == other || is_close(f64::from(this), f64::from(other))
}

fn scored_point_eq_group(this: &ScoredPoint, other: &ScoredPoint, key: &JsonPath) -> bool {
    this.id == other.id
        && score_eq(this.score, other.score)
        && this.order_value == other.order_value
        && this.vector == other.vector
        && payload_eq_group(&this.payload, &other.payload, key)
}

fn payload_eq(this: &Option<Payload>, other: &Option<Payload>) -> bool {
    match (this, other) {
        (Some(payload), None) | (None, Some(payload)) => payload.is_empty(),
        (this, other) => this == other,
    }
}

fn group_keys_from_payload(key: &JsonPath, payload: &Payload) -> Option<HashSet<GroupId>> {
    let mut keys = HashSet::new();
    for raw_value in payload.get_value(key) {
        match raw_value {
            serde_json::Value::Array(arr) => {
                for item in arr {
                    keys.insert(GroupId::try_from(item).ok()?);
                }
            }
            other => {
                keys.insert(GroupId::try_from(other).ok()?);
            }
        }
    }
    (!keys.is_empty()).then_some(keys)
}

fn payload_eq_group(this: &Option<Payload>, other: &Option<Payload>, key: &JsonPath) -> bool {
    if payload_eq(this, other) {
        return true;
    }
    match (this, other) {
        (Some(a), Some(b)) => {
            matches!(
                (group_keys_from_payload(key, a), group_keys_from_payload(key, b)),
                (Some(ka), Some(kb)) if ka == kb
            )
        }
        _ => false,
    }
}

/// Expected number of replicas
const EXPECTED_REPLICAS: usize = 5;

type ResolverRecords<'a, Item> = TinyVec<[ResolverRecord<'a, Item>; EXPECTED_REPLICAS]>;

struct Resolver<'a, Item, Id, Ident, Cmp> {
    items: HashMap<Id, ResolverRecords<'a, Item>>,
    identify: Ident,
    compare: Cmp,
}

impl<'a, Item, Id, Ident, Cmp> Resolver<'a, Item, Id, Ident, Cmp>
where
    Id: Copy + Eq + hash::Hash,
    Ident: Fn(&Item) -> Id + Copy,
    Cmp: Fn(&Item, &Item) -> bool,
{
    pub fn resolve(
        items: Vec<Vec<Item>>,
        identify: Ident,
        compare: Cmp,
        condition: ResolveCondition,
    ) -> Vec<Item> {
        let resolution_count = condition.resolution_count(items.len());

        // Items:
        //  [
        //      [
        //          { id: 10, item: A, score: 0.9 },
        //          { id: 3, item: B, score: 0.8 },
        //          { id: 4, item: C, score: 0.7 }
        //      ],
        //      [
        //          { id: 10, item: A, score: 0.9 },
        //          { id: 3, item: B, score: 0.8 },
        //          { id: 4, item: C, score: 0.7 }
        //      ],
        //      [
        //          { id: 10, item: A, score: 0.9 },
        //          { id: 4, item: C, score: 0.7 },
        //          { id: 2, item: D, score: 0.6 }
        //      ]
        //  ]
        let mut resolver = Resolver::new(items.first().map_or(0, Vec::len), identify, compare);
        resolver.add_all(&items);

        // resolver items:
        // {
        //     10: [ { item: A, count: 3, coordinates: [(0, 0), (1, 0), (2, 0)] } ],
        //     3:  [ { item: B, count: 2, coordinates: [(0, 1), (1, 1)] } ],
        //     4:  [ { item: C, count: 3, coordinates: [(0, 2), (1, 2), (2, 1)] } ],
        //     2:  [ { item: D, count: 1, coordinates: [(2, 2)] } ]
        // }

        // For majority, we need resolution_count = 2

        // Select accepted items
        let resolved_records = resolver
            .items
            .into_values()
            .filter_map(|points| {
                points
                    .into_iter()
                    .find(|point| point.count >= resolution_count)
            })
            .collect_vec();

        // With majority, the first replica may miss items that enough other replicas agree on
        let first_has_all_resolved = resolved_records
            .iter()
            .all(|record| record.coordinates.iter().any(|&(row, _)| row == 0));

        // Select coordinates of accepted items, avoiding copying
        let resolved_coords: HashSet<_> = resolved_records
            .into_iter()
            .flat_map(|record| record.coordinates)
            .collect();

        // resolved coords:
        // [
        //     (0, 0), (1, 0), (2, 0),
        //     (0, 1), (1, 1),
        //     (0, 2), (1, 2), (2, 1)
        // ]

        // Shortcut if everything is consistent: return first items, avoiding filtering
        let all_items_len = items.iter().map(Vec::len).sum::<usize>();
        let is_consistent = first_has_all_resolved && resolved_coords.len() == all_items_len;

        if is_consistent {
            // Return the first replica result as everything is consistent
            return items.into_iter().next().unwrap_or_default();
        }

        // Items:
        //  [
        //      [
        //          { id: 3, item: B, score: 0.8 },
        //          { id: 4, item: C, score: 0.7 }
        //      ],
        //      [
        //          { id: 3, item: B, score: 0.8 },
        //          { id: 4, item: C, score: 0.7 }
        //      ],
        //      [
        //          { id: 4, item: C, score: 0.7 },
        //      ]
        //  ]
        let resolved_coords = Rc::new(resolved_coords);

        let resolved_rows = items
            .into_iter()
            .enumerate()
            .map(|(replica_id, replica_response)| {
                // replica_response:
                //  [
                //      { id: 10, item: A, score: 0.9 },
                //      { id: 4, item: C, score: 0.7 },
                //      { id: 2, item: D, score: 0.6 }
                //  ]

                let resolved_coords = resolved_coords.clone();
                replica_response
                    .into_iter()
                    .enumerate()
                    .filter_map(move |(index, item)| {
                        resolved_coords
                            .contains(&(replica_id, index))
                            .then_some(item)
                    })
                    .collect_vec()

                // Filtered items:
                //  [
                //      { id: 10, item: A, score: 0.9 },
                //      { id: 4, item: C, score: 0.7 },
                //  ]
            });

        MergeInOrder::new(resolved_rows, identify, resolution_count).collect_vec()
    }

    fn new(capacity: usize, identify: Ident, compare: Cmp) -> Self {
        Self {
            items: HashMap::with_capacity(capacity),
            identify,
            compare,
        }
    }

    fn add_all<I>(&mut self, items: I)
    where
        I: IntoIterator,
        I::Item: IntoIterator<Item = &'a Item>,
    {
        for (row, items) in items.into_iter().enumerate() {
            for (index, item) in items.into_iter().enumerate() {
                self.add((self.identify)(item), item, row, index);
            }
        }
    }

    fn add(&mut self, id: Id, item: &'a Item, row: RowId, index: ColumnId) {
        let points = self.items.entry(id).or_default();

        for point in points.iter_mut() {
            if (self.compare)(item, point.item.unwrap()) {
                point.count += 1;
                point.coordinates.push((row, index));
                return;
            }
        }

        points.push(ResolverRecord::new(item, row, index));
    }
}

type RowId = usize;
type ColumnId = usize;

#[derive(Debug, Clone)]
struct ResolverRecord<'a, T> {
    item: Option<&'a T>,
    /// Store all coordinates of equal items in `(row, index)` tuples
    coordinates: TinyVec<[(RowId, ColumnId); EXPECTED_REPLICAS]>,
    /// Keeps track of the amount of times we see this same item
    count: usize,
}

impl<T> Default for ResolverRecord<'_, T> {
    fn default() -> Self {
        Self {
            item: None,
            coordinates: Default::default(),
            count: 0,
        }
    }
}

impl<'a, T> ResolverRecord<'a, T> {
    fn new(item: &'a T, row: RowId, index: ColumnId) -> Self {
        let mut coordinates = TinyVec::new();
        coordinates.push((row, index));

        Self {
            item: Some(item),
            coordinates,
            count: 1,
        }
    }
}

/// Resolves multiple list of items by reading heads of all iterators on each step
/// and accepting the most common occurrence as the next resolved item.
///
/// [
///    [A, F, B, C],
///    [A, B, C],
///    [F, B, C],
/// ]
///
///   1   2   3   4
///  [A,  F,  B,  C]
///  [A,      B,  C]
///  [    F,  B,  C]
///
/// Rows may list items with nearly the same score in different orders. Each item is still returned
/// once.
struct MergeInOrder<Item, Id, Ident> {
    /// One iterator per set of results, which outputs items that comply with resolution count, in their original order
    resolved_iters: Vec<vec::IntoIter<Item>>,
    /// Closure which retrieves the item's ID
    ident: Ident,
    /// IDs of the items returned so far
    returned: HashSet<Id>,
    resolution_count: usize,
}

impl<Ident, Id, Item> MergeInOrder<Item, Id, Ident>
where
    Id: Copy + Eq + hash::Hash,
    Ident: Fn(&Item) -> Id,
{
    fn new(
        resolved_rows: impl Iterator<Item = Vec<Item>>,
        identify: Ident,
        resolution_count: usize,
    ) -> Self {
        Self {
            resolved_iters: resolved_rows.map(Vec::into_iter).collect(),
            ident: identify,
            returned: HashSet::new(),
            resolution_count,
        }
    }

    /// An iterator over all current heads of the resolved iterators
    fn peek_heads(&self) -> impl Iterator<Item = (RowId, Id)> + '_ {
        self.resolved_iters
            .iter()
            .enumerate()
            .filter_map(|(row, iter)| Some((row, (self.ident)(iter.as_slice().first()?))))
    }

    /// Advances each row to its first item that wasn't returned yet
    fn skip_returned(&mut self) {
        for iter in &mut self.resolved_iters {
            while let Some(item) = iter.as_slice().first()
                && self.returned.contains(&(self.ident)(item))
            {
                iter.next();
            }
        }
    }

    /// The row to take the next item from if the rows disagree on it, because they list some items
    /// in different orders.
    ///
    /// Such items are interchangeable, but the head of another row may be a worse item, if that row
    /// misses the better ones. So this skips a head that comes after another head in some row, and
    /// never before it. Any two items share a row, because each is in a majority of the rows.
    fn row_of_best_head(&self) -> Option<RowId> {
        let row_contains = |row: RowId, id: Id| {
            let items = self.resolved_iters[row].as_slice();
            items.iter().any(|item| (self.ident)(item) == id)
        };
        let is_behind = |(row, id), (other_row, other_id)| {
            id != other_id && row_contains(other_row, id) && !row_contains(row, other_id)
        };

        self.peek_heads()
            .find(|&head| !self.peek_heads().any(|other| is_behind(head, other)))
            .or_else(|| self.peek_heads().next())
            .map(|(row, _)| row)
    }

    /// Peeks each row, then maps IDs to the peeked rows in which each ID appears
    ///
    /// Example:
    ///
    /// ```text
    /// resolved_iters = [
    ///     <- (10, A) <- (4, B) <- (3, C)
    ///     <- (10, A) <- (4, B) <- (3, C)
    ///     <- (4, B) <- (3, C)
    /// ]
    /// ```
    ///
    /// output:
    /// ```text
    /// {
    ///     10: [0, 1],
    ///     4:  [2],
    /// }
    /// ```
    fn heads_map(&self) -> HashMap<Id, TinyVec<[RowId; EXPECTED_REPLICAS]>> {
        let capacity = self.resolved_iters.len();
        self.peek_heads()
            .fold(HashMap::with_capacity(capacity), |mut map, (row, id)| {
                let entry = map.entry(id).or_default();
                entry.push(row);
                map
            })
    }

    /// Advances the rows and returns the item in the first of them
    fn advance_rows(&mut self, row_ids: &[RowId]) -> Option<Item> {
        let mut merged_item = None;
        for row_id in row_ids {
            merged_item = self.resolved_iters[*row_id].next();
        }

        merged_item
    }
}

impl<Ident, Id, Item> Iterator for MergeInOrder<Item, Id, Ident>
where
    Id: Copy + Eq + hash::Hash,
    Ident: Fn(&Item) -> Id,
{
    type Item = Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.skip_returned();

        // Choose the item that appears the most times in the heads

        // heads_map: (id to source row_ids)
        // {
        //     10: [0, 1],
        //     4:  [2],
        // }
        let heads_map = self.heads_map();

        // Most frequent row IDs - Assume most frequent item is the one to be resolved next
        // [0, 1]
        let mut chosen_rows = heads_map.into_values().max_by_key(|kv| kv.len())?;

        if chosen_rows.len() < self.resolution_count {
            chosen_rows.clear();
            chosen_rows.push(self.row_of_best_head()?);
        }

        // Pull the item from the chosen rows (return only one of them)
        let item = self.advance_rows(&chosen_rows)?;
        self.returned.insert((self.ident)(&item));
        Some(item)
    }
}

#[cfg(test)]
mod test {
    use std::fmt;

    use super::*;

    #[rustfmt::skip]
    fn resolve_scored_points_batch_4_data() -> [Vec<ScoredPoint>; 3] {
        [
            vec![
                point(14, 0.0), point(17, 0.1), point(15, 0.1),
                point(13, 0.2), point(11, 0.2), point(12, 0.3),
                point(18, 0.3), point(16, 0.4), point(10, 0.5),
            ],
            vec![
                point(23, 0.0), point(21, 0.1), point(25, 0.2),
                point(22, 0.2), point(20, 0.3), point(24, 0.3),
            ],
            vec![
                point(30, 0.1), point(31, 0.1), point(32, 0.1),
                point(33, 0.2), point(34, 0.2), point(35, 0.3),
            ],
        ]
    }

    fn point(id: u64, score: ScoreType) -> ScoredPoint {
        ScoredPoint {
            id: id.into(),
            version: 1,
            score,
            payload: None,
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        }
    }

    #[rustfmt::skip]
    fn resolve_scored_points_batch_4_input() -> Vec<Vec<Vec<ScoredPoint>>> {
        let [batch1, batch2, batch3] = resolve_scored_points_batch_4_data();

        vec![
            vec![
                batch(&batch1, [remove(2), remove(3)]),
                batch(&batch2, [remove(0), remove(3)]),
                batch(&batch3, [remove(4), remove(5)]),
            ],

            vec![
                batch(&batch1, [remove(1), modify(3)]),
                batch(&batch2, [modify(0), remove(2)]),
                batch(&batch3, [remove(3), modify(5)]),
            ],

            vec![
                batch(&batch1, [remove(1), modify(4)]),
                batch(&batch2, [modify(3), remove(5)]),
                batch(&batch3, [remove(2), modify(5)]),
            ],

            vec![
                batch1,
                batch2,
                batch3,
            ],
        ]
    }

    fn batch<const N: usize>(batch: &[ScoredPoint], mut actions: [Action; N]) -> Vec<ScoredPoint> {
        let mut batch = batch.to_owned();

        actions.sort_unstable_by_key(|action| action.index());

        let mut removed = Vec::new();

        for action in actions {
            let offset = removed
                .iter()
                .filter(|&&removed| removed <= action.index())
                .count();

            match action {
                Action::Remove(index) => {
                    batch.remove(index - offset);
                    removed.push(index);
                }

                Action::Modify(index) => {
                    batch[index - offset].score += 1.0;
                }
            }
        }

        batch
    }

    #[derive(Copy, Clone, Debug)]
    enum Action {
        Remove(usize),
        Modify(usize),
    }

    impl Action {
        pub fn index(self) -> usize {
            match self {
                Self::Remove(index) => index,
                Self::Modify(index) => index,
            }
        }
    }

    fn remove(index: usize) -> Action {
        Action::Remove(index)
    }

    fn modify(index: usize) -> Action {
        Action::Modify(index)
    }

    #[test]
    fn resolve_scored_points_batch_4_all() {
        let [mut batch1, mut batch2, mut batch3] = resolve_scored_points_batch_4_data();

        batch1.remove(4);
        batch1.remove(3);
        batch1.remove(2);
        batch1.remove(1);

        batch2.remove(5);
        batch2.remove(3);
        batch2.remove(2);
        batch2.remove(0);

        batch3.remove(5);
        batch3.remove(4);
        batch3.remove(3);
        batch3.remove(2);

        test_resolve(
            resolve_scored_points_batch_4_input(),
            [batch1, batch2, batch3],
            ResolveCondition::All,
        );
    }

    #[test]
    fn resolve_scored_points_batch_4_majority() {
        let [mut batch1, mut batch2, mut batch3] = resolve_scored_points_batch_4_data();

        batch1.remove(3);
        batch1.remove(1);

        batch2.remove(3);
        batch2.remove(0);

        batch3.remove(5);

        test_resolve(
            resolve_scored_points_batch_4_input(),
            [batch1, batch2, batch3],
            ResolveCondition::Majority,
        );
    }

    fn data_simple() -> [i32; 9] {
        [1, 2, 3, 4, 5, 6, 7, 8, 9]
    }

    #[rustfmt::skip]
    fn input_2() -> [Vec<i32>; 2] {
        [
            vec![1, 2, 3,       6, 7,    9,     11, 12, 13],
            vec![      3, 4, 5, 6,    8,    10, 11,       ],
        ]
    }

    fn expected_2() -> [i32; 3] {
        [3, 6, 11]
    }

    #[rustfmt::skip]
    fn input_3() -> [Vec<i32>; 3] {
        [
            vec![1, 2,          6, 7, 8,       11,      13, 14, 15,       ],
            vec![   2, 3, 4,       7,    9, 10,         13, 14,     16,   ],
            vec![         4, 5, 6, 7,    9,    11, 12,      14,         17],
        ]
    }

    fn expected_3_all() -> [i32; 2] {
        [7, 14]
    }

    fn expected_3_majority() -> [i32; 8] {
        [2, 4, 6, 7, 9, 11, 13, 14]
    }

    #[rustfmt::skip]
    fn input_4() -> [Vec<i32>; 4] {
        [
            vec![1, 2, 3,                9,     11, 12, 13, 14,     16,         19,     21, 22,     24,     27,     29],
            vec![   2, 3, 4, 5, 6,                  12, 13,     15,     17,     19,         22,     24, 26, 27, 28,   ],
            vec![      3,    5, 6, 7, 8, 9,             13,     15, 16,     18,     20,     22,         26, 27, 28,   ],
            vec![               6,    8, 9, 10, 11, 12, 13,         16,     18, 19,     21,     23,     26, 27,     29],
        ]
    }

    fn expected_4_all() -> [i32; 2] {
        [13, 27]
    }

    fn expected_4_majority() -> [i32; 10] {
        [3, 6, 9, 12, 13, 16, 19, 22, 26, 27]
    }

    #[rustfmt::skip]
    fn input_5() -> [Vec<i32>; 3] {
        [
            vec![1, 2, 3, 4, 5, 6, 7],
            vec![               6, 7],
            vec![1, 2, 3, 4         ],
        ]
    }

    fn expected_5_majority() -> [i32; 6] {
        [1, 2, 3, 4, 6, 7]
    }

    fn expected_5_all() -> [i32; 0] {
        []
    }

    #[test]
    fn resolve_0_all() {
        resolve_0(ResolveCondition::All);
    }

    #[test]
    fn resolve_0_majority() {
        resolve_0(ResolveCondition::Majority);
    }

    fn resolve_0(condition: ResolveCondition) {
        test_resolve_simple(Vec::<Vec<i32>>::new(), Vec::new(), condition);
    }

    #[test]
    fn resolve_simple_all() {
        for replicas in 1..=5 {
            resolve_simple(replicas, ResolveCondition::All);
        }
    }

    #[test]
    fn resolve_simple_majority() {
        for replicas in 1..=5 {
            resolve_simple(replicas, ResolveCondition::All);
        }
    }

    fn resolve_simple(replicas: usize, condition: ResolveCondition) {
        let input: Vec<_> = (0..replicas).map(|_| data_simple()).collect();
        let expected = data_simple();

        test_resolve_simple(input, expected, condition)
    }

    #[test]
    fn resolve_2_all() {
        test_resolve_simple(input_2(), expected_2(), ResolveCondition::All);
    }

    #[test]
    fn resolve_2_majority() {
        test_resolve_simple(input_2(), expected_2(), ResolveCondition::Majority);
    }

    #[test]
    fn resolve_3_all() {
        test_resolve_simple(input_3(), expected_3_all(), ResolveCondition::All);
    }

    #[test]
    fn resolve_3_majority() {
        test_resolve_simple(input_3(), expected_3_majority(), ResolveCondition::Majority);
    }

    #[test]
    fn resolve_4_all() {
        test_resolve_simple(input_4(), expected_4_all(), ResolveCondition::All);
    }

    #[test]
    fn resolve_4_majority() {
        test_resolve_simple(input_4(), expected_4_majority(), ResolveCondition::Majority);
    }

    #[test]
    fn resolve_5_majority() {
        test_resolve_simple(input_5(), expected_5_majority(), ResolveCondition::Majority);
    }

    #[test]
    fn resolve_5_all() {
        test_resolve_simple(input_5(), expected_5_all(), ResolveCondition::All);
    }

    fn test_resolve<T, E>(input: Vec<T>, expected: E, condition: ResolveCondition)
    where
        T: Resolve + Clone + PartialEq<E> + fmt::Debug,
        E: fmt::Debug,
    {
        assert_eq!(T::resolve(input, condition), expected);
    }

    fn test_resolve_simple<I, E>(input: I, expected: E, condition: ResolveCondition)
    where
        I: IntoIterator,
        I::Item: IntoIterator<Item = i32>,
        E: IntoIterator<Item = i32>,
    {
        test_resolve(simple_input(input), simple_expected(expected), condition);
    }

    fn simple_input<I>(input: I) -> Vec<Vec<Val>>
    where
        I: IntoIterator,
        I::Item: IntoIterator<Item = i32>,
    {
        input
            .into_iter()
            .map(|items| items.into_iter().map(Val).collect())
            .collect()
    }

    fn simple_expected<E>(expected: E) -> Vec<Val>
    where
        E: IntoIterator<Item = i32>,
    {
        expected.into_iter().map(Val).collect()
    }

    #[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
    struct Val(i32);

    impl Resolve for Vec<Val> {
        fn resolve(values: Vec<Self>, condition: ResolveCondition) -> Self {
            Resolver::resolve(values, |val| val.0, PartialEq::eq, condition)
        }
    }

    fn resolve_scored_points(
        replicas: Vec<Vec<ScoredPoint>>,
        condition: ResolveCondition,
    ) -> Vec<ScoredPoint> {
        let replicas = replicas.into_iter().map(|points| vec![points]).collect();
        let mut batches = Vec::<Vec<ScoredPoint>>::resolve(replicas, condition);
        assert_eq!(batches.len(), 1);
        batches.remove(0)
    }

    #[test]
    fn resolve_scores_with_rounding_differences() {
        // The last point really differs between the replicas
        let replicas = vec![
            vec![point(1, 100.0), point(2, 0.5), point(3, 0.3)],
            vec![point(1, 100.00001), point(2, 0.500_000_1), point(3, 0.2999)],
        ];
        for condition in [ResolveCondition::All, ResolveCondition::Majority] {
            let resolved = resolve_scored_points(replicas.clone(), condition);
            let ids: Vec<_> = resolved.iter().map(|point| point.id).collect();
            assert_eq!(ids, [1.into(), 2.into()]);
        }

        let infinite = vec![vec![point(1, ScoreType::INFINITY)]; 2];
        let resolved = resolve_scored_points(infinite, ResolveCondition::All);
        assert_eq!(resolved.len(), 1);
    }

    /// Rounding may swap points with nearly the same score. Each of them must be returned once, and
    /// a worse point must not get ahead of them.
    #[test]
    fn resolve_scores_swapped_by_rounding() {
        const HIGH: ScoreType = 0.500_000_1;
        const LOW: ScoreType = 0.5;

        // Point 4 is on one replica only, otherwise the first response is returned without a merge
        let two_replicas = vec![
            vec![point(1, HIGH), point(2, LOW), point(3, 0.1), point(4, 0.0)],
            vec![point(2, HIGH), point(1, LOW), point(3, 0.1)],
        ];
        // One replica misses both swapped points, so its first point is a worse one
        let mut three_replicas = two_replicas.clone();
        three_replicas.push(vec![point(3, 0.1)]);

        // The merge used to depend on the order of a `HashMap`: repeat
        for _ in 0..100 {
            for (replicas, condition) in [
                (&two_replicas, ResolveCondition::All),
                (&three_replicas, ResolveCondition::Majority),
            ] {
                let resolved = resolve_scored_points(replicas.clone(), condition);
                let mut ids: Vec<_> = resolved.iter().map(|point| point.id).collect();
                assert_eq!(ids.len(), 3, "{ids:?}");
                ids[..2].sort_unstable();
                assert_eq!(ids, [1.into(), 2.into(), 3.into()]);
            }
        }
    }

    /// Every returned point is in a majority of the replicas, but one replica misses some of them.
    /// The result must not depend on which replica responds first.
    #[test]
    fn resolve_majority_with_incomplete_replica() {
        let full = vec![point(1, 0.9), point(2, 0.8), point(3, 0.7)];
        let missing_best = vec![point(2, 0.8), point(3, 0.7)];
        let missing_last = vec![point(1, 0.9), point(2, 0.8)];
        // Differs from `full` only by rounding
        let rounded = vec![point(1, 0.9), point(2, 0.8), point(3, 0.700_000_05)];

        for replicas in [
            [missing_best.clone(), full.clone(), full.clone()],
            [missing_last, full.clone(), full.clone()],
            [missing_best, full, rounded],
        ] {
            for order in replicas.into_iter().permutations(3) {
                let resolved = resolve_scored_points(order, ResolveCondition::Majority);
                let ids: Vec<_> = resolved.iter().map(|point| point.id).collect();
                assert_eq!(ids, [1.into(), 2.into(), 3.into()]);
            }
        }
    }

    fn facet_hit(value: &str, count: usize) -> FacetValueHit {
        FacetValueHit {
            value: FacetValue::Keyword(value.to_string()),
            count,
        }
    }

    /// Replicas may list the same hits in different orders: a local exact facet is ordered by
    /// value, while a remote response is ordered by count. Resolution must not depend on it.
    #[test]
    fn resolve_facet_response_differently_ordered_replicas() {
        // Ordered by value
        let by_value = FacetResponse {
            hits: vec![facet_hit("a", 1), facet_hit("b", 5), facet_hit("c", 3)],
        };
        // Ordered by count
        let by_count = FacetResponse {
            hits: vec![facet_hit("b", 6), facet_hit("c", 3), facet_hit("a", 1)],
        };
        // Ordered by count, with a value missing
        let partial = FacetResponse {
            hits: vec![facet_hit("b", 5), facet_hit("a", 2)],
        };

        let all = FacetResponse::resolve(
            vec![by_value.clone(), by_count.clone(), partial.clone()],
            ResolveCondition::All,
        );
        assert_eq!(all.hits, vec![facet_hit("b", 5), facet_hit("a", 1)]);

        let all = FacetResponse::resolve(
            vec![by_count.clone(), by_value.clone()],
            ResolveCondition::All,
        );
        assert_eq!(
            all.hits,
            vec![facet_hit("b", 5), facet_hit("c", 3), facet_hit("a", 1)],
        );

        for replicas in [
            vec![by_value.clone(), by_count.clone(), partial.clone()],
            vec![partial.clone(), by_count.clone(), by_value.clone()],
            vec![by_count.clone(), partial.clone(), by_value.clone()],
        ] {
            let majority = FacetResponse::resolve(replicas, ResolveCondition::Majority);
            assert_eq!(
                majority.hits,
                vec![facet_hit("b", 5), facet_hit("c", 3), facet_hit("a", 1)],
            );
        }

        // Equal counts are ordered by value ascending, like `FacetResponse::top_hits`
        let tied = FacetResponse::resolve(
            vec![
                FacetResponse {
                    hits: vec![facet_hit("x", 2), facet_hit("y", 2)],
                },
                FacetResponse {
                    hits: vec![facet_hit("y", 2), facet_hit("x", 2)],
                },
            ],
            ResolveCondition::All,
        );
        assert_eq!(tied.hits, vec![facet_hit("x", 2), facet_hit("y", 2)]);
    }

    #[test]
    fn resolve_group_payload_matches_indexed_and_unindexed_replicas() {
        let key = JsonPath::new("arr");
        let indexed_point = ScoredPoint {
            id: 1.into(),
            version: 0,
            score: 1.0,
            payload: Some(segment::payload_json! { "arr": ["a", "b"] }),
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        };
        let unindexed_point = ScoredPoint {
            id: 1.into(),
            version: 0,
            score: 1.0,
            payload: Some(segment::payload_json! { "arr": ["b", "a", "b"] }),
            vector: None,
            shard_key: None,
            order_value: None,
            location: None,
            prefetch: None,
        };
        let request = ShardQueryRequest {
            prefetches: Vec::new(),
            query: None,
            filter: None,
            score_threshold: None,
            limit: 10,
            offset: 0,
            params: None,
            with_vector: segment::types::WithVector::Bool(false),
            with_payload: WithPayloadInterface::Fields(vec![key.clone()]),
            with_prefetch_scores:
                segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
            payload_from_index: true,
        };
        let resolved = resolve_query_batches(
            vec![
                vec![vec![vec![indexed_point.clone()]]],
                vec![vec![vec![unindexed_point.clone()]]],
            ],
            ResolveCondition::All,
            &[request],
        );
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0][0].len(), 1);

        let indexed_rec = RecordInternal {
            id: 1.into(),
            payload: indexed_point.payload.clone(),
            vector: None,
            shard_key: None,
            order_value: None,
        };
        let unindexed_rec = RecordInternal {
            id: 1.into(),
            payload: unindexed_point.payload,
            vector: None,
            shard_key: None,
            order_value: None,
        };
        let with_payload = WithPayload {
            enable: true,
            payload_selector: Some(PayloadSelector::Include(
                segment::types::PayloadSelectorInclude::new(vec![key]),
            )),
            from_index: true,
        };
        let resolved_recs = resolve_records(
            vec![vec![indexed_rec], vec![unindexed_rec]],
            ResolveCondition::All,
            &with_payload,
        );
        assert_eq!(resolved_recs.len(), 1);
    }
}
