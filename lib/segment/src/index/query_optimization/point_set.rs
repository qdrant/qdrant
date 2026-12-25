//! Point sets read from posting lists up front, so that checking a point is a bit test or
//! a binary search instead of a lookup in the field index.
//!
//! A set is either a dense bitset over all point offsets of the segment or a sorted list of
//! offsets. The bitset costs `total_points / 8` bytes to allocate and zero no matter how
//! few points it holds, so it only pays off when the set is large or checked many times.
//! [`PointSetBuilder`] reads a dense posting list straight into a bitset, without
//! collecting it first. [`PointSet::union_sets`] and [`PointSet::intersection_sets`] merge
//! the posting lists of one clause into a single set, reusing one of their bitsets.

use common::bitvec::BitVec;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select, default_check_batched};
use common::types::PointOffsetType;

use super::point_sink::PointSink;
use crate::common::operation_error::{OperationError, OperationResult};

/// Cost model constants, in nanoseconds, measured with a micro-benchmark of
/// `bitvec::BitVec<u64>` against a sorted `Vec<u32>` (dense bitset vs sorted list).
///
/// Zeroing one byte of a fresh bitset (memset, ~100 GB/s effective on 1.25 MB).
const ZERO_NS_PER_BYTE: f64 = 0.01;
/// Setting one bit of the bitset while reading a posting list.
const SET_BIT_NS: f64 = 0.6;
/// Testing one bit.
const TEST_BIT_NS: f64 = 0.7;
/// One step of a binary search in a sorted list.
const SEARCH_STEP_NS: f64 = 1.3;
/// Sorting cost per element and per `log2` of the list length.
const SORT_STEP_NS: f64 = 1.0;

/// What a [`PointSet`] is built for: the segment size and how often it will be checked.
#[derive(Debug, Clone, Copy)]
pub struct PointSetContext {
    /// Total number of point offsets in the segment, the length of a bitset.
    pub total_points: usize,
    /// How many points will be checked against the set.
    pub expected_checks: usize,
}

impl PointSetContext {
    /// A context for a set whose use is unknown: the representation is chosen by its
    /// density in the segment alone, as if it will never be checked point by point.
    pub fn by_density(total_points: usize) -> Self {
        Self {
            total_points,
            expected_checks: 0,
        }
    }

    /// Whether a posting list of about `expected_len` points is read into a bitset rather
    /// than a sorted list: only when the bitset is no larger than the list and cheaper
    /// for the expected checks.
    fn posting_prefers_bits(&self, expected_len: usize) -> bool {
        let list_bytes = expected_len.saturating_mul(size_of::<PointOffsetType>());
        let bits_bytes = self.total_points.div_ceil(8);
        list_bytes >= bits_bytes && self.prefer_bits(expected_len, false)
    }

    /// Whether a bitset is cheaper than a sorted list for a set of `len` points.
    /// `sorted` tells whether the points are already sorted, so the list needs no sort.
    fn prefer_bits(&self, len: usize, sorted: bool) -> bool {
        let len_f = len as f64;
        let checks = self.expected_checks as f64;
        let bits_cost = self.total_points as f64 / 8.0 * ZERO_NS_PER_BYTE
            + len_f * SET_BIT_NS
            + checks * TEST_BIT_NS;
        let log_len = (len_f + 1.0).log2();
        let sort_cost = if sorted {
            0.0
        } else {
            len_f * log_len * SORT_STEP_NS
        };
        let list_cost = sort_cost + checks * log_len * SEARCH_STEP_NS;
        bits_cost < list_cost
    }
}

#[derive(Debug)]
pub enum PointSet {
    /// One bit per point offset of the segment.
    Bits(BitVec),
    /// Sorted, deduplicated point offsets.
    Sorted(Vec<PointOffsetType>),
}

impl PointSet {
    pub fn contains(&self, point_id: PointOffsetType) -> bool {
        match self {
            PointSet::Bits(bits) => bits.get(point_id as usize).is_some_and(|bit| *bit),
            PointSet::Sorted(points) => points.binary_search(&point_id).is_ok(),
        }
    }

    /// Number of points in the set.
    pub fn len(&self) -> usize {
        match self {
            PointSet::Bits(bits) => bits.count_ones(),
            PointSet::Sorted(points) => points.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The points of the set, in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = PointOffsetType> + '_ {
        match self {
            PointSet::Bits(bits) => {
                itertools::Either::Left(bits.iter_ones().map(|point| point as PointOffsetType))
            }
            PointSet::Sorted(points) => itertools::Either::Right(points.iter().copied()),
        }
    }

    /// A set of `points`, in any order and possibly repeated, written straight into the
    /// representation `context` prefers for about `expected_len` points.
    pub fn from_points(
        points: impl IntoIterator<Item = PointOffsetType>,
        expected_len: usize,
        context: PointSetContext,
    ) -> Self {
        if context.prefer_bits(expected_len, false) {
            let mut bits = BitVec::repeat(false, context.total_points);
            for point in points {
                set_bit(&mut bits, point);
            }
            return PointSet::Bits(bits);
        }
        let mut points: Vec<PointOffsetType> = points.into_iter().collect();
        sort_unique(&mut points);
        PointSet::Sorted(points)
    }

    /// Points that match any of `sets`. Reuses one of the bitsets, if any, for the result.
    pub fn union_sets(sets: Vec<PointSet>, context: PointSetContext) -> Self {
        let (mut bitsets, lists) = split_sets(sets);
        let Some(mut bits) = bitsets.pop() else {
            return Self::union(lists, context);
        };
        for other in &bitsets {
            or_bits(&mut bits, other);
        }
        for point in lists.into_iter().flatten() {
            set_bit(&mut bits, point);
        }
        PointSet::Bits(bits)
    }

    /// Points that match every one of `sets`. Allocates at most one new bitset.
    pub fn intersection_sets(sets: Vec<PointSet>, context: PointSetContext) -> Self {
        let (bitsets, lists) = split_sets(sets);
        let mut bitsets = bitsets.into_iter();
        let mut result = if !lists.is_empty() {
            Self::intersection(lists, context)
        } else if let Some(first) = bitsets.next() {
            PointSet::Bits(first)
        } else {
            // See `intersection`: callers never build an intersection of nothing.
            return PointSet::Sorted(Vec::new());
        };
        for bits in bitsets {
            result = result.retain_in(&bits);
        }
        result
    }

    /// Points of `self` that are not in `other`. Keeps the representation of `self`: the
    /// result is never larger, so a list stays a list and a bitset is reused in place.
    pub fn difference(self, other: &PointSet) -> Self {
        if other.is_empty_fast() {
            return self;
        }
        match (self, other) {
            (PointSet::Bits(mut own), PointSet::Bits(other)) => {
                and_not_bits(&mut own, other);
                PointSet::Bits(own)
            }
            (PointSet::Bits(mut own), PointSet::Sorted(other)) => {
                for &point in other {
                    if let Some(mut bit) = own.get_mut(point as usize) {
                        *bit = false;
                    }
                }
                PointSet::Bits(own)
            }
            (PointSet::Sorted(mut points), other) => {
                points.retain(|&point| !other.contains(point));
                PointSet::Sorted(points)
            }
        }
    }

    /// Whether the set is known to be empty without counting a bitset.
    fn is_empty_fast(&self) -> bool {
        match self {
            PointSet::Bits(_) => false,
            PointSet::Sorted(points) => points.is_empty(),
        }
    }

    /// Keep only the points that are also in `bits`.
    fn retain_in(self, bits: &BitVec) -> Self {
        match self {
            PointSet::Bits(mut own) => {
                and_bits(&mut own, bits);
                PointSet::Bits(own)
            }
            PointSet::Sorted(mut points) => {
                points.retain(|&point| bits.get(point as usize).is_some_and(|bit| *bit));
                PointSet::Sorted(points)
            }
        }
    }

    /// Points that match any of `postings`.
    pub fn union(postings: Vec<Vec<PointOffsetType>>, context: PointSetContext) -> Self {
        let total_len: usize = postings.iter().map(Vec::len).sum();
        let all_sorted = postings.len() <= 1 && postings.iter().all(|p| p.is_sorted());
        if context.prefer_bits(total_len, all_sorted) {
            let mut bits = BitVec::repeat(false, context.total_points);
            for point in postings.into_iter().flatten() {
                set_bit(&mut bits, point);
            }
            return PointSet::Bits(bits);
        }
        let mut points = postings.concat();
        sort_unique(&mut points);
        PointSet::Sorted(points)
    }

    /// Points that match every one of `postings`. Allocates at most one bitset.
    pub fn intersection(mut postings: Vec<Vec<PointOffsetType>>, context: PointSetContext) -> Self {
        // Smallest first: every step only keeps points of the running result.
        postings.sort_by_key(Vec::len);
        let mut postings = postings.into_iter();
        let Some(first) = postings.next() else {
            // Empty intersection of no conditions would mean "all points"; callers never
            // build one, keep it well-defined anyway.
            return PointSet::Sorted(Vec::new());
        };
        let mut result = Self::union(vec![first], context);
        for posting in postings {
            result = result.intersect(posting, context);
        }
        result
    }

    fn intersect(self, posting: Vec<PointOffsetType>, context: PointSetContext) -> Self {
        match self {
            PointSet::Sorted(points) => {
                let mut posting = posting;
                if posting.len() > points.len().saturating_mul(8) {
                    // Much larger posting: probe it per point instead of sorting it.
                    sort_unique(&mut posting);
                    let kept = points
                        .into_iter()
                        .filter(|point| posting.binary_search(point).is_ok())
                        .collect();
                    return PointSet::Sorted(kept);
                }
                sort_unique(&mut posting);
                PointSet::Sorted(intersect_sorted(&points, &posting))
            }
            PointSet::Bits(mut bits) => {
                let mut kept: Vec<PointOffsetType> = posting
                    .into_iter()
                    .filter(|&point| bits.get(point as usize).is_some_and(|bit| *bit))
                    .collect();
                let sorted = kept.is_sorted();
                if context.prefer_bits(kept.len(), sorted) {
                    // Reuse the allocation: no new bitset for this condition.
                    bits.fill(false);
                    for point in kept {
                        set_bit(&mut bits, point);
                    }
                    PointSet::Bits(bits)
                } else {
                    sort_unique(&mut kept);
                    PointSet::Sorted(kept)
                }
            }
        }
    }
}

/// Builds the [`PointSet`] of a posting list of about `expected_len` points from the
/// points an index pushes into it, without collecting them first.
///
/// A bitset is filled straight from the pushed points when the merged set prefers one
/// and the bitset is no larger than the list would be. A dense posting then never holds
/// a list of 4 bytes per point, which `collect` grows by doubling: up to 12 bytes per
/// point while it reallocates. A sparse posting is collected into a sorted list, so a
/// clause with several of them holds small lists rather than one bitset each. Nothing
/// is allocated until the first point arrives.
#[derive(Debug)]
pub struct PointSetBuilder {
    context: PointSetContext,
    expected_len: usize,
    state: BuilderState,
}

#[derive(Debug)]
enum BuilderState {
    /// No point pushed yet.
    Empty,
    Bits(BitVec),
    /// Unsorted, possibly repeated points.
    List(Vec<PointOffsetType>),
}

impl PointSetBuilder {
    /// A builder for a posting list of about `expected_len` points.
    pub fn for_posting(expected_len: usize, context: PointSetContext) -> Self {
        Self {
            context,
            expected_len,
            state: BuilderState::Empty,
        }
    }

    /// The set of the pushed points.
    pub fn build(self) -> PointSet {
        match self.state {
            BuilderState::Empty => PointSet::Sorted(Vec::new()),
            BuilderState::Bits(bits) => PointSet::Bits(bits),
            BuilderState::List(mut points) => {
                sort_unique(&mut points);
                PointSet::Sorted(points)
            }
        }
    }

    fn start(&self) -> BuilderState {
        let Self {
            context,
            expected_len,
            state: _,
        } = *self;
        if context.posting_prefers_bits(expected_len) {
            BuilderState::Bits(BitVec::repeat(false, context.total_points))
        } else {
            // A list never needs more than one bitset worth of memory up front, even if
            // the estimation is far off.
            let max_reserved = context.total_points.div_ceil(8) / size_of::<PointOffsetType>();
            BuilderState::List(Vec::with_capacity(expected_len.min(max_reserved)))
        }
    }
}

impl PointSink for PointSetBuilder {
    fn push(&mut self, point: PointOffsetType) {
        if let BuilderState::Empty = self.state {
            self.state = self.start();
        }
        match &mut self.state {
            BuilderState::Bits(bits) => set_bit(bits, point),
            BuilderState::List(points) => points.push(point),
            BuilderState::Empty => unreachable!("started above"),
        }
    }

    fn extend_from_slice(&mut self, points: &[PointOffsetType]) {
        if points.is_empty() {
            return;
        }
        if let BuilderState::Empty = self.state {
            self.state = self.start();
        }
        match &mut self.state {
            BuilderState::Bits(bits) => {
                for &point in points {
                    set_bit(bits, point);
                }
            }
            BuilderState::List(list) => list.extend_from_slice(points),
            BuilderState::Empty => unreachable!("started above"),
        }
    }
}

/// Bitsets and sorted lists of `sets`, apart.
fn split_sets(sets: Vec<PointSet>) -> (Vec<BitVec>, Vec<Vec<PointOffsetType>>) {
    let mut bitsets = Vec::new();
    let mut lists = Vec::new();
    for set in sets {
        match set {
            PointSet::Bits(bits) => bitsets.push(bits),
            PointSet::Sorted(points) => lists.push(points),
        }
    }
    (bitsets, lists)
}

/// `bits |= other`, word by word. Both are sized for the same segment.
fn or_bits(bits: &mut BitVec, other: &BitVec) {
    debug_assert_eq!(bits.len(), other.len());
    for (word, other) in bits.as_raw_mut_slice().iter_mut().zip(other.as_raw_slice()) {
        *word |= *other;
    }
}

/// `bits &= other`, word by word. Both are sized for the same segment.
fn and_bits(bits: &mut BitVec, other: &BitVec) {
    debug_assert_eq!(bits.len(), other.len());
    for (word, other) in bits.as_raw_mut_slice().iter_mut().zip(other.as_raw_slice()) {
        *word &= *other;
    }
}

/// `bits &= !other`, word by word. Both are sized for the same segment.
fn and_not_bits(bits: &mut BitVec, other: &BitVec) {
    debug_assert_eq!(bits.len(), other.len());
    for (word, other) in bits.as_raw_mut_slice().iter_mut().zip(other.as_raw_slice()) {
        *word &= !*other;
    }
}

fn set_bit(bits: &mut BitVec, point: PointOffsetType) {
    // Ids beyond the segment's point count can't be candidates; ignore them.
    if let Some(mut bit) = bits.get_mut(point as usize) {
        *bit = true;
    }
}

fn sort_unique(points: &mut Vec<PointOffsetType>) {
    if !points.is_sorted() {
        points.sort_unstable();
    }
    points.dedup();
}

fn intersect_sorted(a: &[PointOffsetType], b: &[PointOffsetType]) -> Vec<PointOffsetType> {
    let mut result = Vec::with_capacity(a.len().min(b.len()));
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                result.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    result
}

impl ConditionChecker for PointSet {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        Ok(self.contains(point_id))
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        rest: Rest,
    ) -> OperationResult<usize> {
        default_check_batched(ids, select, rest, |id| self.check(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn context(total_points: usize, expected_checks: usize) -> PointSetContext {
        PointSetContext {
            total_points,
            expected_checks,
        }
    }

    fn from_posting(
        points: impl IntoIterator<Item = PointOffsetType>,
        expected_len: usize,
        context: PointSetContext,
    ) -> PointSet {
        let mut builder = PointSetBuilder::for_posting(expected_len, context);
        for point in points {
            builder.push(point);
        }
        builder.build()
    }

    fn members(set: &PointSet, total: u32) -> Vec<PointOffsetType> {
        (0..total + 5).filter(|&id| set.contains(id)).collect()
    }

    #[test]
    fn small_sets_are_sorted_lists_large_ones_bitsets() {
        // 10 points checked 10 times in a 10M segment: zeroing 1.25 MB isn't worth it.
        let set = PointSet::union(vec![(0..10).collect()], context(10_000_000, 10));
        assert!(matches!(set, PointSet::Sorted(_)));
        // 100k points checked 100k times in a 1M segment: bitset.
        let set = PointSet::union(vec![(0..100_000).collect()], context(1_000_000, 100_000));
        assert!(matches!(set, PointSet::Bits(_)));
    }

    #[test]
    fn union_and_intersection_match_set_semantics() {
        let a: Vec<PointOffsetType> = vec![9, 1, 3, 3, 42, 7];
        let b: Vec<PointOffsetType> = vec![3, 4, 7, 8];
        let c: Vec<PointOffsetType> = vec![7, 3, 100];
        for ctx in [context(50, 1), context(50, 1_000_000)] {
            let union = PointSet::union(vec![a.clone(), b.clone()], ctx);
            assert_eq!(members(&union, 50), vec![1, 3, 4, 7, 8, 9, 42]);
            let inter = PointSet::intersection(vec![a.clone(), b.clone(), c.clone()], ctx);
            assert_eq!(members(&inter, 50), vec![3, 7]);
            let inter = PointSet::intersection(vec![b.clone(), vec![]], ctx);
            assert_eq!(members(&inter, 50), Vec::<PointOffsetType>::new());
        }
    }

    #[test]
    fn intersection_with_a_bitset_reuses_it() {
        // First posting big enough for a bitset, intersection still large.
        let total = 4096;
        let ctx = context(total, 1_000_000);
        let a: Vec<PointOffsetType> = (0..total as u32).collect();
        let b: Vec<PointOffsetType> = (0..total as u32).filter(|x| x % 2 == 0).collect();
        let inter = PointSet::intersection(vec![a, b.clone()], ctx);
        assert!(matches!(inter, PointSet::Bits(_)));
        assert_eq!(members(&inter, total as u32), b);
    }

    #[test]
    fn builder_fills_a_bitset_only_when_it_is_no_larger_than_the_list() {
        let total = 64_000;
        let ctx = context(total, total);
        // 2000 points * 4 B = 8000 B = the bitset size: bitset.
        let dense = from_posting((0..2000).rev(), 2000, ctx);
        assert!(matches!(dense, PointSet::Bits(_)));
        assert_eq!(
            dense.iter().collect::<Vec<_>>(),
            (0..2000).collect::<Vec<_>>()
        );
        // 1000 points: a list is smaller than the bitset.
        let sparse = from_posting((0..1000).rev(), 1000, ctx);
        assert!(matches!(sparse, PointSet::Sorted(_)));
        assert_eq!(
            sparse.iter().collect::<Vec<_>>(),
            (0..1000).collect::<Vec<_>>()
        );
    }

    #[test]
    fn builder_takes_points_in_any_order_and_repeated() {
        let total = 64_000;
        let ctx = context(total, total);
        // Two "postings" pushed one after another, overlapping, chunk by chunk.
        let first: Vec<PointOffsetType> = (0..3000).collect();
        let second: Vec<PointOffsetType> = (2000..5000).collect();
        let expected: Vec<PointOffsetType> = (0..5000).collect();
        for expected_len in [100, 5000] {
            let mut builder = PointSetBuilder::for_posting(expected_len, ctx);
            for chunk in first.chunks(128).chain(second.chunks(128)) {
                builder.extend_from_slice(chunk);
            }
            builder.push(42);
            let set = builder.build();
            assert_eq!(set.iter().collect::<Vec<_>>(), expected);
            assert_eq!(set.len(), expected.len());
        }
        // Nothing pushed: an empty set, and nothing allocated for it.
        let empty = PointSetBuilder::for_posting(total, ctx).build();
        assert!(matches!(&empty, PointSet::Sorted(points) if points.capacity() == 0));
    }

    #[test]
    fn set_merges_match_set_semantics_for_mixed_representations() {
        let total = 50;
        let bits = |points: &[PointOffsetType]| {
            let mut bits = BitVec::repeat(false, total);
            for &point in points {
                set_bit(&mut bits, point);
            }
            PointSet::Bits(bits)
        };
        let sorted = |points: &[PointOffsetType]| PointSet::Sorted(points.to_vec());
        let a = [1, 3, 7, 9, 42];
        let b = [3, 4, 7, 8];
        let c = [3, 7, 49];
        for ctx in [context(total, 1), context(total, 1_000_000)] {
            for (x, y, z) in [
                (bits(&a), bits(&b), bits(&c)),
                (bits(&a), sorted(&b), bits(&c)),
                (sorted(&a), sorted(&b), bits(&c)),
                (sorted(&a), sorted(&b), sorted(&c)),
            ] {
                let union = PointSet::union_sets(vec![x, y], ctx);
                assert_eq!(members(&union, total as u32), vec![1, 3, 4, 7, 8, 9, 42]);
                let inter = PointSet::intersection_sets(vec![union, bits(&b), z], ctx);
                assert_eq!(members(&inter, total as u32), vec![3, 7]);
            }
        }
    }

    #[test]
    fn from_points_drops_order_and_repeats_in_both_representations() {
        let points: Vec<PointOffsetType> = vec![9, 1, 3, 3, 42, 7, 1];
        // Few points in a large segment: list. Checked many times: bitset.
        let list = PointSet::from_points(points.clone(), points.len(), context(10_000_000, 0));
        assert!(matches!(list, PointSet::Sorted(_)));
        let bits = PointSet::from_points(points, 7, context(50, 1_000_000));
        assert!(matches!(bits, PointSet::Bits(_)));
        for set in [list, bits] {
            assert_eq!(set.iter().collect::<Vec<_>>(), vec![1, 3, 7, 9, 42]);
            assert_eq!(set.len(), 5);
        }
    }
}
