use common::bitvec::BitVec;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::iterator_ext::IteratorExt;
use common::types::PointOffsetType;
use itertools::Either;
use smallvec::SmallVec;

use super::clause_order::{ClauseOrder, Side};
use super::filter_bits::{Merge, merge};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::condition_checker::ConditionCheckerEnum;
use crate::index::field_index::CardinalityEstimation;

/// Ids checked per [`ConditionChecker::check_batched`] call when collecting matches.
/// Large enough for on-disk indexes to overlap the reads of one batch.
const CHECK_BATCH_SIZE: usize = 1024;

pub struct OptimizedFilter<'a> {
    /// At least one of those conditions should match, if not empty.
    should: Vec<ConditionCheckerEnum<'a>>,
    /// At least minimum amount of given conditions should match
    min_should: Vec<ConditionCheckerEnum<'a>>,
    min_should_count: usize,
    /// All conditions must match
    must: Vec<ConditionCheckerEnum<'a>>,
    /// All conditions must NOT match
    must_not: Vec<ConditionCheckerEnum<'a>>,
    /// Which side to check first, see [`Self::ordered_by_estimations`]. Without it, a
    /// check point by point does `should` first, and a batched check `must` first.
    order: Option<ClauseOrder>,
}

impl<'a> OptimizedFilter<'a> {
    pub fn new(
        should: Vec<ConditionCheckerEnum<'a>>,
        min_should: Vec<ConditionCheckerEnum<'a>>,
        min_should_count: usize,
        must: Vec<ConditionCheckerEnum<'a>>,
        must_not: Vec<ConditionCheckerEnum<'a>>,
    ) -> Self {
        OptimizedFilter {
            should,
            min_should,
            min_should_count,
            must,
            must_not,
            order: None,
        }
    }

    /// Check the side that rejects the most points for its cost first, `must` and
    /// `must_not` or `should` and `min_should`, given the estimated number of points out
    /// of `total` that pass each clause.
    pub fn ordered_by_estimations(
        mut self,
        should: &CardinalityEstimation,
        min_should: &CardinalityEstimation,
        must: &CardinalityEstimation,
        must_not: &CardinalityEstimation,
        total: usize,
    ) -> Self {
        let share =
            |estimation: &CardinalityEstimation| estimation.exp as f64 / total.max(1) as f64;
        let (min_should_conditions, min_should_passing) = match self.min_should_count {
            0 => (0, 1.0),
            _ => (self.min_should.len(), share(min_should)),
        };
        let must_side = Side {
            conditions: self.must.len() + self.must_not.len(),
            passing: share(must) * share(must_not),
        };
        let should_side = Side {
            conditions: self.should.len() + min_should_conditions,
            passing: share(should) * min_should_passing,
        };
        self.order = Some(ClauseOrder::by_rejection(must_side, should_side));
        self
    }

    /// A filter that matches a point iff the single given checker matches it.
    pub fn from_checker(checker: ConditionCheckerEnum<'a>) -> Self {
        Self::new(Vec::new(), Vec::new(), 0, vec![checker], Vec::new())
    }

    #[cfg(test)]
    pub(crate) fn must_not(&self) -> &[ConditionCheckerEnum<'a>] {
        &self.must_not
    }

    /// Whether any condition reads its values from a cold on-disk index.
    /// See [`ConditionCheckerEnum::reads_cold_index`].
    pub fn reads_cold_index(&self) -> bool {
        let OptimizedFilter {
            should,
            min_should,
            min_should_count: _,
            must,
            must_not,
            order: _,
        } = self;
        [should, min_should, must, must_not]
            .into_iter()
            .flatten()
            .any(ConditionCheckerEnum::reads_cold_index)
    }

    /// The `ids` that match this filter.
    ///
    /// When a condition reads a cold on-disk index, all matches are collected up
    /// front, checking [`CHECK_BATCH_SIZE`] ids per [`ConditionChecker::check_batched`]
    /// call so the index can prefetch each batch's reads. Within a batch, matches
    /// can come out in a different order than the input.
    ///
    /// Otherwise ids are checked lazily, one by one as they are pulled.
    ///
    /// `first` is how many matches the caller consumes at most: collecting stops
    /// once that many are found.
    pub fn into_matches<I>(
        self,
        ids: I,
        first: Option<usize>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + use<'a, I>>
    where
        I: Iterator<Item = PointOffsetType>,
    {
        if self.reads_cold_index() {
            Ok(Either::Left(self.collect_matches(ids, first)?.into_iter()))
        } else {
            Ok(Either::Right(
                ids.filter(move |&id| self.check_infallible(id)),
            ))
        }
    }

    fn collect_matches(
        &self,
        mut ids: impl Iterator<Item = PointOffsetType>,
        first: Option<usize>,
    ) -> OperationResult<Vec<PointOffsetType>> {
        let first = first.unwrap_or(usize::MAX);
        let mut matched = Vec::new();
        let mut batch = Vec::with_capacity(CHECK_BATCH_SIZE);
        while matched.len() < first {
            batch.clear();
            batch.extend(ids.by_ref().take(CHECK_BATCH_SIZE));
            if batch.is_empty() {
                break;
            }
            let matched_in_batch =
                self.check_batched(&mut batch, Select::Matches, Rest::Discard)?;
            matched.extend_from_slice(&batch[..matched_in_batch]);
        }
        matched.truncate(first);
        Ok(matched)
    }
}

impl ConditionChecker for OptimizedFilter<'_> {
    type Error = OperationError;

    fn check(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        Ok(match self.order.unwrap_or(ClauseOrder::ShouldFirst) {
            ClauseOrder::ShouldFirst => {
                self.check_should_side(point_id)? && self.check_must_side(point_id)?
            }
            ClauseOrder::MustFirst => {
                self.check_must_side(point_id)? && self.check_should_side(point_id)?
            }
        })
    }

    fn check_batched<K: CheckItem>(
        &self,
        ids: &mut [K],
        select: Select,
        rest: Rest,
    ) -> OperationResult<usize> {
        let OptimizedFilter {
            should,
            min_should,
            min_should_count,
            must,
            must_not,
            order,
        } = self;
        match select {
            Select::Matches => {
                // must ∩ must_not ∩ should ∩ min_should
                match order.unwrap_or(ClauseOrder::MustFirst) {
                    ClauseOrder::MustFirst => {
                        let n = self.select_must_side(ids, rest)?;
                        self.select_should_side(&mut ids[..n], rest)
                    }
                    ClauseOrder::ShouldFirst => {
                        let n = self.select_should_side(ids, rest)?;
                        self.select_must_side(&mut ids[..n], rest)
                    }
                }
            }
            Select::NonMatches => {
                // ¬must ∪ ¬must_not ∪ ¬should ∪ ¬min_should

                let min_should_rest = rest;
                let should_rest = min_should_rest.keep_if(*min_should_count > 0);
                let must_not_rest = should_rest.keep_if(!should.is_empty());
                let must_rest = must_not_rest.keep_if(!must_not.is_empty());

                let mut n = any_of(must, ids, Select::NonMatches, must_rest)?;
                n += any_of(must_not, &mut ids[n..], Select::Matches, must_not_rest)?;
                if !should.is_empty() {
                    n += all_of(should, &mut ids[n..], Select::NonMatches, should_rest)?;
                }
                let threshold = (min_should.len() + 1).saturating_sub(*min_should_count);
                n += at_least(
                    min_should,
                    &mut ids[n..],
                    threshold,
                    Select::NonMatches,
                    min_should_rest,
                )?;
                Ok(n)
            }
        }
    }
}

impl OptimizedFilter<'_> {
    /// The points that pass, a bit for each of `total_points`. `None` if some condition has to be
    /// checked point by point, or if the filter counts the conditions that a point matches.
    pub fn passing_bits(&self, total_points: usize) -> Option<BitVec> {
        let OptimizedFilter {
            should,
            min_should: _,
            min_should_count,
            must,
            must_not,
            order: _,
        } = self;
        if *min_should_count > 0 {
            return None;
        }
        // `should`: at least one matches, if not empty.
        let mut passing: Option<BitVec> = None;
        for condition in should {
            let bits = condition.passing_bits(total_points)?;
            match &mut passing {
                Some(passing) => merge(passing, &bits, Merge::Add),
                None => passing = Some(bits.into_owned()),
            }
        }
        // `must`: all match.
        for condition in must {
            let bits = condition.passing_bits(total_points)?;
            match &mut passing {
                Some(passing) => merge(passing, &bits, Merge::Keep),
                None => passing = Some(bits.into_owned()),
            }
        }
        // `must_not`: none match.
        let mut passing = passing.unwrap_or_else(|| BitVec::repeat(true, total_points));
        for condition in must_not {
            let bits = condition.passing_bits(total_points)?;
            merge(&mut passing, &bits, Merge::Remove);
        }
        Some(passing)
    }

    /// Whether `point_id` passes `should` and `min_should`.
    #[inline]
    fn check_should_side(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        let OptimizedFilter {
            should,
            min_should,
            min_should_count,
            must: _,
            must_not: _,
            order: _,
        } = self;

        // `should`: at least one matches, if not empty.
        if !should.is_empty()
            && !should
                .iter()
                .try_any(|condition| condition.check(point_id))?
        {
            return Ok(false);
        }

        // `min_should`: at least `min_count` match.
        let mut remaining = *min_should_count;
        let mut min_should_iter = min_should.iter();
        while remaining > 0 {
            let Some(condition) = min_should_iter.next() else {
                // Not enough conditions to match `min_count`
                return Ok(false);
            };
            if condition.check(point_id)? {
                remaining -= 1;
            }
        }

        Ok(true)
    }

    /// Whether `point_id` passes `must` and `must_not`.
    #[inline]
    fn check_must_side(&self, point_id: PointOffsetType) -> OperationResult<bool> {
        let OptimizedFilter {
            should: _,
            min_should: _,
            min_should_count: _,
            must,
            must_not,
            order: _,
        } = self;

        // `must`: all match.
        for condition in must {
            if !condition.check(point_id)? {
                return Ok(false);
            }
        }

        // `must_not`: none match.
        for condition in must_not {
            if condition.check(point_id)? {
                return Ok(false);
            }
        }

        Ok(true)
    }

    /// Move the ids passing `must` and `must_not` to the front, return their count.
    #[inline]
    fn select_must_side<K: CheckItem>(&self, ids: &mut [K], rest: Rest) -> OperationResult<usize> {
        let n = all_of(&self.must, ids, Select::Matches, rest)?;
        all_of(&self.must_not, &mut ids[..n], Select::NonMatches, rest)
    }

    /// Move the ids passing `should` and `min_should` to the front, return their count.
    #[inline]
    fn select_should_side<K: CheckItem>(
        &self,
        ids: &mut [K],
        rest: Rest,
    ) -> OperationResult<usize> {
        let mut n = ids.len();
        if !self.should.is_empty() {
            // Empty `should` means "no constraint", not an empty disjunction.
            n = any_of(&self.should, ids, Select::Matches, rest)?;
        }
        at_least(
            &self.min_should,
            &mut ids[..n],
            self.min_should_count,
            Select::Matches,
            rest,
        )
    }
}

/// Select ids that satisfy all of the conditions.
fn all_of<C: ConditionChecker, K: CheckItem>(
    conditions: &[C],
    ids: &mut [K],
    select: Select,
    rest: Rest,
) -> Result<usize, C::Error> {
    // Each step narrows the matching (left) zone.
    //
    // Input  │                                                                │
    //        └────────────────────────────────────────────────────────────────┘
    // Step A │ A                                                    │ ¬A      │
    //        └──────────────────────────────────────────────────────┴─────────┘
    // Step B │ A ∩ B                                       │ A ∩ ¬B │
    //        └─────────────────────────────────────────────┴────────┘
    // Step C │ A ∩ B ∩ C                      │ A ∩ B ∩ ¬C │
    //        └────────────────────────────────┴────────────┘
    // Step D │ A ∩ B ∩ C ∩ D │ A ∩ B ∩ C ∩ ¬D │
    //        └───────────────┴────────────────┘
    // Result │ A ∩ B ∩ C ∩ D │
    //        └───────────────┘
    let mut n = ids.len();
    for condition in conditions {
        n = condition.check_batched(&mut ids[..n], select, rest)?;
    }
    Ok(n)
}

/// Select ids that satisfy any of the conditions.
fn any_of<C: ConditionChecker, K: CheckItem>(
    conditions: &[C],
    ids: &mut [K],
    select: Select,
    rest: Rest,
) -> Result<usize, C::Error> {
    // Each step scans only the ids rejected by the previous step.
    //
    // Input  │                                                                │
    //        └────────────────────────────────────────────────────────────────┘
    // Step A │ A │ ¬A                                                         │
    //        └───┴────────────────────────────────────────────────────────────┘
    // Step B     │ ¬A ∩ B │ ¬A ∩ ¬B                                           │
    //            └────────┴───────────────────────────────────────────────────┘
    // Step C              │ ¬A ∩ ¬B ∩ C │ ¬A ∩ ¬B ∩ ¬C                        │
    //                     └─────────────┴─────────────────────────────────────┘
    // Step D                            │¬A ∩ ¬B ∩ ¬C ∩ D │ ¬A ∩ ¬B ∩ ¬C ∩ ¬D │
    //                                   └─────────────────┴───────────────────┘
    // Output │ A ∪ B ∪ C ∪ D                              │
    //        └────────────────────────────────────────────┘
    let mut n = 0;
    let last = conditions.len().wrapping_sub(1);
    for (i, condition) in conditions.iter().enumerate() {
        // Only the last conditions's rejects are final.
        let condition_rest = rest.keep_if(i != last);
        n += condition.check_batched(&mut ids[n..], select, condition_rest)?;
    }
    Ok(n)
}

/// Selects ids that satisfy at least `threshold` conditions.
fn at_least<C: ConditionChecker, K: CheckItem>(
    conditions: &[C],
    ids: &mut [K],
    threshold: usize,
    select: Select,
    rest: Rest,
) -> Result<usize, C::Error> {
    if threshold == 0 {
        return Ok(ids.len());
    }
    if threshold > conditions.len() {
        return Ok(0);
    }

    // Counting sort: ids are kept in blocks by descending number of satisfied
    // children; `ids[..counts[0]]` satisfy at least `threshold` of them,
    // `ids[counts[i - 1]..counts[i]]` satisfy exactly `threshold - i`.
    // A satisfied id moves to the front of its block, joining the block above.
    let m = ids.len();
    let mut counts = SmallVec::<[usize; 16]>::from_elem(0, threshold);
    let last = conditions.len() - 1;
    for (c, condition) in conditions.iter().enumerate() {
        // Only the last condition's rejects are final (see `any_of`).
        let child_rest = rest.keep_if(c != last);
        for i in 0..threshold {
            let start = counts[i];
            let end = if i + 1 < threshold { counts[i + 1] } else { m };
            counts[i] += condition.check_batched(&mut ids[start..end], select, child_rest)?;
        }
    }
    Ok(counts[0])
}

#[cfg(test)]
mod tests {
    use common::condition_checker::assert_congruence;
    use itertools::iproduct;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::index::condition_checker::{ConditionCheckerEnum, TestBitOfId};

    #[test]
    fn flat() {
        let mut rng = StdRng::seed_from_u64(1);
        for (should, min_should, must, must_not) in iproduct!(0..=3, 0..=3usize, 0..=3, 0..=3) {
            for min_should_count in 0..=min_should + 1 {
                let mut total = 0;
                let mut next = || {
                    total += 1;
                    ConditionCheckerEnum::TestBitOfId(TestBitOfId(total - 1))
                };
                let filter = OptimizedFilter::new(
                    (0..should).map(|_| next()).collect(),
                    (0..min_should).map(|_| next()).collect(),
                    min_should_count,
                    (0..must).map(|_| next()).collect(),
                    (0..must_not).map(|_| next()).collect(),
                );
                assert_congruence(&filter, 1 << total, &mut rng);

                // Either side first gives the same result.
                for order in [ClauseOrder::MustFirst, ClauseOrder::ShouldFirst] {
                    let mut total = 0;
                    let mut next = || {
                        total += 1;
                        ConditionCheckerEnum::TestBitOfId(TestBitOfId(total - 1))
                    };
                    let mut filter = OptimizedFilter::new(
                        (0..should).map(|_| next()).collect(),
                        (0..min_should).map(|_| next()).collect(),
                        min_should_count,
                        (0..must).map(|_| next()).collect(),
                        (0..must_not).map(|_| next()).collect(),
                    );
                    filter.order = Some(order);
                    assert_congruence(&filter, 1 << total, &mut rng);
                }
            }
        }
    }

    #[test]
    fn collect_matches_agrees_with_check() {
        let filter = OptimizedFilter::new(
            vec![
                ConditionCheckerEnum::TestBitOfId(TestBitOfId(0)),
                ConditionCheckerEnum::TestBitOfId(TestBitOfId(3)),
            ],
            Vec::new(),
            0,
            vec![ConditionCheckerEnum::TestBitOfId(TestBitOfId(1))],
            Vec::new(),
        );
        let ids = 0..(3 * CHECK_BATCH_SIZE as PointOffsetType + 17);
        let expected: Vec<_> = ids
            .clone()
            .filter(|&id| filter.check_infallible(id))
            .collect();
        let mut collected = filter.collect_matches(ids.clone(), None).unwrap();
        collected.sort_unstable();
        assert_eq!(collected, expected);

        let mut pulled = 0;
        let first = filter
            .collect_matches(ids.inspect(|_| pulled += 1), Some(5))
            .unwrap();
        assert_eq!(first.len(), 5);
        assert!(first.iter().all(|&id| filter.check_infallible(id)));
        assert_eq!(pulled, CHECK_BATCH_SIZE);
    }

    #[test]
    fn nested() {
        for seed in 0..20 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut bits = 0;
            let filter = generate(&mut rng, 3, &mut bits);
            assert_congruence(&filter, 1 << bits, &mut rng);
        }

        fn generate(rng: &mut StdRng, depth: usize, bits: &mut u32) -> OptimizedFilter<'static> {
            let mut gen_clause = || -> Vec<ConditionCheckerEnum<'static>> {
                (0..rng.random_range(0..=2))
                    .map(|_| {
                        if depth > 0 && rng.random_bool(0.4) {
                            return ConditionCheckerEnum::Filter(generate(rng, depth - 1, bits));
                        }
                        // Reuse bits once 8 are claimed: keeps the universe small, and
                        // repeated bits add correlated-leaf coverage.
                        let bit = match *bits < 8 {
                            true => {
                                *bits += 1;
                                *bits - 1
                            }
                            false => rng.random_range(0..8),
                        };
                        ConditionCheckerEnum::TestBitOfId(TestBitOfId(bit))
                    })
                    .collect()
            };

            let should = gen_clause();
            let min_should = gen_clause();
            let must = gen_clause();
            let must_not = gen_clause();

            let count = rng.random_range(0..=min_should.len() + 1);
            let mut filter = OptimizedFilter::new(should, min_should, count, must, must_not);
            // Either side first, or the fixed orders, give the same result.
            filter.order = [
                None,
                Some(ClauseOrder::MustFirst),
                Some(ClauseOrder::ShouldFirst),
            ][rng.random_range(0..3)];
            filter
        }
    }
}
