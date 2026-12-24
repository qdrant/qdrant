//! A whole filter as one bitset, when all of it is answered from sets of points in RAM.
//!
//! Checking a point against such a filter goes through its clauses and conditions. A consumer that
//! checks a good part of all points saves that by merging the sets first, a word at a time.

use std::borrow::Cow;

use common::bitvec::BitVec;
use common::types::PointOffsetType;

use super::point_set::PointSet;

/// The points that pass a condition or a filter, a bit for each point offset of the segment.
pub type PassingBits<'a> = Cow<'a, BitVec>;

impl PointSet {
    /// A bit for each of `total_points`. `None` if the set was made for another number of them.
    pub fn as_bits(&self, total_points: usize) -> Option<PassingBits<'_>> {
        match self {
            PointSet::Bits(bits) => (bits.len() == total_points).then_some(Cow::Borrowed(bits)),
            PointSet::Sorted(points) => {
                let mut bits = BitVec::repeat(false, total_points);
                for &point in points {
                    set_bit(&mut bits, point);
                }
                Some(Cow::Owned(bits))
            }
        }
    }
}

/// What a clause does with the points of a condition.
#[derive(Debug, Clone, Copy)]
pub enum Merge {
    Keep,
    Remove,
    Add,
}

/// Merges `other` into `bits`. Both are of the same length.
pub fn merge(bits: &mut BitVec, other: &BitVec, how: Merge) {
    debug_assert_eq!(bits.len(), other.len());
    let words = bits.as_raw_mut_slice().iter_mut().zip(other.as_raw_slice());
    match how {
        Merge::Keep => words.for_each(|(word, other)| *word &= other),
        Merge::Remove => words.for_each(|(word, other)| *word &= !other),
        Merge::Add => words.for_each(|(word, other)| *word |= other),
    }
}

fn set_bit(bits: &mut BitVec, point: PointOffsetType) {
    if (point as usize) < bits.len() {
        bits.set(point as usize, true);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use common::condition_checker::{ConditionChecker as _, ConstantConditionChecker};
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};

    use super::*;
    use crate::index::condition_checker::ConditionCheckerEnum;
    use crate::index::query_optimization::optimized_filter::OptimizedFilter;
    use crate::index::query_optimization::point_set::PointSetContext;

    const POINTS: usize = 1_000;

    /// A few conditions, each a set of points of either form, a constant, or a filter.
    fn conditions(rng: &mut StdRng, depth: usize) -> Vec<ConditionCheckerEnum<'static>> {
        (0..rng.random_range(0..3))
            .map(|_| match rng.random_range(0..5) {
                0 if depth > 0 => ConditionCheckerEnum::Filter(filter(rng, depth - 1)),
                1 => ConditionCheckerEnum::Constant(ConstantConditionChecker::new(rng.random())),
                2 => {
                    let points: Vec<_> = (0..POINTS as u32).filter(|_| rng.random()).collect();
                    ConditionCheckerEnum::Points(Arc::new(PointSet::Sorted(points)))
                }
                _ => {
                    let bits = (0..POINTS).map(|_| rng.random_bool(0.7)).collect();
                    ConditionCheckerEnum::Points(Arc::new(PointSet::Bits(bits)))
                }
            })
            .collect()
    }

    fn filter(rng: &mut StdRng, depth: usize) -> OptimizedFilter<'static> {
        let should = conditions(rng, depth);
        let must = conditions(rng, depth);
        OptimizedFilter::new(should, Vec::new(), 0, must, conditions(rng, depth))
    }

    #[test]
    fn bits_say_what_the_checks_do() {
        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..300 {
            let filter = filter(&mut rng, 2);
            let bits = filter.passing_bits(POINTS).unwrap();
            assert_eq!(bits.len(), POINTS);
            for (id, bit) in bits.iter().by_vals().enumerate() {
                assert_eq!(bit, filter.check_infallible(id as PointOffsetType), "{id}");
            }
        }
    }

    #[test]
    fn a_set_for_another_segment_has_no_bits() {
        let context = PointSetContext::by_density(POINTS);
        let all = PointSet::from_points(0..POINTS as u32, POINTS, context);
        assert!(matches!(all, PointSet::Bits(_)));
        assert!(all.as_bits(POINTS).is_some());
        assert!(all.as_bits(POINTS + 1).is_none());
    }

    #[test]
    fn counted_conditions_have_no_bits() {
        let all = || ConditionCheckerEnum::Constant(ConstantConditionChecker::MATCH_ALL);
        let filter =
            OptimizedFilter::new(Vec::new(), vec![all(), all()], 1, Vec::new(), Vec::new());
        assert!(filter.passing_bits(POINTS).is_none());
        let inside = ConditionCheckerEnum::Filter(filter);
        assert!(
            OptimizedFilter::from_checker(inside)
                .passing_bits(POINTS)
                .is_none()
        );
    }
}
