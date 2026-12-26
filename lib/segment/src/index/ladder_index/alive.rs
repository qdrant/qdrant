//! The points a search may return, a bit for each.

use bitvec::field::BitField as _;
use common::bitvec::{BitSlice, BitVec};
use common::types::PointOffsetType;

use crate::index::query_optimization::filter_bits::{Merge, merge};
use crate::index::query_optimization::optimized_filter::OptimizedFilter;

/// The points that pass the conditions known in RAM and are not deleted.
///
/// A search with a wide filter asks about every point of the cells it scores, up to all there are.
/// A bit answers for all conditions and for both kinds of deleted flags at once.
pub struct Alive {
    bits: BitVec,
}

impl Alive {
    /// The points of `0..points` that pass all of `filters` and are in none of `deleted`. `None` if
    /// some condition has to be checked point by point.
    pub(super) fn new<'f, 'i: 'f>(
        filters: impl IntoIterator<Item = &'f OptimizedFilter<'i>>,
        deleted: [&BitSlice; 2],
        points: usize,
    ) -> Option<Self> {
        let mut bits: Option<BitVec> = None;
        for filter in filters {
            let passing = filter.passing_bits(points)?;
            match &mut bits {
                Some(bits) => merge(bits, &passing, Merge::Keep),
                None => bits = Some(passing),
            }
        }
        let mut bits = bits.unwrap_or_else(|| BitVec::repeat(true, points));
        for deleted in deleted {
            remove(&mut bits, deleted);
        }
        Some(Self { bits })
    }

    #[inline]
    pub fn has(&self, id: PointOffsetType) -> bool {
        let id = id as usize;
        id < self.bits.len()
            && self.bits.as_raw_slice()[id / WORD_BITS] >> (id % WORD_BITS) & 1 == 1
    }

    /// How many of `ids` there are.
    pub fn count(&self, ids: impl Iterator<Item = PointOffsetType>) -> usize {
        ids.map(|id| usize::from(self.has(id))).sum()
    }
}

const WORD_BITS: usize = u64::BITS as usize;

/// Takes the points of `deleted` out of `bits`. Either may be the longer one.
fn remove(bits: &mut BitVec, deleted: &BitSlice) {
    let deleted = &deleted[..deleted.len().min(bits.len())];
    // A word at a time; what does not fill one goes bit by bit
    let whole = deleted.chunks_exact(WORD_BITS);
    let rest = whole.remainder();
    let rest_from = deleted.len() - rest.len();
    for (word, deleted) in bits.as_raw_mut_slice().iter_mut().zip(whole) {
        *word &= !deleted.load_le::<u64>();
    }
    for id in rest.iter_ones() {
        bits.set(rest_from + id, false);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::index::condition_checker::ConditionCheckerEnum;
    use crate::index::query_optimization::point_set::PointSet;

    #[test]
    fn a_point_is_there_when_it_passes_and_is_not_deleted() {
        const POINTS: usize = 1_000;
        let filter = |step: usize| {
            let points = (0..POINTS as PointOffsetType).step_by(step).collect();
            let points = PointSet::Sorted(points);
            OptimizedFilter::from_checker(ConditionCheckerEnum::Points(Arc::new(points)))
        };
        let filters = [filter(2), filter(3)];
        // Flags of fewer points than there are, of more, and that start inside a word
        for (from, len) in [(0, 500), (0, 1_100), (0, 64), (0, 0), (5, 700)] {
            let vectors: BitVec = (0..from + len).map(|id| id % 7 == 0).collect();
            let vectors = &vectors[from..];
            let points: BitVec = (0..POINTS).map(|id| id % 5 == 0).collect();
            let alive = Alive::new(&filters, [&points, vectors], POINTS).unwrap();
            let expected = |id: PointOffsetType| {
                let deleted = |flags: &BitSlice| flags.get(id as usize).is_some_and(|flag| *flag);
                id < POINTS as PointOffsetType
                    && id.is_multiple_of(6)
                    && !deleted(&points)
                    && !deleted(vectors)
            };
            let ids: Vec<PointOffsetType> = (0..1_200).collect();
            for &id in &ids {
                assert_eq!(alive.has(id), expected(id), "{id}, flags {from} + {len}");
            }
            assert_eq!(
                alive.count(ids.iter().copied()),
                ids.iter().filter(|&&id| expected(id)).count()
            );
        }
    }
}
