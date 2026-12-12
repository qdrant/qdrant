use common::types::{PointOffsetType, ScoredPointOffset};

use super::memberships::Memberships;
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::point_scorer::FilteredScorer;

/// No position: the end of a chain of blocks that set the same signature bit.
const NONE: u32 = u32::MAX;

/// The blocks of one point, laid out to find those that another point shares.
struct PointBlocks<'a> {
    memberships: &'a Memberships,
    /// Blocks of the point, ascending. A block is addressed by its position here.
    blocks: &'a [u32],
    signature: &'a [u64],
    /// For each signature bit, the first block of the point that sets it.
    first_at_bit: Vec<u32>,
    /// For each block of the point, its next block that sets the same signature bit.
    next_at_bit: Vec<u32>,
}

impl<'a> PointBlocks<'a> {
    fn new(memberships: &'a Memberships, point: PointOffsetType) -> Self {
        let blocks = memberships.of(point);
        let mut first_at_bit = vec![NONE; memberships.signature_bits()];
        let mut next_at_bit = vec![NONE; blocks.len()];
        // Backwards, so that the chain of a bit goes through its blocks in order
        for (position, &block) in blocks.iter().enumerate().rev() {
            let bit = memberships.signature_bit(block);
            next_at_bit[position] = first_at_bit[bit];
            first_at_bit[bit] = position as u32;
        }
        Self {
            memberships,
            blocks,
            signature: memberships.signature(point),
            first_at_bit,
            next_at_bit,
        }
    }

    /// Calls `f` with every block that `other` shares with the point.
    #[inline]
    fn for_each_shared(&self, other: PointOffsetType, mut f: impl FnMut(usize)) {
        let Self {
            memberships,
            blocks,
            signature,
            first_at_bit,
            next_at_bit,
        } = self;
        let other_signature = memberships.signature(other);
        for (word, (&mine, &theirs)) in signature.iter().zip(other_signature).enumerate() {
            let mut common = mine & theirs;
            while common != 0 {
                let bit = word * 64 + common.trailing_zeros() as usize;
                common &= common - 1;
                let mut position = first_at_bit[bit];
                while position != NONE {
                    let block = blocks[position as usize];
                    if memberships.is_exact() || memberships.has(other, block) {
                        f(position as usize);
                    }
                    position = next_at_bit[position as usize];
                }
            }
        }
    }
}

/// The candidates of one point: for each of its blocks, the scored points of the block.
pub(super) struct Candidates<'a> {
    point: PointBlocks<'a>,
    /// Candidates of each block of the point, in the order they were scored.
    lists: Vec<Vec<ScoredPointOffset>>,
}

impl<'a> Candidates<'a> {
    pub fn new(memberships: &'a Memberships, point: PointOffsetType) -> Self {
        let point = PointBlocks::new(memberships, point);
        let lists = vec![Vec::new(); point.blocks.len()];
        Self { point, lists }
    }

    /// Whether `other` shares a block with the point.
    pub fn shares_block(&self, other: PointOffsetType) -> bool {
        let mut shares = false;
        self.point.for_each_shared(other, |_| shares = true);
        shares
    }

    /// Whether `other` shares, with the point, a block that is `wanted`.
    pub fn shares_wanted_block(&self, other: PointOffsetType, wanted: &[bool]) -> bool {
        let mut shares = false;
        self.point
            .for_each_shared(other, |block| shares |= wanted[block]);
        shares
    }

    /// Add `candidate` to every block it shares with the point.
    fn push(&mut self, candidate: ScoredPointOffset) {
        let Self { point, lists } = self;
        point.for_each_shared(candidate.idx, |block| lists[block].push(candidate));
    }

    /// Score `points` against the point, and add each to the blocks it shares with it.
    pub fn score(
        &mut self,
        scorer: &mut FilteredScorer,
        points: &[PointOffsetType],
    ) -> OperationResult<()> {
        let scored: Vec<_> = scorer.score_points_unfiltered(points)?.collect();
        for candidate in scored {
            self.push(candidate);
        }
        Ok(())
    }

    /// For each block of the point, whether it has fewer than `enough` candidates.
    pub fn short_blocks(&self, enough: usize) -> Vec<bool> {
        self.lists.iter().map(|list| list.len() < enough).collect()
    }

    /// The nearest candidates of every block marked in `blocks`, up to `per_block` of each,
    /// that are not in `taken` yet. They are added to `taken`.
    pub fn take_nearest(
        &self,
        blocks: &[bool],
        per_block: usize,
        taken: &mut Vec<PointOffsetType>,
    ) -> Vec<PointOffsetType> {
        let mut nearest = Vec::new();
        for (list, _) in self.lists.iter().zip(blocks).filter(|(_, marked)| **marked) {
            let mut sorted = list.clone();
            sorted.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
            let mut count = 0;
            for candidate in sorted {
                if count == per_block {
                    break;
                }
                if taken.contains(&candidate.idx) {
                    continue;
                }
                taken.push(candidate.idx);
                nearest.push(candidate.idx);
                count += 1;
            }
        }
        nearest
    }

    /// The nearest `limit` candidates of each block of the point, the nearest first.
    pub fn into_nearest(self, limit: usize) -> Vec<Vec<ScoredPointOffset>> {
        let Self {
            point: _,
            mut lists,
        } = self;
        for list in &mut lists {
            list.sort_unstable_by(|a, b| b.score.total_cmp(&a.score));
            list.truncate(limit);
        }
        lists
    }
}

#[cfg(test)]
mod tests {
    use super::super::memberships::tests::{block, striped_blocks, with_one_word};
    use super::*;

    /// The blocks that `other` shares with `point`, by their position among the blocks of
    /// `point`: found through the signatures, and by comparing the block lists.
    fn shared(
        memberships: &Memberships,
        point: PointOffsetType,
        other: PointOffsetType,
    ) -> (Vec<usize>, Vec<usize>) {
        let mut found = Vec::new();
        PointBlocks::new(memberships, point).for_each_shared(other, |block| found.push(block));
        found.sort_unstable();
        let expected = memberships
            .of(point)
            .iter()
            .enumerate()
            .filter(|(_, block)| memberships.of(other).contains(block))
            .map(|(position, _)| position)
            .collect();
        (found, expected)
    }

    #[test]
    fn shared_blocks_are_found_by_position() {
        let blocks = [block(&[0, 1, 2]), block(&[1, 3]), block(&[0, 1, 3])];
        let memberships = Memberships::new(5, &blocks);
        // Point 3 is in blocks 1 and 2, which are the second and third blocks of point 1
        assert_eq!(shared(&memberships, 1, 3).0, [1, 2]);
        // and both blocks of point 3 itself
        assert_eq!(shared(&memberships, 3, 1).0, [0, 1]);
        assert_eq!(shared(&memberships, 3, 0).0, [1]);
        assert!(shared(&memberships, 2, 3).0.is_empty());
        assert!(shared(&memberships, 4, 1).0.is_empty());

        let candidates = Candidates::new(&memberships, 3);
        assert!(candidates.shares_block(0));
        assert!(!candidates.shares_block(2));
        assert!(candidates.shares_wanted_block(0, &[false, true]));
        assert!(!candidates.shares_wanted_block(0, &[true, false]));
    }

    /// With more blocks than signature bits, blocks share bits, and a common bit is checked
    /// against the block lists: the answer stays the same.
    #[test]
    fn shared_blocks_are_exact_with_more_blocks_than_signature_bits() {
        let total = 12;
        let blocks = striped_blocks(total, 200);
        let exact = Memberships::new(total, &blocks);
        let one_word = with_one_word(total, &blocks);
        assert!(exact.is_exact());
        assert!(!one_word.is_exact());

        for point in 0..total as PointOffsetType {
            for other in 0..total as PointOffsetType {
                let (found, expected) = shared(&one_word, point, other);
                assert_eq!(found, expected, "points {point} and {other}");
                assert_eq!(shared(&exact, point, other).0, expected);
            }
        }
    }

    #[test]
    fn candidates_go_to_every_shared_block_and_come_back_nearest_first() {
        let blocks = [block(&[0, 1, 2, 3]), block(&[0, 2, 3])];
        let memberships = Memberships::new(4, &blocks);
        let mut candidates = Candidates::new(&memberships, 0);
        for (idx, score) in [(1, 0.5), (2, 0.9), (3, 0.7)] {
            candidates.push(ScoredPointOffset { idx, score });
        }
        assert_eq!(candidates.short_blocks(3), [false, true]);

        let mut taken = vec![2];
        let nearest = candidates.take_nearest(&[true, true], 1, &mut taken);
        // Point 2 is the nearest of both blocks and was taken before. The first block gives
        // point 3 instead, and the second block has no other point left
        assert_eq!(nearest, [3]);
        assert_eq!(taken, [2, 3]);

        let ids = |list: &Vec<ScoredPointOffset>| list.iter().map(|c| c.idx).collect::<Vec<_>>();
        let lists = candidates.into_nearest(2);
        assert_eq!(ids(&lists[0]), [2, 3]);
        assert_eq!(ids(&lists[1]), [2, 3]);
    }
}
