use common::types::PointOffsetType;

use super::super::payload_blocks::PayloadBlock;

/// Words in the signature of a point, at most: 64 bytes, one cache line.
const MAX_SIGNATURE_WORDS: usize = 8;

/// The blocks of each point, and a way to tell fast whether two points share one.
///
/// Two points need a link for every block they share, so this is the check the whole method
/// rests on. It runs for every point that a step in the main graph meets, hundreds of times
/// per point, and nearly always answers no.
///
/// Each point has a signature, a bit set with the bit `block % bits` set for each of its
/// blocks. Two points whose signatures have no bit in common share no block, which takes one
/// read per point to find out. With at most `bits` blocks, a common bit is a shared block. With
/// more, several blocks set the same bit, and a common bit is checked against the block lists.
///
/// The signature has a fixed size, so the table takes 4 bytes per membership and at most 72
/// bytes per point, with the offsets, however many blocks there are.
pub(super) struct Memberships {
    /// Where the blocks of each point start in `blocks`, and one more for the end.
    offsets: Vec<usize>,
    /// Blocks of each point, ascending.
    blocks: Vec<u32>,
    /// Signature of each point, `signature_words` words each.
    signatures: Vec<u64>,
    signature_words: usize,
    /// Whether every block has a signature bit of its own.
    exact: bool,
}

impl Memberships {
    /// The memberships of the points of `blocks`, in a segment of `total` points. Blocks are
    /// numbered by their position in `blocks`.
    pub fn new(total: usize, blocks: &[PayloadBlock]) -> Self {
        Self::with_signature_words(total, blocks, MAX_SIGNATURE_WORDS)
    }

    fn with_signature_words(total: usize, blocks: &[PayloadBlock], max_words: usize) -> Self {
        let mut offsets = vec![0usize; total + 1];
        for block in blocks {
            for &point in &block.points {
                offsets[point as usize + 1] += 1;
            }
        }
        for point in 0..total {
            offsets[point + 1] += offsets[point];
        }

        let signature_words = blocks.len().div_ceil(64).clamp(1, max_words);
        let bits = signature_words * 64;
        let mut next = offsets.clone();
        let mut point_blocks = vec![0u32; offsets[total]];
        let mut signatures = vec![0u64; total * signature_words];
        // Blocks in order, so that every point gets its blocks ascending
        for (block_id, block) in blocks.iter().enumerate() {
            let bit = block_id % bits;
            for &point in &block.points {
                let point = point as usize;
                point_blocks[next[point]] = block_id as u32;
                next[point] += 1;
                signatures[point * signature_words + bit / 64] |= 1 << (bit % 64);
            }
        }

        Self {
            offsets,
            blocks: point_blocks,
            signatures,
            signature_words,
            exact: blocks.len() <= bits,
        }
    }

    /// The blocks of `point`, ascending.
    pub fn of(&self, point: PointOffsetType) -> &[u32] {
        let point = point as usize;
        &self.blocks[self.offsets[point]..self.offsets[point + 1]]
    }

    pub fn signature(&self, point: PointOffsetType) -> &[u64] {
        let start = point as usize * self.signature_words;
        &self.signatures[start..start + self.signature_words]
    }

    /// Bits in a signature.
    pub fn signature_bits(&self) -> usize {
        self.signature_words * 64
    }

    /// The signature bit of `block`.
    pub fn signature_bit(&self, block: u32) -> usize {
        block as usize % self.signature_bits()
    }

    /// Whether every block has a signature bit of its own. Then a bit that two signatures have
    /// in common is a block the points share, and needs no check.
    pub fn is_exact(&self) -> bool {
        self.exact
    }

    /// Whether `point` is in `block`.
    pub fn has(&self, point: PointOffsetType, block: u32) -> bool {
        self.of(point).binary_search(&block).is_ok()
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub fn block(points: &[PointOffsetType]) -> PayloadBlock {
        PayloadBlock {
            cardinality: points.len(),
            points: points.to_vec(),
        }
    }

    /// `count` blocks over `total` points: point `p` is in block `b` if `(p + b) % 3 == 0`, so
    /// every point is in about a third of the blocks.
    pub fn striped_blocks(total: usize, count: usize) -> Vec<PayloadBlock> {
        (0..count)
            .map(|block_id| {
                let points: Vec<_> = (0..total)
                    .filter(|point| (point + block_id) % 3 == 0)
                    .map(|point| point as PointOffsetType)
                    .collect();
                block(&points)
            })
            .collect()
    }

    /// Memberships whose signature is one word, so that more than 64 blocks share its bits.
    pub fn with_one_word(total: usize, blocks: &[PayloadBlock]) -> Memberships {
        Memberships::with_signature_words(total, blocks, 1)
    }

    #[test]
    fn points_get_their_blocks_ascending() {
        let blocks = [block(&[0, 2, 3]), block(&[1, 2]), block(&[2, 4])];
        let memberships = Memberships::new(6, &blocks);
        assert_eq!(memberships.of(0), [0]);
        assert_eq!(memberships.of(1), [1]);
        assert_eq!(memberships.of(2), [0, 1, 2]);
        assert_eq!(memberships.of(3), [0]);
        assert_eq!(memberships.of(4), [2]);
        assert!(memberships.of(5).is_empty());

        assert!(memberships.is_exact());
        assert_eq!(memberships.signature(2), [0b111]);
        assert_eq!(memberships.signature(5), [0]);
        assert!(memberships.has(2, 1));
        assert!(!memberships.has(0, 1));
    }

    #[test]
    fn signature_grows_with_the_blocks_up_to_its_limit() {
        let total = 9;
        let memberships = Memberships::new(total, &striped_blocks(total, 64));
        assert_eq!(memberships.signature_bits(), 64);
        assert!(memberships.is_exact());

        let memberships = Memberships::new(total, &striped_blocks(total, 65));
        assert_eq!(memberships.signature_bits(), 128);
        assert!(memberships.is_exact());

        let blocks = striped_blocks(total, MAX_SIGNATURE_WORDS * 64 + 1);
        let memberships = Memberships::new(total, &blocks);
        assert_eq!(memberships.signature_bits(), MAX_SIGNATURE_WORDS * 64);
        assert!(!memberships.is_exact());
        // The last block shares the bit of the first one
        assert_eq!(memberships.signature_bit(blocks.len() as u32 - 1), 0);
    }
}
