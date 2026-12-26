//! The points by leaf: what a filter lets through is known by offset, and a search goes by leaves.

use std::ops::Range;

use common::types::PointOffsetType;
use common::universal_io::UniversalRead;

use super::column::{Column, SearchColumn};
use crate::common::operation_error::{OperationError, OperationResult};

const WORD_BYTES: usize = size_of::<u32>();
const WORD_BITS: usize = u32::BITS as usize;

/// The points whose own records are in every leaf.
///
/// A leaf takes consecutive little-endian `u32` words: a bit per record, set for the own record of a
/// point and not for a copy, and then the offsets of these points in the order of the records.
#[derive(Debug)]
pub struct LeafPoints<S> {
    /// The words of leaf `l` are `first_word[l]..first_word[l + 1]`.
    first_word: Vec<u32>,
    pub(super) words: Column<S>,
}

/// The words of a leaf, given for each of its records the offset of the point if it is an own one.
fn words_of_leaf(owners: impl ExactSizeIterator<Item = Option<PointOffsetType>>) -> Vec<u32> {
    let mut words = vec![0u32; owners.len().div_ceil(WORD_BITS)];
    for (record, owner) in owners.enumerate() {
        if let Some(point) = owner {
            words[record / WORD_BITS] |= 1 << (record % WORD_BITS);
            words.push(point);
        }
    }
    words
}

/// Collects the words of the leaves, one leaf after another.
pub struct LeafPointsWriter {
    pub first_word: Vec<u32>,
    pub words: Vec<u8>,
}

impl LeafPointsWriter {
    pub fn with_capacity(leaves: usize, points: usize, records: usize) -> Self {
        let mut first_word = Vec::with_capacity(leaves + 1);
        first_word.push(0);
        let bits = records.div_ceil(WORD_BITS) + leaves;
        Self {
            first_word,
            words: Vec::with_capacity((points + bits) * WORD_BYTES),
        }
    }

    /// Adds a leaf: for each of its records the offset of the point if it is an own one.
    pub fn push_leaf(&mut self, owners: impl ExactSizeIterator<Item = Option<PointOffsetType>>) {
        let words = words_of_leaf(owners);
        self.words
            .extend(words.iter().flat_map(|word| word.to_le_bytes()));
        self.first_word.push((self.words.len() / WORD_BYTES) as u32);
    }
}

impl<S: UniversalRead> LeafPoints<S> {
    /// `words` are those a [`LeafPointsWriter`] made, and so is `first_word`.
    pub fn new(first_word: Vec<u32>, words: Column<S>) -> Self {
        Self { first_word, words }
    }

    /// In RAM, from the place of the own record of every point offset: one past the last record or
    /// more for an offset without a point.
    pub fn from_records(records: impl Iterator<Item = u32>, leaf_offsets: &[u32]) -> Self {
        let record_count = leaf_offsets.last().map_or(0, |&end| end as usize);
        let mut owners = vec![None; record_count];
        let mut points = 0;
        for (point, record) in (0..).zip(records) {
            if let Some(owner) = owners.get_mut(record as usize) {
                *owner = Some(point);
                points += 1;
            }
        }
        let leaves = leaf_offsets.len().saturating_sub(1);
        let mut writer = LeafPointsWriter::with_capacity(leaves, points, record_count);
        for ends in leaf_offsets.windows(2) {
            let owners = &owners[ends[0] as usize..ends[1] as usize];
            writer.push_leaf(owners.iter().copied());
        }
        let LeafPointsWriter { first_word, words } = writer;
        Self::new(first_word, Column::in_ram(words, WORD_BYTES))
    }

    /// The bytes of a word of [`Self::words`].
    pub const fn word_bytes() -> usize {
        WORD_BYTES
    }

    /// The words of leaf `leaf`.
    pub(super) fn words_of(&self, leaf: usize) -> Range<usize> {
        self.first_word[leaf] as usize..self.first_word[leaf + 1] as usize
    }

    /// The points of leaf `leaf` of `records` records, whose words are at hand in `words`.
    pub(super) fn of<'w>(
        &self,
        words: &'w SearchColumn<'_, S>,
        leaf: usize,
        records: usize,
    ) -> OperationResult<OwnPoints<'w>> {
        OwnPoints::from_words(words.of(self.words_of(leaf))?, records)
    }

    /// The next searches are likely to need the points of any leaf.
    pub(super) fn will_be_needed(&self) {
        self.words.will_be_needed();
    }

    /// See [`Column::read_rest`].
    pub fn read_rest(&self)
    where
        S: 'static,
    {
        self.words.read_rest();
    }

    /// Heap bytes.
    pub fn ram_bytes(&self) -> usize {
        self.first_word.len() * size_of::<u32>() + self.words.ram_bytes()
    }
}

/// The points whose own records are in a leaf.
#[derive(Debug, Clone, Copy)]
pub(super) struct OwnPoints<'w> {
    /// A bit per record of the leaf.
    is_own: &'w [[u8; WORD_BYTES]],
    /// The point of every bit set.
    points: &'w [[u8; WORD_BYTES]],
}

impl<'w> OwnPoints<'w> {
    fn from_words(bytes: &'w [u8], records: usize) -> OperationResult<Self> {
        let (words, _) = bytes.as_chunks();
        words
            .split_at_checked(records.div_ceil(WORD_BITS))
            .map(|(is_own, points)| Self { is_own, points })
            .filter(|own| own.before(records) == own.points.len())
            .ok_or_else(|| {
                OperationError::service_error("the points of a leaf do not match its records")
            })
    }

    /// How many of the first `records` are own ones.
    fn before(&self, records: usize) -> usize {
        let (whole, rest) = (records / WORD_BITS, records % WORD_BITS);
        let ones = |word: u32| word.count_ones() as usize;
        let in_rest = match rest {
            0 => 0,
            rest => ones(u32::from_le_bytes(self.is_own[whole]) & ((1 << rest) - 1)),
        };
        let whole = self.is_own[..whole].iter();
        whole
            .map(|word| ones(u32::from_le_bytes(*word)))
            .sum::<usize>()
            + in_rest
    }

    /// The points whose own records are among `records` of the leaf.
    pub(super) fn of(
        &self,
        records: Range<usize>,
    ) -> impl ExactSizeIterator<Item = PointOffsetType> + 'w {
        self.points[self.before(records.start)..self.before(records.end)]
            .iter()
            .map(|point| PointOffsetType::from_le_bytes(*point))
    }

    /// The own records of the leaf and their points, ascending.
    pub(super) fn records(&self) -> impl Iterator<Item = (usize, PointOffsetType)> + 'w {
        let records = self.is_own.iter().enumerate().flat_map(|(at, word)| {
            let word = u32::from_le_bytes(*word);
            let without_first = |word: &u32| Some(word & (word - 1)).filter(|&rest| rest != 0);
            std::iter::successors(Some(word).filter(|&word| word != 0), without_first)
                .map(move |word| at * WORD_BITS + word.trailing_zeros() as usize)
        });
        let points = self.points.iter();
        records.zip(points.map(|point| PointOffsetType::from_le_bytes(*point)))
    }
}

#[cfg(test)]
mod tests {
    use common::universal_io::MmapFile;

    use super::super::super::rng::Rng;
    use super::*;

    #[test]
    fn points_are_found_by_their_records() {
        let mut rng = Rng::new(3);
        let sizes = [70usize, 1, 32, 64, 33, 5];
        let leaf_offsets: Vec<u32> = std::iter::once(0)
            .chain(sizes.iter().scan(0, |end, &size| {
                *end += size as u32;
                Some(*end)
            }))
            .collect();
        let count = sizes.iter().sum::<usize>();
        // Every third record is a copy, and so are all of the last leaf
        let owned: Vec<u32> = (0..count as u32 - 5).filter(|at| at % 3 != 1).collect();
        // Points without a record between the others
        let mut records: Vec<u32> = vec![u32::MAX; 2 * count];
        let mut owners = vec![None; count];
        for &record in &owned {
            let point = loop {
                let point = rng.below(records.len() as u64) as usize;
                if records[point] == u32::MAX {
                    break point;
                }
            };
            records[point] = record;
            owners[record as usize] = Some(point as u32);
        }
        let points = LeafPoints::<MmapFile>::from_records(records.iter().copied(), &leaf_offsets);
        let words = points.words.for_search();
        for (leaf, ends) in leaf_offsets.windows(2).enumerate() {
            let size = (ends[1] - ends[0]) as usize;
            let owners = &owners[ends[0] as usize..ends[1] as usize];
            let own = points.of(&words, leaf, size).unwrap();
            let expected: Vec<(usize, u32)> = (0..)
                .zip(owners)
                .filter_map(|(record, owner)| Some((record, (*owner)?)))
                .collect();
            assert_eq!(own.records().collect::<Vec<_>>(), expected);
            for first in 0..=size {
                for end in [first, (first + 9).min(size), size] {
                    let expected: Vec<u32> = owners[first..end].iter().flatten().copied().collect();
                    assert_eq!(own.of(first..end).collect::<Vec<_>>(), expected);
                }
            }
            assert!(points.of(&words, leaf, size + 64).is_err());
        }
    }
}
