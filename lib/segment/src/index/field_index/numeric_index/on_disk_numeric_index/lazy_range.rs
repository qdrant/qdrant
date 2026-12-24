//! The pairs of a range, read from either end only as far as they are consumed.

use std::borrow::Cow;
use std::ops::{Bound, Range};

use common::universal_io::UniversalRead;

use super::super::Encodable;
use super::OnDiskNumericIndex;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;

/// Non-deleted pairs within the bounds, read lazily from either end.
///
/// Each end reads the next chunk of `unread` only once it has yielded the previous one.
/// A chunk is about twice as long as the one before it at the same end, starting with at
/// most one block: reading `n` pairs from one end costs `O(log n)` sequential reads, and
/// never more than about twice the bytes those pairs take. Chunks end on block
/// boundaries, so that no block is read by two of them. Once `unread` is empty, an end
/// continues with what the other end has read but not yielded yet.
///
/// The positions are only located to the block. Pairs outside the bounds at the edges
/// of `unread` are read, then skipped.
pub(super) struct LazyRange<'a, T, S>
where
    T: Encodable + Numericable + Default + StoredValue + 'static,
    S: UniversalRead,
{
    index: &'a OnDiskNumericIndex<T, S>,
    start_bound: Bound<Point<T>>,
    end_bound: Bound<Point<T>>,
    /// Positions neither end has read yet
    unread: Range<usize>,
    front: Chunk<'a, Point<T>>,
    back: Chunk<'a, Point<T>>,
    front_chunk_len: usize,
    back_chunk_len: usize,
}

impl<'a, T, S> LazyRange<'a, T, S>
where
    T: Encodable + Numericable + Default + StoredValue + 'static,
    S: UniversalRead,
{
    /// `positions` must hold every pair within the bounds.
    pub(super) fn new(
        index: &'a OnDiskNumericIndex<T, S>,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
        positions: Range<usize>,
    ) -> Self {
        let first_chunk_len = OnDiskNumericIndex::<T, S>::pairs_per_block();
        Self {
            index,
            start_bound,
            end_bound,
            unread: positions,
            front: Chunk::default(),
            back: Chunk::default(),
            front_chunk_len: first_chunk_len,
            back_chunk_len: first_chunk_len,
        }
    }

    fn is_wanted(&self, point: &Point<T>) -> bool {
        let after_start = match &self.start_bound {
            Bound::Included(bound) => point >= bound,
            Bound::Excluded(bound) => point > bound,
            Bound::Unbounded => true,
        };
        let before_end = match &self.end_bound {
            Bound::Included(bound) => point <= bound,
            Bound::Excluded(bound) => point < bound,
            Bound::Unbounded => true,
        };
        after_start && before_end && self.index.storage.deleted.is_active(point.idx)
    }

    /// Read the next chunk of `unread` into `front`, `false` if nothing is left to read.
    fn read_front(&mut self) -> OperationResult<bool> {
        if self.unread.is_empty() {
            return Ok(false);
        }
        // Rounding down still ends past `start`, as a chunk is at least one block long
        let block = OnDiskNumericIndex::<T, S>::pairs_per_block();
        let end = ((self.unread.start + self.front_chunk_len) / block * block).min(self.unread.end);
        let positions = self.unread.start..end;
        self.unread.start = end;
        self.front_chunk_len = self.front_chunk_len.saturating_mul(2);
        self.front = Chunk::new(self.index.read_pairs(positions)?);
        Ok(true)
    }

    /// Read the previous chunk of `unread` into `back`, `false` if nothing is left to read.
    fn read_back(&mut self) -> OperationResult<bool> {
        if self.unread.is_empty() {
            return Ok(false);
        }
        // Rounding up still starts before `end`, as a chunk is at least one block long
        let block = OnDiskNumericIndex::<T, S>::pairs_per_block();
        let start = self
            .unread
            .end
            .saturating_sub(self.back_chunk_len)
            .next_multiple_of(block)
            .max(self.unread.start);
        let positions = start..self.unread.end;
        self.unread.end = start;
        self.back_chunk_len = self.back_chunk_len.saturating_mul(2);
        self.back = Chunk::new(self.index.read_pairs(positions)?);
        Ok(true)
    }

    /// Stop yielding after an error.
    fn fail(&mut self) {
        self.unread = 0..0;
        self.front = Chunk::default();
        self.back = Chunk::default();
    }
}

impl<T, S> Iterator for LazyRange<'_, T, S>
where
    T: Encodable + Numericable + Default + StoredValue + 'static,
    S: UniversalRead,
{
    type Item = OperationResult<Point<T>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let point = match self.front.pop_front() {
                Some(point) => point,
                None => match self.read_front() {
                    Ok(true) => continue,
                    // Nothing left to read: the rest is what the back end has read
                    Ok(false) => self.back.pop_front()?,
                    Err(err) => {
                        self.fail();
                        return Some(Err(err));
                    }
                },
            };
            if self.is_wanted(&point) {
                return Some(Ok(point));
            }
        }
    }
}

impl<T, S> DoubleEndedIterator for LazyRange<'_, T, S>
where
    T: Encodable + Numericable + Default + StoredValue + 'static,
    S: UniversalRead,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        loop {
            let point = match self.back.pop_back() {
                Some(point) => point,
                None => match self.read_back() {
                    Ok(true) => continue,
                    // Nothing left to read: the rest is what the front end has read
                    Ok(false) => self.front.pop_back()?,
                    Err(err) => {
                        self.fail();
                        return Some(Err(err));
                    }
                },
            };
            if self.is_wanted(&point) {
                return Some(Ok(point));
            }
        }
    }
}

/// Pairs read but not yielded yet: `pairs[remaining]`.
struct Chunk<'a, E: Clone> {
    pairs: Cow<'a, [E]>,
    remaining: Range<usize>,
}

impl<E: Clone> Default for Chunk<'_, E> {
    fn default() -> Self {
        Self {
            pairs: Cow::Borrowed(&[]),
            remaining: 0..0,
        }
    }
}

impl<'a, E: Copy> Chunk<'a, E> {
    fn new(pairs: Cow<'a, [E]>) -> Self {
        let remaining = 0..pairs.len();
        Self { pairs, remaining }
    }

    fn pop_front(&mut self) -> Option<E> {
        let position = self.remaining.next()?;
        Some(self.pairs[position])
    }

    fn pop_back(&mut self) -> Option<E> {
        let position = self.remaining.next_back()?;
        Some(self.pairs[position])
    }
}

#[cfg(test)]
mod tests {
    use std::ops::RangeBounds as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use common::generic_consts::Random;
    use common::types::PointOffsetType;
    use common::universal_io::ReadRange;
    use io_bridge_object_store::{AsyncRead as _, BlobFile, BlobFs, BridgeRuntime};
    use rand::prelude::StdRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::index::field_index::numeric_index::on_disk_numeric_index::PAIRS_BLOCK_INDEX_PATH;
    use crate::index::field_index::numeric_index::tests::{
        IndexType, deleted_with, open_index_from_disk, random_index,
    };
    use crate::index::field_index::numeric_index::{NumericIndex, NumericIndexInner};
    use crate::index::field_index::tests::flaky_source::{FlakyLocalSource, assert_injected};
    use crate::types::{FloatPayloadType, Memory};

    type Index = NumericIndex<FloatPayloadType, FloatPayloadType>;

    fn on_disk(index: &Index) -> &OnDiskNumericIndex<FloatPayloadType> {
        match index.inner() {
            NumericIndexInner::OnDisk(index) => index,
            NumericIndexInner::Mutable(_) | NumericIndexInner::Immutable(_) => {
                panic!("expected an on-disk index")
            }
        }
    }

    fn all_pairs(index: &OnDiskNumericIndex<FloatPayloadType>) -> Vec<Point<FloatPayloadType>> {
        let len = index.storage.pairs.len().unwrap();
        let pairs = index
            .storage
            .pairs
            .read(ReadRange::new(0, len), Random)
            .unwrap();
        pairs.into_owned()
    }

    fn random_bound(
        rng: &mut StdRng,
        pairs: &[Point<FloatPayloadType>],
    ) -> Bound<Point<FloatPayloadType>> {
        // Often exactly on a stored pair, so that `Included` and `Excluded` differ
        let point = if rng.random_bool(0.5) {
            pairs[rng.random_range(0..pairs.len())]
        } else {
            let idx = match rng.random_range(0..3) {
                0 => PointOffsetType::MIN,
                1 => PointOffsetType::MAX,
                _ => rng.random_range(0..3000),
            };
            Point::new(rng.random_range(-10.0..110.0), idx)
        };
        match rng.random_range(0..3) {
            0 => Bound::Included(point),
            1 => Bound::Excluded(point),
            _ => Bound::Unbounded,
        }
    }

    /// Any interleaving of `next` and `next_back` yields the non-deleted pairs within the
    /// bounds, in order, with and without the block index.
    #[test]
    fn lazy_range_matches_pairs_in_bounds_from_both_ends() {
        let _scope = common::ambient::test_guard();
        let mut rng = StdRng::seed_from_u64(11);
        let deleted_points = (0..3000).step_by(7).collect::<Vec<PointOffsetType>>();
        let deleted = deleted_with(&deleted_points);

        for with_block_index in [true, false] {
            // 3000 points x 2 values = 6000 pairs, several blocks
            let (temp_dir, index) = random_index(3000, 2, IndexType::Mmap);
            drop(index);
            if !with_block_index {
                fs_err::remove_file(temp_dir.path().join(PAIRS_BLOCK_INDEX_PATH)).unwrap();
            }
            let index = open_index_from_disk(temp_dir.path(), IndexType::Mmap, &deleted);
            let index = on_disk(&index);
            assert_eq!(index.storage.pairs_block_index.is_some(), with_block_index);
            let pairs = all_pairs(index);

            for _ in 0..300 {
                let start_bound = random_bound(&mut rng, &pairs);
                let end_bound = random_bound(&mut rng, &pairs);
                let expected: Vec<_> = pairs
                    .iter()
                    .copied()
                    .filter(|pair| (start_bound, end_bound).contains(pair))
                    .filter(|pair| !deleted[pair.idx as usize])
                    .collect();

                let positions = index.range_positions(&start_bound, &end_bound).unwrap();
                let mut range = LazyRange::new(index, start_bound, end_bound, positions);
                let mut front = Vec::new();
                let mut back = Vec::new();
                loop {
                    let item = if rng.random_bool(0.5) {
                        range.next().map(|pair| front.push(pair.unwrap()))
                    } else {
                        range.next_back().map(|pair| back.push(pair.unwrap()))
                    };
                    if item.is_none() {
                        break;
                    }
                }
                assert!(range.next().is_none());
                back.reverse();
                front.extend(back);
                assert_eq!(front, expected, "bounds {start_bound:?}..{end_bound:?}");
            }
        }
    }

    /// A few pairs from either end of a large range read at most one block per end, and
    /// each chunk ends on a block boundary.
    #[test]
    fn lazy_range_reads_only_what_is_consumed() {
        let _scope = common::ambient::test_guard();
        let (temp_dir, index) = random_index(5000, 2, IndexType::Mmap);
        drop(index);
        let index = open_index_from_disk(temp_dir.path(), IndexType::Mmap, &deleted_with(&[]));
        let index = on_disk(&index);
        let len = index.storage.pairs.len().unwrap() as usize;
        let block = OnDiskNumericIndex::<FloatPayloadType>::pairs_per_block();
        assert!(len > 8 * block, "the range must span several blocks");
        assert_ne!(len % block, 0, "the last block must be partial");
        let last_block_start = len / block * block;

        let positions = index
            .range_positions(&Bound::Unbounded, &Bound::Unbounded)
            .unwrap();
        let mut range = LazyRange::new(index, Bound::Unbounded, Bound::Unbounded, positions);
        for _ in 0..10 {
            range.next().unwrap().unwrap();
        }
        assert_eq!(range.unread, block..len);
        // Only the partial last block, not part of the one before it
        for _ in 0..10 {
            range.next_back().unwrap().unwrap();
        }
        assert_eq!(range.unread, block..last_block_start);

        // A whole block more from either end reads its next chunk, twice as long
        for _ in 0..block {
            range.next().unwrap().unwrap();
        }
        assert_eq!(range.unread, 3 * block..last_block_start);
        for _ in 0..block {
            range.next_back().unwrap().unwrap();
        }
        assert_eq!(range.unread, 3 * block..last_block_start - 2 * block);
    }

    /// A failed read is yielded once, then neither end yields anything.
    #[test]
    fn lazy_range_stops_after_a_failed_read() {
        type FlakyIndex = OnDiskNumericIndex<FloatPayloadType, BlobFile<FlakyLocalSource>>;

        let _scope = common::ambient::test_guard();
        let (temp_dir, index) = random_index(3000, 2, IndexType::Mmap);
        drop(index);
        let fail_reads = Arc::new(AtomicBool::new(false));
        let fs = BlobFs::new(
            FlakyLocalSource::open(&fail_reads).unwrap(),
            BridgeRuntime::global(),
        );
        let index = FlakyIndex::open(&fs, temp_dir.path(), Memory::Cold, &deleted_with(&[]))
            .unwrap()
            .unwrap();

        let positions = index
            .range_positions(&Bound::Unbounded, &Bound::Unbounded)
            .unwrap();
        let mut range = LazyRange::new(&index, Bound::Unbounded, Bound::Unbounded, positions);
        range.next().unwrap().unwrap();

        fail_reads.store(true, Ordering::Relaxed);
        // The rest of the first chunk is already read
        for _ in 1..FlakyIndex::pairs_per_block() {
            range.next().unwrap().unwrap();
        }
        assert_injected(range.next().unwrap(), "second chunk");
        assert!(range.next().is_none());
        assert!(range.next_back().is_none());
    }
}
