use std::borrow::Cow;
use std::ops::{Bound, Range};
use std::sync::atomic::AtomicBool;

use common::ambient::hw::{HwMeasurementIteratorExt, HwMetric};
use common::generic_consts::Random;
use common::types::PointOffsetType;
use common::universal_io::{BLOCK_SIZE_BYTES, ReadRange, UniversalKind, UniversalRead, UserData};
use itertools::{Either, Itertools};

use super::super::Encodable;
use super::super::numeric_index_read::NumericIndexRead;
use super::OnDiskNumericIndex;
use super::lazy_range::LazyRange;
use crate::common::operation_error::OperationResult;
use crate::index::field_index::histogram::Histogram;
use crate::index::field_index::numeric_point::{Numericable, Point};
use crate::index::field_index::on_disk_point_to_values::StoredValue;
use crate::index::payload_config::{ImmutableLayout, StorageType};
use crate::index::query_optimization::point_sink::{PointSink, push_all};

/// Whether a range of storage of this `kind` is borrowed, and read when it is looked at. Other kinds
/// read all of it at once.
fn reads_as_it_goes(kind: UniversalKind) -> bool {
    match kind {
        UniversalKind::Mmap => true,
        UniversalKind::IoUring
        | UniversalKind::DiskCache
        | UniversalKind::SimpleDiskCache
        | UniversalKind::CachedBlob
        | UniversalKind::S3
        | UniversalKind::Gcs
        | UniversalKind::Azure
        | UniversalKind::UioGrpc => false,
    }
}

impl<T: Encodable + Numericable + Default + StoredValue + 'static, S: UniversalRead>
    NumericIndexRead<T> for OnDiskNumericIndex<T, S>
{
    fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool> {
        if self.storage.deleted.is_active(idx) {
            self.storage
                .point_to_values
                .check_values_any(idx, |v| check_fn(v))
        } else {
            Ok(false)
        }
    }

    fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&T) -> bool,
        mut on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        self.storage.point_to_values.values_iter_batch(
            items,
            &self.storage.deleted,
            &AtomicBool::new(false),
            |tag, mut values| on_match(tag, values.any(|value| check_fn(&value))),
        )
    }

    fn get_values(
        &self,
        idx: PointOffsetType,
    ) -> OperationResult<Option<Box<dyn Iterator<Item = T> + '_>>> {
        if !self.storage.deleted.is_active(idx) {
            return Ok(None);
        }
        let values = self.storage.point_to_values.values_iter(idx)?;
        Ok(values.map(|values| Box::new(values.map(|v| *v)) as Box<dyn Iterator<Item = T>>))
    }

    fn for_each_value<U: UserData + Copy>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        is_stopped: &AtomicBool,
        mut f: impl FnMut(U, T),
    ) -> OperationResult<()> {
        self.storage.point_to_values.values_iter_batch(
            items,
            &self.storage.deleted,
            is_stopped,
            |tag, values| values.for_each(|value| f(tag, *value)),
        )
    }

    fn values_count(&self, idx: PointOffsetType) -> OperationResult<Option<usize>> {
        if !self.storage.deleted.is_active(idx) {
            return Ok(None);
        }
        self.storage.point_to_values.get_values_count(idx)
    }

    /// Returns the number of key-value pairs in the index.
    /// Note that is doesn't count deleted pairs.
    fn total_unique_values_count(&self) -> OperationResult<usize> {
        Ok(self.storage.pairs.len()? as usize)
    }

    fn values_range<'a>(
        &'a self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + 'a> {
        let mut points = Vec::new();
        // Pairs in mapped memory are read as the caller goes on, and it may stop early
        if !reads_as_it_goes(S::kind())
            && self.push_points_of_blocks(&start_bound, &end_bound, &mut points)?
        {
            // The reads end in any order, and of points with equal scores a search keeps the first ones
            points.sort_unstable();
            return Ok(Either::Left(points.into_iter()));
        }
        Ok(Either::Right(self.points_of_pairs(start_bound, end_bound)?))
    }

    fn push_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
        sink: &mut impl PointSink,
    ) -> OperationResult<()> {
        if !self.push_points_of_blocks(&start_bound, &end_bound, sink)? {
            push_all(self.points_of_pairs(start_bound, end_bound)?, sink);
        }
        Ok(())
    }

    fn values_range_bytes(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<Option<u64>> {
        if self.storage.pairs_block_index.is_none() {
            // To tell would take a search in storage
            return Ok(None);
        }
        Ok(Some(self.price_of_range(&start_bound, &end_bound)?))
    }

    /// Reads the range lazily from either end, so that an order_by with a
    /// limit reads about as many pairs as it yields.
    fn orderable_values_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = OperationResult<(T, PointOffsetType)>> + '_>
    {
        let positions = self.range_positions(&start_bound, &end_bound)?;
        Ok(LazyRange::new(self, start_bound, end_bound, positions)
            .map_ok(|Point { val, idx, .. }| (val, idx)))
    }

    /// Cheap `O(log n)` boundary search over the on-disk sorted pairs.
    fn values_range_size(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<usize> {
        let (start, end) = self.values_range_bounds(start_bound, end_bound)?;
        Ok(end - start)
    }

    fn get_histogram(&self) -> &Histogram<T> {
        &self.histogram
    }

    fn get_points_count(&self) -> usize {
        self.storage.point_to_values.len() - self.storage.deleted.deleted_count()
    }

    fn get_max_values_per_point(&self) -> usize {
        self.max_values_per_point
    }

    fn storage_type(&self) -> StorageType {
        StorageType::Mmap {
            layout: ImmutableLayout::Mmap,
        }
    }

    fn ram_usage_bytes(&self) -> usize {
        self.histogram.ram_usage_bytes() + self.storage.ram_usage_bytes()
    }

    fn telemetry_index_type(&self) -> &'static str {
        "mmap_numeric"
    }
}

impl<T: Encodable + Numericable + Default + StoredValue + 'static, S: UniversalRead>
    OnDiskNumericIndex<T, S>
{
    /// Binary search within `[lo, hi)` range of `pairs` storage.
    ///
    /// Returns `Ok(index)` if the element is found, `Err(index)` if not
    /// (where `index` is where the element would be inserted).
    ///
    /// With a block index available, this costs a single contiguous read of
    /// one block; without one it falls back to `O(log n)` random reads spread
    /// across the whole storage.
    fn binary_search_pairs(
        &self,
        bound: &Point<T>,
        lo: usize,
        hi: usize,
    ) -> OperationResult<Result<usize, usize>> {
        if let Some(block_index) = &self.storage.pairs_block_index {
            let block = block_index.find_block(|elem| elem.cmp(bound));
            let block_lo = lo.max(block.start);
            let block_hi = hi.min(block.end);
            if block_lo >= block_hi {
                // The block does not intersect `[lo, hi)`, so the answer
                // saturates to the boundary the block lies beyond.
                return Ok(Err(if block.end <= lo { lo } else { hi }));
            }
            let elems = self.storage.pairs.read(
                ReadRange::new(
                    (block_lo * size_of::<Point<T>>()) as u64,
                    (block_hi - block_lo) as u64,
                ),
                Random,
            )?;
            return Ok(elems
                .binary_search(bound)
                .map(|idx| idx + block_lo)
                .map_err(|idx| idx + block_lo));
        }

        let mut left = lo;
        let mut right = hi;
        while left < right {
            let mid = left + (right - left) / 2;
            let elem = self
                .storage
                .pairs
                .read(ReadRange::one((mid * size_of::<Point<T>>()) as u64), Random)?;
            match elem[0].cmp(bound) {
                std::cmp::Ordering::Less => left = mid + 1,
                std::cmp::Ordering::Equal => return Ok(Ok(mid)),
                std::cmp::Ordering::Greater => right = mid,
            }
        }
        Ok(Err(left))
    }

    /// Find the `[start_index, end_index)` range for the given bounds.
    fn values_range_bounds(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<(usize, usize)> {
        let len = self.storage.pairs.len()? as usize;

        let start_index = match start_bound {
            Bound::Included(bound) => self
                .binary_search_pairs(&bound, 0, len)?
                .unwrap_or_else(|idx| idx),
            Bound::Excluded(bound) => match self.binary_search_pairs(&bound, 0, len)? {
                Ok(idx) => idx + 1,
                Err(idx) => idx,
            },
            Bound::Unbounded => 0,
        };

        if start_index >= len {
            return Ok((len, len));
        }

        let end_index = match end_bound {
            Bound::Included(bound) => match self.binary_search_pairs(&bound, start_index, len)? {
                Ok(idx) => idx + 1,
                Err(idx) => idx,
            },
            Bound::Excluded(bound) => self
                .binary_search_pairs(&bound, start_index, len)?
                .unwrap_or_else(|idx| idx),
            Bound::Unbounded => len,
        };

        Ok((start_index, end_index))
    }

    /// The points of non-deleted pairs within the bounds, by reading the pairs.
    fn points_of_pairs(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl Iterator<Item = PointOffsetType> + '_> {
        Ok(self
            .values_range_iterator(start_bound, end_bound)?
            .map(|point| point.idx)
            .measure_hw(HwMetric::PayloadIndexIoRead, size_of::<Point<T>>()))
    }

    /// Returns an iterator over non-deleted pairs.
    ///
    /// This will read the entire range upfront if it was not already cached.
    fn values_range_iterator(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<impl DoubleEndedIterator<Item = Point<T>> + '_> {
        let iter = match self.read_pairs_in_range(start_bound, end_bound)? {
            Cow::Borrowed(slice) => Either::Left(slice.iter().copied()),
            Cow::Owned(vec) => Either::Right(vec.into_iter()),
        };

        let deleted = &self.storage.deleted;

        Ok(iter.filter(move |point| deleted.is_active(point.idx)))
    }

    /// Reads the pairs within the given bounds.
    ///
    /// With a block index this is one request: see [`Self::range_positions`].
    /// The bounds are then located in RAM.
    fn read_pairs_in_range(
        &self,
        start_bound: Bound<Point<T>>,
        end_bound: Bound<Point<T>>,
    ) -> OperationResult<Cow<'_, [Point<T>]>> {
        let positions = self.range_positions(&start_bound, &end_bound)?;
        let pairs = self.read_pairs(positions)?;
        let start = match &start_bound {
            Bound::Included(bound) => pairs.partition_point(|pair| pair < bound),
            Bound::Excluded(bound) => pairs.partition_point(|pair| pair <= bound),
            Bound::Unbounded => 0,
        };
        let end = match &end_bound {
            Bound::Included(bound) => pairs.partition_point(|pair| pair <= bound),
            Bound::Excluded(bound) => pairs.partition_point(|pair| pair < bound),
            Bound::Unbounded => pairs.len(),
        };
        Ok(subslice(pairs, start..end.max(start)))
    }

    /// Positions holding every pair within the given bounds.
    ///
    /// With a block index, the blocks holding both bounds are known without any
    /// read, and the positions span from the first to the last of them: pairs
    /// outside the bounds at both edges are included. Without one, each bound
    /// is searched in storage and the positions are exact.
    pub(super) fn range_positions(
        &self,
        start_bound: &Bound<Point<T>>,
        end_bound: &Bound<Point<T>>,
    ) -> OperationResult<Range<usize>> {
        let Some(block_index) = &self.storage.pairs_block_index else {
            let (start, end) = self.values_range_bounds(*start_bound, *end_bound)?;
            return Ok(start..end);
        };
        let start = match start_bound {
            Bound::Included(bound) | Bound::Excluded(bound) => {
                block_index.find_block(|elem| elem.cmp(bound)).start
            }
            Bound::Unbounded => 0,
        };
        let end = match end_bound {
            Bound::Included(bound) | Bound::Excluded(bound) => {
                block_index.find_block(|elem| elem.cmp(bound)).end
            }
            Bound::Unbounded => self.storage.pairs.len()? as usize,
        };
        Ok(start..end.max(start))
    }

    /// Number of pairs in one block of storage.
    pub(super) fn pairs_per_block() -> usize {
        std::cmp::max(BLOCK_SIZE_BYTES / size_of::<Point<T>>(), 1)
    }

    /// Reads the pairs at positions `range`.
    pub(super) fn read_pairs(&self, range: Range<usize>) -> OperationResult<Cow<'_, [Point<T>]>> {
        if range.is_empty() {
            return Ok(Cow::Borrowed(&[]));
        }
        Ok(self.storage.pairs.read(
            ReadRange::new(
                (range.start * size_of::<Point<T>>()) as u64,
                range.len() as u64,
            ),
            Random,
        )?)
    }

    pub fn is_cold(&self) -> bool {
        self.cold
    }
}

/// The part of `items` at positions `range`, without copying borrowed data.
fn subslice<T: Clone>(items: Cow<'_, [T]>, range: Range<usize>) -> Cow<'_, [T]> {
    match items {
        Cow::Borrowed(slice) => Cow::Borrowed(&slice[range]),
        Cow::Owned(mut vec) => {
            vec.truncate(range.end);
            vec.drain(..range.start);
            Cow::Owned(vec)
        }
    }
}
