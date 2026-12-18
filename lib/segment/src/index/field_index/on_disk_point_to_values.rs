use std::borrow::Cow;
use std::cmp::max;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use common::ambient::hw::HwMetric;
use common::bitvec::{BitVec, DeletedBitVec};
use common::ext::ResultOptionExt;
use common::generic_consts::Random;
use common::mmap::{AdviceSetting, create_and_ensure_length, open_write_mmap};
use common::types::PointOffsetType;
use common::universal_io::{
    self, CachedReadFs, OpenOptions, Populate, ReadOnly, ReadRange, UniversalIoError,
    UniversalRead, UniversalReadFs, UserData,
};
use zerocopy::IntoBytes;

use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};

const POINT_TO_VALUES_PATH: &str = "point_to_values.bin";
const NOT_ENOUGH_BYTES_ERROR_MESSAGE: &str = "Not enough bytes to operate with slice in file `point_to_values.bin`. Is the storage corrupted?";
const PADDING_SIZE: usize = 4096;
/// Smallest batch of per-point reads worth a prefetch hint.
const MIN_PREFETCH_BATCH: usize = 64;

/// Trait for values that can be stored in a file. It's used in `StoredPointToValues` to store values.
pub trait StoredValue: ToOwned {
    /// Get the size in bytes that the value will take when stored in a slice.
    fn stored_size(value: &Self) -> usize;

    /// Read one value from the beginning of the bytes slice.
    fn read_from_prefix(bytes: &[u8]) -> Option<&Self>;

    /// Write the value into the beginning of the bytes slice. The slice must have enough capacity for the value.
    fn write_to_prefix(&self, bytes: &mut [u8]) -> Option<()>;
}

impl<T: bytemuck::Pod> StoredValue for T {
    fn stored_size(_value: &Self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn read_from_prefix(bytes: &[u8]) -> Option<&Self> {
        bytemuck::try_cast_slice(bytes).ok()?.first()
    }

    fn write_to_prefix(&self, bytes: &mut [u8]) -> Option<()> {
        let value_bytes = bytemuck::bytes_of(self);
        <[u8] as zerocopy::IntoBytes>::write_to_prefix(value_bytes, bytes).ok()
    }
}

impl StoredValue for str {
    fn stored_size(value: &str) -> usize {
        value.len() + std::mem::size_of::<u32>()
    }

    fn read_from_prefix(bytes: &[u8]) -> Option<&Self> {
        let (len, rest) = <u32 as zerocopy::FromBytes>::read_from_prefix(bytes).ok()?;
        std::str::from_utf8(rest.get(..len as usize)?).ok()
    }

    fn write_to_prefix(&self, bytes: &mut [u8]) -> Option<()> {
        <u32 as zerocopy::IntoBytes>::write_to_prefix(&(self.len() as u32), bytes).ok()?;
        bytes
            .get_mut(std::mem::size_of::<u32>()..std::mem::size_of::<u32>() + self.len())?
            .copy_from_slice(self.as_bytes());
        Some(())
    }
}

/// Flattened on-disk points-to-values map
/// It's an analogue of `Vec<Vec<N>>` but in a file, read through `UniversalRead`.
/// This structure is immutable.
/// It's used in on-disk field indices like `UniversalMapIndex`, `UniversalNumericIndex`, etc to store points-to-values map.
/// This structure is not generic to avoid boxing lifetimes for `&str` values.
pub struct OnDiskPointToValues<T: StoredValue + ?Sized, S: UniversalRead> {
    file_name: PathBuf,
    store: ReadOnly<S>,
    header: Header,
    phantom: std::marker::PhantomData<T>,
}

/// Memory and IO overhead of reading one point's values range entry.
pub const PTV_ACCESS_OVERHEAD: usize = size_of::<PointValuesRange>();

#[repr(C)]
#[derive(Copy, Clone, Debug, Default, bytemuck::Pod, bytemuck::Zeroable)]
struct PointValuesRange {
    start: u64,
    count: u64,
}

#[repr(C)]
#[derive(Copy, Clone, Debug, bytemuck::Pod, bytemuck::Zeroable)]
struct Header {
    ranges_start: u64,
    points_count: u64,
}

impl<T, S> OnDiskPointToValues<T, S>
where
    T: StoredValue + ?Sized,
    S: UniversalRead,
{
    fn open_options(populate: Populate) -> OpenOptions {
        // Default a lazy open to partially populating the header.
        let populate = populate.or_partial(0..size_of::<Header>() as u64);

        OpenOptions {
            writeable: false,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        }
    }

    pub fn build_from_iter<'a>(
        path: &Path,
        iter: impl Iterator<Item = (PointOffsetType, impl Iterator<Item = &'a T>)> + Clone,
    ) -> OperationResult<()>
    where
        T: 'a,
    {
        // calculate file size
        let mut points_count: usize = 0;
        let mut values_size = 0;
        for (point_id, values) in iter.clone() {
            points_count = max(points_count, (point_id + 1) as usize);
            values_size += values.map(|v| T::stored_size(v)).sum::<usize>();
        }
        let ranges_size = points_count * std::mem::size_of::<PointValuesRange>();
        let file_size = PADDING_SIZE + ranges_size + values_size;

        // create new file and mmap
        let file_name = path.join(POINT_TO_VALUES_PATH);
        create_and_ensure_length(&file_name, file_size)?;
        let mut mmap = open_write_mmap(&file_name, AdviceSetting::Global, false)?;

        // fill mmap file data
        let header = Header {
            ranges_start: PADDING_SIZE as u64,
            points_count: points_count as u64,
        };
        bytemuck::bytes_of(&header)
            .write_to_prefix(mmap.as_mut())
            .map_err(|_| OperationError::service_error(NOT_ENOUGH_BYTES_ERROR_MESSAGE))?;

        // counter for values offset
        let mut point_values_offset = header.ranges_start as usize + ranges_size;
        for (point_id, values) in iter {
            let start = point_values_offset;
            let mut values_count = 0;
            for value in values {
                values_count += 1;
                let bytes = mmap
                    .get_mut(point_values_offset..)
                    .ok_or_else(|| OperationError::service_error(NOT_ENOUGH_BYTES_ERROR_MESSAGE))?;
                value
                    .write_to_prefix(bytes)
                    .ok_or_else(|| OperationError::service_error(NOT_ENOUGH_BYTES_ERROR_MESSAGE))?;
                point_values_offset += T::stored_size(value);
            }

            let range = PointValuesRange {
                start: start as u64,
                count: values_count as u64,
            };
            mmap.get_mut(
                header.ranges_start as usize
                    + point_id as usize * std::mem::size_of::<PointValuesRange>()..,
            )
            .and_then(|bytes| range.write_to_prefix(bytes))
            .ok_or_else(|| OperationError::service_error(NOT_ENOUGH_BYTES_ERROR_MESSAGE))?;
        }

        mmap.flush()?;

        Ok(())
    }

    pub fn preopen(fs: &impl CachedReadFs<File = S>, dir: &Path, populate: Populate) {
        let file_name = dir.join(POINT_TO_VALUES_PATH);
        fs.schedule_open(&file_name, Some(Self::open_options(populate)), None);
    }

    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        dir: &Path,
        populate: Populate,
    ) -> OperationResult<Self> {
        let file_name = dir.join(POINT_TO_VALUES_PATH);

        let open_options = common::universal_io::OpenOptions {
            writeable: false,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        };

        let store = ReadOnly::open(fs, &file_name, open_options, Default::default())?;

        let header: Header = store.read(ReadRange::one(0), Random)?[0];

        // All ranges must lie in the file, so offsets computed from them can't overflow
        let ranges_end = header
            .points_count
            .checked_mul(size_of::<PointValuesRange>() as u64)
            .and_then(|ranges_len| ranges_len.checked_add(header.ranges_start));
        let file_len = store.len::<u8>()?;
        if !ranges_end.is_some_and(|ranges_end| ranges_end <= file_len) {
            return Err(OperationError::service_error(
                NOT_ENOUGH_BYTES_ERROR_MESSAGE,
            ));
        }

        Ok(Self {
            file_name,
            store,
            header,
            phantom: std::marker::PhantomData,
        })
    }

    pub fn files(&self) -> Vec<PathBuf> {
        vec![self.file_name.clone()]
    }

    pub fn immutable_files(&self) -> Vec<PathBuf> {
        // `MmapPointToValues` is immutable
        vec![self.file_name.clone()]
    }

    pub fn check_values_any(
        &self,
        point_id: PointOffsetType,
        check_fn: impl Fn(&T) -> bool,
    ) -> OperationResult<bool> {
        let Some(mut values_iter) = self.values_iter(point_id)? else {
            return Ok(false);
        };

        while let Some(satisfy) = values_iter.map_next(&check_fn) {
            if satisfy {
                return Ok(true);
            }
        }

        Ok(false)
    }

    pub fn values_iter(
        &self,
        point_id: PointOffsetType,
    ) -> OperationResult<Option<ValuesIter<'_, T>>> {
        // first, get range of values for point
        let Some((bytes_range, count)) = self.get_bytes_range(point_id)?.map(|(range, count)| {
            let range = universal_io::ReadRange {
                byte_offset: range.start,
                length: range.end - range.start,
            };
            // Measure IO overhead of `self.get_bytes_range()` and the length of the values
            HwMetric::PayloadIndexIoRead.bump(PTV_ACCESS_OVERHEAD + range.length as usize);

            (range, count)
        }) else {
            return Ok(None);
        };

        let bytes = self.store.read(bytes_range, Random)?;

        let iter = ValuesIter::new(bytes, count);

        Ok(Some(iter))
    }

    /// Batched counterpart of [`Self::values_iter`].
    ///
    /// Calls `f` exactly once per input item, even for deleted/missing points.
    pub fn values_iter_batch<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        deleted: &DeletedBitVec,
        is_stopped: &AtomicBool,
        mut f: impl FnMut(U, ValuesIter<'_, T>),
    ) -> OperationResult<()> {
        let points_count = self.header.points_count as PointOffsetType;
        let ranges_start = self.header.ranges_start;
        let file_len = self.store.len::<u8>()?;

        // Batch 1: Resolve each values' range and count
        let mut value_reads = Vec::with_capacity(items.size_hint().0.min(10_000));
        let range_reads = items.filter_map(|(user_data, point_id)| {
            if point_id >= points_count || !deleted.is_active(point_id) {
                f(user_data, ValuesIter::empty());
                return None;
            }

            let byte_offset =
                ranges_start + u64::from(point_id) * size_of::<PointValuesRange>() as u64;

            // Fetch 2 `PointValuesRange` entries per id, so we can get range start..end.
            // In case of being the last entry, we will do start..file_len
            let length = if point_id + 1 < points_count { 2 } else { 1 };
            Some((user_data, ReadRange::new(byte_offset, length)))
        });
        let range_reads = self.prefetch::<PointValuesRange, _>(range_reads);
        self.store
            .read_batch(range_reads, Random, |user_data, ranges| {
                check_process_stopped(is_stopped)?;
                let PointValuesRange { start, count } = ranges[0];

                // Use next point's start as end offset for this one.
                let end = ranges.get(1).map_or(file_len, |next| next.start);
                // A corrupt file may have values that end before they start
                let Some(length) = end.checked_sub(start) else {
                    return Err(OperationError::from(UniversalIoError::OutOfBounds {
                        start,
                        end,
                        elements: file_len as usize,
                    }));
                };

                // Mirror `values_iter`: account the per-point access overhead
                // plus the length of the values.
                HwMetric::PayloadIndexIoRead.bump(PTV_ACCESS_OVERHEAD + length as usize);

                // Note: if `count == 0`, we'd better call `f` right away, but
                // `f` is already mut-borrowed in the iterator above. So,
                // instead we schedule redundant 0-length read. These 0-length
                // reads are unlikely to happen in hot loops since empty points
                // usually marked in `deleted`.
                value_reads.push((user_data, count as usize, ReadRange::new(start, length)));

                Ok(())
            })?;
        check_process_stopped(is_stopped)?;

        // Batch 2: Read and pass the values to the callback as `ValuesIter`s.
        let value_reads = self.prefetch::<u8, _>(
            value_reads
                .into_iter()
                .map(|(user_data, count, range)| ((user_data, count), range)),
        );
        self.store
            .read_batch(value_reads, Random, |(user_data, count), bytes| {
                check_process_stopped(is_stopped)?;
                f(user_data, ValuesIter::new(Cow::Borrowed(bytes), count));
                OperationResult::Ok(())
            })?;

        Ok(())
    }

    /// Collect a batch of reads and ask the storage to fetch all their pages before
    /// they are read one by one, so a cold batch waits for overlapping IO instead of
    /// one synchronous fault per item. The batch goes out in file order, so a remote
    /// store can fetch adjacent blocks in one request.
    ///
    /// Batches smaller than [`MIN_PREFETCH_BATCH`] (graph search checks a dozen
    /// neighbours at a time) are passed through without a hint. The storage itself
    /// skips the hint when the file is resident.
    fn prefetch<Item: bytemuck::Pod, U>(
        &self,
        reads: impl Iterator<Item = (U, ReadRange)>,
    ) -> impl Iterator<Item = (U, ReadRange)> {
        let mut reads: Vec<_> = reads.collect();
        if reads.len() >= MIN_PREFETCH_BATCH {
            reads.sort_unstable_by_key(|(_, range)| range.byte_offset);
            self.store.will_need(
                reads
                    .iter()
                    .map(|(_, range)| range.into_byte_range::<Item>()),
            );
        }
        reads.into_iter()
    }

    pub fn get_values_count(&self, point_id: PointOffsetType) -> OperationResult<Option<usize>> {
        self.get_range(point_id)
            .map_some(|range| range.count as usize)
    }

    pub fn len(&self) -> usize {
        self.header.points_count as usize
    }

    /// Approximate RAM usage in bytes. Data is mmap-backed, so no significant
    /// heap allocations; on-disk data is accounted via `files()`.
    pub fn ram_usage_bytes(&self) -> usize {
        let Self {
            file_name: _,
            store: _,
            header: _,
            phantom: _,
        } = self;
        0
    }

    fn get_range(&self, point_id: PointOffsetType) -> OperationResult<Option<PointValuesRange>> {
        if point_id < self.header.points_count as PointOffsetType {
            let range_offset = (self.header.ranges_start as usize)
                + (point_id as usize) * size_of::<PointValuesRange>();

            let range = self
                .store
                .read(ReadRange::one(range_offset as u64), Random)?[0];
            Ok(Some(range))
        } else {
            Ok(None)
        }
    }

    /// Byte range of the values of `point_id`, along with the number of values in it.
    fn get_bytes_range(
        &self,
        point_id: PointOffsetType,
    ) -> OperationResult<Option<(Range<u64>, usize)>> {
        let Some(PointValuesRange { start, count }) = self.get_range(point_id)? else {
            return Ok(None);
        };

        // Use next point's start as end offset for this one.
        let end = match self.get_range(point_id + 1).map_some(|range| range.start)? {
            Some(end) => end,
            None => {
                // if there is no next point, then use end of file
                self.store.len::<u8>()?
            }
        };

        // A corrupt file may have values that end before they start
        if start > end {
            return Err(OperationError::service_error(format!(
                "Values of point {point_id} in `{POINT_TO_VALUES_PATH}` end before they start. Is the storage corrupted?",
            )));
        }

        Ok(Some((start..end, count as usize)))
    }

    /// Populate all pages in the mmap.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        self.store.populate().map_err(Into::into)
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self {
            file_name: _,
            store,
            header: _,
            phantom: _,
        } = self;
        store.clear_ram_cache().map_err(OperationError::from)?;
        Ok(())
    }

    /// Read every point's values in batches, invoking `f` once per point that
    /// has at least one value.
    pub fn for_all_points_values(
        &self,
        mut f: impl FnMut(PointOffsetType, ValuesIter<'_, T>),
    ) -> OperationResult<()> {
        // Report deleted points with values too.
        let blank_bitmask = DeletedBitVec::new(BitVec::repeat(false, self.len()));
        self.values_iter_batch(
            (0..self.len() as PointOffsetType).map(|point_id| (point_id, point_id)),
            &blank_bitmask,
            &AtomicBool::new(false),
            |point_id, values| {
                if values.count > 0 {
                    f(point_id, values);
                }
            },
        )
    }
}

pub struct ValuesIter<'a, T: ?Sized> {
    bytes: Cow<'a, [u8]>,
    start: usize,
    count: usize,
    _type: std::marker::PhantomData<T>,
}

impl<'a, T: StoredValue + ?Sized + 'a> ValuesIter<'a, T> {
    fn empty() -> Self {
        Self {
            bytes: Cow::Borrowed(&[]),
            start: 0,
            count: 0,
            _type: std::marker::PhantomData,
        }
    }

    fn new(bytes: Cow<'a, [u8]>, count: usize) -> Self {
        Self {
            bytes,
            start: 0,
            count,
            _type: std::marker::PhantomData,
        }
    }

    /// Similar to [`Iterator::next()`], but immediately process the reference, so that we don't
    /// need to `Cow` the value to be able to return it.
    fn map_next<U>(&mut self, map: impl Fn(&T) -> U) -> Option<U> {
        if self.count == 0 {
            return None;
        }

        let value = T::read_from_prefix(self.bytes.get(self.start..)?)?;

        let out = map(value);

        self.start += T::stored_size(value);
        self.count = self.count.saturating_sub(1);

        Some(out)
    }
}

impl<'a, T: StoredValue + ?Sized + 'a> Iterator for ValuesIter<'a, T> {
    type Item = Cow<'a, T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.count == 0 {
            return None;
        }

        let cow = match &self.bytes {
            Cow::Borrowed(slice) => Cow::Borrowed(T::read_from_prefix(slice.get(self.start..)?)?),
            Cow::Owned(vec) => Cow::Owned(T::read_from_prefix(vec.get(self.start..)?)?.to_owned()),
        };

        self.start += T::stored_size(cow.as_ref());
        self.count = self.count.saturating_sub(1);

        Some(cow)
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Borrow;
    use std::sync::atomic::Ordering;

    use common::ambient;
    use common::ambient::trace::Op;
    #[cfg(target_os = "linux")]
    use common::universal_io::IoUringFs;
    use common::universal_io::{MmapFile, MmapFs};
    use itertools::Itertools;
    use tempfile::Builder;

    use super::*;
    use crate::fixtures::cold_fs_fixtures::{ColdFile, ColdFs};
    use crate::types::GeoPoint;

    #[test]
    fn test_point_to_values() {
        let gp = |x, y| GeoPoint::new_unchecked(x, y);

        let str_data: &[&[&str]] = &[
            &["fox", "driver", "point", "it", "box"],
            &["alice", "red", "yellow", "blue", "apple"],
            &["box", "qdrant", "line", "bash", "reproduction"],
            &["list", "vitamin", "one", "two", "three"],
            &["tree", "metallic", "ownership"],
            &[],
            &["slice"],
            &["red", "pink"],
        ];
        let geo_data = &[
            vec![gp(6., 2.), gp(4., 3.), gp(2., 5.), gp(8., 7.), gp(1., 9.)],
            vec![gp(8., 1.), gp(3., 3.), gp(5., 9.), gp(1., 8.), gp(7., 2.)],
            vec![gp(6., 3.), gp(4., 4.), gp(3., 7.), gp(1., 2.), gp(4., 8.)],
            vec![gp(1., 3.), gp(3., 9.), gp(7., 0.)],
            vec![],
            vec![gp(8., 5.)],
            vec![gp(9., 4.)],
        ];

        let str_data = str_data
            .iter()
            .map(|arr| arr.iter().map(|s| s.to_string()).collect_vec())
            .collect_vec();

        check_point_to_values::<str, _>(&MmapFs, &str_data);
        #[cfg(target_os = "linux")]
        check_point_to_values::<str, _>(&IoUringFs, &str_data);

        check_point_to_values::<GeoPoint, _>(&MmapFs, geo_data);
        #[cfg(target_os = "linux")]
        check_point_to_values::<GeoPoint, _>(&IoUringFs, geo_data);
    }

    fn check_point_to_values<T, Fs>(fs: &Fs, values: &[Vec<T::Owned>])
    where
        T: StoredValue + ?Sized,
        T::Owned: Borrow<T> + PartialEq + std::fmt::Debug,
        Fs: UniversalReadFs,
    {
        let dir = Builder::new().prefix("point_to_values").tempdir().unwrap();
        OnDiskPointToValues::<T, Fs::File>::build_from_iter(
            dir.path(),
            values
                .iter()
                .enumerate()
                .map(|(id, values)| (id as PointOffsetType, values.iter().map(|s| s.borrow()))),
        )
        .unwrap();
        let ppv = OnDiskPointToValues::<T, Fs::File>::open(fs, dir.path(), Populate::No).unwrap();

        // Roundtrip check
        for (idx, values) in values.iter().enumerate() {
            let v = ambient::test(|| ppv.values_iter(idx as PointOffsetType))
                .unwrap()
                .unwrap()
                .map(Cow::into_owned)
                .collect_vec();
            assert_eq!(&v, values, "roundtrip check");
        }

        // `values_iter_batch` check
        {
            // The callback should be called with an empty iterator even in
            // these edge cases:
            // 1. Point deleted via bitvec.
            let deleted_id = values.iter().position(|vals| !vals.is_empty()).unwrap();
            // 2. Non-deleted point with no values. (just assert that it exists in the input)
            let _empty_id = values.iter().position(|vals| vals.is_empty()).unwrap();
            // 3. Large ID. (out-of-range)
            let large_id = values.len() + 100;

            let mut deleted = DeletedBitVec::new(BitVec::repeat(false, values.len()));
            deleted.mark_deleted(deleted_id as PointOffsetType);

            // Run `values_iter_batch` and store its results into
            let mut reported = Vec::new();
            ambient::test(|| {
                ppv.values_iter_batch(
                    (0..values.len()).chain([large_id]).map(|id| (id, id as _)),
                    &deleted,
                    &AtomicBool::new(false),
                    |id, vals| reported.push((id, vals.map(Cow::into_owned).collect_vec())),
                )
            })
            .unwrap();
            reported.sort_unstable_by_key(|&(id, _)| id);

            // Compare with expected
            let mut expected = Vec::new();
            for (id, vals) in values.iter().enumerate() {
                let vals = vals.iter().map(|v| v.borrow().to_owned()).collect_vec();
                expected.push((id, vals));
            }
            expected[deleted_id].1.clear();
            expected.push((large_id, vec![]));
            assert_eq!(reported, expected);
        }
    }

    /// Points of the corruption tests, each with three values
    const POINTS: usize = 10;

    /// Build a map of `POINTS` points in a new directory, and return it with the file
    fn build_u32() -> (tempfile::TempDir, PathBuf) {
        let dir = Builder::new().prefix("point_to_values").tempdir().unwrap();
        let values = (0..POINTS as u32).map(|i| [i, i + 1, i + 2]).collect_vec();
        OnDiskPointToValues::<u32, MmapFile>::build_from_iter(
            dir.path(),
            values
                .iter()
                .enumerate()
                .map(|(id, values)| (id as PointOffsetType, values.iter())),
        )
        .unwrap();
        let path = dir.path().join(POINT_TO_VALUES_PATH);
        (dir, path)
    }

    fn write_u64(path: &Path, byte_offset: usize, value: u64) {
        let mut bytes = fs_err::read(path).unwrap();
        bytes[byte_offset..byte_offset + size_of::<u64>()].copy_from_slice(&value.to_ne_bytes());
        fs_err::write(path, bytes).unwrap();
    }

    /// A header with ranges beyond the end of the file, for example from a damaged snapshot, must
    /// fail to open. Offsets computed from it could overflow.
    #[rstest::rstest]
    #[case::ranges_start(0, u64::MAX - 8)]
    #[case::ranges_start_past_end(0, 1 << 20)]
    #[case::points_count(8, u64::MAX)]
    #[case::points_count_past_end(8, 1 << 20)]
    fn test_open_rejects_ranges_beyond_file(#[case] byte_offset: usize, #[case] value: u64) {
        let (dir, path) = build_u32();
        write_u64(&path, byte_offset, value);

        let opened = OnDiskPointToValues::<u32, MmapFile>::open(&MmapFs, dir.path(), Populate::No);
        assert!(opened.is_err());
    }

    /// Values ending before they start, for example after part of the file is zeroed, must make
    /// reading them fail, not panic.
    #[test]
    fn test_values_ending_before_start_fail_to_read() {
        let (dir, path) = build_u32();

        // Point 1 starts at 0, so the values of point 0 end before they start
        let ranges_start = PADDING_SIZE as u64;
        write_u64(
            &path,
            ranges_start as usize + size_of::<PointValuesRange>(),
            0,
        );

        let ptv =
            OnDiskPointToValues::<u32, MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
        let _scope = ambient::test_guard();

        assert!(ptv.values_iter(0).is_err());
        assert!(ptv.check_values_any(0, |_| true).is_err());
        assert!(ptv.for_all_points_values(|_, _| ()).is_err());

        // Others are unaffected
        let values = ptv
            .values_iter(5)
            .unwrap()
            .unwrap()
            .map(Cow::into_owned)
            .collect_vec();
        assert_eq!(values, [5, 6, 7]);
    }

    /// A stop raised during a batched read ends it at the next completed read.
    #[test]
    fn test_values_iter_batch_stops() {
        let (dir, _path) = build_u32();
        let ptv =
            OnDiskPointToValues::<u32, MmapFile>::open(&MmapFs, dir.path(), Populate::No).unwrap();
        let _scope = ambient::test_guard();
        let deleted = DeletedBitVec::new(BitVec::repeat(false, POINTS));
        let items = || (0..POINTS as PointOffsetType).map(|id| (id, id));

        let is_stopped = AtomicBool::new(false);
        let mut called = 0;
        let result = ptv.values_iter_batch(items(), &deleted, &is_stopped, |_, _| {
            called += 1;
            is_stopped.store(true, Ordering::Relaxed);
        });
        assert!(matches!(result, Err(OperationError::Cancelled { .. })));
        assert_eq!(called, 1);

        let result = ptv.values_iter_batch(items(), &deleted, &is_stopped, |_, _| called += 1);
        assert!(matches!(result, Err(OperationError::Cancelled { .. })));
        assert_eq!(called, 1);
    }

    /// A cold batch in random order makes as many requests as one in file order.
    #[test]
    fn test_values_iter_batch_cold_requests() {
        const N: PointOffsetType = 20_000;
        let _scope = ambient::test_guard();
        let dir = Builder::new().prefix("point_to_values").tempdir().unwrap();
        let values = (0..N).map(|id| [id]).collect_vec();
        OnDiskPointToValues::<u32, MmapFile>::build_from_iter(
            dir.path(),
            values
                .iter()
                .enumerate()
                .map(|(id, v)| (id as PointOffsetType, v.iter())),
        )
        .unwrap();
        let deleted = DeletedBitVec::new(BitVec::repeat(false, N as usize));
        let requests = |ids: Vec<PointOffsetType>| {
            let cold = ColdFs::new(dir.path());
            let ptv =
                OnDiskPointToValues::<u32, ColdFile>::open(&cold.fs, dir.path(), Populate::No)
                    .unwrap();
            let items = ids.into_iter().map(|id| (id, id));
            let (result, cost) = cold.measure(|| {
                ptv.values_iter_batch(items, &deleted, &AtomicBool::new(false), |_, _| ())
            });
            result.unwrap();
            cost.requests.op(Op::Read).started
        };
        let shuffled = (0..N).map(|i| i * 7919 % N).collect();
        assert_eq!(requests(shuffled), requests((0..N).collect()));
    }
}
