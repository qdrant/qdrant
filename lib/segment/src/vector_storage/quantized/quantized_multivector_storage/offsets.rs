use std::io::Read as _;
use std::ops::DerefMut as _;
use std::path::{Path, PathBuf};

use common::generic_consts::{Random, Sequential};
use common::mmap::{Advice, AdviceSetting, Flusher, MmapSlice};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, MmapFile, MmapFs, OpenOptions, Populate, ReadRange, TypedStorage, UioResult,
    UniversalRead, UniversalReadFs, UniversalWrite,
};
use fs_err as fs;
use memmap2::MmapMut;

use super::{MultivectorOffset, MultivectorOffsetsStorage, MultivectorOffsetsStorageWrite};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::vector_storage::VectorOffsetType;
use crate::vector_storage::chunked_vectors::ChunkedVectors;
use crate::vector_storage::chunked_vectors::read_only::ReadOnlyChunkedVectors;

pub struct MultivectorOffsetsStorageRam {
    offsets: Vec<MultivectorOffset>,
    path: PathBuf,
}

impl MultivectorOffsetsStorageRam {
    pub fn create(
        path: &Path,
        offsets: impl Iterator<Item = MultivectorOffset>,
    ) -> OperationResult<Self> {
        let offsets: Vec<_> = offsets.collect();
        create_offsets_file_from_iter(path, offsets.len(), offsets.iter().cloned())?;
        Ok(MultivectorOffsetsStorageRam {
            path: path.to_path_buf(),
            offsets,
        })
    }

    pub fn load(path: &Path) -> OperationResult<Self> {
        let offsets_file = fs::OpenOptions::new().read(true).write(true).open(path)?;
        let offsets_mmap = unsafe { MmapMut::map_mut(&offsets_file) }?;
        let mut offsets_mmap_type =
            unsafe { MmapSlice::<MultivectorOffset>::try_from(offsets_mmap)? };
        Ok(MultivectorOffsetsStorageRam {
            offsets: offsets_mmap_type.deref_mut().iter().copied().collect(),
            path: path.to_path_buf(),
        })
    }

    /// Check offsets loaded from disk. See [`validate_offsets_count`] and [`validate_offsets`].
    pub fn validate(&self, points_count: usize, inner_vectors_count: usize) -> OperationResult<()> {
        let Self { offsets, path: _ } = self;
        validate_offsets_count(offsets.len(), points_count)?;
        validate_offsets(offsets, 0, inner_vectors_count)
    }

    fn open_options(populate: Populate) -> OpenOptions {
        OpenOptions {
            writeable: false,
            need_sequential: true,
            populate,
            advice: AdviceSetting::Global,
        }
    }

    /// Schedule background prefetch of the offsets file [`Self::open`] reads.
    ///
    /// The open reads the whole file, so the prefetch populates it.
    pub fn preopen(fs: &impl CachedReadFs, path: &Path) -> OperationResult<()> {
        fs.schedule_open(
            path,
            Some(Self::open_options(Populate::PreferBackground)),
            None,
        );
        Ok(())
    }

    /// Load all offsets into RAM through the provided [`UniversalRead`] filesystem,
    /// performing no writes.
    ///
    /// Read-only counterpart of [`Self::load`] used by read-only storages.
    pub fn open<S: UniversalRead>(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
    ) -> OperationResult<Self> {
        let offsets = TypedStorage::<S, MultivectorOffset>::new(fs.open(
            path,
            Self::open_options(Populate::No),
            Default::default(),
        )?);
        Ok(MultivectorOffsetsStorageRam {
            offsets: offsets.read_whole()?.into_owned(),
            path: path.to_path_buf(),
        })
    }
}

impl MultivectorOffsetsStorage for MultivectorOffsetsStorageRam {
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset {
        self.offsets[idx as usize]
    }

    fn for_each_offset(
        &self,
        ids: &[PointOffsetType],
        mut callback: impl FnMut(usize, MultivectorOffset),
    ) -> OperationResult<()> {
        for (index, &id) in ids.iter().enumerate() {
            callback(index, self.get_offset(id));
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.offsets.len()
    }

    fn files(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn heap_size_bytes(&self) -> usize {
        let Self { offsets, path: _ } = self;
        offsets.capacity() * std::mem::size_of::<MultivectorOffset>()
    }
}

impl MultivectorOffsetsStorageWrite for MultivectorOffsetsStorageRam {
    fn upsert_offset(
        &mut self,
        id: PointOffsetType,
        offset: MultivectorOffset,
    ) -> std::io::Result<()> {
        // Skip hardware counter increment because it's a RAM storage.
        if id as usize >= self.len() {
            self.offsets
                .resize(id as usize + 1, MultivectorOffset::default());
        }
        self.offsets[id as usize] = offset;
        Ok(())
    }

    fn flusher(&self) -> Flusher {
        Box::new(|| Ok(()))
    }
}

#[derive(Debug)]
pub struct MultivectorOffsetsStorageMmap<S: UniversalRead = MmapFile> {
    offsets: TypedStorage<S, MultivectorOffset>,
    path: PathBuf,
}

impl MultivectorOffsetsStorageMmap<MmapFile> {
    pub fn create(
        path: &Path,
        offsets: impl Iterator<Item = MultivectorOffset>,
        count: usize,
    ) -> OperationResult<Self> {
        create_offsets_file_from_iter(path, count, offsets)?;
        MultivectorOffsetsStorageMmap::load(path)
    }

    pub fn load(path: &Path) -> OperationResult<Self> {
        Self::open(&MmapFs, path)
    }

    /// Check offsets loaded from disk. See [`validate_offsets_count`] and [`validate_offsets`].
    ///
    /// Reads the file with plain sequential reads in batches, rather than through the mapping,
    /// which is advised for random access and would not read ahead.
    pub fn validate(&self, points_count: usize, inner_vectors_count: usize) -> OperationResult<()> {
        /// Number of offsets to read at once, 512 KiB
        const BATCH_LEN: usize = 64 * 1024;

        let len = self.offsets.len()? as usize;
        validate_offsets_count(len, points_count)?;

        let mut file = fs::File::open(&self.path)?;
        let mut buffer = vec![MultivectorOffset::default(); len.min(BATCH_LEN)];
        for first_id in (0..len).step_by(BATCH_LEN) {
            let batch = &mut buffer[..(len - first_id).min(BATCH_LEN)];
            file.read_exact(bytemuck::cast_slice_mut(batch))?;
            validate_offsets(batch, first_id, inner_vectors_count)?;
        }

        Ok(())
    }
}

impl<S: UniversalRead> MultivectorOffsetsStorageMmap<S> {
    fn open_options(populate: Populate) -> OpenOptions {
        OpenOptions {
            writeable: false,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        }
    }

    /// Schedule background prefetch of the offsets file [`Self::open`] reads.
    ///
    /// The offsets are read lazily; `populate` warms the parked handle for
    /// the `cached` memory placement.
    pub fn preopen(fs: &impl CachedReadFs<File = S>, path: &Path, populate: Populate) {
        fs.schedule_open(path, Some(Self::open_options(populate)), None);
    }

    /// Open the offsets file read-only through the provided [`UniversalRead`] filesystem.
    ///
    /// Performs no writes, making this the entry point used by read-only storages.
    pub fn open(fs: &impl UniversalReadFs<File = S>, path: &Path) -> OperationResult<Self> {
        let offsets = TypedStorage::<S, MultivectorOffset>::new(fs.open(
            path,
            Self::open_options(Populate::No),
            Default::default(),
        )?);

        Ok(Self {
            offsets,
            path: path.to_path_buf(),
        })
    }

    /// Check offsets opened through `S`. See [`validate_offsets_count`] and [`validate_offsets`].
    ///
    /// Same check as [`MultivectorOffsetsStorageMmap::<MmapFile>::validate`], but every read goes
    /// through `S`, for read-only storages. Reads the file in sequential batches.
    pub fn validate_through_read(
        &self,
        points_count: usize,
        inner_vectors_count: usize,
    ) -> OperationResult<()> {
        /// Number of offsets to read at once, 512 KiB
        const BATCH_LEN: usize = 64 * 1024;

        let len = self.offsets.len()? as usize;
        validate_offsets_count(len, points_count)?;

        let ranges = (0..len).step_by(BATCH_LEN).map(|first_id| {
            let batch_len = (len - first_id).min(BATCH_LEN);
            let byte_offset = (first_id * size_of::<MultivectorOffset>()) as u64;
            (first_id, ReadRange::new(byte_offset, batch_len as u64))
        });
        self.offsets
            .read_batch::<_, _, OperationError>(ranges, Sequential, |first_id, batch| {
                validate_offsets(batch, first_id, inner_vectors_count)
            })
    }

    pub fn populate(&self) -> OperationResult<()> {
        Ok(self.offsets.populate()?)
    }

    pub fn clear_cache(&self) -> OperationResult<()> {
        Ok(self.offsets.clear_ram_cache()?)
    }
}

impl<S: UniversalRead> MultivectorOffsetsStorage for MultivectorOffsetsStorageMmap<S> {
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset {
        let offset = self
            .offsets
            .read(
                ReadRange::one(u64::from(idx) * size_of::<MultivectorOffset>() as u64),
                Random,
            )
            .expect("multi-vector offset read");

        let [offset] = offset.as_ref() else {
            unreachable!("multi-vector offsets are stored as a single-element slice");
        };

        *offset
    }

    fn for_each_offset(
        &self,
        ids: &[PointOffsetType],
        mut callback: impl FnMut(usize, MultivectorOffset),
    ) -> OperationResult<()> {
        let ranges = ids.iter().copied().enumerate().map(|(idx, id)| {
            let offset = u64::from(id) * size_of::<MultivectorOffset>() as u64;
            (idx, ReadRange::one(offset))
        });

        self.offsets.read_batch(ranges, Random, |idx, offset| {
            let [offset] = offset else {
                unreachable!("multi-vector offsets are stored as a single-element slice");
            };
            callback(idx, *offset);
            UioResult::Ok(())
        })?;
        Ok(())
    }

    fn len(&self) -> usize {
        self.offsets
            .len()
            .expect("multi-vector offsets length read") as _
    }

    fn files(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        vec![self.path.clone()]
    }

    fn heap_size_bytes(&self) -> usize {
        let Self {
            offsets: _,
            path: _,
        } = self;

        0
    }
}

/// Appendable (chunked) multivector offsets storage, generic over the [`UniversalWrite`]
/// backend `S`. Read-write counterpart of [`MultivectorOffsetsStorageChunkedRead`]; the
/// backend `fs` is supplied by the caller (defaulting to [`MmapFile`]).
pub struct MultivectorOffsetsStorageChunked<S: UniversalWrite + Send + 'static = MmapFile> {
    data: ChunkedVectors<MultivectorOffset, S>,
}

impl<S: UniversalWrite + Send + 'static> MultivectorOffsetsStorageChunked<S> {
    pub fn create(
        fs: S::Fs,
        path: &Path,
        offsets: impl Iterator<Item = MultivectorOffset>,
        in_ram: bool,
    ) -> OperationResult<Self> {
        let mut offsets_storage = Self::load(fs, path, in_ram)?;
        for (id, offset) in offsets.enumerate() {
            offsets_storage.upsert_offset(id as PointOffsetType, offset)?;
        }
        offsets_storage.flusher()()?;
        Ok(offsets_storage)
    }

    pub fn load(fs: S::Fs, path: &Path, in_ram: bool) -> OperationResult<Self> {
        let advice = if in_ram {
            AdviceSetting::from(Advice::Normal)
        } else {
            AdviceSetting::Global
        };
        let data = ChunkedVectors::open(fs, path, 1, advice, Populate::from(in_ram))?;
        Ok(Self { data })
    }

    pub fn populate(&self) -> OperationResult<()> {
        self.data.populate()
    }

    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self { data } = self;
        data.clear_cache()
    }
}

impl<S: UniversalWrite + Send + 'static> MultivectorOffsetsStorage
    for MultivectorOffsetsStorageChunked<S>
{
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset {
        self.data
            .get::<Random>(idx as VectorOffsetType)
            .and_then(|offsets| offsets.first().copied())
            .unwrap_or_default()
    }

    fn for_each_offset(
        &self,
        ids: &[PointOffsetType],
        mut callback: impl FnMut(usize, MultivectorOffset),
    ) -> OperationResult<()> {
        let point_offsets = ids
            .iter()
            .enumerate()
            .map(|(idx, &point_offset)| (idx, point_offset, 1));

        self.data
            .for_each_vector::<Random, _>(point_offsets, |idx, multi_offset| {
                let &[multi_offset] = multi_offset.as_ref() else {
                    unreachable!("multi-vector offsets are stored as vectors of length 1");
                };

                callback(idx, multi_offset);
                Ok(())
            })?;
        Ok(())
    }

    fn len(&self) -> usize {
        self.data.len()
    }

    fn files(&self) -> Vec<PathBuf> {
        self.data.files()
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        self.data.immutable_files()
    }

    fn heap_size_bytes(&self) -> usize {
        let Self { data: _ } = self;
        0
    }
}

impl<S: UniversalWrite + Send + 'static> MultivectorOffsetsStorageWrite
    for MultivectorOffsetsStorageChunked<S>
{
    fn upsert_offset(
        &mut self,
        id: PointOffsetType,
        offset: MultivectorOffset,
    ) -> std::io::Result<()> {
        self.data
            .insert(id as VectorOffsetType, &[offset])
            .map_err(std::io::Error::other)
    }

    fn flusher(&self) -> Flusher {
        let flusher = ChunkedVectors::flusher(&self.data);
        Box::new(move || {
            flusher().map_err(|e| {
                std::io::Error::other(format!("Failed to flush multivector offsets storage: {e}"))
            })?;
            Ok(())
        })
    }
}

/// Read-only counterpart of [`MultivectorOffsetsStorageChunked`], generic over
/// the [`UniversalRead`] backend `S`.
pub struct MultivectorOffsetsStorageChunkedRead<S: UniversalRead> {
    pub(super) data: ReadOnlyChunkedVectors<MultivectorOffset, S>,
}

impl<S: UniversalRead> MultivectorOffsetsStorageChunkedRead<S> {
    pub fn get_offset_opt(&self, idx: PointOffsetType) -> Option<MultivectorOffset> {
        self.data
            .get::<Random>(idx as VectorOffsetType)
            .and_then(|offsets| offsets.first().copied())
    }

    /// Schedule background prefetch of the files [`Self::open`] will read.
    ///
    /// `populate` warms the parked chunks for the `cached` memory placement;
    /// the open itself always maps them lazily.
    pub fn preopen(
        fs: &impl CachedReadFs<File = S>,
        path: &Path,
        populate: Populate,
    ) -> OperationResult<()> {
        ReadOnlyChunkedVectors::<MultivectorOffset, S>::preopen(
            fs,
            path,
            AdviceSetting::Global,
            populate,
        )
    }

    pub fn open(fs: &impl UniversalReadFs<File = S>, path: &Path) -> OperationResult<Self> {
        let data = ReadOnlyChunkedVectors::open(
            fs,
            path,
            1,
            AdviceSetting::Global,
            Populate::No, // TODO(uio): consider `in_ram`?
        )?;
        Ok(Self { data })
    }

    pub fn populate(&self) -> OperationResult<()> {
        self.data.populate()
    }

    pub fn clear_cache(&self) -> OperationResult<()> {
        self.data.clear_cache()
    }
}

impl<S: UniversalRead> MultivectorOffsetsStorage for MultivectorOffsetsStorageChunkedRead<S> {
    fn get_offset(&self, idx: PointOffsetType) -> MultivectorOffset {
        self.get_offset_opt(idx).unwrap_or_default()
    }

    fn for_each_offset(
        &self,
        ids: &[PointOffsetType],
        mut callback: impl FnMut(usize, MultivectorOffset),
    ) -> OperationResult<()> {
        let point_offsets = ids
            .iter()
            .enumerate()
            .map(|(idx, &point_offset)| (idx, point_offset, 1));

        self.data
            .for_each_vector::<Random, _>(point_offsets, |idx, multi_offset| {
                let &[multi_offset] = multi_offset.as_ref() else {
                    unreachable!("multi-vector offsets are stored as vectors of length 1");
                };

                callback(idx, multi_offset);
                Ok(())
            })?;
        Ok(())
    }

    fn len(&self) -> usize {
        self.data.len()
    }

    fn files(&self) -> Vec<PathBuf> {
        self.data.files()
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        self.data.immutable_files()
    }

    fn heap_size_bytes(&self) -> usize {
        self.data.heap_size_bytes()
    }
}

/// Check that there is an offset for each of the `points_count` points.
///
/// Scoring expects an offset for every point and panics otherwise. An immutable storage is
/// always created with one offset per point.
fn validate_offsets_count(offsets_count: usize, points_count: usize) -> OperationResult<()> {
    if offsets_count < points_count {
        return Err(OperationError::inconsistent_storage(format!(
            "Quantized multivector storage has {offsets_count} offsets, but {points_count} points",
        )));
    }
    Ok(())
}

/// Check that every offset only addresses existing inner vectors.
///
/// Scoring expects this and panics otherwise. Offsets loaded from disk may come from a crafted
/// snapshot, so check them before use. `first_id` is the point offset of the first entry in
/// `offsets`.
fn validate_offsets(
    offsets: &[MultivectorOffset],
    first_id: usize,
    inner_vectors_count: usize,
) -> OperationResult<()> {
    for (index, &MultivectorOffset { start, count }) in offsets.iter().enumerate() {
        let in_bounds = start
            .checked_add(count)
            .is_some_and(|end| end as usize <= inner_vectors_count);
        if !in_bounds {
            return Err(OperationError::inconsistent_storage(format!(
                "Quantized multivector offset of point {} addresses {count} inner vectors \
                 starting at {start}, but there are only {inner_vectors_count}",
                first_id + index,
            )));
        }
    }
    Ok(())
}

fn create_offsets_file_from_iter(
    path: &Path,
    count: usize,
    iter: impl Iterator<Item = MultivectorOffset>,
) -> OperationResult<()> {
    path.parent()
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Path must have a parent directory",
            )
        })
        .and_then(fs::create_dir_all)?;

    let offsets_file_size = count * std::mem::size_of::<MultivectorOffset>();
    let offsets_file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        // Don't truncate because we explicitly set the length later
        .truncate(false)
        .open(path)?;
    offsets_file.set_len(offsets_file_size as u64)?;

    let offsets_mmap = unsafe { MmapMut::map_mut(&offsets_file) }?;
    let mut offsets_mmap_type = unsafe { MmapSlice::<MultivectorOffset>::try_from(offsets_mmap)? };
    let offsets_mut: &mut [MultivectorOffset] = offsets_mmap_type.deref_mut();
    for (dst, src) in offsets_mut.iter_mut().zip(iter) {
        *dst = src;
    }
    offsets_mmap_type.flusher()()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offset(start: PointOffsetType, count: PointOffsetType) -> MultivectorOffset {
        MultivectorOffset { start, count }
    }

    #[test]
    fn validate_offsets_bounds() {
        // Ending exactly at the last inner vector is valid, so is an empty multivector at the end
        validate_offsets(&[offset(0, 2), offset(2, 3), offset(5, 0)], 0, 5).unwrap();
        validate_offsets(&[], 0, 0).unwrap();
        validate_offsets(&[offset(0, 0)], 0, 0).unwrap();

        // One past the end, past the end, and overflowing `u32`
        validate_offsets(&[offset(0, 2), offset(2, 4)], 0, 5).unwrap_err();
        validate_offsets(&[offset(6, 0)], 0, 5).unwrap_err();
        validate_offsets(&[offset(1, 0)], 0, 0).unwrap_err();
        validate_offsets(&[offset(u32::MAX, 2)], 0, usize::MAX).unwrap_err();
        validate_offsets(&[offset(0xFFFF_FFF0, 2)], 0, 19_520).unwrap_err();
    }

    #[test]
    fn validate_offsets_count_bounds() {
        validate_offsets_count(3, 3).unwrap();
        validate_offsets_count(4, 3).unwrap();
        validate_offsets_count(2, 3).unwrap_err();
        validate_offsets_count(0, 0).unwrap();
    }

    /// Spans several read batches, with the invalid offset in the last one, in the RAM and mmap
    /// storage.
    #[test]
    fn validate_offsets_storages() {
        let dir = tempfile::Builder::new()
            .prefix("multivector-offsets")
            .tempdir()
            .unwrap();
        let path = dir.path().join("offsets.data");

        let count = 2 * 64 * 1024 + 3;
        let valid = (0..count as PointOffsetType).map(|id| offset(id * 2, 2));
        let inner_vectors_count = count * 2;
        let mut invalid: Vec<_> = valid.clone().collect();
        invalid[count - 2] = offset(inner_vectors_count as PointOffsetType - 1, 2);

        let mmap = MultivectorOffsetsStorageMmap::create(&path, valid.clone(), count).unwrap();
        mmap.validate(count, inner_vectors_count).unwrap();
        mmap.validate(count + 1, inner_vectors_count).unwrap_err();
        drop(mmap);
        let ram = MultivectorOffsetsStorageRam::load(&path).unwrap();
        ram.validate(count, inner_vectors_count).unwrap();
        ram.validate(count + 1, inner_vectors_count).unwrap_err();
        drop(ram);

        fs_err::write(&path, bytemuck::cast_slice(&invalid)).unwrap();
        let err = MultivectorOffsetsStorageMmap::load(&path)
            .unwrap()
            .validate(count, inner_vectors_count)
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!("point {}", count - 2)),
            "{err}"
        );
        let err = MultivectorOffsetsStorageRam::load(&path)
            .unwrap()
            .validate(count, inner_vectors_count)
            .unwrap_err();
        assert!(
            err.to_string().contains(&format!("point {}", count - 2)),
            "{err}"
        );
    }
}
