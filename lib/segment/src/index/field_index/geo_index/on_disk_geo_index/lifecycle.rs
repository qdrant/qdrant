use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use common::ambient::hw::HwMetric;
use common::binary_search::binary_search_by;
use common::bitvec::{BitSlice, DeletedBitVec};
use common::fs::{atomic_save_json, clear_disk_cache};
use common::generic_consts::{Random, Sequential};
use common::iterator_ext::ordering_iterator::OrderingIterator;
use common::mmap::{AdviceSetting, MmapSlice, create_and_ensure_length};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkNotFound, OpenOptions, Populate, ReadRange, SortedBlockIndex, TypedStorage,
    UioResult, UniversalRead, UniversalReadFs, UserData, read_json_via,
};
use fs_err as fs;
use memmap2::MmapMut;

use super::super::cell_checks::{CellPlace, CheckGeoCell, place_of_cell};
use super::super::mutable_geo_index::InMemoryGeoIndex;
use super::{
    BLOCK_POINTS, COUNTS_PER_HASH, COUNTS_PER_HASH_BLOCK_INDEX, Counts, DELETED_PATH,
    OnDiskGeoIndex, POINTS_MAP, POINTS_MAP_BLOCK_INDEX, POINTS_MAP_IDS, PointKeyValue, STATS_PATH,
    Storage, StoredGeoIndexStat,
};
use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::block_points::{BlockPoints, write_block_points};
use crate::index::field_index::deleted_mask::{
    bitor_deleted_mask, deleted_mask_file, preopen_deleted_mask, save_deleted_mask,
};
use crate::index::field_index::file_load::{FileLoad, OpenStage};
use crate::index::field_index::geo_hash::{GeoHash, GeoHashRaw};
use crate::index::field_index::on_disk_point_to_values::OnDiskPointToValues;
use crate::types::{GeoPoint, Memory};

/// Entries of `points_map` to read at once, a megabyte of them, when it is known which to read.
const ENTRIES_PER_CHUNK: usize = (1 << 20) / size_of::<PointKeyValue>();

/// Ids between two ranges to read rather than to begin another read after them: 32 KB.
const IDS_TO_READ_OVER: u32 = (32 << 10) / size_of::<PointOffsetType>() as u32;

/// Entries between two regions to read rather than to begin another read after them: 64 KB.
const ENTRIES_TO_READ_OVER: usize = (64 << 10) / size_of::<PointKeyValue>();

impl<S: UniversalRead> OnDiskGeoIndex<S> {
    pub fn build(
        fs: &S::Fs,
        dynamic_index: InMemoryGeoIndex,
        path: &Path,
        memory: Memory,
        deleted_points: &BitSlice,
    ) -> OperationResult<Self> {
        fs::create_dir_all(path)?;

        let stats_path = path.join(STATS_PATH);
        let counts_per_hash_path = path.join(COUNTS_PER_HASH);
        let points_map_path = path.join(POINTS_MAP);
        let points_map_ids_path = path.join(POINTS_MAP_IDS);

        // Create the point-to-value mapping and persist in the file
        OnDiskPointToValues::<GeoPoint, S>::build_from_iter(
            path,
            dynamic_index
                .point_to_values
                .iter()
                .enumerate()
                .map(|(idx, values)| (idx as PointOffsetType, values.iter())),
        )?;

        {
            let points_map_file = create_and_ensure_length(
                &points_map_path,
                dynamic_index.points_map.len() * size_of::<PointKeyValue>(),
            )?;
            let points_map_file = unsafe { MmapMut::map_mut(&points_map_file)? };
            let mut points_map = unsafe { MmapSlice::<PointKeyValue>::try_from(points_map_file)? };

            let points_map_ids_file = create_and_ensure_length(
                &points_map_ids_path,
                dynamic_index
                    .points_map
                    .values()
                    .map(|v| v.len())
                    .sum::<usize>()
                    * size_of::<PointOffsetType>(),
            )?;
            let points_map_ids_file = unsafe { MmapMut::map_mut(&points_map_ids_file)? };
            let mut points_map_ids =
                unsafe { MmapSlice::<PointOffsetType>::try_from(points_map_ids_file)? };

            let mut ids_offset = 0;
            for (i, (hash, ids)) in dynamic_index.points_map.iter().enumerate() {
                points_map[i].hash = GeoHashRaw::from(*hash);
                points_map[i].ids_start = ids_offset as u32;
                points_map[i].ids_end = (ids_offset + ids.len()) as u32;
                points_map_ids[ids_offset..ids_offset + ids.len()].copy_from_slice(
                    &ids.iter()
                        .map(|v| *v as PointOffsetType)
                        .collect::<Vec<_>>(),
                );
                ids_offset += ids.len();
            }

            SortedBlockIndex::write(&path.join(POINTS_MAP_BLOCK_INDEX), &points_map)?;
            write_block_points(BLOCK_POINTS, path, &points_map, |entry, points| {
                let ids = entry.ids_start as usize..entry.ids_end as usize;
                points.extend_from_slice(&points_map_ids[ids]);
            })?;
        }

        {
            let counts_per_hash_file = create_and_ensure_length(
                &counts_per_hash_path,
                std::cmp::min(
                    dynamic_index.points_per_hash.len(),
                    dynamic_index.values_per_hash.len(),
                ) * size_of::<Counts>(),
            )?;
            let counts_per_hash_file = unsafe { MmapMut::map_mut(&counts_per_hash_file)? };
            let mut counts_per_hash =
                unsafe { MmapSlice::<Counts>::try_from(counts_per_hash_file)? };
            for ((hash, points), dst) in dynamic_index
                .points_per_hash
                .iter()
                .zip(counts_per_hash.iter_mut())
            {
                if let Some(values) = dynamic_index.values_per_hash.get(hash) {
                    dst.hash = GeoHashRaw::from(*hash);
                    dst.points = *points as u32;
                    dst.values = *values as u32;
                }
            }

            SortedBlockIndex::write(&path.join(COUNTS_PER_HASH_BLOCK_INDEX), &counts_per_hash)?;
        }

        save_deleted_mask(
            path,
            DELETED_PATH,
            dynamic_index.point_to_values.len(),
            dynamic_index
                .point_to_values
                .iter()
                .enumerate()
                .filter(|(_, values)| values.is_empty())
                .map(|(idx, _)| idx as PointOffsetType),
        )?;

        atomic_save_json(
            &stats_path,
            &StoredGeoIndexStat {
                points_values_count: dynamic_index.points_values_count,
                max_values_per_point: dynamic_index.max_values_per_point,
            },
        )?;

        Self::open(fs, path, memory, deleted_points)?.ok_or_else(|| {
            OperationError::service_error("Failed to open OnDiskGeoIndex after building it")
        })
    }

    /// What `memory` means for the files of this index.
    ///
    /// `ImmutableGeoIndex::load_from_on_disk` reads every file, so they all follow the
    /// placement.
    fn file_load(memory: Memory) -> FileLoad {
        match memory {
            Memory::Cold => FileLoad::Lazy,
            Memory::Cached | Memory::Pinned => FileLoad::Populate,
        }
    }

    /// The same for the lists of the points of blocks, which `ImmutableGeoIndex` does not read.
    fn block_points_load(memory: Memory) -> FileLoad {
        match memory {
            Memory::Cold | Memory::Pinned => FileLoad::Lazy,
            Memory::Cached => FileLoad::Populate,
        }
    }

    fn file_populate(memory: Memory, stage: OpenStage) -> Populate {
        Self::file_load(memory).populate(stage)
    }

    fn open_options(populate: Populate) -> OpenOptions {
        OpenOptions {
            writeable: false,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        }
    }

    /// Schedule background prefetch of every file [`open`](Self::open) will read.
    ///
    /// Returns `false` when the segment is not in the
    /// on-disk format.
    pub fn preopen(
        fs: &impl CachedReadFs<File = S>,
        path: &Path,
        memory: Memory,
    ) -> OperationResult<bool> {
        // Stats
        let stats_path = path.join(STATS_PATH);
        if !fs.exists(&stats_path)? {
            // If stats file doesn't exist, assume the index doesn't exist on disk
            return Ok(false);
        }
        fs.schedule_open(&stats_path, None, None);

        // Geohash counts, points map, and point-id list
        let options = Self::open_options(Self::file_populate(memory, OpenStage::Preopen));
        fs.schedule_open(&path.join(COUNTS_PER_HASH), Some(options), None);
        fs.schedule_open(&path.join(POINTS_MAP), Some(options), None);
        fs.schedule_open(&path.join(POINTS_MAP_IDS), Some(options), None);

        // Block indexes over the two sorted arrays; optional, absent on old
        // segments
        fs.schedule_open(&path.join(COUNTS_PER_HASH_BLOCK_INDEX), None, None);
        fs.schedule_open(&path.join(POINTS_MAP_BLOCK_INDEX), None, None);

        // Points of the blocks; optional, absent on old segments
        BLOCK_POINTS.preopen(
            fs,
            path,
            Self::open_options(Self::block_points_load(memory).populate(OpenStage::Preopen)),
        );

        // Point to values
        OnDiskPointToValues::<GeoPoint, S>::preopen(
            fs,
            path,
            Self::file_populate(memory, OpenStage::Preopen),
        );

        // "No values" mask
        preopen_deleted_mask(
            fs,
            path,
            DELETED_PATH,
            Self::open_options(Populate::PreferBackground),
        );

        Ok(true)
    }

    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        memory: Memory,
        deleted_points: &BitSlice,
    ) -> OperationResult<Option<Self>> {
        let stats_path = path.join(STATS_PATH);
        let counts_per_hash_path = path.join(COUNTS_PER_HASH);
        let points_map_path = path.join(POINTS_MAP);
        let points_map_ids_path = path.join(POINTS_MAP_IDS);

        let Some(stats) = read_json_via::<_, StoredGeoIndexStat>(fs, &stats_path).ok_not_found()?
        else {
            // If stats file doesn't exist, assume the index doesn't exist on disk
            return Ok(None);
        };

        let open_options = Self::open_options(Self::file_populate(memory, OpenStage::Open));

        let counts_per_hash =
            TypedStorage::new(fs.open(&counts_per_hash_path, open_options, Default::default())?);
        let counts_per_hash_block_index = SortedBlockIndex::open(
            fs,
            &path.join(COUNTS_PER_HASH_BLOCK_INDEX),
            counts_per_hash.len()? as usize,
        )?;
        let points_map =
            TypedStorage::new(fs.open(&points_map_path, open_options, Default::default())?);
        let points_map_block_index = SortedBlockIndex::open(
            fs,
            &path.join(POINTS_MAP_BLOCK_INDEX),
            points_map.len()? as usize,
        )?;
        let block_points = match &points_map_block_index {
            Some(block_index) => BlockPoints::open(
                fs,
                BLOCK_POINTS,
                path,
                Self::open_options(Self::block_points_load(memory).populate(OpenStage::Open)),
                block_index,
            )?,
            None => None,
        };
        let points_map_ids =
            TypedStorage::new(fs.open(&points_map_ids_path, open_options, Default::default())?);
        let point_to_values =
            OnDiskPointToValues::open(fs, path, Self::file_populate(memory, OpenStage::Open))?;

        let mut deleted = deleted_points.to_owned();

        // `deleted` length must match `point_to_values.len()` because it only
        // tracks the index's contents. The id-tracker's deleted mask can be
        // shorter or longer; if shorter, the missing entries default to live
        // (the id-tracker is the source of truth for deletions, and a shorter
        // mask just means it doesn't yet know about those higher offsets).
        deleted.resize(point_to_values.len(), false);
        let compact_deleted_mask = bitor_deleted_mask(
            fs,
            path,
            DELETED_PATH,
            Self::open_options(Self::file_populate(memory, OpenStage::Open)),
            &mut deleted,
        )?;

        Ok(Some(Self {
            path: path.to_owned(),
            storage: Storage {
                counts_per_hash,
                counts_per_hash_block_index,
                points_map,
                points_map_block_index,
                block_points,
                points_map_ids,
                point_to_values,
                deleted: DeletedBitVec::new(deleted),
            },
            points_values_count: stats.points_values_count,
            max_values_per_point: stats.max_values_per_point,
            compact_deleted_mask,
            cold: memory.is_cold(),
        }))
    }

    pub fn check_values_any(
        &self,
        idx: PointOffsetType,
        check_fn: impl Fn(&GeoPoint) -> bool,
    ) -> OperationResult<bool> {
        if self.storage.deleted.is_active(idx) {
            self.storage
                .point_to_values
                .check_values_any(idx, |v| check_fn(v))
        } else {
            Ok(false)
        }
    }

    /// Batched counterpart of [`Self::check_values_any`].
    pub fn for_each_matching_value<U: UserData>(
        &self,
        items: impl Iterator<Item = (U, PointOffsetType)>,
        check_fn: impl Fn(&GeoPoint) -> bool,
        mut on_match: impl FnMut(U, bool),
    ) -> OperationResult<()> {
        self.storage.point_to_values.values_iter_batch(
            items,
            &self.storage.deleted,
            &AtomicBool::new(false),
            |tag, mut values| on_match(tag, values.any(|value| check_fn(&value))),
        )
    }

    pub fn get_values(
        &self,
        idx: u32,
    ) -> OperationResult<Option<impl Iterator<Item = GeoPoint> + '_>> {
        let values = self.storage.point_to_values.values_iter(idx)?;
        Ok(values.map(|iter| iter.map(Cow::into_owned)))
    }

    pub fn values_count(&self, idx: PointOffsetType) -> OperationResult<usize> {
        if !self.storage.deleted.is_active(idx) {
            return Ok(0);
        }
        Ok(self
            .storage
            .point_to_values
            .get_values_count(idx)?
            .unwrap_or(0))
    }

    pub(in super::super) fn points_per_hash(
        &self,
        filter: impl Fn(&(GeoHash, usize)) -> bool,
    ) -> OperationResult<Vec<(GeoHash, usize)>> {
        let counts = self.storage.counts_per_hash.read(
            ReadRange::new(0, self.storage.counts_per_hash.len()?),
            Sequential,
        )?;
        let mut results = Vec::with_capacity(counts.len());
        for count in counts.iter() {
            let pair = (count.hash.normalize(), count.points as usize);
            if filter(&pair) {
                results.push(pair);
            }
        }
        Ok(results)
    }

    pub fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        Ok(self
            .counts_of_hash(hash)?
            .map(|c| c.points as usize)
            .unwrap_or(0))
    }

    pub fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        Ok(self
            .counts_of_hash(hash)?
            .map(|c| c.values as usize)
            .unwrap_or(0))
    }

    /// Counts of all `hashes` in one batched read of their blocks.
    pub fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        mut f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()> {
        let mut emit = |user_data, counts: Option<Counts>| {
            let (points, values) =
                counts.map_or((0, 0), |c| (c.points as usize, c.values as usize));
            f(user_data, points, values);
        };
        let Some(block_index) = &self.storage.counts_per_hash_block_index else {
            for (user_data, hash) in hashes {
                emit(user_data, self.counts_of_hash(hash)?);
            }
            return Ok(());
        };
        let ranges = hashes
            .map(|(user_data, hash)| ((user_data, hash), counts_block_range(block_index, hash)));
        self.storage.counts_per_hash.read_batch(
            ranges,
            Random,
            |(user_data, hash), counts: &[Counts]| {
                emit(user_data, find_counts(counts, hash));
                OperationResult::Ok(())
            },
        )
    }

    fn counts_of_hash(&self, hash: GeoHash) -> OperationResult<Option<Counts>> {
        let len = self.storage.counts_per_hash.len()? as usize;

        if let Some(block_index) = &self.storage.counts_per_hash_block_index {
            let range = counts_block_range(block_index, hash);
            if range.length == 0 {
                return Ok(None);
            }
            let counts = self.storage.counts_per_hash.read(range, Random)?;
            return Ok(find_counts(&counts, hash));
        }

        // Simulate binary search complexity as IO read estimation
        HwMetric::PayloadIndexIoRead
            .bump((len as f32).log2().ceil() as usize * size_of::<Counts>());

        let read_one = |idx| -> OperationResult<Counts> {
            let range = ReadRange::one((idx * size_of::<Counts>()) as u64);
            let value = self.storage.counts_per_hash.read(range, Random)?;
            Ok(value[0])
        };

        let found = binary_search_by(0..len, |idx| {
            read_one(idx).map(|c| c.hash.normalize().cmp(&hash))
        })?;

        if let Ok(index) = found {
            read_one(index).map(Some)
        } else {
            Ok(None)
        }
    }

    pub fn wipe(self) -> OperationResult<()> {
        let files = self.files();
        let path = self.path.clone();
        // drop storage handles before deleting files
        drop(self);
        for file in files {
            fs::remove_file(file)?;
        }
        let _ = fs::remove_dir(path);
        Ok(())
    }

    pub fn files(&self) -> Vec<PathBuf> {
        let mut files = vec![
            deleted_mask_file(&self.path, self.compact_deleted_mask, DELETED_PATH),
            self.path.join(COUNTS_PER_HASH),
            self.path.join(POINTS_MAP),
            self.path.join(POINTS_MAP_IDS),
            self.path.join(STATS_PATH),
        ];
        files.extend(self.optional_files());
        files.extend(self.storage.point_to_values.files());
        files
    }

    pub fn immutable_files(&self) -> Vec<PathBuf> {
        let mut files = vec![
            deleted_mask_file(&self.path, self.compact_deleted_mask, DELETED_PATH),
            self.path.join(COUNTS_PER_HASH),
            self.path.join(POINTS_MAP),
            self.path.join(POINTS_MAP_IDS),
            self.path.join(STATS_PATH),
        ];
        files.extend(self.optional_files());
        files.extend(self.storage.point_to_values.immutable_files());
        files
    }

    /// Paths of the optional sidecar files which are present.
    fn optional_files(&self) -> Vec<PathBuf> {
        let mut files = Vec::new();
        if self.storage.counts_per_hash_block_index.is_some() {
            files.push(self.path.join(COUNTS_PER_HASH_BLOCK_INDEX));
        }
        if self.storage.points_map_block_index.is_some() {
            files.push(self.path.join(POINTS_MAP_BLOCK_INDEX));
        }
        if self.storage.block_points.is_some() {
            files.extend(BLOCK_POINTS.paths(&self.path));
        }
        files
    }

    /// No-op flusher: the on-disk state is build-time only. See the type-level
    /// docs on [`OnDiskGeoIndex`] for the deletion durability contract.
    pub fn flusher(&self) -> Flusher {
        Box::new(|| Ok(()))
    }

    /// Marks `idx` as deleted in the in-memory deletion bitvec.
    ///
    /// Not persisted: on reopen, deletions must be re-supplied via the
    /// `deleted_points` argument to [`Self::open`].
    pub fn remove_point(&mut self, idx: PointOffsetType) {
        self.storage.deleted.mark_deleted(idx);
    }

    /// Return all unique point IDs which have any of the geo-hash prefixes.
    pub(in super::super) fn all_points(
        &self,
        geo_hashes: Vec<GeoHash>,
    ) -> OperationResult<AHashSet<PointOffsetType>> {
        // 128 - Guesstimate to avoid extra allocations on first iterations
        let mut ranges: Vec<Range<u32>> = Vec::with_capacity(128);
        self.for_each_entry(geo_hashes, |_, ids| ranges.push(ids))?;
        // Unique, non-deleted point ids
        let mut points = AHashSet::new();
        self.read_ids(ranges, |id| {
            points.insert(id);
        })?;
        Ok(points)
    }

    /// The points with a value in any of the geo-hash prefixes, in two parts: those with a value
    /// in a cell inside a shape, and those with a value in a cell next to its border. A point of
    /// several values can be in both, and repeat in each.
    pub(super) fn points_by_cell(
        &self,
        geo_hashes: Vec<GeoHash>,
        shape: &dyn CheckGeoCell,
    ) -> OperationResult<(Vec<PointOffsetType>, Vec<PointOffsetType>)> {
        let (mut inside, mut unknown): (Vec<Range<u32>>, Vec<Range<u32>>) = Default::default();
        self.for_each_entry(geo_hashes, |hash, ids| {
            let ranges = match place_of_cell(shape, hash) {
                CellPlace::Inside => &mut inside,
                CellPlace::NearBorder => &mut unknown,
                CellPlace::Outside => return,
            };
            // The ids of the entries lie one after another
            match ranges.last_mut() {
                Some(last) if last.end == ids.start => last.end = ids.end,
                Some(_) | None => ranges.push(ids),
            }
        })?;
        let points_of = |ranges: Vec<Range<u32>>| -> OperationResult<Vec<PointOffsetType>> {
            let mut points = Vec::with_capacity(ranges.iter().map(ExactSizeIterator::len).sum());
            self.read_ids(ranges, |id| points.push(id))?;
            Ok(points)
        };
        Ok((points_of(inside)?, points_of(unknown)?))
    }

    /// Passes the ids of the points that are not deleted from the ascending `ranges` of
    /// `points_map_ids` to `f`.
    pub(super) fn read_ids(
        &self,
        ranges: Vec<Range<u32>>,
        mut f: impl FnMut(PointOffsetType),
    ) -> OperationResult<()> {
        // The ids to read at once, and the places of the ranges in them
        let mut reads: Vec<(Range<u32>, Range<usize>)> = Vec::new();
        for (place, ids) in ranges.iter().enumerate() {
            match reads.last_mut() {
                Some((read, places))
                    if (read.start..=read.end.saturating_add(IDS_TO_READ_OVER))
                        .contains(&ids.start) =>
                {
                    read.end = read.end.max(ids.end);
                    places.end = place + 1;
                }
                Some(_) | None => reads.push((ids.clone(), place..place + 1)),
            }
        }
        let deleted = &self.storage.deleted;
        self.storage.points_map_ids.read_batch(
            reads
                .iter()
                .map(|(read, _)| ReadRange {
                    byte_offset: u64::from(read.start) * size_of::<PointOffsetType>() as u64,
                    length: u64::from(read.end.saturating_sub(read.start)),
                })
                .enumerate(),
            Random,
            |index, values| {
                let (read, places) = &reads[index];
                for ids in &ranges[places.clone()] {
                    let from = (ids.start - read.start) as usize;
                    values
                        .iter()
                        .skip(from)
                        .take(ids.len())
                        .copied()
                        .filter(|&id| deleted.is_active(id))
                        .for_each(&mut f);
                }
                UioResult::Ok(())
            },
        )?;
        Ok(())
    }

    /// Passes every entry of `points_map` with any of the geo-hash prefixes to `f`, ascending: its
    /// hash and its range of `points_map_ids`.
    fn for_each_entry(
        &self,
        mut geo_hashes: Vec<GeoHash>,
        mut f: impl FnMut(GeoHash, Range<u32>),
    ) -> OperationResult<()> {
        if geo_hashes.is_empty() {
            return Ok(());
        }

        let len = self.storage.points_map.len()?;

        geo_hashes.sort_unstable();
        // Drop any prefix that is already subsumed by or equal to an earlier (shorter)
        // one. After this pass the remaining prefixes are pairwise
        // incomparable — no prefix is a prefix of another — so at most one of
        // them can match any given entry.
        geo_hashes.dedup_by(|later, earlier| later.starts_with(*earlier));

        // The `points_map` file is sorted by geohash. We want to collect every
        // entry whose hash has any of `geo_hashes` as a prefix. Since entries
        // are sorted, the matching entries live between:
        // - `start`: the first entry with geohash >= the smallest prefix, and
        // - `end`:   the first entry whose geohash is strictly greater than
        //            the last prefix and is not covered by it.
        //
        // Non-matching entries may be interleaved with matching ones when
        // multiple disjoint prefixes are requested, so we must check each
        // entry individually instead of stopping at the first miss.
        //
        // 0                             start                end           EOF
        // ├───────────────────────────────┼───────────────────┼─────────────┤
        // │<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<│..m..m.mm.....m.mmm│>>>>>>>>>>>>>│
        // │ entries < smallest prefix     │ m = matching      │ past end    │
        // └───────────────────────────────┴───────────────────┴─────────────┘

        // Step 1: find where the entries of the prefixes are, and split that
        // into chunks. A block index tells the blocks of every prefix without
        // a read. Otherwise a binary search finds `start`, and the end is met
        // while reading.
        let chunks: Vec<ReadRange> = if let Some(block_index) = &self.storage.points_map_block_index
        {
            let mut spans: Vec<Range<usize>> = Vec::with_capacity(geo_hashes.len());
            for &prefix in &geo_hashes {
                let first = block_index.find_block(|entry| entry.hash.normalize().cmp(&prefix));
                let last = block_index.find_block(|entry| {
                    let hash = entry.hash.normalize();
                    if hash.starts_with(prefix) {
                        Ordering::Less
                    } else {
                        hash.cmp(&prefix)
                    }
                });
                match spans.last_mut() {
                    Some(span) if first.start <= span.end + ENTRIES_TO_READ_OVER => {
                        span.end = last.end;
                    }
                    Some(_) | None => spans.push(first.start..last.end),
                }
            }
            spans
                .into_iter()
                .flat_map(|span| {
                    let end = span.end;
                    span.step_by(ENTRIES_PER_CHUNK).map(move |start| ReadRange {
                        byte_offset: (start * size_of::<PointKeyValue>()) as u64,
                        length: (end - start).min(ENTRIES_PER_CHUNK) as u64,
                    })
                })
                .collect()
        } else {
            let smallest_hash = geo_hashes[0];
            let start_idx = binary_search_by(0..len, |idx| {
                let range = ReadRange::one(idx * size_of::<PointKeyValue>() as u64);
                let value = self.storage.points_map.read(range, Random)?;
                OperationResult::Ok(value[0].hash.normalize().cmp(&smallest_hash))
            })?
            .unwrap_or_else(|index| index);
            ReadRange {
                byte_offset: start_idx * size_of::<PointKeyValue>() as u64,
                length: len - start_idx,
            }
            .iter_autochunks::<PointKeyValue>()
            .collect()
        };

        // Step 2: read the chunks. They may arrive out of order from the
        // underlying IO, so we reorder them with `OrderingIterator` before
        // inspecting their contents; this lets us stop reading as soon as we
        // walk past the last prefix.
        let chunks = self
            .storage
            .points_map
            .read_iter(chunks.into_iter().enumerate(), Sequential)?;
        let ordered_chunks = OrderingIterator::new(chunks);

        // `prefix_cursor` tracks the largest prefix <= current entry's hash.
        // Since entries are processed in sorted order and prefixes are sorted
        // and pairwise incomparable, the cursor only ever moves forward,
        // giving amortized O(1) matching per entry instead of O(|prefixes|).
        let mut prefix_cursor = 0usize;

        'outer: for chunk_result in ordered_chunks {
            let (_chunk_idx, entries) = chunk_result?;
            for entry in entries.iter() {
                let hash = entry.hash.normalize();

                while prefix_cursor + 1 < geo_hashes.len() && geo_hashes[prefix_cursor + 1] <= hash
                {
                    prefix_cursor += 1;
                }

                let current_prefix = geo_hashes[prefix_cursor];

                if hash.starts_with(current_prefix) {
                    f(hash, entry.ids_start..entry.ids_end);
                } else if prefix_cursor + 1 == geo_hashes.len() && hash > current_prefix {
                    // Past the last prefix with no match: no further entry
                    // can start with any prefix, so we're done.
                    break 'outer;
                }
            }
        }

        Ok(())
    }

    pub fn points_count(&self) -> usize {
        self.storage
            .point_to_values
            .len()
            .saturating_sub(self.storage.deleted.deleted_count())
    }

    pub fn points_values_count(&self) -> usize {
        self.points_values_count
    }

    pub fn max_values_per_point(&self) -> usize {
        self.max_values_per_point
    }

    /// Populate all pages in the storage.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        self.storage.counts_per_hash.populate()?;
        self.storage.points_map.populate()?;
        if let Some(block_points) = &self.storage.block_points {
            block_points.populate()?;
        }
        self.storage.points_map_ids.populate()?;
        self.storage.point_to_values.populate()?;
        Ok(())
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self {
            path,
            storage,
            points_values_count: _,
            max_values_per_point: _,
            compact_deleted_mask,
            cold: _,
        } = self;
        let Storage {
            counts_per_hash,
            counts_per_hash_block_index,
            points_map,
            points_map_block_index,
            block_points,
            points_map_ids,
            point_to_values,
            deleted: _,
        } = storage;
        clear_disk_cache(&deleted_mask_file(
            path,
            *compact_deleted_mask,
            DELETED_PATH,
        ))?;
        counts_per_hash.clear_ram_cache()?;
        if counts_per_hash_block_index.is_some() {
            clear_disk_cache(&path.join(COUNTS_PER_HASH_BLOCK_INDEX))?;
        }
        points_map.clear_ram_cache()?;
        if points_map_block_index.is_some() {
            clear_disk_cache(&path.join(POINTS_MAP_BLOCK_INDEX))?;
        }
        if let Some(block_points) = block_points {
            block_points.clear_cache(BLOCK_POINTS, path)?;
        }
        points_map_ids.clear_ram_cache()?;
        point_to_values.clear_cache()?;
        Ok(())
    }

    pub(crate) fn ram_usage_bytes(&self) -> usize {
        self.storage.ram_usage_bytes()
    }
}

/// The block of `counts_per_hash` that may hold `hash`.
fn counts_block_range(block_index: &SortedBlockIndex<Counts>, hash: GeoHash) -> ReadRange {
    let block = block_index.find_block(|counts| counts.hash.normalize().cmp(&hash));
    HwMetric::PayloadIndexIoRead.bump(block.len() * size_of::<Counts>());
    ReadRange::new(
        (block.start * size_of::<Counts>()) as u64,
        block.len() as u64,
    )
}

fn find_counts(counts: &[Counts], hash: GeoHash) -> Option<Counts> {
    counts
        .binary_search_by(|counts| counts.hash.normalize().cmp(&hash))
        .ok()
        .map(|idx| counts[idx])
}
