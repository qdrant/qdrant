use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use ahash::{AHashMap, AHashSet};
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

use super::super::mutable_geo_index::InMemoryGeoIndex;
use super::{
    COUNTS_PER_HASH, COUNTS_PER_HASH_BLOCK_INDEX, Counts, DELETED_PATH, LegacyBoundaryOverlay,
    OnDiskGeoIndex, POINTS_MAP, POINTS_MAP_BLOCK_INDEX, POINTS_MAP_IDS, PointKeyValue, STATS_PATH,
    Storage, StoredGeoIndexStat,
};
use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::deleted_mask::{
    bitor_deleted_mask, deleted_mask_file, preopen_deleted_mask, save_deleted_mask,
};
use crate::index::field_index::file_load::{FileLoad, OpenStage};
use crate::index::field_index::geo_hash::{
    GeoHash, GeoHashRaw, encode_legacy_max_precision, encode_max_precision,
    has_remapped_geo_boundary, may_contain_legacy_boundary,
};
use crate::index::field_index::on_disk_point_to_values::OnDiskPointToValues;
use crate::types::{GeoPoint, Memory};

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
                inner_upper_boundaries: true,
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

        let legacy_encoding = !stats.inner_upper_boundaries;
        let mut index = Self {
            path: path.to_owned(),
            storage: Storage {
                counts_per_hash,
                counts_per_hash_block_index,
                points_map,
                points_map_block_index,
                points_map_ids,
                point_to_values,
                deleted: DeletedBitVec::new(deleted),
            },
            points_values_count: stats.points_values_count,
            max_values_per_point: stats.max_values_per_point,
            compact_deleted_mask,
            cold: memory.is_cold(),
            legacy_encoding,
            legacy_overlay: None,
        };
        if legacy_encoding && !memory.is_heap() {
            index.legacy_overlay = index.build_legacy_overlay()?;
        }
        Ok(Some(index))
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

    fn apply_counts_delta(&self, hash: GeoHash, base: Option<Counts>) -> (usize, usize) {
        let (mut points, mut values) =
            base.map_or((0i64, 0i64), |c| (c.points as i64, c.values as i64));
        if let Some(overlay) = &self.legacy_overlay
            && let Some(&(dp, dv)) = overlay.counts_delta.get(&hash)
        {
            points = (points + dp).max(0);
            values = (values + dv).max(0);
        }
        (points as usize, values as usize)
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
        let mut seen_overlay = AHashSet::new();
        for count in counts.iter() {
            let hash = count.hash.normalize();
            let (points, _) = self.apply_counts_delta(hash, Some(*count));
            if self.legacy_overlay.is_some() {
                seen_overlay.insert(hash);
            }
            if points > 0 {
                let pair = (hash, points);
                if filter(&pair) {
                    results.push(pair);
                }
            }
        }
        if let Some(overlay) = &self.legacy_overlay {
            for (&hash, &(dp, _)) in &overlay.counts_delta {
                if dp > 0 && !seen_overlay.contains(&hash) {
                    let pair = (hash, dp as usize);
                    if filter(&pair) {
                        results.push(pair);
                    }
                }
            }
        }
        Ok(results)
    }

    pub fn points_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        let (points, _) = self.apply_counts_delta(hash, self.counts_of_hash(hash)?);
        Ok(points)
    }

    pub fn values_of_hash(&self, hash: GeoHash) -> OperationResult<usize> {
        let (_, values) = self.apply_counts_delta(hash, self.counts_of_hash(hash)?);
        Ok(values)
    }

    /// Counts of all `hashes` in one batched read of their blocks.
    pub fn counts_of_hashes_batch<U: UserData>(
        &self,
        hashes: impl Iterator<Item = (U, GeoHash)>,
        mut f: impl FnMut(U, usize, usize),
    ) -> OperationResult<()> {
        let Some(block_index) = &self.storage.counts_per_hash_block_index else {
            for (user_data, hash) in hashes {
                let (points, values) = self.apply_counts_delta(hash, self.counts_of_hash(hash)?);
                f(user_data, points, values);
            }
            return Ok(());
        };
        let ranges = hashes
            .map(|(user_data, hash)| ((user_data, hash), counts_block_range(block_index, hash)));
        self.storage.counts_per_hash.read_batch(
            ranges,
            Random,
            |(user_data, hash), counts: &[Counts]| {
                let (points, values) = self.apply_counts_delta(hash, find_counts(counts, hash));
                f(user_data, points, values);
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

    /// Build a bounded in-memory overlay for legacy cold indexes containing points at
    /// remapped upper boundaries (lat = 90 / lon = 180). Only postings in legacy
    /// south/west cells are inspected, leaving the rest of the cold index on disk.
    fn build_legacy_overlay(&self) -> OperationResult<Option<Box<LegacyBoundaryOverlay>>> {
        let legacy_prefixes: Vec<GeoHash> = {
            let counts = self.storage.counts_per_hash.read_whole()?;
            counts
                .iter()
                .map(|c| c.hash.normalize())
                .filter(|&hash| hash.len() == 3 && may_contain_legacy_boundary(hash))
                .collect()
        };
        if legacy_prefixes.is_empty() {
            return Ok(None);
        }

        let candidate_ids = self.all_points_on_disk(legacy_prefixes, true)?;
        if candidate_ids.is_empty() {
            return Ok(None);
        }

        let mut remapped_points = AHashSet::new();
        let mut added_points: BTreeMap<GeoHash, Vec<PointOffsetType>> = BTreeMap::new();
        let mut counts_delta: AHashMap<GeoHash, (i64, i64)> = AHashMap::new();
        let mut point_new_hashes: AHashMap<PointOffsetType, Vec<GeoHash>> = AHashMap::new();

        for idx in candidate_ids {
            let Some(values_iter) = self.get_values(idx)? else {
                continue;
            };
            let values: Vec<GeoPoint> = values_iter.collect();
            if !values.iter().any(has_remapped_geo_boundary) {
                continue;
            }

            let mut legacy_hashes = Vec::with_capacity(values.len());
            let mut new_hashes = Vec::with_capacity(values.len());
            for point in &values {
                legacy_hashes.push(encode_legacy_max_precision(point.lon.0, point.lat.0)?);
                new_hashes.push(encode_max_precision(point.lon.0, point.lat.0)?);
            }

            // Subtract legacy hashes from on-disk counts (including points already deleted at open,
            // since on-disk counts_per_hash reflects build-time counts).
            let mut legacy_seen = AHashSet::new();
            for &h in &legacy_hashes {
                for len in 1..=h.len() {
                    let prefix = h.truncate(len);
                    let entry = counts_delta.entry(prefix).or_insert((0, 0));
                    entry.1 -= 1;
                    if legacy_seen.insert(prefix) {
                        entry.0 -= 1;
                    }
                }
            }

            if self.storage.deleted.is_active(idx) {
                remapped_points.insert(idx);
                let mut new_seen = AHashSet::new();
                for &h in &new_hashes {
                    added_points.entry(h).or_default().push(idx);
                    for len in 1..=h.len() {
                        let prefix = h.truncate(len);
                        let entry = counts_delta.entry(prefix).or_insert((0, 0));
                        entry.1 += 1;
                        if new_seen.insert(prefix) {
                            entry.0 += 1;
                        }
                    }
                }
                point_new_hashes.insert(idx, new_hashes);
            }
        }

        if remapped_points.is_empty() && counts_delta.is_empty() {
            return Ok(None);
        }
        for ids in added_points.values_mut() {
            ids.sort_unstable();
            ids.dedup();
        }
        Ok(Some(Box::new(LegacyBoundaryOverlay {
            remapped_points,
            added_points,
            counts_delta,
            point_new_hashes,
        })))
    }

    pub fn files(&self) -> Vec<PathBuf> {
        let mut files = vec![
            deleted_mask_file(&self.path, self.compact_deleted_mask, DELETED_PATH),
            self.path.join(COUNTS_PER_HASH),
            self.path.join(POINTS_MAP),
            self.path.join(POINTS_MAP_IDS),
            self.path.join(STATS_PATH),
        ];
        files.extend(self.block_index_files());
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
        files.extend(self.block_index_files());
        files.extend(self.storage.point_to_values.immutable_files());
        files
    }

    /// Paths of the optional block-index sidecar files which are present.
    fn block_index_files(&self) -> Vec<PathBuf> {
        let mut files = Vec::new();
        if self.storage.counts_per_hash_block_index.is_some() {
            files.push(self.path.join(COUNTS_PER_HASH_BLOCK_INDEX));
        }
        if self.storage.points_map_block_index.is_some() {
            files.push(self.path.join(POINTS_MAP_BLOCK_INDEX));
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
        if let Some(overlay) = &mut self.legacy_overlay
            && let Some(new_hashes) = overlay.point_new_hashes.remove(&idx)
        {
            let mut seen = AHashSet::new();
            for h in new_hashes {
                for len in 1..=h.len() {
                    let prefix = h.truncate(len);
                    let entry = overlay.counts_delta.entry(prefix).or_insert((0, 0));
                    entry.1 -= 1;
                    if seen.insert(prefix) {
                        entry.0 -= 1;
                    }
                }
            }
        }
    }

    /// Return all unique point IDs which have any of the geo-hash prefixes.
    pub(in super::super) fn all_points(
        &self,
        geo_hashes: Vec<GeoHash>,
    ) -> OperationResult<AHashSet<PointOffsetType>> {
        let mut points = self.all_points_on_disk(geo_hashes.clone(), false)?;
        if let Some(overlay) = &self.legacy_overlay {
            points.retain(|id| !overlay.remapped_points.contains(id));
            let deleted = &self.storage.deleted;
            for prefix in &geo_hashes {
                for (&hash, ids) in overlay.added_points.range(*prefix..) {
                    if !hash.starts_with(*prefix) {
                        break;
                    }
                    points.extend(ids.iter().copied().filter(|&id| deleted.is_active(id)));
                }
            }
        }
        Ok(points)
    }

    fn all_points_on_disk(
        &self,
        mut geo_hashes: Vec<GeoHash>,
        include_deleted: bool,
    ) -> OperationResult<AHashSet<PointOffsetType>> {
        if geo_hashes.is_empty() {
            return Ok(AHashSet::default());
        }

        let len = self.storage.points_map.len()?;

        geo_hashes.sort_unstable();
        // Drop any prefix that is already subsumed by or equal to an earlier (shorter)
        // one. After this pass the remaining prefixes are pairwise
        // incomparable — no prefix is a prefix of another — so at most one of
        // them can match any given entry.
        geo_hashes.dedup_by(|later, earlier| later.starts_with(*earlier));

        let smallest_hash = *geo_hashes.first().unwrap();

        // The `points_map` file is sorted by geohash. We want to collect every
        // entry whose hash has any of `geo_hashes` as a prefix. Since entries
        // are sorted, the matching entries live between:
        // - `start`: the first entry with geohash >= smallest_hash, and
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
        // │ entries < smallest_hash       │ m = matching      │ past end    │
        // └───────────────────────────────┴───────────────────┴─────────────┘

        // Step 1: binary search to find the index of the `start` entry. With a
        // block index available, this costs a single contiguous read of one
        // block instead of `O(log n)` random reads.
        let start_idx = if let Some(block_index) = &self.storage.points_map_block_index {
            let block = block_index.find_block(|entry| entry.hash.normalize().cmp(&smallest_hash));
            let entries = self.storage.points_map.read(
                ReadRange {
                    byte_offset: (block.start * size_of::<PointKeyValue>()) as u64,
                    length: block.len() as u64,
                },
                Random,
            )?;
            let idx = entries
                .binary_search_by(|entry| entry.hash.normalize().cmp(&smallest_hash))
                .unwrap_or_else(|idx| idx);
            (block.start + idx) as u64
        } else {
            binary_search_by(0..len, |idx| {
                let range = ReadRange::one(idx * size_of::<PointKeyValue>() as u64);
                let value = self.storage.points_map.read(range, Random)?;
                OperationResult::Ok(value[0].hash.normalize().cmp(&smallest_hash))
            })?
            .unwrap_or_else(|index| index)
        };

        // Step 2: read entries in chunks starting from `start`. Chunks may
        // arrive out of order from the underlying IO, so we reorder them with
        // `OrderingIterator` before inspecting their contents; this lets us
        // stop reading as soon as we walk past the last prefix.
        let chunks = self.storage.points_map.read_iter(
            ReadRange {
                byte_offset: start_idx * size_of::<PointKeyValue>() as u64,
                length: len - start_idx,
            }
            .iter_autochunks::<PointKeyValue>()
            .enumerate(),
            Sequential,
        )?;

        let ordered_chunks = OrderingIterator::new(chunks);

        // 128 - Guesstimate to avoid extra allocations on first iterations
        let mut point_map_ranges: Vec<ReadRange> = Vec::with_capacity(128);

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
                    point_map_ranges.push(ReadRange {
                        byte_offset: u64::from(entry.ids_start)
                            * size_of::<PointOffsetType>() as u64,
                        length: u64::from(entry.ids_end.saturating_sub(entry.ids_start)),
                    });
                } else if prefix_cursor + 1 == geo_hashes.len() {
                    // Past the last prefix with no match: no further entry
                    // can start with any prefix, so we're done.
                    break 'outer;
                }
            }
        }

        // Step 3: read the collected ranges and accumulate unique,
        // non-deleted point ids.
        let mut points = AHashSet::new();
        let deleted = &self.storage.deleted;
        self.storage.points_map_ids.read_batch(
            point_map_ranges.into_iter().enumerate(),
            Random,
            |_idx, values| {
                if include_deleted {
                    points.extend(values.iter().copied());
                } else {
                    points.extend(values.iter().copied().filter(|&id| deleted.is_active(id)));
                }
                UioResult::Ok(())
            },
        )?;

        Ok(points)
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
            legacy_encoding: _,
            legacy_overlay: _,
        } = self;
        let Storage {
            counts_per_hash,
            counts_per_hash_block_index,
            points_map,
            points_map_block_index,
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
        points_map_ids.clear_ram_cache()?;
        point_to_values.clear_cache()?;
        Ok(())
    }

    pub(crate) fn ram_usage_bytes(&self) -> usize {
        self.storage.ram_usage_bytes()
            + self
                .legacy_overlay
                .as_ref()
                .map_or(0, |overlay| overlay.ram_usage_bytes())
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
