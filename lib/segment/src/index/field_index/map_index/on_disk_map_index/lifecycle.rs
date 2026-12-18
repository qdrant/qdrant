use std::borrow::Borrow;
use std::path::{Path, PathBuf};

use ahash::HashMap;
use common::bitvec::{BitSlice, BitVec, DeletedBitVec};
use common::fs::{atomic_save_json, clear_disk_cache};
use common::mmap::AdviceSetting;
use common::persisted_hashmap::{Key, UniversalHashMap, serialize_hashmap};
use common::types::PointOffsetType;
use common::universal_io::{
    CachedReadFs, OkNotFound, OpenOptions, Populate, UniversalRead, UniversalReadFs, read_json_via,
};
use fs_err as fs;

use super::super::MapIndexKey;
use super::super::prefix_index::{PREFIX_INDEX_PATH, PrefixIndex, build_prefix_index};
use super::{
    CONFIG_PATH, DELETED_PATH, HASHMAP_PATH, OnDiskMapIndex, Storage, UniversalMapIndexConfig,
};
use crate::common::Flusher;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::field_index::deleted_mask::{
    bitor_deleted_mask, deleted_mask_file, preopen_deleted_mask, save_deleted_mask,
};
use crate::index::field_index::file_load::{FileLoad, OpenStage};
use crate::index::field_index::on_disk_point_to_values::OnDiskPointToValues;
use crate::types::Memory;

/// Files of an [`OnDiskMapIndex`] whose populate depends on the memory placement.
#[derive(Debug, Clone, Copy)]
enum MapIndexFile {
    ValueToPoints,
    PointToValues,
    PrefixIndex,
}

impl<N, S> OnDiskMapIndex<N, S>
where
    N: MapIndexKey + Key + ?Sized,
    S: UniversalRead,
{
    fn open_options(populate: Populate) -> OpenOptions {
        OpenOptions {
            writeable: false,
            need_sequential: false,
            populate,
            advice: AdviceSetting::Global,
        }
    }

    /// What `memory` means for each file of this index.
    fn file_load(file: MapIndexFile, memory: Memory) -> FileLoad {
        match memory {
            Memory::Cold => FileLoad::Lazy,
            Memory::Cached => FileLoad::Populate,
            // `ImmutableMapIndex::load_from_on_disk` only scans the value-to-points hashmap
            // and rebuilds point-to-values and the sorted keys in RAM. Populating the other
            // files would read them only to evict them right after; on slow disks that is
            // about half of the bytes read to load a keyword index.
            Memory::Pinned => match file {
                MapIndexFile::ValueToPoints => FileLoad::Populate,
                MapIndexFile::PointToValues | MapIndexFile::PrefixIndex => FileLoad::Lazy,
            },
        }
    }

    fn file_populate(file: MapIndexFile, memory: Memory, stage: OpenStage) -> Populate {
        Self::file_load(file, memory).populate(stage)
    }

    pub fn preopen(
        fs: &impl CachedReadFs<File = S>,
        path: &Path,
        memory: Memory,
    ) -> OperationResult<bool> {
        let stage = OpenStage::Preopen;
        // Config
        let config_path = path.join(CONFIG_PATH);
        if !fs.exists(&config_path)? {
            // If config doesn't exist, assume the index doesn't exist on disk
            return Ok(false);
        }
        fs.schedule_open(&config_path, None, None);

        // Value to points
        let hashmap_path = path.join(HASHMAP_PATH);
        UniversalHashMap::<N, PointOffsetType, S>::preopen(
            fs,
            &hashmap_path,
            Self::open_options(Self::file_populate(
                MapIndexFile::ValueToPoints,
                memory,
                stage,
            )),
        );

        // Point to values
        OnDiskPointToValues::<N, S>::preopen(
            fs,
            path,
            Self::file_populate(MapIndexFile::PointToValues, memory, stage),
        );

        // Prefix index
        PrefixIndex::preopen(
            fs,
            path,
            Self::file_populate(MapIndexFile::PrefixIndex, memory, stage),
        )?;

        // "No values" mask
        preopen_deleted_mask(
            fs,
            path,
            DELETED_PATH,
            Self::open_options(Populate::PreferBackground),
        );

        Ok(true)
    }

    /// Open and load mmap map index from the given path.
    ///
    /// `memory` is the placement the index is opened for; it decides which files are read
    /// up front, see `file_load`.
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        path: &Path,
        memory: Memory,
        deleted_points: &BitSlice,
    ) -> OperationResult<Option<Self>> {
        let stage = OpenStage::Open;
        let hashmap_path = path.join(HASHMAP_PATH);
        let config_path = path.join(CONFIG_PATH);

        let Some(config) =
            read_json_via::<_, UniversalMapIndexConfig>(fs, &config_path).ok_not_found()?
        else {
            // If config doesn't exist, assume the index doesn't exist on disk
            return Ok(None);
        };

        let value_to_points = UniversalHashMap::open(
            fs,
            &hashmap_path,
            Self::open_options(Self::file_populate(
                MapIndexFile::ValueToPoints,
                memory,
                stage,
            )),
            Default::default(),
        )?;
        let point_to_values = OnDiskPointToValues::open(
            fs,
            path,
            Self::file_populate(MapIndexFile::PointToValues, memory, stage),
        )?;
        let prefix_index = PrefixIndex::open(
            fs,
            path,
            Self::file_populate(MapIndexFile::PrefixIndex, memory, stage),
        )?;

        let mut deleted = deleted_points.to_owned();

        // `deleted` length must match `point_to_values.len()` because it only
        // tracks the index's contents. The id-tracker's deleted mask can be
        // shorter or longer; if shorter, the missing entries default to live
        // (the id-tracker is the source of truth for deletions, and a shorter
        // mask just means it doesn't yet know about those higher offsets).
        deleted.resize(point_to_values.len(), false);
        // The build-time mask of points without values, read on its own first: its
        // count tells whether every point with values holds exactly one.
        let mut empty_at_build = BitVec::repeat(false, point_to_values.len());
        let compact_deleted_mask = bitor_deleted_mask(
            fs,
            path,
            DELETED_PATH,
            Self::open_options(Populate::No),
            &mut empty_at_build,
        )?;
        let points_with_values = point_to_values.len() - empty_at_build.count_ones();
        let single_valued = config.total_key_value_pairs == points_with_values;
        deleted |= empty_at_build.as_bitslice();

        Ok(Some(Self {
            path: path.to_path_buf(),
            storage: Storage {
                value_to_points,
                point_to_values,
                deleted: DeletedBitVec::new(deleted),
                prefix_index,
            },
            total_key_value_pairs: config.total_key_value_pairs,
            single_valued,
            compact_deleted_mask,
            cold: memory.is_cold(),
        }))
    }

    /// Marks `idx` as deleted in the in-memory deletion bitvec.
    ///
    /// Not persisted: on reopen, deletions must be re-supplied via the
    /// `deleted_points` argument to [`Self::open`].
    pub fn remove_point(&mut self, idx: PointOffsetType) {
        self.storage.deleted.mark_deleted(idx);
    }

    pub fn files(&self) -> Vec<PathBuf> {
        let mut files = vec![
            self.path.join(HASHMAP_PATH),
            deleted_mask_file(&self.path, self.compact_deleted_mask, DELETED_PATH),
            self.path.join(CONFIG_PATH),
        ];
        if self.storage.prefix_index.is_some() {
            files.push(self.path.join(PREFIX_INDEX_PATH));
        }
        files.extend(self.storage.point_to_values.files());
        files
    }

    pub fn immutable_files(&self) -> Vec<PathBuf> {
        let mut files = vec![
            self.path.join(HASHMAP_PATH),
            deleted_mask_file(&self.path, self.compact_deleted_mask, DELETED_PATH),
            self.path.join(CONFIG_PATH),
        ];
        if self.storage.prefix_index.is_some() {
            files.push(self.path.join(PREFIX_INDEX_PATH));
        }
        files.extend(self.storage.point_to_values.immutable_files());
        files
    }

    /// Populate all pages in the mmap.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        self.storage.value_to_points.populate()?;
        self.storage.point_to_values.populate()?;
        if let Some(prefix_index) = &self.storage.prefix_index {
            prefix_index.populate()?;
        }
        Ok(())
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self {
            path,
            storage,
            total_key_value_pairs: _,
            single_valued: _,
            compact_deleted_mask,
            cold: _,
        } = self;
        let Storage {
            value_to_points,
            point_to_values,
            deleted: _,
            prefix_index,
        } = storage;
        value_to_points.clear_ram_cache()?;
        clear_disk_cache(&deleted_mask_file(
            path,
            *compact_deleted_mask,
            DELETED_PATH,
        ))?;
        point_to_values.clear_cache()?;
        if let Some(prefix_index) = prefix_index {
            prefix_index.clear_cache()?;
        }
        Ok(())
    }

    /// Whether this index was built with the prefix option (its sorted key
    /// dictionary is present on disk).
    pub(in super::super) fn has_prefix_index(&self) -> bool {
        self.storage.prefix_index.is_some()
    }

    pub(crate) fn ram_usage_bytes(&self) -> usize {
        self.storage.ram_usage_bytes()
    }

    /// TODO: Use Fs to create config and hashmap files?
    pub fn build(
        fs: &S::Fs,
        path: &Path,
        point_to_values: Vec<Vec<<N as MapIndexKey>::Owned>>,
        values_to_points: HashMap<<N as MapIndexKey>::Owned, Vec<PointOffsetType>>,
        memory: Memory,
        deleted_points: &BitSlice,
        with_prefix_index: bool,
    ) -> OperationResult<Self> {
        fs::create_dir_all(path)?;

        let hashmap_path = path.join(HASHMAP_PATH);
        let config_path = path.join(CONFIG_PATH);

        atomic_save_json(
            &config_path,
            &UniversalMapIndexConfig {
                total_key_value_pairs: point_to_values.iter().map(|v| v.len()).sum(),
            },
        )?;

        serialize_hashmap(
            &hashmap_path,
            values_to_points
                .iter()
                .map(|(value, ids)| (value.borrow(), ids.iter().copied())),
        )?;

        if with_prefix_index && N::SUPPORTS_PREFIX_INDEX {
            // The file is written (even when empty) so that its presence
            // signals prefix support at load time.
            let mut entries: Vec<(&[u8], usize)> = values_to_points
                .iter()
                .filter_map(|(value, ids)| {
                    let value: &N = value.borrow();
                    value.prefix_index_bytes().map(|bytes| (bytes, ids.len()))
                })
                .collect();
            entries.sort_unstable_by_key(|&(key, _count)| key);
            build_prefix_index(path, entries.into_iter())?;
        }

        OnDiskPointToValues::<N, S>::build_from_iter(
            path,
            point_to_values.iter().enumerate().map(|(idx, values)| {
                (
                    idx as PointOffsetType,
                    values.iter().map(|value| value.borrow()),
                )
            }),
        )?;

        save_deleted_mask(
            path,
            DELETED_PATH,
            point_to_values.len(),
            point_to_values
                .iter()
                .enumerate()
                .filter(|(_, values)| values.is_empty())
                .map(|(idx, _)| idx as PointOffsetType),
        )?;

        Self::open(fs, path, memory, deleted_points)?.ok_or_else(|| {
            OperationError::service_error("Failed to open UniversalMapIndex after building it")
        })
    }

    /// No-op flusher: the on-disk state is build-time only. See the type-level
    /// docs on [`OnDiskMapIndex`] for the deletion durability contract.
    pub fn flusher(&self) -> Flusher {
        Box::new(|| Ok(()))
    }

    pub fn wipe(self) -> OperationResult<()> {
        let files = self.files();
        let path = self.path.clone();
        // drop mmap handles before deleting files
        drop(self);
        for file in files {
            fs::remove_file(file)?;
        }
        let _ = fs::remove_dir(path);
        Ok(())
    }
}
