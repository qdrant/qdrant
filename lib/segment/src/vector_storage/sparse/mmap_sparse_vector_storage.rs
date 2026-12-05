use std::borrow::Cow;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use blobstore::config::{
    Compression, CreateOptions, DEFAULT_BLOCK_SIZE_BYTES, DEFAULT_PAGE_SIZE_BYTES,
};
use blobstore::{Blob, Blobstore};
use common::ambient;
use common::ambient::hw::HwMetric;
use common::bitvec::BitSlice;
use common::generic_consts::{AccessPattern, Random};
use common::iterator_ext::IteratorExt;
use common::reason::reason;
use common::types::PointOffsetType;
use common::universal_io::{MmapFile, MmapFs, Populate, UserData};
use fs_err as fs;
use sparse::common::sparse_vector::SparseVector;

use crate::common::flags::FlagsMode;
use crate::common::flags::bitvec_flags::BitvecFlags;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::data_types::named_vectors::CowVector;
use crate::data_types::vectors::VectorRef;
use crate::types::VectorStorageDatatype;
use crate::vector_storage::sparse::SparseStorageDatatype;
use crate::vector_storage::sparse::sparse_blobs::{SparseBlobs, with_sparse_blobs};
use crate::vector_storage::sparse::stored_sparse_vectors::StoredSparseVector;
use crate::vector_storage::sparse::stored_sparse_vectors_f16::StoredSparseVectorF16;
use crate::vector_storage::{
    SparseVectorStorage, SparseVectorStorageRead, VectorStorage, VectorStorageRead,
};

pub(crate) const DELETED_DIRNAME: &str = "deleted";
pub(crate) const STORAGE_DIRNAME: &str = "store";

type Storage = SparseBlobs<Blobstore<StoredSparseVector>, Blobstore<StoredSparseVectorF16>>;

/// Memory-mapped mutable sparse vector storage.
#[derive(Debug)]
pub struct MmapSparseVectorStorage {
    /// Stored vectors, in the format of the storage's datatype
    storage: Storage,
    /// Flags marking deleted vectors
    ///
    /// Structure grows dynamically, but may be smaller than actual number of vectors. Must not
    /// depend on its length.
    deleted: BitvecFlags<MmapFile>,
    /// Current number of deleted vectors.
    deleted_count: usize,
    /// Maximum point offset in the storage + 1. This also means the total amount of point offsets
    next_point_offset: usize,
}

impl MmapSparseVectorStorage {
    /// Open the storage at `path`, or create it if it is not there yet.
    ///
    /// `datatype` must be the one the storage was created with: the stored
    /// bytes carry no format tag, the segment config records it.
    pub fn open_or_create(path: &Path, datatype: SparseStorageDatatype) -> OperationResult<Self> {
        let deleted_dir = path.join(DELETED_DIRNAME);
        if deleted_dir.is_dir() {
            // Storage already exists, open it
            return Self::open(path, datatype);
        }

        Self::create(path, datatype)
    }

    fn open(path: &Path, datatype: SparseStorageDatatype) -> OperationResult<Self> {
        // Sparse vector storage does not need to be populated
        // as it is not required in the index search step
        let populate = Populate::No;

        // Storage
        let storage_dir = path.join(STORAGE_DIRNAME);
        let map_err = |err| {
            OperationError::service_error(format!(
                "Failed to open mmap sparse vector storage: {err}"
            ))
        };
        let storage = match datatype {
            SparseStorageDatatype::Float32 => {
                SparseBlobs::F32(Blobstore::open(MmapFs, storage_dir, populate).map_err(map_err)?)
            }
            SparseStorageDatatype::Float16 => {
                SparseBlobs::F16(Blobstore::open(MmapFs, storage_dir, populate).map_err(map_err)?)
            }
        };

        // Deleted flags
        let deleted_path = path.join(DELETED_DIRNAME);
        let deleted = BitvecFlags::open_or_create(
            MmapFs,
            &deleted_path,
            FlagsMode::from_feature_flags(),
            populate,
        )?;

        let deleted_count = deleted.count_trues();
        let next_point_offset = deleted
            .get_bitslice()
            .last_one()
            .map(|i| i + 1)
            .max(Some(
                with_sparse_blobs!(&storage, s => s.max_point_offset()) as usize,
            ))
            .unwrap_or_default();

        Ok(Self {
            storage,
            deleted,
            deleted_count,
            next_point_offset,
        })
    }

    fn create(path: &Path, datatype: SparseStorageDatatype) -> OperationResult<Self> {
        let path = path.to_path_buf();

        // Storage
        let storage_dir = path.join(STORAGE_DIRNAME);
        fs::create_dir_all(&storage_dir)?;
        let storage_options = crate::common::blobstore_config::storage_config(CreateOptions {
            page_size_bytes: DEFAULT_PAGE_SIZE_BYTES,
            block_size_bytes: DEFAULT_BLOCK_SIZE_BYTES,
            // Don't use built-in compression, as we will use bitpacking instead
            compression: Compression::None,
        });

        let map_err = |err| {
            OperationError::service_error(format!(
                "Failed to create storage for mmap sparse vectors: {err}"
            ))
        };
        let storage = match datatype {
            SparseStorageDatatype::Float32 => SparseBlobs::F32(
                Blobstore::new(MmapFs, storage_dir, storage_options).map_err(map_err)?,
            ),
            SparseStorageDatatype::Float16 => SparseBlobs::F16(
                Blobstore::new(MmapFs, storage_dir, storage_options).map_err(map_err)?,
            ),
        };

        // Payload storage does not need to be populated
        // as it is not required in the index search step
        let populate = false;

        // Deleted flags
        let deleted_path = path.join(DELETED_DIRNAME);
        let deleted = BitvecFlags::open_or_create(
            MmapFs,
            &deleted_path,
            FlagsMode::from_feature_flags(),
            Populate::from(populate),
        )?;

        Ok(Self {
            storage,
            deleted,
            deleted_count: 0,
            next_point_offset: 0,
        })
    }

    /// Don't journal value mappings on flush, see [`Blobstore::disable_journal`].
    pub fn disable_journal(&mut self) {
        with_sparse_blobs!(&mut self.storage, s => s.disable_journal());
    }

    #[inline]
    fn set_deleted(&mut self, key: PointOffsetType, deleted: bool) -> bool {
        if !deleted && key as usize >= self.next_point_offset {
            return false;
        }

        // set deleted flag
        let previous_value = self.deleted.set(key, deleted);

        // update deleted_count if it changed
        match (previous_value, deleted) {
            (false, true) => self.deleted_count += 1,
            (true, false) => self.deleted_count = self.deleted_count.saturating_sub(1),
            _ => {}
        }
        previous_value
    }

    fn update_stored(
        &mut self,
        key: PointOffsetType,
        vector: Option<&SparseVector>,
    ) -> OperationResult<()> {
        if let Some(vector) = vector {
            // upsert vector
            with_sparse_blobs!(&mut self.storage, s => {
                s.put_value(key, &From::from(vector), HwMetric::VectorIoWrite)?
            });
        } else if (key as usize) < self.next_point_offset {
            // Soft-delete is already recorded on the deleted bitflag by
            // `delete_vector`. Hard-delete reclaims Gridstore space; Logstore
            // forbids it, and the bitflag alone is enough for append-only
            // correctness (same contract as dense appendable storages).
            // Skipping the call matters for clone-and-mutate: writing `None`
            // at a fresh offset inserts a placeholder then soft-deletes it.
            with_sparse_blobs!(&mut self.storage, s => {
                if s.supports_delete() {
                    s.delete_value(key)?;
                }
            });
        }
        // else: nothing was ever stored at this key, nothing to delete

        self.next_point_offset = std::cmp::max(self.next_point_offset, key as usize + 1);

        Ok(())
    }

    /// Populate all pages in the mmap.
    /// Block until all pages are populated.
    pub fn populate(&self) -> OperationResult<()> {
        // deleted bitvec is already in-memory
        with_sparse_blobs!(&self.storage, s => s.populate())?;
        Ok(())
    }

    /// Drop disk cache.
    pub fn clear_cache(&self) -> OperationResult<()> {
        let Self {
            storage,
            deleted,
            deleted_count: _,
            next_point_offset: _,
        } = self;
        deleted.clear_cache()?;
        with_sparse_blobs!(storage, s => s.clear_cache())?;
        Ok(())
    }
}

impl SparseVectorStorageRead for MmapSparseVectorStorage {
    fn get_sparse<P: AccessPattern>(&self, key: PointOffsetType) -> OperationResult<SparseVector> {
        self.get_sparse_opt::<P>(key)?
            .ok_or_else(|| OperationError::service_error(format!("Key {key} not found")))
    }

    fn get_sparse_opt<P: AccessPattern>(
        &self,
        key: PointOffsetType,
    ) -> OperationResult<Option<SparseVector>> {
        with_sparse_blobs!(&self.storage, s => {
            s.get_value::<P>(key, HwMetric::VectorIoRead)?
                .map(SparseVector::try_from)
                .transpose()
        })
    }

    fn for_each_in_sparse_batch<F>(
        &self,
        keys: &[PointOffsetType],
        mut callback: F,
    ) -> OperationResult<()>
    where
        F: FnMut(usize, SparseVector),
    {
        let point_offsets = keys.iter().copied().enumerate();

        with_sparse_blobs!(&self.storage, s => {
            let callback = |value_idx, _, sparse_vector| {
                if let Some(sparse_vector) = sparse_vector {
                    callback(value_idx, SparseVector::try_from(sparse_vector)?);
                }

                Ok(())
            };

            s.read_values::<Random, _, _>(point_offsets, callback, None)
        })
    }
}

impl SparseVectorStorage for MmapSparseVectorStorage {
    fn update_from<'a>(
        &mut self,
        other_vectors: &mut impl Iterator<Item = (Cow<'a, SparseVector>, bool)>,
        stopped: &AtomicBool,
    ) -> OperationResult<Range<PointOffsetType>> {
        let start_index = self.next_point_offset as PointOffsetType;
        for (other_vector, other_deleted) in other_vectors.stop_if(stopped) {
            // Do not perform preprocessing - vectors should be already processed
            let other_vector = other_vector.as_ref();
            let new_id = self.next_point_offset as PointOffsetType;
            self.next_point_offset += 1;
            self.set_deleted(new_id, other_deleted);

            let vector = (!other_deleted).then_some(other_vector);
            self.update_stored(new_id, vector)?;
        }

        // return cancelled error if stopped
        check_process_stopped(stopped)?;

        Ok(start_index..self.next_point_offset as PointOffsetType)
    }
}

impl VectorStorageRead for MmapSparseVectorStorage {
    fn size_of_available_vectors_in_bytes(&self) -> usize {
        unreachable!("Mmap sparse storage does not know its total size, get from index instead")
    }

    fn distance(&self) -> crate::types::Distance {
        super::SPARSE_VECTOR_DISTANCE
    }

    fn datatype(&self) -> crate::types::VectorStorageDatatype {
        VectorStorageDatatype::from(self.storage.datatype())
    }

    fn is_cold(&self) -> bool {
        true
    }

    fn total_vector_count(&self) -> usize {
        self.next_point_offset
    }

    fn get_vector<P: AccessPattern>(&self, key: PointOffsetType) -> CowVector<'_> {
        self.get_vector_opt::<P>(key)
            .unwrap_or_else(CowVector::default_sparse)
    }

    fn read_vectors<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, PointOffsetType, CowVector<'_>),
    ) -> OperationResult<()> {
        with_sparse_blobs!(&self.storage, s => {
            let callback = |user_data, point_offset, sparse_vector| -> OperationResult<()> {
                let Some(sparse_vector) = sparse_vector else {
                    return Ok(());
                };

                let sparse_vector = SparseVector::try_from(sparse_vector)?;
                callback(user_data, point_offset, CowVector::from(sparse_vector));
                Ok(())
            };

            s.read_values::<P, _, _>(keys.into_iter(), callback, None)
        })
    }

    /// Get vector by key, if it exists.
    ///
    /// Ignore any error
    fn get_vector_opt<P: AccessPattern>(&self, key: PointOffsetType) -> Option<CowVector<'_>> {
        match self.get_sparse_opt::<P>(key) {
            Ok(Some(vector)) => Some(CowVector::from(vector)),
            _ => None,
        }
    }

    fn is_deleted_vector(&self, key: common::types::PointOffsetType) -> bool {
        self.deleted.get(key)
    }

    fn deleted_vector_count(&self) -> usize {
        self.deleted_count
    }

    fn deleted_vector_bitslice(&self) -> &BitSlice {
        self.deleted.get_bitslice()
    }

    fn read_vector_bytes<P: AccessPattern, U: Copy + UserData>(
        &self,
        keys: impl IntoIterator<Item = (U, PointOffsetType)>,
        mut callback: impl FnMut(U, PointOffsetType, Vec<u8>),
    ) -> OperationResult<()> {
        // Same batched pass as `read_vectors`, re-serializing the stored form
        // instead of decoding it into a `SparseVector`.
        with_sparse_blobs!(&self.storage, s => {
            s.read_values::<P, _, _>(
                keys.into_iter(),
                |user_data, point_offset, stored| {
                    let Some(stored) = stored else {
                        return Ok(());
                    };

                    // TODO(uio): allow gridstore to return plain bytes.
                    callback(user_data, point_offset, Blob::to_bytes(&stored));
                    Ok(())
                },
                None,
            )
        })
    }
}

impl VectorStorage for MmapSparseVectorStorage {
    fn insert_vector(&mut self, key: PointOffsetType, vector: VectorRef) -> OperationResult<()> {
        let vector = <&SparseVector>::try_from(vector)?;
        debug_assert!(vector.is_sorted(), "Vector is not sorted {vector:?}");
        self.set_deleted(key, false);
        self.update_stored(key, Some(vector))?;
        Ok(())
    }

    fn flusher(&self) -> crate::common::Flusher {
        let storage_flusher = with_sparse_blobs!(&self.storage, s => s.flusher());
        let deleted_flags_flusher = self.deleted.flusher();
        Box::new(move || {
            deleted_flags_flusher()?;
            storage_flusher().map_err(|err| {
                OperationError::service_error(format!(
                    "Failed to flush mmap sparse vector gridstore: {err}"
                ))
            })?;
            Ok(())
        })
    }

    fn files(&self) -> Vec<PathBuf> {
        let mut files = with_sparse_blobs!(&self.storage, s => s.files());
        files.extend(self.deleted.files());

        files
    }

    fn immutable_files(&self) -> Vec<PathBuf> {
        with_sparse_blobs!(&self.storage, s => s.immutable_files())
    }

    fn delete_vector(
        &mut self,
        key: common::types::PointOffsetType,
    ) -> crate::common::operation_error::OperationResult<bool> {
        let was_deleted = !self.set_deleted(key, true);

        let _scope = ambient::unmeasured_guard(reason("Deletions not measured"));
        self.update_stored(key, None)?;

        Ok(was_deleted)
    }
}

/// Find files related to this sparse vector storage
#[cfg(test)]
pub(crate) fn find_storage_files(vector_storage_path: &Path) -> OperationResult<Vec<PathBuf>> {
    let storage_path = vector_storage_path.join(STORAGE_DIRNAME);
    let deleted_path = vector_storage_path.join(DELETED_DIRNAME);

    let mut files = vec![];
    files.extend(common::disk::list_files(&storage_path)?);
    files.extend(common::disk::list_files(&deleted_path)?);
    Ok(files)
}

#[cfg(test)]
mod test {
    #![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

    use std::collections::HashSet;
    use std::path::{Path, PathBuf};

    use common::generic_consts::Random;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use sparse::common::sparse_vector;
    use sparse::common::sparse_vector_fixture::random_sparse_vector;
    use tempfile::Builder;

    use super::*;
    use crate::vector_storage::sparse::mmap_sparse_vector_storage::{
        MmapSparseVectorStorage, VectorRef,
    };
    use crate::vector_storage::{VectorStorage, VectorStorageEnum};

    const RAND_SEED: u64 = 42;

    fn visit_files_recursively(dir: &Path, cb: &mut impl FnMut(PathBuf)) -> std::io::Result<()> {
        if dir.is_dir() {
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    visit_files_recursively(&path, cb)?;
                } else {
                    cb(entry.path());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_files_consistency() {
        let tmp_dir = tempfile::Builder::new()
            .prefix("test_storage")
            .tempdir()
            .unwrap();
        let storage =
            MmapSparseVectorStorage::open_or_create(tmp_dir.path(), SparseStorageDatatype::Float32)
                .unwrap();

        let mut existing_files = HashSet::new();
        visit_files_recursively(tmp_dir.path(), &mut |path| {
            existing_files.insert(path);
        })
        .unwrap();

        let storage_files = storage.files().into_iter().collect::<HashSet<_>>();

        assert_eq!(storage_files, existing_files);
    }

    #[test]
    fn test_reload_counts_trailing_deleted_offset() {
        let _scope = ambient::test_guard();
        use std::borrow::Cow;
        use std::sync::atomic::AtomicBool;

        let temp_dir = tempfile::Builder::new()
            .prefix("test_storage_trailing_deleted")
            .tempdir()
            .unwrap();

        let vector = sparse_vector::SparseVector {
            indices: vec![1, 2, 3],
            values: vec![0.1, 0.2, 0.3],
        };
        {
            let mut storage = MmapSparseVectorStorage::open_or_create(
                temp_dir.path(),
                SparseStorageDatatype::Float32,
            )
            .unwrap();
            let stopped = AtomicBool::new(false);

            let mut entries = vec![
                (Cow::Owned(vector.clone()), false),
                (Cow::Owned(vector.clone()), true),
            ]
            .into_iter();
            storage.update_from(&mut entries, &stopped).unwrap();
            assert_eq!(storage.total_vector_count(), 2); // correct in-session
            storage.flusher()().unwrap();
        }
        // On reload it must still be 2 (it returned 1 before the fix)
        let storage =
            MmapSparseVectorStorage::open(temp_dir.path(), SparseStorageDatatype::Float32).unwrap();
        assert_eq!(
            storage.total_vector_count(),
            2,
            "reload must count the trailing deleted-only offset"
        );
    }

    #[test]
    fn test_create_insert_close_and_load() {
        let tmp_dir = tempfile::Builder::new()
            .prefix("test_storage")
            .tempdir()
            .unwrap();

        let vector = sparse_vector::SparseVector {
            indices: vec![1, 2, 3],
            values: vec![0.1, 0.2, 0.3],
        };

        let _scope = ambient::test_guard();

        {
            let mut storage = MmapSparseVectorStorage::open_or_create(
                tmp_dir.path(),
                SparseStorageDatatype::Float32,
            )
            .unwrap();

            storage.insert_vector(0, VectorRef::from(&vector)).unwrap();
            storage.insert_vector(2, VectorRef::from(&vector)).unwrap();
            storage.insert_vector(4, VectorRef::from(&vector)).unwrap();
            storage.flusher()().unwrap();
        }

        let storage =
            MmapSparseVectorStorage::open(tmp_dir.path(), SparseStorageDatatype::Float32).unwrap();
        let result_vector = storage.get_vector::<Random>(0);

        match result_vector {
            crate::data_types::named_vectors::CowVector::Sparse(sparse) => {
                assert_eq!(sparse.values, vector.values);
            }
            _ => panic!("Expected sparse vector"),
        };
    }

    /// Test that `find_storage_files` finds all files that are reported by the storage.
    #[test]
    fn test_find_storage_files() {
        const POINT_COUNT: PointOffsetType = 1000;
        const DIM: usize = 1024;

        let dir = Builder::new().prefix("storage_dir").tempdir().unwrap();
        let mut storage =
            MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
                .unwrap();

        let mut rng = StdRng::seed_from_u64(RAND_SEED);
        let _scope = ambient::test_guard();

        // Insert points, delete 10% of it, and flush
        for internal_id in 0..POINT_COUNT {
            let vector = random_sparse_vector(&mut rng, DIM);
            storage
                .insert_vector(internal_id, VectorRef::from(&vector))
                .unwrap();
        }
        for internal_id in 0..POINT_COUNT {
            if !rng.random_bool(0.1) {
                continue;
            }
            storage.delete_vector(internal_id).unwrap();
        }
        storage.flusher()().unwrap();

        let storage_files = storage.files().into_iter().collect::<HashSet<_>>();

        // The tracker journal is no storage file, the storage doesn't report it
        let journals = storage_files
            .iter()
            .filter_map(|file| blobstore::tracker_journal_path(file))
            .collect::<HashSet<_>>();
        let found_files = find_storage_files(dir.path())
            .unwrap()
            .into_iter()
            .filter(|file| !journals.contains(file))
            .collect::<HashSet<_>>();

        assert_eq!(
            storage_files, found_files,
            "find_storage_files must find same files that storage reports",
        );
    }

    /// The vector as a float16 storage returns it: values rounded through f16.
    fn rounded_through_f16(vector: &SparseVector) -> SparseVector {
        SparseVector {
            indices: vector.indices.clone(),
            values: vector
                .values
                .iter()
                .map(|&v| half::f16::from_f32(v).to_f32())
                .collect(),
        }
    }

    #[test]
    fn test_float16_insert_update_delete_reopen() {
        let dir = Builder::new().prefix("storage_f16").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let first = sparse_vector::SparseVector {
            indices: vec![1, 5, 9],
            values: vec![0.1, 0.2, 0.3],
        };
        let second = sparse_vector::SparseVector {
            indices: vec![2, 3],
            values: vec![1.1, -7.7],
        };

        {
            let mut storage =
                MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float16)
                    .unwrap();
            assert_eq!(storage.datatype(), VectorStorageDatatype::Float16);

            for key in 0..3 {
                storage.insert_vector(key, VectorRef::from(&first)).unwrap();
            }
            storage.insert_vector(1, VectorRef::from(&second)).unwrap();
            storage.delete_vector(2).unwrap();
            storage.flusher()().unwrap();
        }

        let storage =
            MmapSparseVectorStorage::open(dir.path(), SparseStorageDatatype::Float16).unwrap();
        assert_eq!(storage.datatype(), VectorStorageDatatype::Float16);
        assert_eq!(storage.total_vector_count(), 3);
        assert_eq!(
            storage.get_sparse::<Random>(0).unwrap(),
            rounded_through_f16(&first),
        );
        assert_eq!(
            storage.get_sparse::<Random>(1).unwrap(),
            rounded_through_f16(&second),
        );
        assert!(storage.is_deleted_vector(2));

        let mut batch = Vec::new();
        storage
            .for_each_in_sparse_batch(&[0, 1], |idx, vector| batch.push((idx, vector)))
            .unwrap();
        assert_eq!(
            batch,
            vec![
                (0, rounded_through_f16(&first)),
                (1, rounded_through_f16(&second)),
            ],
        );
    }

    /// Raw bytes of a float16 storage are its own stored form: both readers
    /// agree on them, another float16 storage accepts them, and a float32
    /// storage refuses them.
    #[test]
    fn test_float16_raw_bytes_round_trip() {
        let _scope = ambient::test_guard();
        let vector = sparse_vector::SparseVector {
            indices: vec![1, 5, 9],
            values: vec![0.1, 0.2, 0.3],
        };

        let source_dir = Builder::new().prefix("source_f16").tempdir().unwrap();
        let mut source = MmapSparseVectorStorage::open_or_create(
            source_dir.path(),
            SparseStorageDatatype::Float16,
        )
        .unwrap();
        source.insert_vector(0, VectorRef::from(&vector)).unwrap();

        let mut batch_bytes = Vec::new();
        source
            .read_vector_bytes::<Random, _>([((), 0)], |(), _, bytes| batch_bytes.push(bytes))
            .unwrap();
        let single_bytes = source.sparse_bytes_opt::<Random>(0).unwrap().unwrap();
        assert_eq!(batch_bytes, vec![single_bytes.clone()]);

        let target_dir = Builder::new().prefix("target_f16").tempdir().unwrap();
        let mut target = VectorStorageEnum::SparseMmap(
            MmapSparseVectorStorage::open_or_create(
                target_dir.path(),
                SparseStorageDatatype::Float16,
            )
            .unwrap(),
        );
        target.insert_vector_bytes(0, &single_bytes).unwrap();
        match target.get_vector::<Random>(0) {
            CowVector::Sparse(got) => assert_eq!(got.into_owned(), rounded_through_f16(&vector)),
            other => panic!("Expected sparse vector, got {other:?}"),
        }

        let f32_dir = Builder::new().prefix("target_f32").tempdir().unwrap();
        let mut f32_target = VectorStorageEnum::SparseMmap(
            MmapSparseVectorStorage::open_or_create(f32_dir.path(), SparseStorageDatatype::Float32)
                .unwrap(),
        );
        assert!(f32_target.insert_vector_bytes(0, &single_bytes).is_err());
    }
}
