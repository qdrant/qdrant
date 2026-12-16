use blobstore::BlobstoreReader;
use common::universal_io::UniversalRead;

use crate::common::flags::in_memory_bitvec_flags::InMemoryBitvecFlags;
use crate::vector_storage::sparse::sparse_blobs::SparseBlobs;
use crate::vector_storage::sparse::stored_sparse_vectors::StoredSparseVector;
use crate::vector_storage::sparse::stored_sparse_vectors_f16::StoredSparseVectorF16;

mod lifecycle;
mod live_reload;
mod read_ops;

#[derive(Debug)]
pub struct ReadOnlySparseVectorStorage<S: UniversalRead> {
    /// Stored vectors, in the format of the storage's datatype
    storage: SparseBlobs<
        BlobstoreReader<StoredSparseVector, S>,
        BlobstoreReader<StoredSparseVectorF16, S>,
    >,
    /// Flags marking deleted vectors, since storage is append-only.
    deleted: InMemoryBitvecFlags,
    next_point_offset: usize,
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::generic_consts::Random;
    use common::sorted_slice::SortedSlice;
    use common::types::PointOffsetType;
    use common::universal_io::{CachedFs, CachedReadFs, MmapFile, MmapFs, Populate};
    use sparse::common::sparse_vector::SparseVector;
    use tempfile::Builder;

    use super::*;
    use crate::common::live_reload::LiveReload;
    use crate::data_types::named_vectors::CowVector;
    use crate::data_types::vectors::VectorRef;
    use crate::vector_storage::sparse::mmap_sparse_vector_storage::{
        DELETED_DIRNAME, MmapSparseVectorStorage, STORAGE_DIRNAME,
    };
    use crate::vector_storage::sparse::{SPARSE_VECTOR_DISTANCE, SparseStorageDatatype};
    use crate::vector_storage::{VectorStorage, VectorStorageRead};

    /// Write sparse vectors (deleting some) through the writable mmap storage,
    /// then reopen the same directory read-only and assert it mirrors the state,
    /// including per-point sparse contents and the reconstructed point count.
    #[test]
    fn read_only_sparse_round_trip() {
        const POINT_COUNT: PointOffsetType = 500;

        let dir = Builder::new().prefix("ro_sparse").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let sparse_vectors: Vec<SparseVector> = (0..POINT_COUNT)
            .map(|id| {
                let value = id as f32;
                SparseVector {
                    indices: vec![1, 5, 9],
                    values: vec![value + 0.1, value + 0.2, value + 0.3],
                }
            })
            .collect();

        let mut deleted_ids = Vec::new();
        {
            let mut storage =
                MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
                    .unwrap();
            for (id, vector) in sparse_vectors.iter().enumerate() {
                storage
                    .insert_vector(id as PointOffsetType, VectorRef::from(vector))
                    .unwrap();
            }
            for id in (0..POINT_COUNT).step_by(7) {
                storage.delete_vector(id).unwrap();
                deleted_ids.push(id);
            }
            storage.flusher()().unwrap();
        }

        let storage = ReadOnlySparseVectorStorage::<MmapFile>::open(
            &MmapFs,
            dir.path(),
            SparseStorageDatatype::Float32,
            Populate::No,
        )
        .unwrap();

        assert_eq!(storage.total_vector_count(), POINT_COUNT as usize);
        assert_eq!(storage.distance(), SPARSE_VECTOR_DISTANCE);
        assert_eq!(storage.deleted_vector_count(), deleted_ids.len());

        for id in 0..POINT_COUNT {
            let deleted = deleted_ids.contains(&id);
            assert_eq!(storage.is_deleted_vector(id), deleted);

            // Deleting a sparse vector reclaims its Gridstore entry, so only
            // live points still carry their contents.
            if deleted {
                continue;
            }

            match storage.get_vector::<Random>(id) {
                CowVector::Sparse(got) => {
                    assert_eq!(got.indices, sparse_vectors[id as usize].indices);
                    assert_eq!(got.values, sparse_vectors[id as usize].values);
                }
                CowVector::Dense(_) | CowVector::MultiDense(_) => {
                    panic!("expected sparse vector for point {id}")
                }
            }
        }
    }

    /// `preopen` must schedule exactly the files `open` goes on to consume.
    ///
    /// Merely opening after a `preopen` proves nothing: `CachedFs` falls back
    /// to a plain inner open for any path that was never scheduled, so a
    /// scheduled-vs-opened path mismatch would still yield a correct storage.
    /// To make the prefetch pool the *only* possible source, the storage
    /// directories are removed between `preopen` and `open`: the already-open
    /// handles parked in the pool stay readable, while any fallback open hits
    /// `NotFound`.
    #[test]
    fn preopen_then_open_through_cached_fs() {
        const POINT_COUNT: PointOffsetType = 500;

        let dir = Builder::new()
            .prefix("ro_sparse_preopen")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        let sparse_vectors: Vec<SparseVector> = (0..POINT_COUNT)
            .map(|id| {
                let value = id as f32;
                SparseVector {
                    indices: vec![1, 5, 9],
                    values: vec![value + 0.1, value + 0.2, value + 0.3],
                }
            })
            .collect();

        {
            let mut storage =
                MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
                    .unwrap();
            for (id, vector) in sparse_vectors.iter().enumerate() {
                storage
                    .insert_vector(id as PointOffsetType, VectorRef::from(vector))
                    .unwrap();
            }
            storage.flusher()().unwrap();
        }

        // Same order as the segment open path: snapshot, then preopen, then open.
        let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
        cached_fs.cache_file_info().unwrap();
        ReadOnlySparseVectorStorage::<MmapFile>::preopen(
            &cached_fs,
            dir.path(),
            SparseStorageDatatype::Float32,
            Populate::No,
        )
        .unwrap();
        futures::executor::block_on(cached_fs.wait_all());

        // Everything `open` reads must now come from the prefetch pool.
        for dir_name in [STORAGE_DIRNAME, DELETED_DIRNAME] {
            fs_err::remove_dir_all(dir.path().join(dir_name)).unwrap();
        }

        let storage = ReadOnlySparseVectorStorage::<MmapFile>::open(
            &cached_fs,
            dir.path(),
            SparseStorageDatatype::Float32,
            Populate::No,
        )
        .unwrap();

        assert_eq!(storage.total_vector_count(), POINT_COUNT as usize);
        match storage.get_vector::<Random>(7) {
            CowVector::Sparse(got) => {
                assert_eq!(got.indices, sparse_vectors[7].indices);
                assert_eq!(got.values, sparse_vectors[7].values);
            }
            CowVector::Dense(_) | CowVector::MultiDense(_) => {
                panic!("expected sparse vector for point 7")
            }
        }
    }

    /// After `live_reload`, the read-only view reflects appends and deletions.
    #[test]
    fn live_reload_picks_up_appends_and_deletions() {
        reload_picks_up_appends_and_deletions(false);
    }

    /// Preload must stage every file the reload opens: after the preload the
    /// backing files are deleted, so the reload can only succeed from the
    /// prefetch pool (parked mmap handles keep reading deleted files on unix).
    #[test]
    fn live_preload_then_reload_picks_up_appends_and_deletions() {
        reload_picks_up_appends_and_deletions(true);
    }

    fn reload_picks_up_appends_and_deletions(preload: bool) {
        use common::universal_io::{CachedFs, CachedReadFs};

        let dir = Builder::new().prefix("ro_sparse_reload").tempdir().unwrap();
        let _scope = ambient::test_guard();

        fn make(id: usize) -> SparseVector {
            SparseVector {
                indices: vec![1, 5, 9],
                values: vec![id as f32 + 0.1, id as f32 + 0.2, id as f32 + 0.3],
            }
        }
        let first: Vec<SparseVector> = (0..150).map(make).collect();
        let second: Vec<SparseVector> = (150..250).map(make).collect();

        let mut writer =
            MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
                .unwrap();
        for (id, vector) in first.iter().enumerate() {
            writer
                .insert_vector(id as PointOffsetType, VectorRef::from(vector))
                .unwrap();
        }
        writer.flusher()().unwrap();

        let mut reader = ReadOnlySparseVectorStorage::<MmapFile>::open(
            &MmapFs,
            dir.path(),
            SparseStorageDatatype::Float32,
            Populate::No,
        )
        .unwrap();
        assert_eq!(reader.total_vector_count(), first.len());

        for (offset, vector) in second.iter().enumerate() {
            writer
                .insert_vector(
                    (first.len() + offset) as PointOffsetType,
                    VectorRef::from(vector),
                )
                .unwrap();
        }
        let deleted_ids: Vec<PointOffsetType> = vec![2, 80, 149];
        for &id in &deleted_ids {
            writer.delete_vector(id).unwrap();
        }
        writer.flusher()().unwrap();
        drop(writer);

        let new_ids: Vec<PointOffsetType> = (first.len()..first.len() + second.len())
            .map(|offset| offset as PointOffsetType)
            .collect();
        let deleted = SortedSlice::new(&deleted_ids).unwrap();
        let new = SortedSlice::new(&new_ids).unwrap();
        if preload {
            let mut cached_fs = CachedFs::new(MmapFs, dir.path()).unwrap();
            cached_fs.cache_file_info().unwrap();
            reader.live_preload(&cached_fs).unwrap();
            futures::executor::block_on(cached_fs.wait_all());

            fs_err::remove_dir_all(dir.path()).unwrap();

            reader.live_reload(&cached_fs, &deleted, &new).unwrap();
        } else {
            reader.live_reload(&MmapFs, &deleted, &new).unwrap();
        }

        assert_eq!(reader.total_vector_count(), first.len() + second.len());
        assert_eq!(reader.deleted_vector_count(), deleted_ids.len());

        // The appended vector is visible; deleted ones are flagged.
        match reader.get_vector::<Random>(first.len() as PointOffsetType) {
            CowVector::Sparse(got) => assert_eq!(got.values, second[0].values),
            CowVector::Dense(_) | CowVector::MultiDense(_) => panic!("expected sparse vector"),
        }
        for &id in &deleted_ids {
            assert!(reader.is_deleted_vector(id));
        }
        assert!(!reader.is_deleted_vector(0));
    }

    #[test]
    fn live_reload_picks_up_appended_vector_deletion() {
        let dir = Builder::new()
            .prefix("ro_sparse_appended_deleted")
            .tempdir()
            .unwrap();
        let _scope = ambient::test_guard();

        fn make(id: usize) -> SparseVector {
            SparseVector {
                indices: vec![1, 5, 9],
                values: vec![id as f32 + 0.1, id as f32 + 0.2, id as f32 + 0.3],
            }
        }

        let mut writer =
            MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
                .unwrap();
        writer.insert_vector(0, VectorRef::from(&make(0))).unwrap();
        writer.flusher()().unwrap();

        let mut reader = ReadOnlySparseVectorStorage::<MmapFile>::open(
            &MmapFs,
            dir.path(),
            SparseStorageDatatype::Float32,
            Populate::No,
        )
        .unwrap();

        writer.insert_vector(1, VectorRef::from(&make(1))).unwrap();
        writer.delete_vector(1).unwrap();
        writer.flusher()().unwrap();

        let deleted_ids: Vec<PointOffsetType> = vec![];
        let new_ids: Vec<PointOffsetType> = vec![1];
        reader
            .live_reload(
                &MmapFs,
                &SortedSlice::new(&deleted_ids).unwrap(),
                &SortedSlice::new(&new_ids).unwrap(),
            )
            .unwrap();

        assert!(reader.is_deleted_vector(1));
    }

    /// A float16 storage reopened read-only reports its datatype, returns the
    /// f16-rounded values, and hands out the same raw bytes as the writer.
    #[test]
    fn read_only_float16_round_trip() {
        const POINT_COUNT: PointOffsetType = 100;

        let dir = Builder::new().prefix("ro_sparse_f16").tempdir().unwrap();
        let _scope = ambient::test_guard();

        let vectors: Vec<SparseVector> = (0..POINT_COUNT)
            .map(|id| SparseVector {
                indices: vec![1, 5, 9],
                values: vec![id as f32 + 0.1, id as f32 + 0.2, id as f32 + 0.3],
            })
            .collect();

        let mut writer =
            MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float16)
                .unwrap();
        for (id, vector) in vectors.iter().enumerate() {
            writer
                .insert_vector(id as PointOffsetType, VectorRef::from(vector))
                .unwrap();
        }
        writer.flusher()().unwrap();

        let storage = ReadOnlySparseVectorStorage::<MmapFile>::open(
            &MmapFs,
            dir.path(),
            SparseStorageDatatype::Float16,
            Populate::No,
        )
        .unwrap();
        assert_eq!(
            storage.datatype(),
            crate::types::VectorStorageDatatype::Float16
        );
        assert_eq!(storage.total_vector_count(), POINT_COUNT as usize);

        for (id, vector) in vectors.iter().enumerate() {
            let id = id as PointOffsetType;
            match storage.get_vector::<Random>(id) {
                CowVector::Sparse(got) => {
                    let rounded: Vec<f32> = vector
                        .values
                        .iter()
                        .map(|&v| half::f16::from_f32(v).to_f32())
                        .collect();
                    assert_eq!(got.indices, vector.indices);
                    assert_eq!(got.values, rounded);
                }
                CowVector::Dense(_) | CowVector::MultiDense(_) => {
                    panic!("expected sparse vector for point {id}")
                }
            }
        }

        let keys = || (0..POINT_COUNT).map(|id| (id, id));
        let mut writer_bytes = Vec::new();
        writer
            .read_vector_bytes::<Random, _>(keys(), |_, _, bytes| writer_bytes.push(bytes))
            .unwrap();
        let mut reader_bytes = Vec::new();
        storage
            .read_vector_bytes::<Random, _>(keys(), |_, _, bytes| reader_bytes.push(bytes))
            .unwrap();
        assert_eq!(reader_bytes, writer_bytes);
    }
}
