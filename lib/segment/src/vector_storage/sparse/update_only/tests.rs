//! Writes through the update-only storage, then reads back through the
//! ordinary mmap sparse storage opened on the same directory.

use blobstore::Blob;
use common::ambient;
use common::generic_consts::Random;
use common::universal_io::{MmapFile, MmapFs};
use sparse::common::sparse_vector::SparseVector;
use tempfile::TempDir;

use super::UpdateOnlySparseVectorStorage;
use crate::data_types::vectors::VectorRef;
use crate::vector_storage::sparse::SparseStorageDatatype;
use crate::vector_storage::sparse::mmap_sparse_vector_storage::MmapSparseVectorStorage;
use crate::vector_storage::sparse::stored_sparse_vectors::StoredSparseVector;
use crate::vector_storage::sparse::stored_sparse_vectors_f16::StoredSparseVectorF16;
use crate::vector_storage::update_only::VectorToStore;
use crate::vector_storage::{SparseVectorStorageRead, VectorStorageRead};

type Writer = UpdateOnlySparseVectorStorage<MmapFile>;

fn sparse(indices: &[u32], values: &[f32]) -> SparseVector {
    SparseVector::new(indices.to_vec(), values.to_vec()).unwrap()
}

/// Sparse vectors land where the mmap storage reads them, and a point without
/// one is flagged rather than stored empty.
#[test]
fn sparse_vectors_round_trip() {
    let dir = TempDir::with_prefix("update_only_sparse").unwrap();
    let _scope = ambient::test_guard();

    let first = sparse(&[1, 5], &[1.0, 2.0]);
    let second = sparse(&[3], &[3.0]);

    let mut writer = Writer::open(&MmapFs, dir.path(), SparseStorageDatatype::Float32).unwrap();
    writer
        .append_many(
            &MmapFs,
            0,
            [
                VectorToStore::Decoded(VectorRef::from(&first)),
                VectorToStore::Missing,
                VectorToStore::Decoded(VectorRef::from(&second)),
            ],
        )
        .unwrap();
    drop(writer);

    let storage =
        MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
            .unwrap();
    assert_eq!(storage.get_sparse::<Random>(0).unwrap(), first);
    assert_eq!(storage.get_sparse::<Random>(2).unwrap(), second);
    assert!(storage.is_deleted_vector(1));
    assert!(!storage.is_deleted_vector(0));
    assert!(!storage.is_deleted_vector(2));
}

/// A second writer appends above what the first left, rather than starting over.
#[test]
fn batches_resume() {
    let dir = TempDir::with_prefix("update_only_sparse").unwrap();
    let _scope = ambient::test_guard();

    let first = sparse(&[1], &[1.0]);
    let second = sparse(&[2], &[2.0]);

    let mut writer = Writer::open(&MmapFs, dir.path(), SparseStorageDatatype::Float32).unwrap();
    writer
        .append_many(
            &MmapFs,
            0,
            [VectorToStore::Decoded(VectorRef::from(&first))],
        )
        .unwrap();
    drop(writer);

    let mut writer = Writer::open(&MmapFs, dir.path(), SparseStorageDatatype::Float32).unwrap();
    writer
        .append_many(
            &MmapFs,
            1,
            [VectorToStore::Decoded(VectorRef::from(&second))],
        )
        .unwrap();
    drop(writer);

    let storage =
        MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float32)
            .unwrap();
    assert_eq!(storage.get_sparse::<Random>(0).unwrap(), first);
    assert_eq!(storage.get_sparse::<Random>(1).unwrap(), second);
}

/// A float16 writer stores decoded vectors and float16 raw bytes in the
/// float16 form, and refuses float32 raw bytes.
#[test]
fn float16_round_trip() {
    let dir = TempDir::with_prefix("update_only_sparse_f16").unwrap();
    let _scope = ambient::test_guard();

    let first = sparse(&[1, 5], &[0.1, 0.2]);
    let second = sparse(&[3], &[3.3]);
    let rounded = |vector: &SparseVector| {
        sparse(
            &vector.indices,
            &vector
                .values
                .iter()
                .map(|&v| half::f16::from_f32(v).to_f32())
                .collect::<Vec<_>>(),
        )
    };
    let second_f16_bytes = StoredSparseVectorF16::from(&second).to_bytes();

    let mut writer = Writer::open(&MmapFs, dir.path(), SparseStorageDatatype::Float16).unwrap();
    writer
        .append_many(
            &MmapFs,
            0,
            [
                VectorToStore::Decoded(VectorRef::from(&first)),
                VectorToStore::Raw(&second_f16_bytes),
            ],
        )
        .unwrap();

    let second_f32_bytes = StoredSparseVector::from(&second).to_bytes();
    assert!(
        writer
            .append_many(&MmapFs, 2, [VectorToStore::Raw(&second_f32_bytes)])
            .is_err()
    );
    drop(writer);

    let storage =
        MmapSparseVectorStorage::open_or_create(dir.path(), SparseStorageDatatype::Float16)
            .unwrap();
    assert_eq!(storage.get_sparse::<Random>(0).unwrap(), rounded(&first));
    assert_eq!(storage.get_sparse::<Random>(1).unwrap(), rounded(&second));
}
