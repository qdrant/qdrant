//! Sparse metering follows the storage datatype, separately from the index one.

use std::collections::HashMap;

use smallvec::smallvec;
use sparse::common::sparse_vector::SparseVector;

use super::fully_qualified_point::FullyQualifiedPoint;
use super::named_vectors::NamedVectors;
use super::update_metering::{UpdateBytes, UpdateMetering};
use super::vectors::VectorInternal;
use crate::index::sparse_index::sparse_index_config::{SparseIndexConfig, SparseIndexType};
use crate::types::{
    Payload, PointIdType, SegmentConfig, SparseVectorDataConfig, SparseVectorStorageType,
    VectorStorageDatatype,
};
use crate::vector_storage::sparse::SparseStorageDatatype;
use crate::vector_storage::sparse::sparse_blobs::encode_sparse_bytes;

const SPARSE: &str = "sparse";

/// The empty payload, measured as its JSON `{}`.
const EMPTY_PAYLOAD_BYTES: u64 = 2;

fn metering(storage_datatype: Option<VectorStorageDatatype>) -> UpdateMetering {
    let config = SegmentConfig {
        vector_data: HashMap::new(),
        sparse_vector_data: HashMap::from([(
            SPARSE.to_owned(),
            SparseVectorDataConfig {
                index: SparseIndexConfig::new(None, SparseIndexType::MutableRam, None, None),
                storage_type: SparseVectorStorageType::Mmap,
                modifier: None,
                datatype: storage_datatype,
            },
        )]),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    UpdateMetering::new(&config, [])
}

fn vector() -> SparseVector {
    SparseVector::new(vec![3, 9], vec![1.0, 2.0]).unwrap()
}

fn updated_point() -> FullyQualifiedPoint {
    let mut updated_vectors = NamedVectors::default();
    updated_vectors.insert(SPARSE.to_owned(), VectorInternal::Sparse(vector()));
    FullyQualifiedPoint {
        id: PointIdType::from(1),
        version: 1,
        stored_vectors: Default::default(),
        updated_vectors,
        payload: Payload::default(),
    }
}

fn carried_over_point(bytes: Vec<u8>) -> FullyQualifiedPoint {
    FullyQualifiedPoint {
        id: PointIdType::from(1),
        version: 1,
        stored_vectors: smallvec![(SPARSE.to_owned(), bytes)],
        updated_vectors: NamedVectors::default(),
        payload: Payload::default(),
    }
}

/// Two elements, each a u32 index plus a value in the storage datatype; the
/// index keeps float32 values.
#[test]
fn sparse_storage_bytes_follow_storage_datatype() {
    let float32 = UpdateBytes {
        updated_bytes: 2 * (4 + 4) + EMPTY_PAYLOAD_BYTES,
        indexed_bytes: 2 * (4 + 4),
    };
    let float16 = UpdateBytes {
        updated_bytes: 2 * (4 + 2) + EMPTY_PAYLOAD_BYTES,
        indexed_bytes: 2 * (4 + 4),
    };
    assert_eq!(metering(None).measure(&updated_point()).unwrap(), float32);
    assert_eq!(
        metering(Some(VectorStorageDatatype::Float16))
            .measure(&updated_point())
            .unwrap(),
        float16,
    );
}

/// Carried-over raw bytes are decoded in the storage datatype's format.
#[test]
fn carried_over_sparse_bytes_are_decoded_by_storage_datatype() {
    let float16_bytes = encode_sparse_bytes(SparseStorageDatatype::Float16, &vector());
    let float16_metering = metering(Some(VectorStorageDatatype::Float16));
    assert_eq!(
        float16_metering
            .measure(&carried_over_point(float16_bytes))
            .unwrap()
            .updated_bytes,
        2 * (4 + 2) + EMPTY_PAYLOAD_BYTES,
    );

    let float32_bytes = encode_sparse_bytes(SparseStorageDatatype::Float32, &vector());
    assert!(
        float16_metering
            .measure(&carried_over_point(float32_bytes))
            .is_err()
    );
}
