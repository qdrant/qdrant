//! The blob store of a sparse vector storage, in the stored format its
//! [`SparseStorageDatatype`] selects.

use blobstore::Blob;
use sparse::common::sparse_vector::SparseVector;

use super::sparse_storage_datatype::SparseStorageDatatype;
use super::stored_sparse_vectors::StoredSparseVector;
use super::stored_sparse_vectors_f16::StoredSparseVectorF16;
use crate::common::operation_error::OperationResult;

/// One blob store per stored format, so a storage holds whichever its datatype
/// selects. `F32` holds [`StoredSparseVector`]s, `F16` [`StoredSparseVectorF16`]s.
///
/// Use [`with_sparse_blobs!`] to run the same code against either variant.
#[derive(Debug)]
pub(crate) enum SparseBlobs<F32, F16> {
    F32(F32),
    F16(F16),
}

impl<F32, F16> SparseBlobs<F32, F16> {
    pub(crate) fn datatype(&self) -> SparseStorageDatatype {
        match self {
            SparseBlobs::F32(_) => SparseStorageDatatype::Float32,
            SparseBlobs::F16(_) => SparseStorageDatatype::Float16,
        }
    }
}

/// Evaluate `$body` with `$store` bound to the blob store of either variant.
///
/// The body is expanded once per variant, so inside it the stored type is
/// concrete: `SparseVector::try_from(stored)` and `Stored::from(&vector)`
/// resolve to that variant's format.
macro_rules! with_sparse_blobs {
    ($blobs:expr, $store:ident => $body:expr) => {
        match $blobs {
            $crate::vector_storage::sparse::sparse_blobs::SparseBlobs::F32($store) => $body,
            $crate::vector_storage::sparse::sparse_blobs::SparseBlobs::F16($store) => $body,
        }
    };
}
pub(crate) use with_sparse_blobs;

/// Encode `vector` into the storage-native raw bytes of `datatype`: what
/// `read_vector_bytes` returns and `insert_vector_bytes` accepts.
pub(crate) fn encode_sparse_bytes(
    datatype: SparseStorageDatatype,
    vector: &SparseVector,
) -> Vec<u8> {
    match datatype {
        SparseStorageDatatype::Float32 => StoredSparseVector::from(vector).to_bytes(),
        SparseStorageDatatype::Float16 => StoredSparseVectorF16::from(vector).to_bytes(),
    }
}

/// Decode storage-native raw bytes of `datatype` that come from outside the
/// storage, see [`StoredSparseVector::decode_untrusted_bytes`].
pub(crate) fn decode_untrusted_sparse_bytes(
    datatype: SparseStorageDatatype,
    bytes: &[u8],
) -> OperationResult<SparseVector> {
    match datatype {
        SparseStorageDatatype::Float32 => StoredSparseVector::decode_untrusted_bytes(bytes),
        SparseStorageDatatype::Float16 => StoredSparseVectorF16::decode_untrusted_bytes(bytes),
    }
}

/// Round `vector` to the values a storage of `datatype` keeps, so an index built
/// from it agrees with what reading the storage back returns.
pub(crate) fn round_to_stored(datatype: SparseStorageDatatype, vector: &mut SparseVector) {
    match datatype {
        SparseStorageDatatype::Float32 => {}
        SparseStorageDatatype::Float16 => {
            for value in &mut vector.values {
                *value = StoredSparseVectorF16::stored_value(*value).to_f32();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounding_matches_stored_values() {
        let vector = SparseVector::new(vec![3, 1], vec![0.1, 1000.3]).unwrap();
        for datatype in [
            SparseStorageDatatype::Float32,
            SparseStorageDatatype::Float16,
        ] {
            let mut rounded = vector.clone();
            round_to_stored(datatype, &mut rounded);
            let mut stored =
                decode_untrusted_sparse_bytes(datatype, &encode_sparse_bytes(datatype, &vector))
                    .unwrap();
            // The stored forms sort by index
            rounded.sort_by_indices();
            stored.sort_by_indices();
            assert_eq!(rounded, stored, "{datatype:?}");
        }
    }
}
