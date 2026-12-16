use blobstore::Blob;
use blobstore::error::BlobstoreError;
use common::delta_pack::{delta_pack, delta_unpack};
use serde::{Deserialize, Serialize};
use sparse::common::sparse_vector::{SparseVector, double_sort};
use sparse::common::types::{DimId, DimId64, DimWeight};

use crate::common::operation_error::OperationError;

#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
pub struct StoredSparseVector {
    /// Compressed u64 indices
    pub indices: Vec<u8>,
    /// Values and indices must be the same length
    pub values: Vec<DimWeight>,
}

impl StoredSparseVector {
    /// Fallible counterpart of [`Blob::from_bytes`], for decoding bytes that
    /// arrive from outside this storage (e.g. raw point relocation).
    ///
    /// Any failure is a user error (`MalformedVectorBlob`), not a
    /// `ServiceError`: the blob is untrusted input, and a malformed blob that
    /// reached the WAL is skipped on replay instead of crash-looping recovery.
    /// Reads of already-stored data use `TryFrom` instead, where a failure is
    /// genuine corruption (service error).
    pub(crate) fn decode_untrusted_bytes(data: &[u8]) -> Result<SparseVector, OperationError> {
        let stored: StoredSparseVector = bincode::deserialize(data).map_err(|err| {
            OperationError::malformed_vector_blob(format!("Malformed sparse vector blob: {err}"))
        })?;
        SparseVector::try_from(stored).map_err(|_| {
            OperationError::malformed_vector_blob(
                "Malformed sparse vector blob: index out of u32 range",
            )
        })
    }

    /// Convert indices into a byte array
    /// Use bitpacking and delta-encoding for additional compression
    pub(super) fn serialize_indices(indices: &[DimId64]) -> Vec<u8> {
        delta_pack(indices)
    }

    /// Recover indices from a byte array
    pub(super) fn deserialize_indices(data: &[u8]) -> Vec<DimId64> {
        delta_unpack(data)
    }
}

impl From<&SparseVector> for StoredSparseVector {
    fn from(vector: &SparseVector) -> Self {
        let mut stored_indices: Vec<_> =
            vector.indices.iter().copied().map(DimId64::from).collect();
        let mut stored_values = vector.values.clone();

        double_sort(&mut stored_indices, &mut stored_values);

        let compressed_indices = StoredSparseVector::serialize_indices(&stored_indices);

        Self {
            indices: compressed_indices,
            values: stored_values,
        }
    }
}

impl TryFrom<StoredSparseVector> for SparseVector {
    type Error = OperationError;

    fn try_from(value: StoredSparseVector) -> Result<Self, Self::Error> {
        let decompressed_indices = StoredSparseVector::deserialize_indices(&value.indices);

        Ok(SparseVector {
            indices: decompressed_indices
                .into_iter()
                .map(DimId::try_from)
                .collect::<Result<_, _>>()
                .map_err(|err| {
                    OperationError::service_error(format!("Failed to convert indices: {err}"))
                })?,
            values: value.values,
        })
    }
}

impl Blob for StoredSparseVector {
    fn to_bytes(&self) -> Vec<u8> {
        bincode::serialize(&self).expect("Sparse vector serialization should not fail")
    }

    fn from_bytes(data: &[u8]) -> Result<Self, BlobstoreError> {
        bincode::deserialize(data).map_err(|err| {
            BlobstoreError::decode_error(format!("Failed to deserialize sparse vector: {err}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The float32 form is what every existing segment holds, and what raw
    /// bytes of a float32 storage carry: its bytes must never change.
    #[test]
    fn float32_bytes_are_unchanged() {
        let vector = SparseVector {
            indices: vec![9, 1, 5],
            values: vec![3.0, 1.0, 2.0],
        };
        let bytes = StoredSparseVector::from(&vector).to_bytes();
        assert_eq!(bytes, GOLDEN);
    }

    /// Delta-packed indices `[1, 5, 9]`, then the values `[1.0, 2.0, 3.0]` as
    /// little-endian f32, each with a u64 length prefix.
    const GOLDEN: &[u8] = &[
        4, 0, 0, 0, 0, 0, 0, 0, 64, 0, 1, 1, // indices
        3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 63, 0, 0, 0, 64, 0, 0, 64, 64, // values
    ];
}
