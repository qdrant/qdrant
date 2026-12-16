use bincode::Options;
use blobstore::Blob;
use blobstore::error::BlobstoreError;
use half::f16;
use serde::{Deserialize, Serialize};
use sparse::common::sparse_vector::{SparseVector, double_sort};
use sparse::common::types::{DimId, DimId64};

use super::stored_sparse_vectors::StoredSparseVector;
use crate::common::operation_error::OperationError;

/// Float16 counterpart of [`StoredSparseVector`]: the same delta-packed indices,
/// with the values cast to `f16`.
///
/// The cast is a plain `f16::from_f32`, as for dense float16 storage: values
/// round to about 3 significant digits, and values beyond ±65504 become infinity.
/// The API rejects such values before they reach the storage, see
/// [`SparseStorageDatatype::can_store`](super::SparseStorageDatatype::can_store).
#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
pub struct StoredSparseVectorF16 {
    /// Compressed u64 indices, encoded as in [`StoredSparseVector`]
    pub indices: Vec<u8>,
    /// Values and indices must be the same length
    pub values: Vec<f16>,
}

impl StoredSparseVectorF16 {
    /// How a value is kept. Anything that must agree with the stored values,
    /// such as an index built from the input vector, rounds with this.
    pub(crate) fn stored_value(value: f32) -> f16 {
        f16::from_f32(value)
    }

    /// Fallible counterpart of [`Blob::from_bytes`] for bytes from outside this
    /// storage, see [`StoredSparseVector::decode_untrusted_bytes`].
    ///
    /// Same encoding as `bincode::deserialize`, but trailing bytes are an error:
    /// float32 bytes of a non-empty vector are longer than float16 ones, so a
    /// float32 blob fails here instead of decoding into wrong values.
    pub(crate) fn decode_untrusted_bytes(data: &[u8]) -> Result<SparseVector, OperationError> {
        let stored: StoredSparseVectorF16 = strict_bincode().deserialize(data).map_err(|err| {
            OperationError::malformed_vector_blob(format!("Malformed sparse vector blob: {err}"))
        })?;
        SparseVector::try_from(stored).map_err(|_| {
            OperationError::malformed_vector_blob(
                "Malformed sparse vector blob: index out of u32 range",
            )
        })
    }
}

/// The encoding of `bincode::serialize`, with trailing bytes rejected.
fn strict_bincode() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
}

impl From<&SparseVector> for StoredSparseVectorF16 {
    fn from(vector: &SparseVector) -> Self {
        let mut stored_indices: Vec<_> =
            vector.indices.iter().copied().map(DimId64::from).collect();
        let mut stored_values: Vec<_> = vector
            .values
            .iter()
            .copied()
            .map(Self::stored_value)
            .collect();

        double_sort(&mut stored_indices, &mut stored_values);

        Self {
            indices: StoredSparseVector::serialize_indices(&stored_indices),
            values: stored_values,
        }
    }
}

impl TryFrom<StoredSparseVectorF16> for SparseVector {
    type Error = OperationError;

    fn try_from(value: StoredSparseVectorF16) -> Result<Self, Self::Error> {
        let decompressed_indices = StoredSparseVector::deserialize_indices(&value.indices);

        Ok(SparseVector {
            indices: decompressed_indices
                .into_iter()
                .map(DimId::try_from)
                .collect::<Result<_, _>>()
                .map_err(|err| {
                    OperationError::service_error(format!("Failed to convert indices: {err}"))
                })?,
            values: value.values.into_iter().map(f16::to_f32).collect(),
        })
    }
}

impl Blob for StoredSparseVectorF16 {
    fn to_bytes(&self) -> Vec<u8> {
        bincode::serialize(&self).expect("Sparse vector serialization should not fail")
    }

    /// Strict like [`Self::decode_untrusted_bytes`]: the bytes carry no format tag,
    /// so float32 blobs read by a storage configured as float16 fail here instead
    /// of decoding into wrong values.
    fn from_bytes(data: &[u8]) -> Result<Self, BlobstoreError> {
        strict_bincode().deserialize(data).map_err(|err| {
            BlobstoreError::decode_error(format!("Failed to deserialize sparse vector: {err}"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vector() -> SparseVector {
        SparseVector {
            indices: vec![7, 1, 300_000, 42],
            values: vec![0.123_456, -1.5, 65_000.0, 3.0e-3],
        }
    }

    #[test]
    fn round_trip_rounds_values_through_f16() {
        let original = vector();
        let stored = StoredSparseVectorF16::from(&original);
        let decoded = SparseVector::try_from(stored).unwrap();

        // Sorted by index, as the f32 form is
        let mut expected = original.clone();
        expected.sort_by_indices();
        assert_eq!(decoded.indices, expected.indices);

        let rounded: Vec<f32> = expected
            .values
            .iter()
            .map(|&v| f16::from_f32(v).to_f32())
            .collect();
        assert_eq!(decoded.values, rounded);
    }

    #[test]
    fn bytes_round_trip() {
        let stored = StoredSparseVectorF16::from(&vector());
        let bytes = stored.to_bytes();
        assert_eq!(StoredSparseVectorF16::from_bytes(&bytes).unwrap(), stored);
        assert_eq!(
            StoredSparseVectorF16::decode_untrusted_bytes(&bytes).unwrap(),
            SparseVector::try_from(stored).unwrap(),
        );
    }

    /// Indices are encoded identically, and each value takes 2 bytes instead of 4.
    #[test]
    fn values_take_two_bytes() {
        let vector = vector();
        let f32_bytes = StoredSparseVector::from(&vector).to_bytes();
        let f16_bytes = StoredSparseVectorF16::from(&vector).to_bytes();
        assert_eq!(f32_bytes.len() - f16_bytes.len(), 2 * vector.values.len());
        assert_eq!(
            StoredSparseVectorF16::from(&vector).indices,
            StoredSparseVector::from(&vector).indices,
        );
    }

    #[test]
    fn untrusted_garbage_is_malformed() {
        assert!(StoredSparseVectorF16::decode_untrusted_bytes(&[1, 2, 3]).is_err());
    }

    /// Bytes of the float32 form must not decode as float16, from outside the
    /// storage or from its own blobs.
    #[test]
    fn f32_bytes_are_rejected() {
        let f32_bytes = StoredSparseVector::from(&vector()).to_bytes();
        assert!(StoredSparseVectorF16::decode_untrusted_bytes(&f32_bytes).is_err());
        assert!(StoredSparseVectorF16::from_bytes(&f32_bytes).is_err());
    }
}
