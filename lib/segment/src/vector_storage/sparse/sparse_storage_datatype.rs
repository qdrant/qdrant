use super::stored_sparse_vectors_f16::StoredSparseVectorF16;
use crate::common::operation_error::OperationError;
use crate::types::VectorStorageDatatype;

/// Precision of the values in a sparse vector storage.
///
/// The subset of [`VectorStorageDatatype`] that sparse storages support. Indices
/// are stored the same way in every variant; only the values differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SparseStorageDatatype {
    Float32,
    Float16,
}

impl SparseStorageDatatype {
    /// Whether a storage of this datatype keeps `value` as a finite number.
    ///
    /// Float32 keeps every value as given. Float16 turns values beyond its range
    /// (±65504) into infinity, so those, infinities and NaN can't be stored.
    pub fn can_store(self, value: f32) -> bool {
        match self {
            SparseStorageDatatype::Float32 => true,
            SparseStorageDatatype::Float16 => {
                StoredSparseVectorF16::stored_value(value).is_finite()
            }
        }
    }
}

impl From<SparseStorageDatatype> for VectorStorageDatatype {
    fn from(datatype: SparseStorageDatatype) -> Self {
        match datatype {
            SparseStorageDatatype::Float32 => VectorStorageDatatype::Float32,
            SparseStorageDatatype::Float16 => VectorStorageDatatype::Float16,
        }
    }
}

impl TryFrom<VectorStorageDatatype> for SparseStorageDatatype {
    type Error = OperationError;

    fn try_from(datatype: VectorStorageDatatype) -> Result<Self, Self::Error> {
        match datatype {
            VectorStorageDatatype::Float32 => Ok(SparseStorageDatatype::Float32),
            VectorStorageDatatype::Float16 => Ok(SparseStorageDatatype::Float16),
            VectorStorageDatatype::Uint8
            | VectorStorageDatatype::Turbo4
            | VectorStorageDatatype::Turbo8
            | VectorStorageDatatype::Turbo16 => Err(OperationError::validation_error(format!(
                "Sparse vector storage does not support datatype {datatype:?}, only float32 and float16",
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float16_stores_only_values_that_stay_finite() {
        let float16 = SparseStorageDatatype::Float16;
        // Largest finite f16, and values that still round down to it
        for value in [0.0, 1.5, -3.0e-3, 65504.0, -65504.0, 65519.0, -65519.0] {
            assert!(float16.can_store(value), "{value} should be storable");
        }
        // Values that round to infinity, infinities and NaN
        for value in [
            65520.0,
            -65520.0,
            70000.0,
            f32::MAX,
            f32::INFINITY,
            f32::NAN,
        ] {
            assert!(!float16.can_store(value), "{value} should not be storable");
        }
    }

    #[test]
    fn float32_stores_every_value() {
        for value in [70000.0, f32::MAX, f32::INFINITY, f32::NAN] {
            assert!(SparseStorageDatatype::Float32.can_store(value));
        }
    }
}
