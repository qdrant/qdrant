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
