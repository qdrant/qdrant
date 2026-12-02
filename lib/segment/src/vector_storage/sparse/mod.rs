pub mod empty_sparse_vector_storage;
pub mod mmap_sparse_vector_storage;
pub mod read_only;
pub(crate) mod sparse_blobs;
mod sparse_storage_datatype;
mod stored_sparse_vectors;
mod stored_sparse_vectors_f16;
pub mod update_only;
pub mod volatile_sparse_vector_storage;

pub use sparse_storage_datatype::SparseStorageDatatype;
#[cfg(test)]
pub(crate) use stored_sparse_vectors::StoredSparseVector;

use crate::types::Distance;

pub const SPARSE_VECTOR_DISTANCE: Distance = Distance::Dot;
