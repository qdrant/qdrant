//! The vectors an index is built from.

use common::generic_consts::Random;
use common::types::PointOffsetType;

use crate::data_types::named_vectors::CowVector;
use crate::vector_storage::VectorStorageRead;

/// Vectors by their place among the indexed points, `0..count`.
pub trait Points: Sync {
    fn dim(&self) -> usize;

    fn count(&self) -> usize;

    /// Writes vector `index` to `out` of [`Self::dim`] values.
    fn read(&self, index: usize, out: &mut [f32]);
}

/// The dense vectors `ids` of a storage.
pub struct StoragePoints<'a, V> {
    storage: &'a V,
    ids: &'a [PointOffsetType],
    dim: usize,
}

impl<'a, V: VectorStorageRead> StoragePoints<'a, V> {
    pub fn new(storage: &'a V, ids: &'a [PointOffsetType], dim: usize) -> Self {
        Self { storage, ids, dim }
    }
}

impl<V: VectorStorageRead + Sync> Points for StoragePoints<'_, V> {
    fn dim(&self) -> usize {
        self.dim
    }

    fn count(&self) -> usize {
        self.ids.len()
    }

    fn read(&self, index: usize, out: &mut [f32]) {
        match self.storage.get_vector::<Random>(self.ids[index]) {
            CowVector::Dense(vector) => out.copy_from_slice(&vector),
            // A storage holds one kind, and the build has checked its first vector
            CowVector::Sparse(_) | CowVector::MultiDense(_) => out.fill(0.0),
        }
    }
}

/// The rows of a matrix.
#[cfg(test)]
pub struct Matrix<'a> {
    pub dim: usize,
    pub rows: &'a [f32],
}

#[cfg(test)]
impl Points for Matrix<'_> {
    fn dim(&self) -> usize {
        self.dim
    }

    fn count(&self) -> usize {
        self.rows.len() / self.dim
    }

    fn read(&self, index: usize, out: &mut [f32]) {
        out.copy_from_slice(&self.rows[index * self.dim..(index + 1) * self.dim]);
    }
}
