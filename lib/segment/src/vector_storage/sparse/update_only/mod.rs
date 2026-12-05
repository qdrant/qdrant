#[cfg(test)]
mod tests;

use std::path::Path;

use blobstore::config::{Compression, DEFAULT_PAGE_SIZE_BYTES, LogstoreConfig};
use common::ambient::hw::HwMetric;
use common::types::PointOffsetType;
use common::universal_io::{UniversalAppend, UniversalAppendFs};
use sparse::common::sparse_vector::SparseVector;

use super::SparseStorageDatatype;
use super::mmap_sparse_vector_storage::{DELETED_DIRNAME, STORAGE_DIRNAME};
use super::sparse_blobs::{SparseBlobs, decode_untrusted_sparse_bytes, with_sparse_blobs};
use super::stored_sparse_vectors::StoredSparseVector;
use super::stored_sparse_vectors_f16::StoredSparseVectorF16;
use crate::common::flags::update_only_stored_flags::UpdateOnlyStoredFlags;
use crate::common::operation_error::OperationResult;
use crate::common::update_only_blobstore::UpdateOnlyBlobstore;
use crate::vector_storage::update_only::VectorToStore;

/// Storage layout for a sparse vector storage this writer creates.
///
/// Uncompressed, as the writable side is: the values are bitpacked already, and
/// compressing them again costs CPU for nothing.
const STORAGE_CONFIG: LogstoreConfig = LogstoreConfig {
    page_capacity_bytes: DEFAULT_PAGE_SIZE_BYTES,
    compression: Compression::None,
};

/// Writes what [`MmapSparseVectorStorage`] persists: the sparse vectors, and the
/// flags marking which slots hold none.
///
/// [`MmapSparseVectorStorage`]: super::mmap_sparse_vector_storage::MmapSparseVectorStorage
pub struct UpdateOnlySparseVectorStorage<S: UniversalAppend + 'static> {
    /// Stored vectors, in the format of the storage's datatype
    storage: SparseBlobs<
        UpdateOnlyBlobstore<StoredSparseVector, S>,
        UpdateOnlyBlobstore<StoredSparseVectorF16, S>,
    >,
    deleted: UpdateOnlyStoredFlags,
}

impl<S: UniversalAppend + 'static> UpdateOnlySparseVectorStorage<S> {
    /// Open the storage at `path` for appending, creating it if it is not there
    /// yet. `datatype` must be the one the storage was created with.
    pub fn open(
        fs: &impl UniversalAppendFs<AppendFile = S>,
        path: &Path,
        datatype: SparseStorageDatatype,
    ) -> OperationResult<Self> {
        let storage_dir = path.join(STORAGE_DIRNAME);
        let storage = match datatype {
            SparseStorageDatatype::Float32 => {
                SparseBlobs::F32(UpdateOnlyBlobstore::open(fs, &storage_dir, STORAGE_CONFIG)?)
            }
            SparseStorageDatatype::Float16 => {
                SparseBlobs::F16(UpdateOnlyBlobstore::open(fs, &storage_dir, STORAGE_CONFIG)?)
            }
        };
        Ok(Self {
            storage,
            deleted: UpdateOnlyStoredFlags::open(fs, &path.join(DELETED_DIRNAME))?,
        })
    }

    /// Append one sparse vector per point of a batch, starting at `start_slot`,
    /// and persist them.
    ///
    /// A point with no sparse vector here stores nothing — the storage is keyed
    /// by slot, so an unwritten slot is already "no vector" — and is flagged
    /// deleted, which is what the writable side records for it.
    pub fn append_many<'a>(
        &mut self,
        fs: &impl UniversalAppendFs<AppendFile = S>,
        start_slot: PointOffsetType,
        vectors: impl IntoIterator<Item = VectorToStore<'a>>,
    ) -> OperationResult<()> {
        let datatype = self.storage.datatype();
        for (offset, vector) in vectors.into_iter().enumerate() {
            let slot = start_slot + offset as PointOffsetType;
            let decoded;
            let vector: &SparseVector = match vector {
                VectorToStore::Decoded(vector) => vector.try_into()?,
                // Validated, not trusted: these bytes may have come from a WAL
                // written by another version. Re-encoding from the decoded
                // vector is what the writable side does with them too.
                VectorToStore::Raw(bytes) => {
                    decoded = decode_untrusted_sparse_bytes(datatype, bytes)?;
                    &decoded
                }
                VectorToStore::Missing => {
                    self.deleted.set(slot, true);
                    continue;
                }
            };

            with_sparse_blobs!(&mut self.storage, s => {
                s.put(fs, slot, &From::from(vector), HwMetric::VectorIoWrite)?
            });
        }

        with_sparse_blobs!(&mut self.storage, s => s.flush())?;
        self.deleted.flush(fs)
    }
}
