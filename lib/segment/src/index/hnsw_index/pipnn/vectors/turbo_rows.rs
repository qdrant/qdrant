//! TurboQuant vectors read as the rows their matrix scorer multiplies, for a scorer that
//! multiplies them itself: quantized vectors and datatype storages alike.

use common::types::PointOffsetType;
use quantization::EncodedVectors as _;
use quantization::turboquant::matrix::TurboSource;
use quantization::turboquant::rows::{TurboRowElems, TurboRowScore, TurboRowValues, TurboRows};

use crate::common::operation_error::{OperationError, OperationResult};
use crate::vector_storage::matrix_scorer::turbo_storage_rows;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectorStorage, QuantizedVectors,
};
use crate::vector_storage::{TurboScoring, VectorStorageEnum, VectorStorageRead as _};

/// Reads the rows of one TurboQuant storage, in batches. A pair of rows scores as
/// [`Self::score`] says, which is what the CPU scores it.
pub trait TurboRowReader: Sync {
    fn elems(&self) -> TurboRowElems;

    fn score(&self) -> TurboRowScore<'_>;

    /// Number of stored vectors, deleted ones included: ids must be below it.
    fn count(&self) -> usize;

    /// Calls `f(i, row, values)` for every `ids[i]`, the row as its bytes.
    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8], TurboRowValues),
    ) -> OperationResult<()>;
}

/// The rows of one storage and the number of its vectors.
struct Rows<'a, S> {
    rows: TurboRows<'a, S>,
    count: usize,
}

impl<S> TurboRowReader for Rows<'_, S>
where
    S: TurboSource,
    OperationError: From<S::Error>,
{
    fn elems(&self) -> TurboRowElems {
        self.rows.elems()
    }

    fn score(&self) -> TurboRowScore<'_> {
        self.rows.score()
    }

    fn count(&self) -> usize {
        self.count
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8], TurboRowValues),
    ) -> OperationResult<()> {
        self.rows.for_each_batch(ids, f)?;
        Ok(())
    }
}

fn boxed<'a, S>(
    rows: Option<TurboRows<'a, S>>,
    count: usize,
) -> Option<Box<dyn TurboRowReader + 'a>>
where
    S: TurboSource + 'a,
    OperationError: From<S::Error>,
{
    Some(Box::new(Rows { rows: rows?, count }))
}

/// Reads `quantized` as TurboQuant rows, `None` unless it is TurboQuant of single vectors at a
/// width and distance that have rows.
pub(super) fn quantized_reader(
    quantized: &QuantizedVectors,
) -> Option<Box<dyn TurboRowReader + '_>> {
    match quantized.get_storage() {
        QuantizedVectorStorage::TQRam(q) => boxed(q.rows(), q.vectors_count()),
        QuantizedVectorStorage::TQMmap(q) => boxed(q.rows(), q.vectors_count()),
        QuantizedVectorStorage::TQChunkedMmap(q) => boxed(q.rows(), q.vectors_count()),
        QuantizedVectorStorage::ScalarRam(_)
        | QuantizedVectorStorage::ScalarMmap(_)
        | QuantizedVectorStorage::ScalarChunkedMmap(_)
        | QuantizedVectorStorage::BinaryRam(_)
        | QuantizedVectorStorage::BinaryMmap(_)
        | QuantizedVectorStorage::BinaryChunkedMmap(_)
        | QuantizedVectorStorage::PQRam(_)
        | QuantizedVectorStorage::PQMmap(_)
        | QuantizedVectorStorage::PQChunkedMmap(_)
        | QuantizedVectorStorage::ScalarRamMulti(_)
        | QuantizedVectorStorage::ScalarMmapMulti(_)
        | QuantizedVectorStorage::ScalarChunkedMmapMulti(_)
        | QuantizedVectorStorage::PQRamMulti(_)
        | QuantizedVectorStorage::PQMmapMulti(_)
        | QuantizedVectorStorage::PQChunkedMmapMulti(_)
        | QuantizedVectorStorage::BinaryRamMulti(_)
        | QuantizedVectorStorage::BinaryMmapMulti(_)
        | QuantizedVectorStorage::BinaryChunkedMmapMulti(_)
        | QuantizedVectorStorage::TQRamMulti(_)
        | QuantizedVectorStorage::TQMmapMulti(_)
        | QuantizedVectorStorage::TQChunkedMmapMulti(_) => None,
    }
}

/// Reads `storage` as TurboQuant rows, `None` unless it is a TurboQuant datatype storage of
/// single vectors at a width and distance that have rows.
pub(super) fn original_reader(storage: &VectorStorageEnum) -> Option<Box<dyn TurboRowReader + '_>> {
    fn turbo<S: TurboScoring + Sync>(
        storage: &S,
        count: usize,
    ) -> Option<Box<dyn TurboRowReader + '_>> {
        boxed(turbo_storage_rows(storage), count)
    }
    let count = storage.total_vector_count();
    match storage {
        VectorStorageEnum::DenseTurboMemmap(vs) => turbo(vs.as_ref(), count),
        VectorStorageEnum::DenseTurboGraphInline(vs) => turbo(vs.as_ref(), count),
        VectorStorageEnum::DenseTurboAppendableMemmap(vs) => turbo(vs.as_ref(), count),
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseTurboUring(vs) => turbo(vs.as_ref(), count),

        VectorStorageEnum::DenseVolatile(_)
        | VectorStorageEnum::DenseMemmap(_)
        | VectorStorageEnum::DenseMemmapByte(_)
        | VectorStorageEnum::DenseMemmapHalf(_)
        | VectorStorageEnum::DenseGraphInline(_)
        | VectorStorageEnum::DenseGraphInlineByte(_)
        | VectorStorageEnum::DenseGraphInlineHalf(_)
        | VectorStorageEnum::DenseAppendableMemmap(_)
        | VectorStorageEnum::DenseAppendableMemmapByte(_)
        | VectorStorageEnum::DenseAppendableMemmapHalf(_)
        | VectorStorageEnum::SparseVolatile(_)
        | VectorStorageEnum::SparseMmap(_)
        | VectorStorageEnum::EmptySparse(_)
        | VectorStorageEnum::MultiDenseVolatile(_)
        | VectorStorageEnum::MultiDenseAppendableMemmap(_)
        | VectorStorageEnum::MultiDenseAppendableMemmapByte(_)
        | VectorStorageEnum::MultiDenseAppendableMemmapHalf(_)
        | VectorStorageEnum::MultiDenseTurbo(_)
        | VectorStorageEnum::EmptyDense(_) => None,
        #[cfg(target_os = "linux")]
        VectorStorageEnum::DenseUring(_)
        | VectorStorageEnum::DenseUringByte(_)
        | VectorStorageEnum::DenseUringHalf(_) => None,
        #[cfg(test)]
        VectorStorageEnum::DenseVolatileByte(_)
        | VectorStorageEnum::DenseVolatileHalf(_)
        | VectorStorageEnum::MultiDenseVolatileByte(_)
        | VectorStorageEnum::MultiDenseVolatileHalf(_) => None,
    }
}
