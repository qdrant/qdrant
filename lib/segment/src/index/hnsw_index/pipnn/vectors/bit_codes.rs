//! Binary codes read as they are stored, for a scorer that counts their differing bits itself.

use common::types::PointOffsetType;
use quantization::{EncodedVectors, SymmetricVectors};

use crate::common::operation_error::OperationResult;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectorStorage, QuantizedVectors,
};

/// Reads the binary codes of one storage, in batches.
///
/// The symmetric score of two codes is an affine map of the number of their differing bits: the
/// dot product of their bits as signs (+1 set, -1 clear) is `bits - 2 * differing`, which is the
/// dot product of the vectors an [`F32VectorReader`](super::F32VectorReader) gives for them, so
/// their [`F32ScoreForm`](super::F32ScoreForm) combines it into the score.
pub trait BitCodeReader: Sync {
    /// Bits of a code that take part in the score. The bits of a stored code past them are
    /// padding, clear in every code.
    fn bits(&self) -> usize;

    /// Bytes of a stored code, at least `bits / 8` rounded up.
    fn code_bytes(&self) -> usize;

    /// Number of stored codes, deleted ones included: ids must be below it.
    fn count(&self) -> usize;

    /// Calls `f(i, code)` for every `ids[i]`.
    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8]),
    ) -> OperationResult<()>;
}

/// Reads `quantized` as binary codes, `None` unless it is binary quantization of single
/// vectors.
pub(super) fn bit_code_reader(quantized: &QuantizedVectors) -> Option<Box<dyn BitCodeReader + '_>> {
    match quantized.get_storage() {
        QuantizedVectorStorage::BinaryRam(q) => Some(codes(q)),
        QuantizedVectorStorage::BinaryMmap(q) => Some(codes(q)),
        QuantizedVectorStorage::BinaryChunkedMmap(q) => Some(codes(q)),
        QuantizedVectorStorage::ScalarRam(_)
        | QuantizedVectorStorage::ScalarMmap(_)
        | QuantizedVectorStorage::ScalarChunkedMmap(_)
        | QuantizedVectorStorage::TQRam(_)
        | QuantizedVectorStorage::TQMmap(_)
        | QuantizedVectorStorage::TQChunkedMmap(_)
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

/// The codes of one binary quantization.
struct BinaryCodes<'a, E>(&'a E);

fn codes<E>(encoded: &E) -> Box<dyn BitCodeReader + '_>
where
    E: EncodedVectors + SymmetricVectors + Sync,
{
    Box::new(BinaryCodes(encoded))
}

impl<E> BitCodeReader for BinaryCodes<'_, E>
where
    E: EncodedVectors + SymmetricVectors + Sync,
{
    fn bits(&self) -> usize {
        self.0.symmetric_dim()
    }

    fn code_bytes(&self) -> usize {
        self.0.quantized_vector_size()
    }

    fn count(&self) -> usize {
        self.0.vectors_count()
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8]),
    ) -> OperationResult<()> {
        self.0.for_each_batch(ids, |i, code| f(i, &code))?;
        Ok(())
    }
}
