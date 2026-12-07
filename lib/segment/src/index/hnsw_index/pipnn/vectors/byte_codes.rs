//! Scalar codes read as they are stored, for a scorer that multiplies the bytes itself.

use common::types::PointOffsetType;
use quantization::{EncodedStorage, EncodedVectors, EncodedVectorsU8, SymmetricVectors as _};

use crate::common::operation_error::OperationResult;
use crate::vector_storage::quantized::quantized_vectors::{
    QuantizedVectorStorage, QuantizedVectors,
};

/// How the dot product of the bytes of two codes makes their pair score:
/// `multiplier * dot + (offset_a - shift) + offset_b`, in this order, with the offsets the
/// codes are stored with. As `EncodedVectorsU8::score_internal` does, for every distance it
/// scores by a dot product.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ByteCodeScore {
    pub multiplier: f32,
    pub shift: f32,
}

/// Reads the codes of one scalar quantization, in batches.
pub trait ByteCodeReader: Sync {
    /// Bytes of a code, padding included: all of them take part in the score.
    fn dim(&self) -> usize;

    /// Number of stored codes, deleted ones included: ids must be below it.
    fn count(&self) -> usize;

    fn score(&self) -> ByteCodeScore;

    /// Calls `f(i, code, offset)` for every `ids[i]`.
    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8], f32),
    ) -> OperationResult<()>;
}

/// Reads `quantized` as scalar codes, `None` unless it is scalar quantization of single
/// vectors.
pub(super) fn byte_code_reader(
    quantized: &QuantizedVectors,
) -> Option<Box<dyn ByteCodeReader + '_>> {
    match quantized.get_storage() {
        QuantizedVectorStorage::ScalarRam(q) => Some(Box::new(ScalarCodes(q))),
        QuantizedVectorStorage::ScalarMmap(q) => Some(Box::new(ScalarCodes(q))),
        QuantizedVectorStorage::ScalarChunkedMmap(q) => Some(Box::new(ScalarCodes(q))),
        QuantizedVectorStorage::BinaryRam(_)
        | QuantizedVectorStorage::BinaryMmap(_)
        | QuantizedVectorStorage::BinaryChunkedMmap(_)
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

/// The codes of one scalar quantization.
struct ScalarCodes<'a, S: EncodedStorage>(&'a EncodedVectorsU8<S>);

impl<S: EncodedStorage> ByteCodeReader for ScalarCodes<'_, S>
where
    EncodedVectorsU8<S>: Sync,
{
    fn dim(&self) -> usize {
        self.0.symmetric_dim()
    }

    fn count(&self) -> usize {
        self.0.vectors_count()
    }

    fn score(&self) -> ByteCodeScore {
        ByteCodeScore {
            multiplier: self.0.get_multiplier(),
            shift: self.0.get_shift(),
        }
    }

    fn for_each_in_batch(
        &self,
        ids: &[PointOffsetType],
        f: &mut dyn FnMut(usize, &[u8], f32),
    ) -> OperationResult<()> {
        self.0.for_each_batch(ids, |i, data| {
            let (offset, code) = self.0.offset_and_code(&data);
            f(i, code, offset);
        })?;
        Ok(())
    }
}
