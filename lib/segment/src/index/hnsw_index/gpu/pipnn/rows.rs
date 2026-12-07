//! What a row of the resident vectors holds, and where the rows are read from.

use super::vectors::STAGE_FLOATS;
use crate::index::hnsw_index::pipnn::vectors::{BitCodeReader, F32VectorReader, IndexBuildVectors};

/// What a row holds: its elements, zero-padded to whole stages of the kernels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowFormat {
    /// `dim` half floats, whatever the source stores: half the bytes of f32 to upload and to
    /// read, and the element type of the devices' matrix hardware. The scores are those of
    /// the rounded vectors.
    Halves { dim: usize },
    /// A binary code of `bits` scored bits, stored in `code_bytes` bytes, as 32-bit words. The
    /// kernels count the differing bits of two rows, as the CPU does, exactly.
    Bits { bits: usize, code_bytes: usize },
}

impl RowFormat {
    /// The rows of `source`: its binary codes if it has them, otherwise half floats of its
    /// f32 vectors. `None` if it has neither.
    #[must_use]
    pub fn of(source: IndexBuildVectors<'_>) -> Option<Self> {
        match source.bit_code_reader() {
            Some(reader) => Some(RowReader::Bits(&*reader).format()),
            None => Some(RowReader::Halves(&*source.f32_reader()?).format()),
        }
    }

    /// Elements of a row with its padding: half floats, or 32-bit words.
    #[must_use]
    pub fn elements(self) -> usize {
        match self {
            RowFormat::Halves { dim } => dim.next_multiple_of(STAGE_FLOATS),
            RowFormat::Bits { bits, code_bytes } => bits
                .div_ceil(u32::BITS as usize)
                .max(code_bytes.div_ceil(size_of::<u32>()))
                .next_multiple_of(STAGE_FLOATS),
        }
    }

    #[must_use]
    pub fn row_bytes(self) -> usize {
        let element_bytes = match self {
            RowFormat::Halves { dim: _ } => size_of::<half::f16>(),
            RowFormat::Bits {
                bits: _,
                code_bytes: _,
            } => size_of::<u32>(),
        };
        self.elements() * element_bytes
    }

    /// Pieces of 8 bytes per row, as the kernels read them.
    #[must_use]
    pub fn row_pieces(self) -> usize {
        self.row_bytes() / size_of::<u64>()
    }
}

/// The vectors of a build as the rows are read from them.
#[derive(Clone, Copy)]
pub(crate) enum RowReader<'a> {
    Halves(&'a dyn F32VectorReader),
    Bits(&'a dyn BitCodeReader),
}

impl RowReader<'_> {
    #[must_use]
    pub fn format(self) -> RowFormat {
        match self {
            RowReader::Halves(reader) => RowFormat::Halves { dim: reader.dim() },
            RowReader::Bits(reader) => RowFormat::Bits {
                bits: reader.bits(),
                code_bytes: reader.code_bytes(),
            },
        }
    }

    /// Stored vectors, deleted included.
    #[must_use]
    pub fn count(self) -> usize {
        match self {
            RowReader::Halves(reader) => reader.count(),
            RowReader::Bits(reader) => reader.count(),
        }
    }
}
