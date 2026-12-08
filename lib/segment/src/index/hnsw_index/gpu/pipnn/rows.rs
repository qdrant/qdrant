//! What a row of the resident vectors holds, how two rows score, and where the rows are read
//! from.

use quantization::turboquant::rows::{TurboCentroidDot, TurboRowElems, TurboRowScore};

use super::vectors::STAGE_FLOATS;
use crate::index::hnsw_index::pipnn::vectors::{
    BitCodeReader, ByteCodeReader, ByteCodeScore, F32ScoreForm, F32VectorReader, IndexBuildVectors,
    TurboRowReader,
};

/// Bytes of a row of bytes that a product of the devices' matrix hardware takes at a time
/// (`pipnn_tile_coop.comp`): rows of bytes are padded to a multiple of it, which is also whole
/// stages.
const BYTES_DEPTH: usize = 32;
const _: () = assert!(BYTES_DEPTH.is_multiple_of(STAGE_FLOATS));

/// What a row holds: its elements, zero-padded to whole stages of the kernels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowFormat {
    /// `dim` half floats, whatever the source stores: half the bytes of f32 to upload and to
    /// read, and the element type of the devices' matrix hardware. The scores are those of
    /// the rounded vectors.
    Halves { dim: usize },
    /// A code of `bits` scored bits, stored in `code_bytes` bytes, as 32-bit words. The
    /// kernels count the differing bits of two rows, as the CPU does, exactly.
    Bits { bits: usize, code_bytes: usize },
    /// `dim` signed bytes. The kernels multiply the bytes of two rows and add the products
    /// in integers, as the CPU does, exactly.
    Bytes { dim: usize },
}

impl RowFormat {
    /// The rows of `source`: the rows of its matrix scorer if it is TurboQuant, its binary or
    /// scalar codes if it has them, otherwise half floats of its f32 vectors. `None` if it
    /// has none of them.
    #[must_use]
    pub fn of(source: IndexBuildVectors<'_>) -> Option<Self> {
        if let Some(reader) = source.turbo_row_reader() {
            return Some(Self::of_turbo(reader.elems()));
        }
        if let Some(reader) = source.bit_code_reader() {
            return Some(Self::of_bit_codes(&*reader));
        }
        if let Some(reader) = source.byte_code_reader() {
            return Some(RowFormat::Bytes { dim: reader.dim() });
        }
        Some(RowFormat::Halves {
            dim: source.f32_reader()?.dim(),
        })
    }

    fn of_turbo(elems: TurboRowElems) -> Self {
        match elems {
            TurboRowElems::Bits { bytes } => RowFormat::Bits {
                bits: bytes * 8,
                code_bytes: bytes,
            },
            TurboRowElems::I8 { dim } => RowFormat::Bytes { dim },
        }
    }

    fn of_bit_codes(reader: &dyn BitCodeReader) -> Self {
        RowFormat::Bits {
            bits: reader.bits(),
            code_bytes: reader.code_bytes(),
        }
    }

    /// Elements of a row with its padding: half floats, 32-bit words of bits, or bytes.
    #[must_use]
    pub fn elements(self) -> usize {
        match self {
            RowFormat::Halves { dim } => dim.next_multiple_of(STAGE_FLOATS),
            RowFormat::Bits { bits, code_bytes } => bits
                .div_ceil(u32::BITS as usize)
                .max(code_bytes.div_ceil(size_of::<u32>()))
                .next_multiple_of(STAGE_FLOATS),
            RowFormat::Bytes { dim } => dim.next_multiple_of(BYTES_DEPTH),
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
            RowFormat::Bytes { dim: _ } => size_of::<i8>(),
        };
        self.elements() * element_bytes
    }

    /// Pieces of 8 bytes per row, as the kernels read them.
    #[must_use]
    pub fn row_pieces(self) -> usize {
        self.row_bytes() / size_of::<u64>()
    }
}

/// How two rows score, from what the kernels compute of the pair (the dot product of half
/// floats or of bytes, or `bits - 2 * differing bits`) and the values of each row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum RowScore {
    /// By the form of the f32 vectors, with its per-vector value.
    Form(F32ScoreForm),
    /// As scalar quantization scores the dot product of two codes, with the offset of each
    /// code as its value.
    Scalar(ByteCodeScore),
    /// As TurboQuant scores, with the scale, squared length, and correction of each row.
    Turbo(TurboScore),
}

/// [`TurboRowScore`], owned.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TurboScore {
    pub centroid_dot: TurboCentroid,
    pub l2: bool,
    pub invert: bool,
}

/// [`TurboCentroidDot`], owned.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TurboCentroid {
    Signs {
        bits: f32,
        centroid_sq: f32,
    },
    AngularSigns {
        dim: f32,
        cos_by_differing: Vec<f32>,
    },
    Scaled {
        div: f32,
    },
    Sum,
    Corrected {
        div: f32,
        mm: f32,
    },
}

impl From<TurboRowScore<'_>> for TurboScore {
    fn from(score: TurboRowScore<'_>) -> Self {
        let TurboRowScore {
            centroid_dot,
            l2,
            invert,
        } = score;
        let centroid_dot = match centroid_dot {
            TurboCentroidDot::Signs { bits, centroid_sq } => {
                TurboCentroid::Signs { bits, centroid_sq }
            }
            TurboCentroidDot::AngularSigns {
                dim,
                cos_by_differing,
            } => TurboCentroid::AngularSigns {
                dim,
                cos_by_differing: cos_by_differing.to_vec(),
            },
            TurboCentroidDot::Scaled { div } => TurboCentroid::Scaled { div },
            TurboCentroidDot::Sum => TurboCentroid::Sum,
            TurboCentroidDot::Corrected { div, mm } => TurboCentroid::Corrected { div, mm },
        };
        Self {
            centroid_dot,
            l2,
            invert,
        }
    }
}

/// The vectors of a build as the rows are read from them.
#[derive(Clone, Copy)]
pub(crate) enum RowReader<'a> {
    Halves(&'a dyn F32VectorReader, F32ScoreForm),
    Bits(&'a dyn BitCodeReader, F32ScoreForm),
    Bytes(&'a dyn ByteCodeReader),
    Turbo(&'a dyn TurboRowReader),
}

impl RowReader<'_> {
    #[must_use]
    pub fn format(self) -> RowFormat {
        match self {
            RowReader::Halves(reader, _) => RowFormat::Halves { dim: reader.dim() },
            RowReader::Bits(reader, _) => RowFormat::of_bit_codes(reader),
            RowReader::Bytes(reader) => RowFormat::Bytes { dim: reader.dim() },
            RowReader::Turbo(reader) => RowFormat::of_turbo(reader.elems()),
        }
    }

    #[must_use]
    pub fn score(self) -> RowScore {
        match self {
            RowReader::Halves(_, form) | RowReader::Bits(_, form) => RowScore::Form(form),
            RowReader::Bytes(reader) => RowScore::Scalar(reader.score()),
            RowReader::Turbo(reader) => RowScore::Turbo(TurboScore::from(reader.score())),
        }
    }

    /// Stored vectors, deleted included.
    #[must_use]
    pub fn count(self) -> usize {
        match self {
            RowReader::Halves(reader, _) => reader.count(),
            RowReader::Bits(reader, _) => reader.count(),
            RowReader::Bytes(reader) => reader.count(),
            RowReader::Turbo(reader) => reader.count(),
        }
    }
}
