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

/// The most entries of a TurboQuant angular table the kernels take: the table is a constant
/// array of them, which compiles in milliseconds up to here, in seconds beyond, and is no
/// valid SPIR-V past 65,532 entries. 4,096 code bits and the zero: 4,096 dimensions at 1 bit,
/// 2,730 at 1.5 bits.
const MAX_ANGULAR_TABLE: usize = 4097;

/// The TurboQuant rows of a source, for the kernels.
pub(crate) enum TurboRowsOf<'a> {
    /// Rows the kernels score.
    Rows(Box<dyn TurboRowReader + 'a>),
    /// Rows with an angular table above [`MAX_ANGULAR_TABLE`]. The source's f32 score form
    /// isn't their score, so the CPU builds from them.
    TooLarge,
    /// The source has no TurboQuant rows: it is uploaded as its other readers give it.
    NotTurbo,
}

/// See [`TurboRowsOf`].
#[must_use]
pub(crate) fn turbo_rows_of(source: IndexBuildVectors<'_>) -> TurboRowsOf<'_> {
    let Some(reader) = source.turbo_row_reader() else {
        return TurboRowsOf::NotTurbo;
    };
    let TurboRowScore {
        centroid_dot,
        l2: _,
        invert: _,
    } = reader.score();
    let fits = match centroid_dot {
        TurboCentroidDot::AngularSigns {
            dim: _,
            cos_by_differing,
        } => cos_by_differing.len() <= MAX_ANGULAR_TABLE,
        TurboCentroidDot::Signs {
            bits: _,
            centroid_sq: _,
        }
        | TurboCentroidDot::Scaled { div: _ }
        | TurboCentroidDot::Sum
        | TurboCentroidDot::Corrected { div: _, mm: _ } => true,
    };
    if fits {
        TurboRowsOf::Rows(reader)
    } else {
        TurboRowsOf::TooLarge
    }
}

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
    /// has none of them, or TurboQuant rows the kernels don't take ([`TurboRowsOf::TooLarge`]).
    #[must_use]
    pub fn of(source: IndexBuildVectors<'_>) -> Option<Self> {
        match turbo_rows_of(source) {
            TurboRowsOf::Rows(reader) => return Some(Self::of_turbo(reader.elems())),
            TurboRowsOf::TooLarge => return None,
            TurboRowsOf::NotTurbo => {}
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

impl RowScore {
    /// Whether the score divides the sum of two rows by a constant, which only a device
    /// with doubles does as the CPU does (see `Quotient` of the kernels).
    #[must_use]
    pub fn divides(&self) -> bool {
        match self {
            RowScore::Form(_) | RowScore::Scalar(_) => false,
            RowScore::Turbo(TurboScore {
                centroid_dot,
                l2: _,
                invert: _,
            }) => match centroid_dot {
                TurboCentroid::Scaled { div: _ } | TurboCentroid::Corrected { div: _, mm: _ } => {
                    true
                }
                TurboCentroid::Signs {
                    bits: _,
                    centroid_sq: _,
                }
                | TurboCentroid::AngularSigns {
                    dim: _,
                    cos_by_differing: _,
                }
                | TurboCentroid::Sum => false,
            },
        }
    }
}

/// [`TurboRowScore`], owned.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TurboScore {
    pub centroid_dot: TurboCentroid,
    pub l2: bool,
    pub invert: bool,
}

/// [`TurboCentroidDot`], owned.
#[derive(Clone, PartialEq)]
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

/// Without the entries of the angular table: thousands of floats in a log line.
impl std::fmt::Debug for TurboCentroid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurboCentroid::Signs { bits, centroid_sq } => f
                .debug_struct("Signs")
                .field("bits", bits)
                .field("centroid_sq", centroid_sq)
                .finish(),
            TurboCentroid::AngularSigns {
                dim,
                cos_by_differing,
            } => f
                .debug_struct("AngularSigns")
                .field("dim", dim)
                .field("table", &cos_by_differing.len())
                .finish(),
            TurboCentroid::Scaled { div } => f.debug_struct("Scaled").field("div", div).finish(),
            TurboCentroid::Sum => f.write_str("Sum"),
            TurboCentroid::Corrected { div, mm } => f
                .debug_struct("Corrected")
                .field("div", div)
                .field("mm", mm)
                .finish(),
        }
    }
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
