//! TurboQuant vectors as rows of small integers for a scorer that multiplies them itself, such
//! as a GPU, which then computes what [`TurboQuantizer::score_symmetric`] computes for every
//! pair: the same elements and the same steps as the [`matrix`](super::matrix) operands of the
//! CPU, described as data instead of code.

use common::types::PointOffsetType;

use crate::DistanceType;
use crate::turboquant::TQBits;
use crate::turboquant::matrix::TurboSource;
use crate::turboquant::quantization::TurboQuantizer;
use crate::turboquant::simd::{query1bit, query2bit, query4bit};

/// What a row holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurboRowElems {
    /// The stored sign bits, `bytes` per row: a pair gives the number of its differing bits.
    Bits { bytes: usize },
    /// A signed byte per position, `dim` per row: a pair gives the sum of their products.
    I8 { dim: usize },
}

/// How what a pair of rows gives becomes their centroid dot.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TurboCentroidDot<'a> {
    /// `centroid_sq * (bits - 2 * differing)`
    Signs { bits: f32, centroid_sq: f32 },
    /// `r_a * r_b * cos_by_differing[differing] + dim - 0.5 * (r_a * r_a + r_b * r_b)`, with
    /// `r` the [`TurboRowValues::correction`] of a row: TQ+ sign widths for Euclid.
    AngularSigns {
        dim: f32,
        cos_by_differing: &'a [f32],
    },
    /// `sum / div`
    Scaled { div: f32 },
    /// The sum itself
    Sum,
    /// `sum / div + correction_a + correction_b - mm`
    Corrected { div: f32, mm: f32 },
}

/// How a pair of rows scores: their centroid dot `raw` by `centroid_dot`, then
/// `l2_sq_a + l2_sq_b - 2 * scale_a * scale_b * raw` if `l2`, otherwise
/// `raw * scale_a * scale_b`, negated if `invert`. Every step in f32, in this order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TurboRowScore<'a> {
    pub centroid_dot: TurboCentroidDot<'a>,
    pub l2: bool,
    pub invert: bool,
}

impl TurboRowScore<'_> {
    /// The score of two rows from what their pair gives (see [`TurboRowElems`]) and their
    /// values: the reference of a scorer's own combine.
    #[must_use]
    pub fn score(&self, pair: f32, a: &TurboRowValues, b: &TurboRowValues) -> f32 {
        let raw = match self.centroid_dot {
            TurboCentroidDot::Signs { bits, centroid_sq } => centroid_sq * (bits - 2.0 * pair),
            TurboCentroidDot::AngularSigns {
                dim,
                cos_by_differing,
            } => {
                let cos = cos_by_differing[pair as usize];
                a.correction * b.correction * cos + dim
                    - 0.5 * (a.correction * a.correction + b.correction * b.correction)
            }
            TurboCentroidDot::Scaled { div } => pair / div,
            TurboCentroidDot::Sum => pair,
            TurboCentroidDot::Corrected { div, mm } => {
                pair / div + a.correction + b.correction - mm
            }
        };
        let score = if self.l2 {
            a.l2_sq + b.l2_sq - 2.0 * a.scale * b.scale * raw
        } else {
            raw * a.scale * b.scale
        };
        if self.invert { -score } else { score }
    }
}

/// What the score reads of a row besides its elements, the others 0.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TurboRowValues {
    pub scale: f32,
    pub l2_sq: f32,
    pub correction: f32,
}

/// TurboQuant vectors as rows.
pub struct TurboRows<'a, S> {
    quantizer: &'a TurboQuantizer,
    source: S,
    elems: TurboRowElems,
    score: TurboRowScore<'a>,
    decode: RowDecode<'a>,
}

/// How the stored codes become the elements of a row.
enum RowDecode<'a> {
    /// As they are stored
    Stored,
    /// 8-bit grid values, stored as `value + 128`
    Grid8,
    /// Codes of `bits` (2 or 4) as their signed codebook values
    Codebook { bits: u32, values: [i8; 16] },
    /// TQ+ codes of 2 or 4 bits folded with the Q15 `factors` of their positions, the i8
    /// values that `score_symmetric` multiplies
    Folded { fold: Fold, factors: &'a [i16] },
}

/// Folds codes with the Q15 factors of their positions into the bytes of an `i8` each.
type Fold = fn(&[u8], &[i16], &mut [u8], u8);

impl<'a, S: TurboSource> TurboRows<'a, S> {
    /// Rows that score as `score_symmetric`, negated if `invert`. `None` for L1, which has no
    /// matrix form, and for 16 bits, whose products don't add up exactly in 32 bits.
    pub fn new(quantizer: &'a TurboQuantizer, source: S, invert: bool) -> Option<Self> {
        let l2 = match quantizer.distance {
            DistanceType::Dot | DistanceType::Cosine => false,
            DistanceType::L2 => true,
            DistanceType::L1 => return None,
        };
        let dim = quantizer.padded_dim;
        let i8_row = TurboRowElems::I8 { dim };
        let (elems, centroid_dot, decode) = match quantizer.bits {
            TQBits::Bits1 | TQBits::Bits1_5 => {
                let bytes = dim / 8;
                let centroid_dot = match &quantizer.angular {
                    Some(angular) => TurboCentroidDot::AngularSigns {
                        dim: angular.dim(),
                        cos_by_differing: angular.cos_by_differing(),
                    },
                    None => TurboCentroidDot::Signs {
                        bits: (bytes * 8) as f32,
                        centroid_sq: query1bit::differing_to_score(1.0, 0.0),
                    },
                };
                (
                    TurboRowElems::Bits { bytes },
                    centroid_dot,
                    RowDecode::Stored,
                )
            }
            TQBits::Bits2 | TQBits::Bits4 => {
                let (bits, values, div, fold): (_, [i8; 16], _, Fold) = match quantizer.bits {
                    TQBits::Bits2 => {
                        let mut values = [0; 16];
                        values[..4].copy_from_slice(&query2bit::signed_codebook());
                        (
                            2,
                            values,
                            query2bit::CODEBOOK_SCALE_SQ,
                            query2bit::fold_codes,
                        )
                    }
                    TQBits::Bits4 => (
                        4,
                        query4bit::signed_codebook(),
                        query4bit::CODEBOOK_SCALE_SQ,
                        query4bit::fold_codes,
                    ),
                    TQBits::Bits1 | TQBits::Bits1_5 | TQBits::Bits8 | TQBits::Bits16 => {
                        unreachable!("the codebook widths are 2 and 4 bits")
                    }
                };
                match &quantizer.error_correction {
                    None => (
                        i8_row,
                        TurboCentroidDot::Scaled { div },
                        RowDecode::Codebook { bits, values },
                    ),
                    Some(ec) => {
                        let (div, mm) = ec.symmetric(quantizer.bits).div_and_mm();
                        (
                            i8_row,
                            TurboCentroidDot::Corrected { div, mm },
                            RowDecode::Folded {
                                fold,
                                factors: &ec.d_prime_q15,
                            },
                        )
                    }
                }
            }
            TQBits::Bits8 => (i8_row, TurboCentroidDot::Sum, RowDecode::Grid8),
            TQBits::Bits16 => return None,
        };
        Some(Self {
            quantizer,
            source,
            elems,
            score: TurboRowScore {
                centroid_dot,
                l2,
                invert,
            },
            decode,
        })
    }

    pub fn elems(&self) -> TurboRowElems {
        self.elems
    }

    pub fn score(&self) -> TurboRowScore<'a> {
        self.score
    }

    /// Calls `f(i, row, values)` for every `ids[i]`, the row as its bytes: sign bits as they
    /// are stored, or an `i8` per position.
    pub fn for_each_batch(
        &self,
        ids: &[PointOffsetType],
        mut f: impl FnMut(usize, &[u8], TurboRowValues),
    ) -> Result<(), S::Error> {
        let mut row = match self.elems {
            TurboRowElems::Bits { bytes: _ } => Vec::new(),
            TurboRowElems::I8 { dim } => vec![0u8; dim],
        };
        self.source.for_each_batch(ids, |i, vector| {
            let (codes, extras) = self.quantizer.split_vector(vector);
            let values = self.quantizer.symmetric_values(&extras);
            let values = TurboRowValues {
                scale: values.scale,
                l2_sq: values.l2_sq,
                correction: values.correction,
            };
            match &self.decode {
                RowDecode::Stored => return f(i, codes, values),
                RowDecode::Grid8 => {
                    for (o, &code) in row.iter_mut().zip(codes) {
                        *o = code ^ 0x80;
                    }
                }
                RowDecode::Codebook {
                    bits,
                    values: codebook,
                } => {
                    let per_byte = 8 / *bits as usize;
                    let mask = (1u8 << bits) - 1;
                    for (position, o) in row.iter_mut().enumerate() {
                        let code = codes[position / per_byte]
                            >> (*bits as usize * (position % per_byte))
                            & mask;
                        *o = codebook[usize::from(code)].cast_unsigned();
                    }
                }
                RowDecode::Folded { fold, factors } => fold(codes, factors, &mut row, 0),
            }
            f(i, &row, values);
        })
    }
}

#[cfg(test)]
mod tests {
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};
    use rand_distr::StandardNormal;
    use rstest::rstest;

    use super::*;
    use crate::turboquant::quantization::ErrorCorrection;
    use crate::turboquant::{TQMode, TQRotation};

    /// The encoded vectors of a test, by position.
    struct Encoded(Vec<Vec<u8>>);

    impl TurboSource for &Encoded {
        type Error = std::convert::Infallible;

        fn for_each_batch(
            &self,
            ids: &[PointOffsetType],
            mut f: impl FnMut(usize, &[u8]),
        ) -> Result<(), Self::Error> {
            for (i, &id) in ids.iter().enumerate() {
                f(i, &self.0[id as usize]);
            }
            Ok(())
        }
    }

    /// What a pair of rows gives: differing bits, or the sum of the products of signed bytes.
    fn pair(elems: TurboRowElems, a: &[u8], b: &[u8]) -> f32 {
        match elems {
            TurboRowElems::Bits { bytes } => std::iter::zip(&a[..bytes], &b[..bytes])
                .map(|(x, y)| (x ^ y).count_ones())
                .sum::<u32>() as f32,
            TurboRowElems::I8 { dim } => std::iter::zip(&a[..dim], &b[..dim])
                .map(|(&x, &y)| i32::from(x.cast_signed()) * i32::from(y.cast_signed()))
                .sum::<i32>() as f32,
        }
    }

    /// The rows score every pair exactly as `score_symmetric` does, for every width that has
    /// rows, mode, and distance.
    #[rstest]
    fn rows_score_as_score_symmetric(
        #[values(
            (TQBits::Bits1, TQMode::Normal),
            (TQBits::Bits1, TQMode::Plus),
            (TQBits::Bits1_5, TQMode::Normal),
            (TQBits::Bits1_5, TQMode::Plus),
            (TQBits::Bits2, TQMode::Normal),
            (TQBits::Bits2, TQMode::Plus),
            (TQBits::Bits4, TQMode::Normal),
            (TQBits::Bits4, TQMode::Plus),
            (TQBits::Bits8, TQMode::Normal)
        )]
        width: (TQBits, TQMode),
        #[values(DistanceType::Dot, DistanceType::Cosine, DistanceType::L2)] distance: DistanceType,
        #[values(false, true)] invert: bool,
    ) {
        const POINTS: usize = 40;
        let (bits, mode) = width;
        let dim = 100;
        let mut rng = StdRng::seed_from_u64(3);
        let vectors: Vec<Vec<f32>> = (0..POINTS)
            .map(|_| (0..dim).map(|_| rng.sample(StandardNormal)).collect())
            .collect();
        let padded_dim = TurboQuantizer::padded_dim(dim, bits);
        let error_correction = match mode {
            TQMode::Normal => None,
            TQMode::Plus => Some(ErrorCorrection::new(
                (0..padded_dim)
                    .map(|_| rng.random_range(-0.2..0.2))
                    .collect(),
                (0..padded_dim)
                    .map(|_| rng.random_range(0.7..1.4))
                    .collect(),
            )),
        };
        let quantizer = TurboQuantizer::new(
            dim,
            bits,
            mode,
            distance,
            TQRotation::Padded,
            error_correction,
        );
        let mut buf = vec![0.0; padded_dim];
        let encoded = Encoded(
            vectors
                .iter()
                .map(|vector| quantizer.quantize(vector, &mut buf))
                .collect(),
        );

        let rows = TurboRows::new(&quantizer, &encoded, invert).unwrap();
        let ids: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let mut read = vec![(Vec::new(), TurboRowValues::default()); POINTS];
        rows.for_each_batch(&ids, |i, row, values| read[i] = (row.to_vec(), values))
            .unwrap();
        for a in 0..POINTS {
            for b in 0..POINTS {
                let got = rows.score().score(
                    pair(rows.elems(), &read[a].0, &read[b].0),
                    &read[a].1,
                    &read[b].1,
                );
                let want = quantizer.score_symmetric(&encoded.0[a], &encoded.0[b]);
                let want = if invert { -want } else { want };
                assert_eq!(got.to_bits(), want.to_bits(), "{a} {b}: {got} vs {want}");
            }
        }
    }
}
