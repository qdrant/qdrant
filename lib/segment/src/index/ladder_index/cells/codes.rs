use rayon::prelude::*;

use super::super::tree::{LEVELS, Tree};

/// Principal directions a center is coded along (fewer when the stage codes have fewer).
const CELL_DIRS: usize = 256;
/// Bits of the nested codebook per direction.
const DIR_BITS: usize = 2;
const DIR_CELLS: usize = 1 << DIR_BITS;
const DIRS_PER_BYTE: usize = 8 / DIR_BITS;
const BYTE_VALUES: usize = 256;

/// The coded centers of the cells, each less the decoded code of its leaf.
#[derive(Debug, Clone, PartialEq)]
pub struct CellCodes {
    /// Per direction, the root mean square of what the codes hold, over the records of the cells.
    pub scales: Vec<f32>,
    /// [`Self::code_bytes`] per cell, the first direction in the low bits.
    pub data: Vec<u8>,
}

/// The scores a query gives to the codes.
pub struct CellScores<'a> {
    codes: &'a CellCodes,
    /// Per byte of a code and value of the byte.
    lut: Vec<[f32; BYTE_VALUES]>,
}

/// Directions of the codes of an index whose stage codes hold `coded` of them.
pub fn cell_dirs(coded: usize) -> usize {
    coded.min(CELL_DIRS)
}

pub fn code_bytes(dirs: usize) -> usize {
    dirs.div_ceil(DIRS_PER_BYTE)
}

impl CellCodes {
    /// Codes the rows of `centers` (`cells x dirs`): the projections of the centers less those of
    /// their leaves. The cells count by their records (`counts`): the center of a stray with a cell
    /// of its own is far from the leaf, and would make the codes of all others coarse.
    pub fn build(centers: &[f32], counts: &[u16], dirs: usize, tree: &Tree) -> Self {
        /// Rows summed by one task; the sums are added in order.
        const TASK: usize = 4096;
        let count = centers.len() / dirs;
        let records: f64 = counts.iter().map(|&count| f64::from(count)).sum();
        let parts: Vec<Vec<f64>> = centers
            .par_chunks(TASK * dirs)
            .zip(counts.par_chunks(TASK))
            .map(|(rows, counts)| {
                let mut sum = vec![0f64; dirs];
                for (row, &count) in rows.chunks_exact(dirs).zip(counts) {
                    sum.iter_mut()
                        .zip(row)
                        .for_each(|(s, &x)| *s += f64::from(count) * f64::from(x) * f64::from(x));
                }
                sum
            })
            .collect();
        let scales: Vec<f32> = (0..dirs)
            .map(|d| {
                let sum: f64 = parts.iter().map(|part| part[d]).sum();
                ((sum / records.max(1.0)).sqrt() as f32).max(1e-12)
            })
            .collect();
        let bytes = code_bytes(dirs);
        let mut data = vec![0u8; count * bytes];
        data.par_chunks_mut(bytes)
            .zip(centers.par_chunks(dirs))
            .for_each_init(
                || (vec![0f32; dirs], vec![0u8; dirs]),
                |(scaled, cells), (code, row)| {
                    for ((out, x), scale) in scaled.iter_mut().zip(row).zip(&scales) {
                        *out = x / scale;
                    }
                    tree.codes(scaled, cells);
                    for (byte, cells) in code.iter_mut().zip(cells.chunks(DIRS_PER_BYTE)) {
                        for (field, cell) in cells.iter().enumerate() {
                            *byte |= (cell >> (LEVELS - DIR_BITS)) << (field * DIR_BITS);
                        }
                    }
                },
            );
        Self { scales, data }
    }

    pub fn dirs(&self) -> usize {
        self.scales.len()
    }

    /// The table of a query; `dots` are its products with at least [`Self::dirs`] principal
    /// directions.
    pub fn scores(&self, dots: &[f32], tree: &Tree) -> CellScores<'_> {
        let values: [f32; DIR_CELLS] =
            std::array::from_fn(|v| tree.cent(DIR_BITS, (v << (LEVELS - DIR_BITS)) as u8));
        let weights: Vec<f32> = dots
            .iter()
            .zip(&self.scales)
            .map(|(dot, scale)| dot * scale)
            .collect();
        let lut = weights
            .chunks(DIRS_PER_BYTE)
            .map(|weights| {
                std::array::from_fn(|byte| {
                    weights
                        .iter()
                        .enumerate()
                        .map(|(field, w)| w * values[(byte >> (field * DIR_BITS)) % DIR_CELLS])
                        .sum()
                })
            })
            .collect();
        CellScores { codes: self, lut }
    }
}

impl CellScores<'_> {
    /// The score of cell `cell` above that of its leaf. Four running sums, bytes dealt to them in
    /// turn.
    #[inline]
    pub fn above_leaf(&self, cell: usize) -> f32 {
        let bytes = self.lut.len();
        let code = &self.codes.data[cell * bytes..(cell + 1) * bytes];
        let mut acc = [0f32; 4];
        let (rows, last_rows) = self.lut.as_chunks::<4>();
        let (quads, last_bytes) = code.as_chunks::<4>();
        for (row, quad) in rows.iter().zip(quads) {
            for i in 0..4 {
                acc[i] += row[i][usize::from(quad[i])];
            }
        }
        for ((sum, row), &byte) in acc.iter_mut().zip(last_rows).zip(last_bytes) {
            *sum += row[usize::from(byte)];
        }
        acc.iter().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::pca::dot;
    use super::super::super::rng::{Rng, gaussian};
    use super::*;

    /// The score from the table is the product with the decoded center, which is close to the
    /// center: 2 bits leave about 0.12 of the energy of a normal value.
    #[test]
    fn scores_are_the_products_with_the_decoded_centers() {
        let tree = Tree::build();
        let mut rng = Rng::new(4);
        for dirs in [6usize, 41, 256] {
            let centers: Vec<f32> = (0..700 * dirs)
                .map(|i| gaussian(&mut rng) as f32 / (1.0 + (i % dirs) as f32).sqrt())
                .collect();
            let codes = CellCodes::build(&centers, &[1; 700], dirs, &tree);
            assert_eq!(codes.data.len(), 700 * code_bytes(dirs));
            let query: Vec<f32> = (0..dirs).map(|_| gaussian(&mut rng) as f32).collect();
            let scores = codes.scores(&query, &tree);
            let (mut lost, mut energy) = (0f32, 0f32);
            for (cell, center) in centers.chunks_exact(dirs).enumerate() {
                let decoded: Vec<f32> = (0..dirs)
                    .map(|d| {
                        let byte = codes.data[cell * code_bytes(dirs) + d / DIRS_PER_BYTE];
                        let field = (byte >> (d % DIRS_PER_BYTE * DIR_BITS)) % DIR_CELLS as u8;
                        tree.cent(DIR_BITS, field << (LEVELS - DIR_BITS)) * codes.scales[d]
                    })
                    .collect();
                let want = dot(&query, &decoded);
                assert!((scores.above_leaf(cell) - want).abs() < 1e-4 * (1.0 + want.abs()));
                lost += center
                    .iter()
                    .zip(&decoded)
                    .map(|(a, b)| (a - b).powi(2))
                    .sum::<f32>();
                energy += dot(center, center);
            }
            assert!(lost < 0.15 * energy, "{dirs}: {}", lost / energy);
        }
    }
}
