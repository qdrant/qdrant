//! Stage codes along principal directions: `x - mean` projected on the principal directions, every
//! projection divided by its standard deviation over the sample and coded with the nested codebook
//! ([`Tree`]). The bits go to (direction, bit) steps in the order of `lambda^2 (D_{L-1} - D_L)`, the
//! expected drop of the score error; a stage of `B` bits holds the first `B` steps, so the second stage
//! adds bits to the first.
//!
//! Records: a stage stores, per direction whose level grows from `L` to `L'`, bits `L + 1 .. L'` of
//! its 8-bit cell (the cell's index at level `L'` is `cell >> (8 - L')`). In the first stage a
//! direction's bits never straddle a byte (first-fit decreasing packing), so its estimate is one table
//! lookup per byte; the second stage packs the bits back to back.
//!
//! Estimate of `q . x` at a stage: `q . mean + sum_i w_i cent(L_i, index_i)` with `w_i = (q . d_i)
//! sqrt(lambda_i)`; directions without bits contribute nothing.

use super::pca::dot;
use super::tree::{LEVELS, Tree, scale_of};

mod second;

/// Cumulative bits of the code stages.
pub const STAGE_BITS: [usize; STAGES] = [512, 1024];
pub const STAGES: usize = 2;

/// The bits of one direction in one stage's record: `bits` bits from bit `bit` of the record (bit
/// `b` is bit `b % 8` of byte `b / 8`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Field {
    dir: u16,
    bit: u16,
    bits: u8,
}

impl Field {
    #[inline]
    fn get(&self, rec: &[u8]) -> u8 {
        let (b, sh) = (usize::from(self.bit / 8), u32::from(self.bit % 8));
        // A direction without bits in a record has no byte there
        let byte = |b: usize| rec.get(b).map_or(0, |&x| u16::from(x));
        let (lo, hi) = (byte(b), byte(b + 1));
        (((lo | (hi << 8)) >> sh) & ((1u16 << self.bits) - 1)) as u8
    }

    #[inline]
    fn put(&self, rec: &mut [u8], v: u8) {
        let (b, sh) = (usize::from(self.bit / 8), self.bit % 8);
        let wide = u16::from(v) << sh;
        rec[b] |= wide as u8;
        if u16::from(self.bits) + sh > 8 {
            rec[b + 1] |= (wide >> 8) as u8;
        }
    }
}

/// The record layout of one stage.
#[derive(Clone, Debug)]
struct Stage {
    bytes: usize,
    /// By byte, then shift.
    fields: Vec<Field>,
}

/// Level of every direction at every stage: greedy order of (direction,
/// level) steps by `lambda^2 (D_{L-1} - D_L)`.
fn schedule(eig: &[f64], tree: &Tree) -> Vec<Vec<u8>> {
    let mut steps: Vec<(f64, usize, usize)> = Vec::with_capacity(eig.len() * LEVELS);
    for (i, &lambda) in eig.iter().enumerate() {
        for level in 1..=LEVELS {
            let before = if level == 1 { 1.0 } else { tree.mse[level - 2] };
            steps.push((lambda * lambda * (before - tree.mse[level - 1]), i, level));
        }
    }
    steps.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.2.cmp(&b.2)).then(a.1.cmp(&b.1)));
    STAGE_BITS
        .iter()
        .map(|&bits| {
            let mut levels = vec![0u8; eig.len()];
            for &(_, i, level) in &steps[..bits.min(steps.len())] {
                levels[i] = levels[i].max(level as u8);
            }
            levels
        })
        .collect()
}

/// Record layouts of the stages: in the first, first-fit decreasing of the bits each direction
/// gains into bytes; in the others, the directions' bits back to back.
fn layouts(levels: &[Vec<u8>]) -> Vec<Stage> {
    (0..levels.len())
        .map(|s| {
            let mut items: Vec<(u8, u16)> = levels[s]
                .iter()
                .enumerate()
                .filter_map(|(i, &l)| {
                    let before = if s == 0 { 0 } else { levels[s - 1][i] };
                    (l > before).then_some((l - before, i as u16))
                })
                .collect();
            let mut fields = Vec::with_capacity(items.len());
            if s > 0 {
                let mut bit = 0u16;
                for (bits, dir) in items {
                    fields.push(Field { dir, bit, bits });
                    bit += u16::from(bits);
                }
                return Stage {
                    bytes: usize::from(bit).div_ceil(8),
                    fields,
                };
            }
            items.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            let mut free: Vec<u8> = Vec::new();
            for (bits, dir) in items {
                let byte = match free.iter().position(|&f| f >= bits) {
                    Some(b) => b,
                    None => {
                        free.push(8);
                        free.len() - 1
                    }
                };
                fields.push(Field {
                    dir,
                    bit: (byte * 8) as u16 + u16::from(8 - free[byte]),
                    bits,
                });
                free[byte] -= bits;
            }
            fields.sort_by_key(|f| f.bit);
            Stage {
                bytes: free.len(),
                fields,
            }
        })
        .collect()
}

pub struct Coder {
    dim: usize,
    mean: Vec<f32>,
    /// `coded x dim`: the directions that get bits, by descending variance.
    dirs: Vec<f32>,
    /// `sqrt(lambda_i)` of the coded directions.
    sd: Vec<f32>,
    tree: Tree,
    /// Per stage, the level of every coded direction.
    levels: Vec<Vec<u8>>,
    stages: Vec<Stage>,
    /// The reconstructions of all levels, concatenated (`2 + 4 + ... + 256`).
    cents: Vec<f32>,
}

/// Offset of level `level`'s reconstructions in the concatenated table.
fn cent_offset(level: usize) -> usize {
    (1usize << level) - 2
}

impl Coder {
    /// `dirs` holds at least the coded directions (`stored x dim`), `eig` the variance of every
    /// direction of the base (`dim` values, descending).
    pub fn new(mean: Vec<f32>, dirs: &[f32], eig: &[f64]) -> Coder {
        let dim = mean.len();
        let tree = Tree::build();
        let full = schedule(eig, &tree);
        let coded = full
            .last()
            .map_or(0, |l| l.iter().rposition(|&v| v > 0).map_or(0, |i| i + 1));
        assert!(
            dirs.len() >= coded * dim,
            "{} directions stored, {coded} coded",
            dirs.len() / dim.max(1)
        );
        let levels: Vec<Vec<u8>> = full.iter().map(|l| l[..coded].to_vec()).collect();
        let stages = layouts(&levels);
        let dirs = dirs[..coded * dim].to_vec();
        let sd = eig[..coded]
            .iter()
            .map(|&l| scale_of(l.max(0.0).sqrt()))
            .collect();
        let cents: Vec<f32> = (1..=LEVELS)
            .flat_map(|level| tree.cents[level - 1].clone())
            .collect();
        Coder {
            dim,
            mean,
            dirs,
            sd,
            tree,
            levels,
            stages,
            cents,
        }
    }

    pub fn mean(&self) -> &[f32] {
        &self.mean
    }

    pub fn tree(&self) -> &Tree {
        &self.tree
    }

    /// Directions with bits in the last stage.
    pub fn coded(&self) -> usize {
        self.sd.len()
    }

    /// Bytes of the record of stage `s`.
    pub fn bytes(&self, s: usize) -> usize {
        self.stages[s].bytes
    }

    /// Writes the records of a point, one slice per stage; `cells` holds the cell of the codebook's
    /// deepest level of at least every coded direction.
    pub fn encode(&self, cells: &[u8], out: [&mut [u8]; STAGES]) {
        for ((stage, levels), rec) in self.stages.iter().zip(&self.levels).zip(out) {
            rec.fill(0);
            for f in &stage.fields {
                let dir = usize::from(f.dir);
                let v = (cells[dir] >> (8 - levels[dir])) & ((1u16 << f.bits) - 1) as u8;
                f.put(rec, v);
            }
        }
    }

    /// `q . d_i` for the first `count` stored directions.
    pub fn dots(&self, q: &[f32], count: usize) -> Vec<f32> {
        self.dirs
            .chunks_exact(self.dim)
            .take(count)
            .map(|d| dot(q, d))
            .collect()
    }

    /// The query's tables; `dots` are `q . d_i` for at least the coded directions.
    pub fn query(&self, q: &[f32], dots: &[f32]) -> QueryCodes {
        let w: Vec<f32> = dots[..self.coded()]
            .iter()
            .zip(&self.sd)
            .map(|(d, s)| d * s)
            .collect();
        let st = &self.stages[0];
        let mut lut = vec![0f32; st.bytes * 256];
        let mut at = 0;
        for (b, row) in lut.as_chunks_mut::<256>().0.iter_mut().enumerate() {
            let start = at;
            while at < st.fields.len() && usize::from(st.fields[at].bit / 8) == b {
                at += 1;
            }
            for f in &st.fields[start..at] {
                let dir = usize::from(f.dir);
                let base = cent_offset(usize::from(self.levels[0][dir]));
                let mask = (1usize << f.bits) - 1;
                let shift = usize::from(f.bit % 8);
                for (byte, slot) in row.iter_mut().enumerate() {
                    *slot += w[dir] * self.cents[base + ((byte >> shift) & mask)];
                }
            }
        }
        let qmu = dot(q, &self.mean);
        QueryCodes { qmu, w, lut1: lut }
    }
}

/// A query prepared for the stage estimates.
pub struct QueryCodes {
    qmu: f32,
    w: Vec<f32>,
    /// Stage 0: `bytes x 256` sums of the directions packed in a byte.
    lut1: Vec<f32>,
}

impl QueryCodes {
    /// Estimate from a record of the first stage: one lookup per byte.
    #[inline]
    pub fn est1(&self, rec: &[u8]) -> f32 {
        let mut acc = [0f32; 4];
        let (chunks, rest) = rec.as_chunks::<4>();
        for (i, c) in chunks.iter().enumerate() {
            for (l, &b) in c.iter().enumerate() {
                acc[l] += self.lut1[(i * 4 + l) * 256 + usize::from(b)];
            }
        }
        let base = chunks.len() * 4;
        for (l, &b) in rest.iter().enumerate() {
            acc[l] += self.lut1[(base + l) * 256 + usize::from(b)];
        }
        self.qmu + (acc[0] + acc[1]) + (acc[2] + acc[3])
    }
}

#[cfg(test)]
mod tests {
    use super::super::pca::pca;
    use super::super::points::Matrix;
    use super::super::rng::{Rng, gaussian};
    use super::*;

    /// The estimate by the bits of every coded direction in the first `records`.
    pub fn estimate_by_cells(coder: &Coder, query: &QueryCodes, records: &[&[u8]]) -> f32 {
        let mut cells = vec![0usize; coder.coded()];
        for (stage, record) in coder.stages.iter().zip(records) {
            for f in &stage.fields {
                let cell = &mut cells[usize::from(f.dir)];
                *cell = *cell << f.bits | usize::from(f.get(record));
            }
        }
        let levels = &coder.levels[records.len() - 1];
        let parts = levels.iter().zip(&cells).zip(&query.w);
        let coded = parts.filter(|((level, _), _)| **level > 0);
        query.qmu
            + coded
                .map(|((&level, &cell), w)| w * coder.tree.cents[usize::from(level) - 1][cell])
                .sum::<f32>()
    }

    /// The records of `x` by both stages.
    fn encode(coder: &Coder, x: &[f32]) -> [Vec<u8>; STAGES] {
        let along = coder.dots(x, coder.coded());
        let means = coder.dots(&coder.mean, coder.coded());
        let cells: Vec<u8> = (along.iter().zip(&means).zip(&coder.sd))
            .map(|((x, mean), sd)| coder.tree.code((x - mean) / sd))
            .collect();
        let mut records = std::array::from_fn(|stage| vec![0u8; coder.bytes(stage)]);
        let [first, second] = &mut records;
        coder.encode(&cells, [first, second]);
        records
    }

    /// Every stage's bits sum to its budget, no field crosses a byte, the levels only grow.
    #[test]
    fn schedule_and_layouts_are_consistent() {
        let tree = Tree::build();
        for dim in [384usize, 768, 1024] {
            let eig: Vec<f64> = (0..dim).map(|i| 1.0 / (1.0 + i as f64).powf(0.8)).collect();
            let levels = schedule(&eig, &tree);
            let stages = layouts(&levels);
            let mut before = 0usize;
            for (s, st) in stages.iter().enumerate() {
                let total: usize = levels[s].iter().map(|&l| usize::from(l)).sum();
                assert_eq!(
                    total,
                    STAGE_BITS[s].min(dim * LEVELS),
                    "dim {dim} stage {s}"
                );
                let added: usize = st.fields.iter().map(|f| usize::from(f.bits)).sum();
                assert_eq!(added, total - before);
                assert_eq!(st.bytes, added.div_ceil(8), "dim {dim} stage {s}");
                before = total;
            }
            assert!(
                stages[0]
                    .fields
                    .iter()
                    .all(|f| usize::from(f.bit % 8) + usize::from(f.bits) <= 8)
            );
            assert!(levels[1].iter().zip(&levels[0]).all(|(a, b)| a >= b));
            // the coded directions are a prefix
            let coded = levels[1].iter().filter(|&&v| v > 0).count();
            assert!(levels[1][..coded].iter().all(|&v| v > 0), "dim {dim}");
        }
    }

    /// Vectors with a decaying spectrum along directions that are not the coordinate axes, coded
    /// along the directions `pca` finds: the table estimate of the first stage is the one by the
    /// cells, and the second stage is closer to the exact score.
    #[test]
    fn stages_refine_each_other_on_pca_directions() {
        let (dim, count, points, queries) = (200usize, 2000usize, 400usize, 16usize);
        let mut rng = Rng::new(5);
        let mix: Vec<f32> = (0..dim * dim)
            .map(|_| gaussian(&mut rng) as f32 / (dim as f32).sqrt())
            .collect();
        let mean: Vec<f32> = (0..dim).map(|_| 0.05 * gaussian(&mut rng) as f32).collect();
        let mut data = vec![0f32; count * dim];
        for row in data.chunks_exact_mut(dim) {
            let z: Vec<f32> = (0..dim)
                .map(|i| gaussian(&mut rng) as f32 / (1.0 + i as f32 / 32.0).sqrt())
                .collect();
            for (c, o) in row.iter_mut().enumerate() {
                *o = mean[c] + dot(&mix[c * dim..(c + 1) * dim], &z);
            }
        }
        let row = |i: usize| &data[i * dim..(i + 1) * dim];
        let found = pca(&Matrix { dim, rows: &data }, count, 1);
        let coder = Coder::new(found.mean, &found.dirs, &found.eig);
        let records: Vec<_> = (0..points).map(|i| encode(&coder, row(i))).collect();
        // Of the scores and of the first and second estimates: the sum of the squares of the scores,
        // and of the errors
        let mut scores = 0f64;
        let mut errors = [0f64; STAGES];
        for query in 0..queries {
            // a point outside the coded ones
            let q = row(points + query);
            let codes = coder.query(q, &coder.dots(q, coder.coded()));
            for (i, [first, second]) in records.iter().enumerate() {
                let exact = dot(q, row(i));
                let estimates = [
                    codes.est1(first),
                    estimate_by_cells(&coder, &codes, &[first, second]),
                ];
                let by_cells = estimate_by_cells(&coder, &codes, &[first]);
                assert!((estimates[0] - by_cells).abs() < 1e-4 * dot(q, q));
                scores += f64::from(exact - codes.qmu).powi(2);
                for (error, estimate) in errors.iter_mut().zip(estimates) {
                    *error += f64::from(estimate - exact).powi(2);
                }
            }
        }
        println!("scores {scores}, errors {errors:?}");
        assert!(errors[0] < 0.25 * scores, "{errors:?} of {scores}");
        assert!(errors[1] < 0.5 * errors[0], "{errors:?}");
    }
}
