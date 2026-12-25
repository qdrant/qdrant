//! Stage codes along principal directions (prototype: `src/ladder_pca.rs`): `x - mean`
//! projected on the principal directions, every projection divided by its standard deviation
//! over the sample and coded with the nested codebook (`tree`). The bits go to (direction, bit)
//! steps in the order of `lambda^2 (D_{L-1} - D_L)` (the expected drop of the score error); a
//! stage of `B` bits holds the first `B` steps, so a later stage adds bits to the earlier ones.
//!
//! Records: stage `s` stores, per direction whose level grows from `L` to `L'`, bits `L + 1 ..
//! L'` of its 8-bit cell (the cell's index at level `L'` is `cell >> (8 - L')`). In the first
//! stage a direction's bits never straddle a byte (first-fit decreasing packing), so its estimate
//! is one table lookup per byte; the later stages, read by single records and decoded per
//! direction, pack the bits back to back.
//!
//! Estimate of `q . x` at stage `s`: `q . mean + sum_i w_i cent(L_i, index_i)` with `w_i =
//! (q . d_i) sqrt(lambda_i)`; directions without bits contribute nothing.

use super::pca::dot;
use super::tree::{LEVELS, Tree};

mod second;

/// Cumulative bits of the code stages: the prototype's default ladder (`s512`).
pub const STAGE_BITS: [usize; 3] = [512, 1024, 2048];
pub const STAGES: usize = STAGE_BITS.len();

/// The bits of one direction in one stage's record: `bits` bits from bit `bit` of the record (bit
/// `b` is bit `b % 8` of byte `b / 8`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Field {
    pub dir: u16,
    pub bit: u16,
    pub bits: u8,
}

impl Field {
    #[inline]
    fn get(&self, rec: &[u8]) -> u8 {
        let (b, sh) = (usize::from(self.bit / 8), u32::from(self.bit % 8));
        let lo = u16::from(rec[b]);
        let hi = rec.get(b + 1).map_or(0, |&x| u16::from(x));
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
pub struct Stage {
    pub bytes: usize,
    /// By byte, then shift.
    pub fields: Vec<Field>,
}

/// Level of every direction at every stage (prototype: `schedule`): greedy order of (direction,
/// level) steps by `lambda^2 (D_{L-1} - D_L)`.
pub fn schedule(eig: &[f64], tree: &Tree) -> Vec<Vec<u8>> {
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
pub fn layouts(levels: &[Vec<u8>]) -> Vec<Stage> {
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
    /// `mean . d_i` and `sqrt(lambda_i)` of the coded directions.
    mean_proj: Vec<f32>,
    sd: Vec<f32>,
    tree: Tree,
    /// Per stage, the level of every coded direction.
    levels: Vec<Vec<u8>>,
    stages: Vec<Stage>,
    /// Per stage, `(direction, offset of its level's reconstructions in `cents`)` of the
    /// directions with bits.
    active: Vec<Vec<(u16, u16)>>,
    /// The reconstructions of all levels, concatenated (`2 + 4 + ... + 256`).
    cents: Vec<f32>,
    /// Local experiment: sd per coordinate of the part of a vector outside the coded directions.
    tail_sd: f32,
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
        let mean_proj = dirs.chunks_exact(dim).map(|d| dot(d, &mean)).collect();
        let sd = eig[..coded]
            .iter()
            .map(|&l| (l.max(0.0).sqrt() as f32).max(1e-12))
            .collect();
        let cents: Vec<f32> = (1..=LEVELS)
            .flat_map(|level| tree.cents[level - 1].clone())
            .collect();
        let active = levels
            .iter()
            .map(|l| {
                l.iter()
                    .enumerate()
                    .filter(|&(_, &v)| v > 0)
                    .map(|(i, &v)| (i as u16, cent_offset(usize::from(v)) as u16))
                    .collect()
            })
            .collect();
        let tail_sd = ((eig[coded..].iter().map(|&l| l.max(0.0)).sum::<f64>() / dim as f64).sqrt()
            as f32)
            .max(1e-12);
        Coder {
            dim,
            mean,
            dirs,
            mean_proj,
            sd,
            tree,
            levels,
            stages,
            active,
            cents,
            tail_sd,
        }
    }

    pub fn dim(&self) -> usize {
        self.dim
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

    /// Directions with bits at stage `s`.
    pub fn active_dirs(&self, s: usize) -> usize {
        self.active[s].len()
    }

    /// Writes the records of `x` (zeroed first), one slice per stage.
    pub fn encode(&self, x: &[f32], out: &mut [&mut [u8]]) {
        let mut cells = vec![0u8; self.coded()];
        self.cells(&self.dots(x, self.coded()), &mut cells);
        self.encode_cells(&cells, out);
    }

    /// The cell of the codebook's deepest level of every coded direction; `along` holds `x . d_i`
    /// for at least those.
    pub fn cells(&self, along: &[f32], cells: &mut [u8]) {
        let scaled: Vec<f32> = along
            .iter()
            .zip(&self.mean_proj)
            .zip(&self.sd)
            .map(|((x, mean), sd)| (x - mean) / sd)
            .collect();
        self.tree.codes(&scaled, cells);
    }

    /// Writes the records of a point from the [`Self::cells`] of its coded directions, one slice
    /// per stage.
    pub fn encode_cells(&self, cells: &[u8], out: &mut [&mut [u8]]) {
        for (s, rec) in out.iter_mut().enumerate() {
            rec.fill(0);
            for f in &self.stages[s].fields {
                let level = self.levels[s][usize::from(f.dir)];
                let v = (cells[usize::from(f.dir)] >> (8 - level)) & ((1u16 << f.bits) - 1) as u8;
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
        QueryCodes {
            qmu,
            w,
            lut1: lut,
            index: vec![0u8; self.coded()],
        }
    }

    /// Local experiment: the score a nested final stage of `bits` bits per coordinate would give
    /// (emulated from the f16 vector). Every coded direction at tree level `bits` (16: the deepest
    /// cell cut in 256 equal parts), so the stage records are prefixes of this code; the part of
    /// the vector outside the coded directions per original coordinate at the same number of bits
    /// (the same error energy as coding it in a base of that subspace).
    pub fn final_estimate(&self, qc: &QueryCodes, q: &[f32], f16_bytes: &[u8], bits: usize) -> f32 {
        let rec = |c: f32| {
            if bits > LEVELS {
                self.tree.fine_bits(c, bits.min(16))
            } else {
                self.tree.cent(bits, self.tree.code(c))
            }
        };
        let mut rest: Vec<f32> = f16_bytes
            .as_chunks::<2>()
            .0
            .iter()
            .zip(&self.mean)
            .map(|(c, m)| f16_to_f32(u16::from_le_bytes(*c)) - m)
            .collect();
        let centered = rest.clone();
        let mut est = qc.qmu;
        for (i, d) in self.dirs.chunks_exact(self.dim).enumerate() {
            let p = dot(d, &centered);
            est += qc.w[i] * rec(p / self.sd[i]);
            rest.iter_mut().zip(d).for_each(|(r, &x)| *r -= p * x);
        }
        est + q
            .iter()
            .zip(&rest)
            .map(|(&a, &r)| a * rec(r / self.tail_sd) * self.tail_sd)
            .sum::<f32>()
    }

    /// Level of every coded direction at stage `s`.
    pub fn levels(&self, s: usize) -> &[u8] {
        &self.levels[s]
    }

    /// The cell of every coded direction at its level of stage `recs.len() - 1`, from the
    /// records of stages `0..recs.len()`: the top bits of its deepest cell.
    pub fn prefixes(&self, recs: &[&[u8]], index: &mut [u8]) {
        index.fill(0);
        for (t, rec) in recs.iter().enumerate() {
            for f in &self.stages[t].fields {
                let v = f.get(rec);
                let i = &mut index[usize::from(f.dir)];
                *i = ((u16::from(*i) << f.bits) | u16::from(v)) as u8;
            }
        }
    }

    /// Estimate at stage `s` from the records of stages `0..=s`.
    pub fn estimate(&self, qc: &mut QueryCodes, recs: &[&[u8]]) -> f32 {
        if recs.len() == 1 {
            return qc.est1(recs[0]);
        }
        let s = recs.len() - 1;
        self.prefixes(recs, &mut qc.index);
        let index = &qc.index;
        let mut acc = [0f32; 4];
        for (j, &(dir, off)) in self.active[s].iter().enumerate() {
            let d = usize::from(dir);
            acc[j & 3] += qc.w[d] * self.cents[usize::from(off) + usize::from(index[d])];
        }
        qc.qmu + (acc[0] + acc[1]) + (acc[2] + acc[3])
    }

    /// `estimate` from the first `stages` stages of `n` points, `rec(i, t)` the record of stage
    /// `t` of point `i`.
    pub fn estimate_many<'a>(
        &self,
        qc: &mut QueryCodes,
        stages: usize,
        n: usize,
        rec: impl Fn(usize, usize) -> &'a [u8],
    ) -> Vec<f32> {
        (0..n)
            .map(|i| {
                let recs: [&[u8]; STAGES] =
                    std::array::from_fn(|t| if t < stages { rec(i, t) } else { &[] });
                self.estimate(qc, &recs[..stages])
            })
            .collect()
    }
}

/// A query prepared for the stage estimates.
pub struct QueryCodes {
    pub qmu: f32,
    w: Vec<f32>,
    /// Stage 0: `bytes x 256` sums of the directions packed in a byte.
    lut1: Vec<f32>,
    /// Scratch: the cell index of every coded direction.
    index: Vec<u8>,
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

    /// `est1` of `n` records, `rec(i)` the `i`-th.
    pub fn est1_many<'a>(&self, n: usize, rec: impl Fn(usize) -> &'a [u8]) -> Vec<f32> {
        (0..n).map(|i| self.est1(rec(i))).collect()
    }
}

/// f16 bits to f32, branch-free so the loop vectorizes (normal, subnormal, zero; no inf / NaN in
/// the stored vectors).
#[inline]
pub(crate) fn f16_to_f32(h: u16) -> f32 {
    let h = u32::from(h);
    let sign = (h & 0x8000) << 16;
    let exp = h & 0x7c00;
    let normal = f32::from_bits(sign | (((h & 0x7fff) << 13) + ((127 - 15) << 23)));
    let sub = f32::from_bits(sign | 0x3f80_0000) * (h & 0x03ff) as f32 * (1.0 / 16_777_216.0);
    if exp == 0 { sub } else { normal }
}

/// Exact score of an f16 vector against `q`; `buf` is scratch of `dim`.
#[inline]
pub fn exact_score(q: &[f32], f16_bytes: &[u8], buf: &mut [f32]) -> f32 {
    for (o, c) in buf.iter_mut().zip(f16_bytes.as_chunks::<2>().0) {
        *o = f16_to_f32(u16::from_le_bytes(*c));
    }
    dot(q, buf)
}

#[cfg(test)]
mod tests {
    use super::super::pca::pca;
    use super::super::points::Matrix;
    use super::super::rng::Rng;
    use super::*;

    fn gaussian(rng: &mut Rng) -> f32 {
        let (u, v) = (rng.unit(), rng.unit());
        ((-2.0 * u.ln()).sqrt() * (2.0 * std::f64::consts::PI * v).cos()) as f32
    }

    /// Scale `v` to unit length; a zero vector stays zero.
    fn normalize(v: &mut [f32]) {
        let norm = dot(v, v).sqrt();
        if norm > 0.0 {
            for x in v {
                *x /= norm;
            }
        }
    }

    #[test]
    fn f16_decode_matches_the_codec() {
        let mut rng = Rng::new(11);
        let mut vals: Vec<f32> = (0..5000).map(|_| gaussian(&mut rng) * 0.05).collect();
        vals.extend([0.0, -0.0, 1e-7, -3e-6, 6.1e-5, 0.5, -1.0, 65000.0]);
        for &v in &vals {
            let h = half::f16::from_f32(v);
            assert_eq!(
                f16_to_f32(h.to_bits()).to_bits(),
                h.to_f32().to_bits(),
                "{v}"
            );
        }
        // every finite f16, and the exact score from the bytes
        let all: Vec<u16> = (0..=u16::MAX).filter(|h| h & 0x7c00 != 0x7c00).collect();
        for &h in &all {
            assert_eq!(
                f16_to_f32(h).to_bits(),
                half::f16::from_bits(h).to_f32().to_bits(),
                "{h:#06x}"
            );
        }
        let bytes: Vec<u8> = vals
            .iter()
            .flat_map(|&v| half::f16::from_f32(v).to_bits().to_le_bytes())
            .collect();
        let decoded: Vec<f32> = vals
            .iter()
            .map(|&v| half::f16::from_f32(v).to_f32())
            .collect();
        let q: Vec<f32> = (0..vals.len()).map(|_| gaussian(&mut rng)).collect();
        let mut buf = vec![0f32; vals.len()];
        assert_eq!(
            exact_score(&q, &bytes, &mut buf).to_bits(),
            dot(&q, &decoded).to_bits()
        );
    }

    /// Every stage's bits sum to its budget, no field crosses a byte, the levels only grow.
    #[test]
    fn schedule_and_layouts_are_consistent() {
        let tree = Tree::build();
        for dim in [384usize, 768, 1024] {
            let eig: Vec<f64> = (0..dim).map(|i| 1.0 / (1.0 + i as f64).powf(0.8)).collect();
            let levels = schedule(&eig, &tree);
            let stages = layouts(&levels);
            for (s, st) in stages.iter().enumerate() {
                let total: usize = levels[s].iter().map(|&l| usize::from(l)).sum();
                assert_eq!(
                    total,
                    STAGE_BITS[s].min(dim * LEVELS),
                    "dim {dim} stage {s}"
                );
                let added: usize = st.fields.iter().map(|f| usize::from(f.bits)).sum();
                let before: usize = if s == 0 {
                    0
                } else {
                    levels[s - 1].iter().map(|&l| usize::from(l)).sum()
                };
                assert_eq!(added, total - before);
                if s == 0 {
                    assert!(
                        st.fields
                            .iter()
                            .all(|f| usize::from(f.bit % 8) + usize::from(f.bits) <= 8)
                    );
                }
                assert_eq!(
                    st.bytes,
                    added.div_ceil(8),
                    "dim {dim} stage {s}: {} bytes for {added} bits",
                    st.bytes
                );
                if s > 0 {
                    assert!(levels[s].iter().zip(&levels[s - 1]).all(|(a, b)| a >= b));
                }
            }
            // the coded directions are a prefix
            let last = &levels[STAGES - 1];
            let coded = last.iter().rposition(|&v| v > 0).map_or(0, |i| i + 1);
            assert!(last[..coded].iter().all(|&v| v > 0), "dim {dim}");
        }
    }

    /// The table estimate of stage 0 equals the decoded sum, and every stage equals `q . x` of the
    /// reconstruction; the error falls stage by stage.
    #[test]
    fn estimates_match_the_reconstruction() {
        let dim = 256;
        let mut rng = Rng::new(3);
        // a base with decaying variance along random-ish axes: the coordinate axes here
        let eig: Vec<f64> = (0..dim).map(|i| 0.01 / (1.0 + i as f64 / 8.0)).collect();
        let mut dirs = vec![0f32; dim * dim];
        for i in 0..dim {
            dirs[i * dim + i] = 1.0;
        }
        let mean: Vec<f32> = (0..dim).map(|_| 0.01 * gaussian(&mut rng)).collect();
        let coder = Coder::new(mean.clone(), &dirs, &eig);
        let tree = Tree::build();
        let mut err = [0f64; STAGES];
        for _ in 0..200 {
            let x: Vec<f32> = (0..dim)
                .map(|i| mean[i] + gaussian(&mut rng) * (eig[i].sqrt() as f32))
                .collect();
            let mut q: Vec<f32> = (0..dim)
                .map(|i| x[i] + 0.3 * gaussian(&mut rng) * (eig[i].sqrt() as f32))
                .collect();
            normalize(&mut q);
            let mut recs: Vec<Vec<u8>> = (0..STAGES).map(|s| vec![0u8; coder.bytes(s)]).collect();
            {
                let mut slices: Vec<&mut [u8]> =
                    recs.iter_mut().map(|r| r.as_mut_slice()).collect();
                coder.encode(&x, &mut slices);
            }
            let dots = coder.dots(&q, coder.coded());
            let mut qc = coder.query(&q, &dots);
            let truth = dot(&q, &x);
            for s in 0..STAGES {
                // reconstruction from the cells
                let mut rebuilt = mean.clone();
                for (i, &level) in coder.levels[s].iter().enumerate() {
                    if level == 0 {
                        continue;
                    }
                    let cell = tree.code((x[i] - mean[i]) / coder.sd[i]);
                    rebuilt[i] += tree.cent(usize::from(level), cell) * coder.sd[i];
                }
                let want = dot(&q, &rebuilt);
                let refs: Vec<&[u8]> = recs[..=s].iter().map(|r| r.as_slice()).collect();
                let got = coder.estimate(&mut qc, &refs);
                assert!((got - want).abs() < 1e-5, "stage {s}: {got} vs {want}");
                if s == 0 {
                    // the slow path of stage 0 agrees with the table
                    let mut sum = qc.qmu;
                    for &(dir, off) in &coder.active[0] {
                        let mut idx = 0u8;
                        for f in coder.stages[0].fields.iter().filter(|f| f.dir == dir) {
                            idx = f.get(&recs[0]);
                        }
                        sum += qc.w[usize::from(dir)]
                            * coder.cents[usize::from(off) + usize::from(idx)];
                    }
                    assert!((got - sum).abs() < 1e-5);
                }
                err[s] += f64::from(got - truth).powi(2);
            }
        }
        assert!(err[0] > err[1] && err[1] > err[2], "{err:?}");
    }

    /// Pearson correlation.
    fn correlation(a: &[f32], b: &[f32]) -> f64 {
        let n = a.len() as f64;
        let (ma, mb) = (
            a.iter().map(|&v| f64::from(v)).sum::<f64>() / n,
            b.iter().map(|&v| f64::from(v)).sum::<f64>() / n,
        );
        let (mut ab, mut aa, mut bb) = (0f64, 0f64, 0f64);
        for (&x, &y) in a.iter().zip(b) {
            let (x, y) = (f64::from(x) - ma, f64::from(y) - mb);
            ab += x * y;
            aa += x * x;
            bb += y * y;
        }
        ab / (aa * bb).sqrt()
    }

    /// Vectors with a decaying spectrum along directions that are not the coordinate axes, coded
    /// along the directions `pca` finds: the estimate of every further stage follows the exact
    /// score closer than the one before, the estimate of all stages closer than `est1` alone.
    #[test]
    fn stages_refine_each_other_on_pca_directions() {
        // 8 * dim bits is between the budgets of the last two stages: three different stages
        let (dim, count, points, queries) = (200usize, 2000usize, 400usize, 16usize);
        let mut rng = Rng::new(5);
        let mix: Vec<f32> = (0..dim * dim)
            .map(|_| gaussian(&mut rng) / (dim as f32).sqrt())
            .collect();
        let mean: Vec<f32> = (0..dim).map(|_| 0.05 * gaussian(&mut rng)).collect();
        let mut data = vec![0f32; count * dim];
        for row in data.chunks_exact_mut(dim) {
            let z: Vec<f32> = (0..dim)
                .map(|i| gaussian(&mut rng) / (1.0 + i as f32 / 32.0).sqrt())
                .collect();
            for (c, o) in row.iter_mut().enumerate() {
                *o = mean[c] + dot(&mix[c * dim..(c + 1) * dim], &z);
            }
        }
        let row = |i: usize| &data[i * dim..(i + 1) * dim];
        let found = pca(&Matrix { dim, rows: &data }, count, 1);
        let coder = Coder::new(found.mean.clone(), &found.dirs, &found.eig);
        assert_eq!(coder.coded(), dim);
        assert!(
            (0..STAGES).all(|s| coder.bytes(s) > 0),
            "every stage adds bits"
        );
        let recs: Vec<Vec<Vec<u8>>> = (0..points)
            .map(|i| {
                let mut recs: Vec<Vec<u8>> =
                    (0..STAGES).map(|s| vec![0u8; coder.bytes(s)]).collect();
                let mut slices: Vec<&mut [u8]> =
                    recs.iter_mut().map(|r| r.as_mut_slice()).collect();
                coder.encode(row(i), &mut slices);
                recs
            })
            .collect();
        let mut corr = [0f64; STAGES];
        let mut corr1 = 0f64;
        let mut err = [0f64; STAGES];
        for k in 0..queries {
            // a point outside the coded ones, as a unit query
            let mut q = row(points + k).to_vec();
            normalize(&mut q);
            let exact: Vec<f32> = (0..points).map(|i| dot(&q, row(i))).collect();
            let dots = coder.dots(&q, coder.coded());
            let mut qc = coder.query(&q, &dots);
            let first = qc.est1_many(points, |i| recs[i][0].as_slice());
            corr1 += correlation(&first, &exact) / queries as f64;
            for s in 0..STAGES {
                let est = coder.estimate_many(&mut qc, s + 1, points, |i, t| recs[i][t].as_slice());
                corr[s] += correlation(&est, &exact) / queries as f64;
                err[s] += est
                    .iter()
                    .zip(&exact)
                    .map(|(e, x)| f64::from(e - x).powi(2))
                    .sum::<f64>();
            }
        }
        assert!(
            (corr[0] - corr1).abs() < 1e-12,
            "the first stage is `est1`: {} vs {corr1}",
            corr[0]
        );
        assert!(
            corr[STAGES - 1] > corr1,
            "all stages {} vs est1 {corr1}",
            corr[STAGES - 1]
        );
        assert!(corr[0] < corr[1] && corr[1] < corr[2], "{corr:?}");
        assert!(err[0] > err[1] && err[1] > err[2], "{err:?}");
        assert!(corr[STAGES - 1] > 0.99, "{corr:?}");
    }

    /// The estimates of many records are the estimates of each: for one to three stages and for
    /// `est1_many`, on encoded vectors and on random and extreme records.
    #[test]
    fn many_estimates_are_the_single_ones() {
        for dim in [256usize, 300] {
            let mut rng = Rng::new(17);
            let eig: Vec<f64> = (0..dim).map(|i| 0.01 / (1.0 + i as f64 / 8.0)).collect();
            let mut dirs = vec![0f32; dim * dim];
            for i in 0..dim {
                dirs[i * dim + i] = 1.0;
            }
            let mean: Vec<f32> = (0..dim).map(|_| 0.01 * gaussian(&mut rng)).collect();
            let coder = Coder::new(mean.clone(), &dirs, &eig);
            let mut q: Vec<f32> = (0..dim).map(|_| gaussian(&mut rng)).collect();
            normalize(&mut q);
            let dots = coder.dots(&q, coder.coded());
            let mut qc = coder.query(&q, &dots);
            let mut rows: Vec<Vec<Vec<u8>>> = Vec::new();
            for trial in 0..300 {
                let mut recs: Vec<Vec<u8>> =
                    (0..STAGES).map(|s| vec![0u8; coder.bytes(s)]).collect();
                match trial {
                    0 => {}
                    1 => recs.iter_mut().for_each(|r| r.fill(255)),
                    t if t % 2 == 0 => recs
                        .iter_mut()
                        .for_each(|r| r.iter_mut().for_each(|b| *b = rng.below(256) as u8)),
                    _ => {
                        let x: Vec<f32> = (0..dim)
                            .map(|i| mean[i] + gaussian(&mut rng) * (eig[i].sqrt() as f32))
                            .collect();
                        let mut slices: Vec<&mut [u8]> =
                            recs.iter_mut().map(|r| r.as_mut_slice()).collect();
                        coder.encode(&x, &mut slices);
                    }
                }
                rows.push(recs);
            }
            let want: Vec<[u32; STAGES]> = rows
                .iter()
                .map(|recs| {
                    let refs: Vec<&[u8]> = recs.iter().map(|r| r.as_slice()).collect();
                    std::array::from_fn(|s| coder.estimate(&mut qc, &refs[..=s]).to_bits())
                })
                .collect();
            for stages in 1..=STAGES {
                let got =
                    coder.estimate_many(&mut qc, stages, rows.len(), |i, t| rows[i][t].as_slice());
                assert_eq!(
                    got.iter().map(|e| e.to_bits()).collect::<Vec<_>>(),
                    want.iter().map(|w| w[stages - 1]).collect::<Vec<_>>(),
                    "dim {dim} {stages} stages"
                );
            }
            let many = qc.est1_many(rows.len(), |i| rows[i][0].as_slice());
            assert_eq!(
                many.iter().map(|e| e.to_bits()).collect::<Vec<_>>(),
                want.iter().map(|w| w[0]).collect::<Vec<_>>(),
                "dim {dim}"
            );
            // records with bytes after the last whole quad
            for cut in [0usize, 1, 2, 3, 5, 17, 31] {
                let cut = cut.min(coder.bytes(0));
                let short = qc.est1_many(rows.len(), |i| &rows[i][0][..cut]);
                let scalar: Vec<u32> = rows
                    .iter()
                    .map(|r| qc.est1(&r[0][..cut]).to_bits())
                    .collect();
                assert_eq!(
                    short.iter().map(|e| e.to_bits()).collect::<Vec<_>>(),
                    scalar,
                    "dim {dim} cut {cut}"
                );
            }
        }
    }
}
