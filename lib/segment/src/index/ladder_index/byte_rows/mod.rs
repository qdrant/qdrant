//! Rows of int8 values and their dot products, for the build.
//!
//! A row is a vector times `127 / max |x|`, rounded; it keeps its own scale. The dot product of two
//! unit vectors of 1,024 dimensions comes out within about 0.0005 (one standard deviation), far
//! less than what separates two leaf centers, for a quarter of the bytes of `f32`.
//!
//! [`blocks`] scores many rows against many. It takes [`BLOCK`] rows of `b` and runs all rows of
//! `a` over them before the next block, so the block stays in L1 and is read from memory once,
//! however large the matrix it comes from is; the rows of the next block are prefetched meanwhile.
//! One visit is a row of `a` against the same 64 bytes of the [`BLOCK`] rows. The scores come out
//! block by block, so a caller that reduces them ([`nearest`]) never writes the whole matrix.
//!
//! The kernels of `spaces::dot_batch::bytes` score one query of unsigned bytes against a batch.
//! Here both sides are signed and both are batches, which one VNNI instruction per 64 bytes serves.
//!
//! The products are exact in integers on every CPU: AVX-512 VNNI, AVX2 and the portable loop give
//! the same numbers.

#[cfg(test)]
mod tests;
#[cfg(target_arch = "x86_64")]
mod x86;

use std::sync::OnceLock;

use bytemuck::{Pod, Zeroable};
use common::prefetch::prefetch_read;
use rayon::prelude::*;

use super::points::Points;
use super::widest::widest;

const LINE: usize = 64;
/// Rows of `b` in one block.
pub const BLOCK: usize = 8;
/// Bytes of a row the prefetches ask for; the stream prefetcher of the CPU follows from there.
const PREFETCH_BYTES: usize = 2048;

/// The scores of one row of `a` for a block.
pub type Scores = [f32; BLOCK];

#[derive(Clone, Copy, Pod, Zeroable)]
#[repr(C, align(64))]
struct Line([i8; LINE]);

/// What [`quantize`] keeps of a vector besides its bytes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RowStats {
    /// The value of a row is `scale` times its bytes.
    scale: f32,
    /// The sum of the bytes. VNNI multiplies unsigned bytes with signed ones: `a . b = (a + 128) .
    /// b - 128 sum(b)`.
    sum: i32,
    /// The squared length of the row.
    norm: f32,
}

const EMPTY_ROW: RowStats = RowStats {
    scale: 0.0,
    sum: 0,
    norm: 0.0,
};

/// Int8 rows of one length.
#[derive(Clone)]
pub struct ByteRows {
    dim: usize,
    /// Lines of one row; the tail of the last one is zero.
    lines: usize,
    data: Vec<Line>,
    stats: Vec<RowStats>,
}

widest! {
    /// Writes `v` as int8. A vector with an infinite value becomes a row of zeros, a NaN a zero.
    fn quantize(v: &[f32], out: &mut [i8]) -> RowStats = quantize_body
}

#[inline(always)]
fn quantize_body(v: &[f32], out: &mut [i8]) -> RowStats {
    let mut max = [0f32; 16];
    let (chunks, rest) = v.as_chunks::<16>();
    for chunk in chunks {
        for i in 0..16 {
            let x = chunk[i].abs();
            max[i] = if x > max[i] { x } else { max[i] };
        }
    }
    let max = max
        .iter()
        .chain(rest)
        .fold(0f32, |max, x| if x.abs() > max { x.abs() } else { max });
    let mul = 127.0 / max;
    if max <= 0.0 || !max.is_finite() || !mul.is_finite() {
        out.fill(0);
        return EMPTY_ROW;
    }
    let (mut sum, mut squares) = (0i32, 0i32);
    for (o, x) in out.iter_mut().zip(v) {
        let q = (x * mul).round_ties_even() as i32;
        *o = q as i8;
        sum += q;
        squares += q * q;
    }
    let scale = max / 127.0;
    RowStats {
        scale,
        sum,
        norm: squares as f32 * scale * scale,
    }
}

widest! {
    /// `acc += scale * row`.
    fn add_scaled(acc: &mut [f32], row: &[i8], scale: f32) = add_scaled_body
}

#[inline(always)]
fn add_scaled_body(acc: &mut [f32], row: &[i8], scale: f32) {
    for (a, &x) in acc.iter_mut().zip(row) {
        *a += scale * f32::from(x);
    }
}

impl ByteRows {
    pub fn new(dim: usize) -> Self {
        Self::zeroed(dim, 0)
    }

    fn zeroed(dim: usize, rows: usize) -> Self {
        let lines = dim.div_ceil(LINE);
        Self {
            dim,
            lines,
            data: vec![Line::zeroed(); rows * lines],
            stats: vec![EMPTY_ROW; rows],
        }
    }

    pub fn len(&self) -> usize {
        self.stats.len()
    }

    pub fn dim(&self) -> usize {
        self.dim
    }

    fn clear(&mut self) {
        self.data.clear();
        self.stats.clear();
    }

    pub fn push(&mut self, v: &[f32]) {
        assert_eq!(v.len(), self.dim);
        let at = self.data.len();
        self.data.resize(at + self.lines, Line::zeroed());
        let row: &mut [i8] = bytemuck::cast_slice_mut(&mut self.data[at..]);
        self.stats.push(quantize(v, &mut row[..self.dim]));
    }

    /// The rows of an `f32` matrix.
    pub fn of(rows: &[f32], dim: usize) -> Self {
        let mut out = Self::zeroed(dim, rows.len() / dim);
        out.set_all(rows);
        out
    }

    /// Replaces every row.
    pub fn set_all(&mut self, rows: &[f32]) {
        /// Fewer rows are not worth the other threads.
        const PARALLEL_ROWS: usize = 1024;
        let dim = self.dim;
        assert_eq!(rows.len(), self.len() * dim);
        let set = |((line, v), stats): ((&mut [Line], &[f32]), &mut RowStats)| {
            let row: &mut [i8] = bytemuck::cast_slice_mut(line);
            *stats = quantize(v, &mut row[..dim]);
        };
        if self.stats.len() >= PARALLEL_ROWS {
            self.data
                .par_chunks_mut(self.lines)
                .zip(rows.par_chunks(dim))
                .zip(&mut self.stats)
                .for_each(set);
        } else {
            self.data
                .chunks_mut(self.lines)
                .zip(rows.chunks(dim))
                .zip(&mut self.stats)
                .for_each(set);
        }
    }

    /// Replaces the rows with the points `ids`; `v` is scratch of one vector.
    pub fn load(&mut self, points: &impl Points, ids: &[u32], v: &mut [f32]) {
        self.clear();
        for &id in ids {
            points.read(id as usize, v);
            self.push(v);
        }
    }

    /// The points `ids`, read by all threads.
    pub fn load_par(points: &impl Points, ids: &[u32]) -> Self {
        const TASK: usize = 256;
        let dim = points.dim();
        let mut out = Self::zeroed(dim, ids.len());
        let lines = out.lines;
        out.data
            .par_chunks_mut(lines * TASK)
            .zip(ids.par_chunks(TASK))
            .zip(out.stats.par_chunks_mut(TASK))
            .for_each_init(
                || vec![0f32; dim],
                |v, ((data, ids), stats)| {
                    for ((line, &id), stats) in data.chunks_mut(lines).zip(ids).zip(stats) {
                        points.read(id as usize, v);
                        let row: &mut [i8] = bytemuck::cast_slice_mut(line);
                        *stats = quantize(v, &mut row[..dim]);
                    }
                },
            );
        out
    }

    fn row(&self, r: usize) -> &[Line] {
        &self.data[r * self.lines..(r + 1) * self.lines]
    }

    /// The squared length of row `r`.
    pub fn norm(&self, r: usize) -> f32 {
        self.stats[r].norm
    }

    /// `acc +=` the row.
    pub fn add_to(&self, r: usize, acc: &mut [f32]) {
        self.add_weighted(r, 1.0, acc);
    }

    /// `acc += weight * row`.
    pub fn add_weighted(&self, r: usize, weight: f32, acc: &mut [f32]) {
        let row: &[i8] = bytemuck::cast_slice(self.row(r));
        add_scaled(acc, &row[..self.dim], weight * self.stats[r].scale);
    }

    /// Hint that the row is read soon.
    #[inline]
    fn prefetch(&self, r: usize) {
        let row = self.row(r);
        for line in &row[..row.len().min(PREFETCH_BYTES / LINE)] {
            prefetch_read(line.0.as_ptr().cast());
        }
    }
}

/// The rows of one side of [`blocks`].
#[derive(Clone, Copy)]
pub enum Rows<'a> {
    All,
    Of(&'a [u32]),
}

impl Rows<'_> {
    fn count(self, of: &ByteRows) -> usize {
        match self {
            Rows::All => of.len(),
            Rows::Of(ids) => ids.len(),
        }
    }

    #[inline(always)]
    fn at(self, i: usize) -> usize {
        match self {
            Rows::All => i,
            Rows::Of(ids) => ids[i] as usize,
        }
    }
}

/// The kernel of the integer products.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kernel {
    /// The compiler vectorizes it for the target it builds for (NEON on AArch64).
    Portable,
    #[cfg(target_arch = "x86_64")]
    Avx2,
    #[cfg(target_arch = "x86_64")]
    Vnni,
}

/// The kernels this CPU runs, the fastest last.
fn kernels() -> Vec<Kernel> {
    #[allow(unused_mut)]
    let mut all = vec![Kernel::Portable];
    #[cfg(target_arch = "x86_64")]
    {
        if std::arch::is_x86_feature_detected!("avx2") {
            all.push(Kernel::Avx2);
        }
        if super::widest::has_avx512() && std::arch::is_x86_feature_detected!("avx512vnni") {
            all.push(Kernel::Vnni);
        }
    }
    all
}

fn kernel() -> Kernel {
    static KERNEL: OnceLock<Kernel> = OnceLock::new();
    *KERNEL.get_or_init(|| kernels().pop().unwrap_or(Kernel::Portable))
}

/// Rows of `b` scored together.
struct Block<'a> {
    rows: [&'a [Line]; BLOCK],
    scale: [f32; BLOCK],
    sum: [i32; BLOCK],
}

/// The dot product of every row `ra` of `a` with every row `rb` of `b`, [`BLOCK`] rows of `b` at a
/// time: `each(j, count, scores)` gets the scores of all rows of `a` for the rows `j..j + count`
/// of `rb`. The values past `count` in the last block repeat its first row.
pub fn blocks(
    a: &ByteRows,
    ra: Rows,
    b: &ByteRows,
    rb: Rows,
    scratch: &mut Vec<Scores>,
    each: impl FnMut(usize, usize, &[Scores]),
) {
    blocks_on(kernel(), a, ra, b, rb, scratch, each);
}

fn blocks_on(
    kernel: Kernel,
    a: &ByteRows,
    ra: Rows,
    b: &ByteRows,
    rb: Rows,
    scratch: &mut Vec<Scores>,
    mut each: impl FnMut(usize, usize, &[Scores]),
) {
    assert_eq!(a.dim, b.dim);
    let (na, nb) = (ra.count(a), rb.count(b));
    scratch.clear();
    scratch.resize(na, [0.0; BLOCK]);
    for j in (0..nb).step_by(BLOCK) {
        let count = BLOCK.min(nb - j);
        for next in j + BLOCK..(j + 2 * BLOCK).min(nb) {
            b.prefetch(rb.at(next));
        }
        let ids: [usize; BLOCK] = std::array::from_fn(|r| rb.at(j + if r < count { r } else { 0 }));
        let block = Block {
            rows: ids.map(|r| b.row(r)),
            scale: ids.map(|r| b.stats[r].scale),
            sum: ids.map(|r| b.stats[r].sum),
        };
        match kernel {
            Kernel::Portable => {
                score_rows(a, ra, &block, scratch, |row, sums| {
                    portable(row, &block.rows[..count], sums);
                });
            }
            #[cfg(target_arch = "x86_64")]
            Kernel::Avx2 => {
                score_rows(a, ra, &block, scratch, |row, sums| {
                    // SAFETY: the kernel is one the CPU has; all rows have as many lines, the
                    // dimensions agree.
                    unsafe { x86::avx2(row, &block.rows[..count], sums) };
                });
            }
            // SAFETY: as above.
            #[cfg(target_arch = "x86_64")]
            Kernel::Vnni => unsafe { x86::vnni(a, ra, &block, scratch) },
        }
        each(j, count, scratch);
    }
}

/// The scores of the rows `ra` of `a` for a block from the integer products `sums(row, out)`.
#[inline]
fn score_rows(
    a: &ByteRows,
    ra: Rows,
    block: &Block,
    out: &mut [Scores],
    mut sums: impl FnMut(&[Line], &mut [i32; BLOCK]),
) {
    for (i, out) in out.iter_mut().enumerate() {
        let r = ra.at(i);
        let mut products = [0i32; BLOCK];
        sums(a.row(r), &mut products);
        let scale = a.stats[r].scale;
        *out = std::array::from_fn(|c| products[c] as f32 * (scale * block.scale[c]));
    }
}

fn portable(a: &[Line], rows: &[&[Line]], sums: &mut [i32; BLOCK]) {
    let a: &[i8] = bytemuck::cast_slice(a);
    for (sum, row) in sums.iter_mut().zip(rows) {
        let row: &[i8] = bytemuck::cast_slice(row);
        *sum = a
            .iter()
            .zip(row)
            .map(|(&x, &y)| i32::from(x) * i32::from(y))
            .sum();
    }
}

/// The dot product of every row `ra` of `a` with every row `rb` of `b`: `out[i * |rb| + j]`.
pub fn dots(a: &ByteRows, ra: Rows, b: &ByteRows, rb: Rows, out: &mut [f32]) {
    dots_on(kernel(), a, ra, b, rb, out);
}

fn dots_on(kernel: Kernel, a: &ByteRows, ra: Rows, b: &ByteRows, rb: Rows, out: &mut [f32]) {
    let nb = rb.count(b);
    assert_eq!(out.len(), ra.count(a) * nb);
    blocks_on(kernel, a, ra, b, rb, &mut Vec::new(), |j, count, scores| {
        for (row, scores) in out.chunks_exact_mut(nb).zip(scores) {
            row[j..j + count].copy_from_slice(&scores[..count]);
        }
    });
}

/// A row of `b` and its cost for a row of `a`.
#[derive(Clone, Copy, Debug)]
pub struct Best {
    pub cost: f32,
    /// The place in `rb`.
    pub at: u32,
}

/// For every row `ra` of `a` the row of `rb` with the smallest `bias - 2 a . b` (the first one of
/// equal ones); `bias` goes with `rb`. With `|b|^2` as the bias this is the nearest row.
pub fn nearest(
    a: &ByteRows,
    ra: Rows,
    b: &ByteRows,
    rb: Rows,
    bias: &[f32],
    scratch: &mut Vec<Scores>,
    out: &mut Vec<Best>,
) {
    assert_eq!(bias.len(), rb.count(b));
    out.clear();
    out.resize(
        ra.count(a),
        Best {
            cost: f32::INFINITY,
            at: 0,
        },
    );
    blocks(a, ra, b, rb, scratch, |j, count, scores| {
        let mut costs = [f32::INFINITY; BLOCK];
        costs[..count].copy_from_slice(&bias[j..j + count]);
        keep_best(scores, &costs, j as u32, out);
    });
}

widest! {
    /// The step of [`nearest`] for one block.
    fn keep_best(scores: &[Scores], bias: &Scores, first: u32, out: &mut [Best]) = keep_best_body
}

#[inline(always)]
fn keep_best_body(scores: &[Scores], bias: &Scores, first: u32, out: &mut [Best]) {
    for (s, best) in scores.iter().zip(out) {
        let mut cost = [0f32; BLOCK];
        for r in 0..BLOCK {
            cost[r] = bias[r] - 2.0 * s[r];
        }
        let mut low = cost[0];
        for &c in &cost[1..] {
            low = if c < low { c } else { low };
        }
        if low < best.cost {
            let r = cost.iter().position(|&c| c == low).unwrap_or(0);
            *best = Best {
                cost: low,
                at: first + r as u32,
            };
        }
    }
}

widest! {
    /// `bias - 2 scores` for the rows of a block.
    pub fn costs(scores: &[Scores], bias: &Scores, out: &mut [Scores]) = costs_body
}

#[inline(always)]
fn costs_body(scores: &[Scores], bias: &Scores, out: &mut [Scores]) {
    for (s, o) in scores.iter().zip(out) {
        for r in 0..BLOCK {
            o[r] = bias[r] - 2.0 * s[r];
        }
    }
}

widest! {
    /// The position and the value of the smallest number (the first one of equal ones).
    pub fn argmin(v: &[f32]) -> (usize, f32) = argmin_body
}

#[inline(always)]
fn argmin_body(v: &[f32]) -> (usize, f32) {
    let mut low = [f32::INFINITY; 16];
    let (chunks, rest) = v.as_chunks::<16>();
    for chunk in chunks {
        for i in 0..16 {
            low[i] = if chunk[i] < low[i] { chunk[i] } else { low[i] };
        }
    }
    let min = low
        .iter()
        .chain(rest)
        .fold(f32::INFINITY, |min, &x| if x < min { x } else { min });
    (v.iter().position(|&x| x == min).unwrap_or(0), min)
}
