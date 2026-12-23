//! k-means over int8 rows in memory: the splits of the balanced partition, the groups of the leaf
//! centers.

use rayon::prelude::*;

use super::super::byte_rows::{Best, ByteRows, Rows, Scores, nearest};
use super::super::pca::dot;
use super::super::rng::Rng;

/// Rows scored against the centers and added to the sums at a time.
const BATCH: usize = 64;
/// Rows of one task. The sums of the tasks are added in order, so the result does not depend on
/// the threads.
const TASK: usize = 4096;

/// The centers of a run.
pub struct Centers {
    /// `centers x dim`.
    rows: Vec<f32>,
    pub bytes: ByteRows,
    /// The score of a row for center `c` is `2 x . c - bias[c]`, the largest one wins: `|c|^2` and
    /// the penalty on the size of the cluster.
    pub bias: Vec<f32>,
}

/// What one pass over the rows gives.
#[derive(Default)]
struct Pass {
    assign: Vec<u32>,
    sums: Vec<f32>,
    counts: Vec<u32>,
    /// Summed squared distances to the chosen centers.
    distance: f64,
}

/// Buffers kept from one run to the next.
#[derive(Default)]
pub struct Work {
    pass: Pass,
    scores: Vec<Scores>,
    best: Vec<Best>,
}

impl Centers {
    fn new(rows: Vec<f32>, dim: usize) -> Self {
        let count = rows.len() / dim;
        let mut out = Self {
            bytes: ByteRows::of(&rows, dim),
            rows,
            bias: vec![0.0; count],
        };
        out.clear_penalty();
        out
    }

    pub fn count(&self) -> usize {
        self.bias.len()
    }

    /// The matrix of the centers.
    pub fn rows(&self) -> &[f32] {
        &self.rows
    }

    fn set_bias(&mut self, counts: &[u32], penalty: f32) {
        let rows = self.rows.chunks_exact(self.bytes.dim());
        for ((bias, center), &count) in self.bias.iter_mut().zip(rows).zip(counts) {
            *bias = dot(center, center) + penalty * count as f32;
        }
    }

    /// The bias without the penalty: the next assignment is by distance alone.
    pub fn clear_penalty(&mut self) {
        self.set_bias(&vec![0; self.count()], 0.0);
    }

    /// The center of every row, into `out`.
    pub fn assign(&self, points: &ByteRows, rows: Rows, work: &mut Work, out: &mut [u32]) {
        nearest(
            points,
            rows,
            &self.bytes,
            Rows::All,
            &self.bias,
            &mut work.scores,
            &mut work.best,
        );
        out.iter_mut()
            .zip(&work.best)
            .for_each(|(out, best)| *out = best.at);
    }

    /// One pass over the rows on this thread.
    fn pass(&self, points: &ByteRows, rows: &[u32], norms: &[f32], work: &mut Work) {
        let dim = points.dim();
        let Work { pass, scores, best } = work;
        pass.assign.clear();
        pass.sums.clear();
        pass.sums.resize(self.count() * dim, 0.0);
        pass.counts.clear();
        pass.counts.resize(self.count(), 0);
        pass.distance = 0.0;
        for rows in rows.chunks(BATCH) {
            nearest(
                points,
                Rows::Of(rows),
                &self.bytes,
                Rows::All,
                &self.bias,
                scores,
                best,
            );
            for (&row, best) in rows.iter().zip(best.iter()) {
                let (row, center) = (row as usize, best.at as usize);
                points.add_to(row, &mut pass.sums[center * dim..(center + 1) * dim]);
                pass.assign.push(best.at);
                pass.counts[center] += 1;
                let distance = points.norm(row) + best.cost - self.bias[center] + norms[center];
                if distance.is_finite() {
                    pass.distance += f64::from(distance);
                }
            }
        }
    }

    /// One pass over the rows by all threads.
    fn pass_par(&self, points: &ByteRows, rows: &[u32], norms: &[f32], work: &mut Work) {
        if rows.len() <= TASK {
            return self.pass(points, rows, norms, work);
        }
        let parts: Vec<Pass> = rows
            .par_chunks(TASK)
            .map(|rows| {
                let mut work = Work::default();
                self.pass(points, rows, norms, &mut work);
                work.pass
            })
            .collect();
        let sum = parts.into_iter().reduce(|mut sum, part| {
            sum.assign.extend_from_slice(&part.assign);
            sum.sums
                .iter_mut()
                .zip(&part.sums)
                .for_each(|(a, b)| *a += b);
            sum.counts
                .iter_mut()
                .zip(&part.counts)
                .for_each(|(a, b)| *a += b);
            sum.distance += part.distance;
            sum
        });
        work.pass = sum.unwrap_or_default();
    }
}

/// How a run of k-means goes.
#[derive(Clone, Copy)]
pub struct Rounds {
    /// Rounds of assignment and update.
    pub iterations: usize,
    /// The penalty of a cluster of the average size, in mean squared distances.
    pub balance: f32,
}

/// k-means on the rows `rows` of `points` from `count` random rows as centers. Returns the
/// centers, with the bias of the next assignment, and the last assignment.
pub fn kmeans(
    points: &ByteRows,
    rows: &[u32],
    count: usize,
    rounds: Rounds,
    seed: u64,
    work: &mut Work,
) -> (Centers, Vec<u32>) {
    let Rounds {
        iterations,
        balance,
    } = rounds;
    let dim = points.dim();
    let n = rows.len();
    let mut rng = Rng::new(seed);
    let mut pick: Vec<u32> = rows.to_vec();
    for i in 0..count {
        let j = i + rng.below((n - i) as u64) as usize;
        pick.swap(i, j);
    }
    let mut first = vec![0f32; count * dim];
    first
        .chunks_exact_mut(dim)
        .zip(&pick)
        .for_each(|(center, &row)| points.add_to(row as usize, center));
    let mut centers = Centers::new(first, dim);
    for _ in 0..iterations {
        let norms: Vec<f32> = centers.rows.chunks_exact(dim).map(|c| dot(c, c)).collect();
        centers.pass_par(points, rows, &norms, work);
        let pass = &work.pass;
        let sums = pass.sums.chunks_exact(dim).zip(&pass.counts);
        for (center, (sum, &count)) in centers.rows.chunks_exact_mut(dim).zip(sums) {
            // An empty cluster keeps its center
            if count > 0 {
                let inverse = 1.0 / count as f32;
                center
                    .iter_mut()
                    .zip(sum)
                    .for_each(|(c, s)| *c = s * inverse);
            }
        }
        centers.bytes.set_all(&centers.rows);
        let mean_distance = (pass.distance / n as f64) as f32;
        centers.set_bias(
            &pass.counts,
            balance * mean_distance / (n as f32 / count as f32),
        );
    }
    (centers, work.pass.assign.clone())
}
