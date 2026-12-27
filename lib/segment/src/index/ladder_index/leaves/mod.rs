//! The leaves of the index: which points they hold and in what order they lie.
//!
//! 1. [`partition`]: hierarchical balanced k-means gives the centers of the leaves.
//! 2. [`assign`]: every point goes to its nearest center, for a few rounds of k-means.
//! 3. [`split_empty`]: a leaf without points takes half of the largest one.
//! 4. [`bisect_order`]: neighboring leaves lie next to each other in the files.
//! 5. [`soar_copies`]: points near a border between leaves get copies in other leaves.
//!
//! Points and centers are compared in int8 ([`super::byte_rows`]), many at a time. The result does
//! not depend on the number of threads.

mod assign;
mod center_groups;
mod copies;
pub mod kmeans;
mod order;
mod partition;
mod smallest;

use std::sync::atomic::AtomicBool;
use std::time::Instant;

use rayon::prelude::*;

use self::assign::assign;
use self::copies::soar_copies;
use self::order::{bisect_order, split_empty};
use self::partition::partition;
use super::points::Points;
use crate::common::operation_error::{OperationResult, check_process_stopped};

/// Points taken together by [`assign`] and [`soar_copies`]: leaves that follow each other want
/// mostly the same groups of centers.
const BATCH: usize = 4096;
/// Nearest groups of centers a point looks for its own leaf in, and for the leaves of its copies.
const ASSIGN_PROBES: usize = 24;
const COPY_PROBES: usize = 32;

/// Rounds of k-means over all points after the balanced partition, whose centers come from samples
/// and small sets. At 1M points of 1,024 dimensions, 32 leaves of 6,667 hold 1.0 % more of the 100
/// nearest points after two rounds and 1.4 % more after five; ten add nothing to that.
const REFINE_ROUNDS: usize = 3;

/// The leaves in file order.
pub struct Leaves {
    /// The own points of every leaf, ascending.
    pub own: Vec<Vec<u32>>,
    /// The means of the own points, `leaves x dim`.
    pub centers: Vec<f32>,
    /// `(point, leaf)` of the copies, ascending.
    pub copies: Vec<(u32, u32)>,
}

/// Lays the points out in `count` leaves with `copies_per_point` copies of a point on average.
pub fn lay_out(
    points: &impl Points,
    count: usize,
    copies_per_point: f64,
    seed: u64,
    stopped: &AtomicBool,
) -> OperationResult<Leaves> {
    let dim = points.dim();
    let mut started = Instant::now();
    let mut done = |step: &str| {
        log::debug!(
            "ladder build: {step} in {:.1} s",
            started.elapsed().as_secs_f64()
        );
        started = Instant::now();
        check_process_stopped(stopped)
    };

    let mut lists = partition(points, count, seed);
    done("balanced partition")?;
    let centers = means(points, &lists);
    let mut leaf_of = assign(points, &lists, &centers, ASSIGN_PROBES);
    drop(centers);
    for _ in 0..REFINE_ROUNDS {
        lists = members(&leaf_of, count);
        let centers = means(points, &lists);
        leaf_of = assign(points, &lists, &centers, ASSIGN_PROBES);
        check_process_stopped(stopped)?;
    }
    done("points to their nearest centers")?;
    split_empty(points, &mut leaf_of, count, seed);
    lists = members(&leaf_of, count);
    drop(leaf_of);
    let means = means(points, &lists);
    let order = bisect_order(&means, dim, seed);
    let mut own = Vec::with_capacity(count);
    let mut centers = Vec::with_capacity(means.len());
    for &leaf in &order {
        let leaf = leaf as usize;
        own.push(std::mem::take(&mut lists[leaf]));
        centers.extend_from_slice(&means[leaf * dim..(leaf + 1) * dim]);
    }
    done("order of the leaves")?;
    let copies = soar_copies(points, &own, &centers, copies_per_point, COPY_PROBES);
    done("copies")?;
    Ok(Leaves {
        own,
        centers,
        copies,
    })
}

/// Points of each cluster, ascending.
fn members(assign: &[u32], clusters: usize) -> Vec<Vec<u32>> {
    let mut sizes = vec![0usize; clusters];
    for &a in assign {
        sizes[a as usize] += 1;
    }
    let mut out: Vec<Vec<u32>> = sizes.iter().map(|&s| Vec::with_capacity(s)).collect();
    for (id, &a) in assign.iter().enumerate() {
        out[a as usize].push(id as u32);
    }
    out
}

/// The mean of the points of every cluster (zero for an empty one).
fn means(points: &impl Points, members: &[Vec<u32>]) -> Vec<f32> {
    let dim = points.dim();
    let mut out = vec![0f32; members.len() * dim];
    out.par_chunks_mut(dim).zip(members).for_each_init(
        || (vec![0f32; dim], vec![0f64; dim]),
        |(v, acc), (mean, ids)| {
            acc.fill(0.0);
            for &id in ids {
                points.read(id as usize, v);
                acc.iter_mut()
                    .zip(v.iter())
                    .for_each(|(a, &x)| *a += f64::from(x));
            }
            let count = ids.len().max(1) as f64;
            mean.iter_mut()
                .zip(acc.iter())
                .for_each(|(m, a)| *m = (a / count) as f32);
        },
    );
    out
}

#[cfg(test)]
pub mod tests {
    use super::super::pca::dot;
    use super::super::points::Matrix;
    use super::super::rng::{Rng, gaussian};
    use super::*;

    /// `count` vectors of length `length` around `blobs` random centers.
    pub fn blobs(dim: usize, count: usize, blobs: usize, length: f32, seed: u64) -> Vec<f32> {
        let mut rng = Rng::new(seed);
        let scale = |v: &mut [f32]| {
            let norm = dot(v, v).sqrt() / length;
            v.iter_mut().for_each(|x| *x /= norm);
        };
        let centers: Vec<f32> = (0..blobs * dim)
            .map(|_| gaussian(&mut rng) as f32 / (dim as f32).sqrt())
            .collect();
        let mut rows = vec![0f32; count * dim];
        for (i, row) in rows.chunks_exact_mut(dim).enumerate() {
            let center = &centers[(i % blobs) * dim..(i % blobs + 1) * dim];
            for (o, &x) in row.iter_mut().zip(center) {
                *o = x + 0.4 * gaussian(&mut rng) as f32 / (dim as f32).sqrt();
            }
            scale(row);
        }
        rows
    }

    #[test]
    fn members_and_means_follow_the_assignment() {
        let (dim, count, clusters) = (6usize, 500usize, 7usize);
        let rows = blobs(dim, count, 5, 1.0, 2);
        // cluster 3 stays empty
        let assign: Vec<u32> = (0..count as u32)
            .map(|i| if i % 7 == 3 { 0 } else { i % 7 })
            .collect();
        let members = members(&assign, clusters);
        assert_eq!(members.iter().map(Vec::len).sum::<usize>(), count);
        assert!(members[3].is_empty());
        let got = means(&Matrix { dim, rows: &rows }, &members);
        for (c, ids) in members.iter().enumerate() {
            assert!(ids.is_sorted_by(|a, b| a < b));
            assert!(ids.iter().all(|&id| assign[id as usize] as usize == c));
            for d in 0..dim {
                let sum: f64 = ids
                    .iter()
                    .map(|&id| f64::from(rows[id as usize * dim + d]))
                    .sum();
                let want = (sum / ids.len().max(1) as f64) as f32;
                assert_eq!(got[c * dim + d], want, "cluster {c}");
            }
        }
    }

    /// The whole layout on vectors of length one and of another length: every leaf has points,
    /// almost every point is in the leaf of its nearest center, and the files would be the same
    /// with any number of threads.
    #[test]
    fn layout_of_the_leaves() {
        let (dim, count, clusters) = (32usize, 6000usize, 40usize);
        for length in [1.0f32, 25.0] {
            let rows = blobs(dim, count, 12, length, 4);
            let points = Matrix { dim, rows: &rows };
            let layout = || {
                let lists = partition(&points, clusters, 11);
                assert_eq!(lists.len(), clusters);
                let centers = means(&points, &lists);
                let found = assign(&points, &lists, &centers, ASSIGN_PROBES);
                let score = |i: usize, c: usize| {
                    let center = &centers[c * dim..(c + 1) * dim];
                    2.0 * dot(&rows[i * dim..(i + 1) * dim], center) - dot(center, center)
                };
                let nearest = (0..count)
                    .filter(|&i| {
                        let best = (0..clusters)
                            .map(|c| score(i, c))
                            .fold(f32::NEG_INFINITY, f32::max);
                        // The int8 scores are off by about 0.003 of the squared length here
                        score(i, found[i] as usize) >= best - 0.01 * length * length
                    })
                    .count();
                assert!(
                    nearest as f64 >= 0.99 * count as f64,
                    "{nearest} of {count}"
                );
                let stopped = AtomicBool::new(false);
                let Leaves {
                    own,
                    centers,
                    copies,
                } = lay_out(&points, clusters, 1.5, 11, &stopped).unwrap();
                assert_eq!((own.len(), centers.len()), (clusters, clusters * dim));
                assert_eq!(own.iter().map(Vec::len).sum::<usize>(), count);
                assert!(own.iter().all(|ids| !ids.is_empty()));
                assert_eq!(copies.len(), count * 3 / 2);
                (own, centers, copies)
            };
            let in_pool = |threads: usize| {
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .build()
                    .unwrap();
                pool.install(layout)
            };
            assert!(in_pool(1) == in_pool(5), "length {length}");
        }
    }
}
