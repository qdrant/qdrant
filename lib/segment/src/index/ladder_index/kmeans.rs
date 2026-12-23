//! The layout of the ladder: flat k-means leaves, their order in the files, SOAR copies.
//!
//! - `flat_kmeans` (prototype: `tools/flat_kmeans_big.py`): plain Lloyd iterations with L2,
//!   random points as the first centroids, no balancing; the nearest centroid of a point is looked
//!   up through an HNSW graph over the centroids (as in the prototype's 10M runs: `hnsw32` during
//!   the iterations, `hnsw64` for the last pass, which only assigns). An empty cluster takes a
//!   slightly shifted copy of a large cluster's centroid (as faiss does).
//! - `split_empty` (prototype: `tools/flat_split_empty.py`): after the last pass an empty cluster
//!   takes half of the largest cluster, cut at the median of the projections on its top principal
//!   direction.
//! - `bisect_order` (prototype: `tools/flat_order.py`): leaves arranged by recursive bisection of
//!   their centroids along the top principal direction.
//! - `soar_copies` (prototype: `tools/copies_soar_multi.py`): up to two copies of a point among
//!   its 32 nearest other centroids (`hnsw96`). The first goes to the leaf with the smallest
//!   `|r'|^2 + (r . r' / |r|)^2`, the second to the leaf with the smallest `|r''|^2 + (r . r'' /
//!   |r|)^2 + (r' . r'' / |r'|)^2` (pushed away from both leaves the point has). First and second
//!   copies of all points are ranked together by loss / `|r|^2`, and the best `per_point x N` are
//!   kept.
//!
//! The nearest centroids are found with `graph`, a small HNSW over the centroids that lives in
//! this file.

use rayon::prelude::*;

use self::graph::{Graph, build_graph};
use super::env::TrainingSet;
use super::pca::{dot, sample_ids};
use super::rng::{Rng, splitmix64};

/// Search width of the assignment passes during the iterations and of the last pass.
const EF_ITER: usize = 32;
const EF_LAST: usize = 64;
/// Nearest other centroids a SOAR copy chooses from, and the search width for them.
const SOAR_CANDIDATES: usize = 32;
const EF_SOAR: usize = 96;
/// The most SOAR copies of one point. Every further copy is the candidate with the smallest loss
/// given the leaves already taken.
const SOAR_MAX_COPIES: usize = 2;
/// Points whose graph-found nearest centroid is checked against the exact one (build stats).
const AGREE_SAMPLE: usize = 2000;
/// Power iterations for a top principal direction (the prototype's 20 for the order, 30 for the
/// splits).
const ORDER_POWER: usize = 20;
const SPLIT_POWER: usize = 30;

/// Statistics of one pass of `lloyd`.
#[derive(Clone, Debug)]
pub struct Pass {
    pub iteration: usize,
    /// Search width of the nearest-centroid lookups.
    pub ef: usize,
    /// Mean of `1 - (2 x.c - |c|^2)` over the points: the mean squared distance to the assigned
    /// centroid when the points are unit vectors.
    pub objective: f64,
    /// Clusters without points after the pass.
    pub empty: usize,
    /// Points of the largest cluster.
    pub largest: u32,
    pub graph_seconds: f64,
    pub seconds: f64,
    /// Last pass only: the share of a sample whose graph-found nearest centroid is the exact one.
    pub nearest_found_share: Option<f64>,
}

/// What the flat k-means returns.
#[derive(Clone, Debug)]
pub struct KMeans {
    /// The cluster of every point.
    pub assign: Vec<u32>,
    /// `clusters x dim`: the centroids the last pass assigned the points to (the means of the
    /// clusters of the pass before it, empty ones refilled), not the means of `assign`.
    pub centroids: Vec<f32>,
    pub passes: Vec<Pass>,
}

/// Statistics of `soar_copies`.
#[derive(Clone, Debug)]
pub struct SoarStats {
    pub copies: usize,
    pub second_copies: usize,
    pub points_with_a_copy: usize,
    pub leaves: usize,
    pub largest_kept_ratio: f32,
    pub seconds: f64,
}

fn gaussian(rng: &mut Rng) -> f64 {
    let (u, v) = (rng.unit(), rng.unit());
    (-2.0 * u.ln()).sqrt() * (2.0 * std::f64::consts::PI * v).cos()
}

/// Nearest centroid of `x` through the graph: score `2 x.c - |c|^2`.
fn nearest(
    graph: &Graph,
    centroids: &[f32],
    norms: &[f32],
    dim: usize,
    x: &[f32],
    ef: usize,
) -> (u32, f32) {
    let found = graph.search(
        |c| 2.0 * dot(x, &centroids[c as usize * dim..(c as usize + 1) * dim]) - norms[c as usize],
        ef,
    );
    let best = found[0];
    (best.id, best.score)
}

fn norms_of(centroids: &[f32], dim: usize) -> Vec<f32> {
    centroids.par_chunks_exact(dim).map(|c| dot(c, c)).collect()
}

/// Point ids of each cluster, ascending.
pub fn members(assign: &[u32], clusters: usize) -> Vec<Vec<u32>> {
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

/// The mean of the points of every cluster (zero for an empty one); `vector(i, out)` writes
/// point `i` (`dim` components) to `out`.
pub fn means(
    dim: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    members: &[Vec<u32>],
) -> Vec<f32> {
    let mut out = vec![0f32; members.len() * dim];
    out.par_chunks_mut(dim).zip(members).for_each_init(
        || (vec![0f32; dim], vec![0f64; dim]),
        |(v, acc), (c, ids)| {
            acc.fill(0.0);
            for &id in ids {
                vector(id as usize, v);
                acc.iter_mut()
                    .zip(v.iter())
                    .for_each(|(a, &x)| *a += f64::from(x));
            }
            let n = ids.len().max(1) as f64;
            c.iter_mut()
                .zip(acc.iter())
                .for_each(|(o, a)| *o = (a / n) as f32);
        },
    );
    out
}

/// Flat k-means of `count` points of `dim` components, `vector(i, out)` writes point `i` to
/// `out`: the cluster of every point, the centroids of the last pass and per-pass statistics.
/// With a training sample the iterations read only the sample, and the last pass assigns every
/// point to the centers they found.
pub fn flat_kmeans(
    dim: usize,
    count: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    clusters: usize,
    iterations: usize,
    seed: u64,
    training: TrainingSet,
) -> KMeans {
    let n = count;
    assert!(
        clusters >= 1 && clusters <= n,
        "{clusters} clusters for {n} points"
    );
    let init = sample_ids(n, clusters, seed ^ 0x5EED);
    let mut centroids = vec![0f32; clusters * dim];
    centroids
        .par_chunks_mut(dim)
        .zip(&init)
        .for_each(|(c, &id)| vector(id as usize, c));
    let train_count = match training {
        TrainingSet::AllPoints => n,
        TrainingSet::PointsPerCluster(per_cluster) => {
            clusters.saturating_mul(per_cluster).clamp(clusters, n)
        }
    };
    if train_count == n {
        return lloyd(dim, count, vector, centroids, iterations, seed);
    }
    let ids = sample_ids(n, train_count, seed ^ 0x7A11);
    let sampled = |i: usize, out: &mut [f32]| vector(ids[i] as usize, out);
    let trained = lloyd(dim, train_count, &sampled, centroids, iterations, seed);
    let mut passes = trained.passes;
    let assigned = lloyd(dim, count, vector, trained.centroids, 0, seed);
    passes.extend(assigned.passes);
    KMeans {
        assign: assigned.assign,
        centroids: assigned.centroids,
        passes,
    }
}

/// Lloyd iterations from the given centroids (`clusters x dim`), then the pass that only assigns.
/// With the means of an outside partition and `iterations = 0` this is one assignment of every
/// point to its nearest center.
pub fn lloyd(
    dim: usize,
    count: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    mut centroids: Vec<f32>,
    iterations: usize,
    seed: u64,
) -> KMeans {
    let n = count;
    let clusters = centroids.len() / dim;
    let mut rng = Rng::new(seed);
    let mut assign = vec![0u32; n];
    let mut passes = Vec::new();
    for iteration in 0..=iterations {
        let t = std::time::Instant::now();
        let ef = if iteration == iterations {
            EF_LAST
        } else {
            EF_ITER
        };
        let graph = build_graph(&centroids, dim);
        let graph_s = t.elapsed().as_secs_f64();
        let norms = norms_of(&centroids, dim);
        let objective: f64 = assign
            .par_chunks_mut(4096)
            .enumerate()
            .map_init(
                || vec![0f32; dim],
                |v, (chunk, out)| {
                    let mut obj = 0f64;
                    for (i, a) in out.iter_mut().enumerate() {
                        vector(chunk * 4096 + i, v);
                        let (c, score) = nearest(&graph, &centroids, &norms, dim, v, ef);
                        *a = c;
                        // |x - c|^2 = |x|^2 - score, |x| = 1
                        obj += f64::from(1.0 - score);
                    }
                    obj
                },
            )
            .sum();
        let mut sizes = vec![0u32; clusters];
        for &a in &assign {
            sizes[a as usize] += 1;
        }
        let empty = sizes.iter().filter(|&&s| s == 0).count();
        let mut pass = Pass {
            iteration,
            ef,
            objective: objective / n as f64,
            empty,
            largest: sizes.iter().copied().max().unwrap_or(0),
            graph_seconds: graph_s,
            seconds: t.elapsed().as_secs_f64(),
            nearest_found_share: None,
        };
        if iteration == iterations {
            // share of a sample whose graph-found nearest centroid is the exact one
            let sample = sample_ids(n, AGREE_SAMPLE, seed ^ 0xA6EE);
            let agree = sample
                .par_iter()
                .filter(|&&id| {
                    let mut v = vec![0f32; dim];
                    vector(id as usize, &mut v);
                    let best = (0..clusters)
                        .map(|c| {
                            (
                                2.0 * dot(&v, &centroids[c * dim..(c + 1) * dim]) - norms[c],
                                c,
                            )
                        })
                        .max_by(|a, b| a.0.total_cmp(&b.0))
                        .map(|(_, c)| c as u32);
                    best == Some(assign[id as usize])
                })
                .count();
            pass.nearest_found_share = Some(agree as f64 / sample.len() as f64);
            passes.push(pass);
            break;
        }
        passes.push(pass);
        // update: means, empty clusters take shifted copies of the largest ones
        let m = members(&assign, clusters);
        let mut updated = means(dim, vector, &m);
        let mut donors: Vec<usize> = (0..clusters).collect();
        donors.sort_by_key(|&c| std::cmp::Reverse(sizes[c]));
        for (slot, e) in (0..clusters).filter(|&c| sizes[c] == 0).enumerate() {
            let donor = donors[slot % clusters];
            for d in 0..dim {
                let shift = (gaussian(&mut rng) * 1e-3) as f32;
                let base = updated[donor * dim + d];
                updated[e * dim + d] = base * (1.0 + shift);
                updated[donor * dim + d] = base * (1.0 - shift);
            }
        }
        centroids = updated;
    }
    KMeans {
        assign,
        centroids,
        passes,
    }
}

/// Top principal direction of the rows of `x` (`rows x dim`, centered in place) by power iteration.
fn top_direction(x: &[f64], dim: usize, steps: usize, rng: &mut Rng) -> Vec<f64> {
    let mut d: Vec<f64> = (0..dim).map(|_| gaussian(rng)).collect();
    let mut proj = vec![0f64; x.len() / dim];
    for _ in 0..steps {
        for (p, row) in proj.iter_mut().zip(x.chunks_exact(dim)) {
            *p = row.iter().zip(&d).map(|(a, b)| a * b).sum();
        }
        d.fill(0.0);
        for (p, row) in proj.iter().zip(x.chunks_exact(dim)) {
            d.iter_mut().zip(row).for_each(|(a, b)| *a += p * b);
        }
        let norm = d.iter().map(|v| v * v).sum::<f64>().sqrt().max(1e-300);
        d.iter_mut().for_each(|v| *v /= norm);
    }
    d
}

fn centered(rows: impl Iterator<Item = Vec<f32>>, dim: usize) -> Vec<f64> {
    let mut x: Vec<f64> = rows.flat_map(|r| r.into_iter().map(f64::from)).collect();
    let count = (x.len() / dim).max(1) as f64;
    let mut mean = vec![0f64; dim];
    for row in x.chunks_exact(dim) {
        mean.iter_mut().zip(row).for_each(|(m, v)| *m += v / count);
    }
    for row in x.chunks_exact_mut(dim) {
        row.iter_mut().zip(&mean).for_each(|(v, m)| *v -= m);
    }
    x
}

/// Fills every empty cluster with half of the largest cluster of that moment; returns the splits.
/// `vector(i, out)` writes point `i` (`dim` components) to `out`.
pub fn split_empty(
    dim: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    assign: &mut [u32],
    clusters: usize,
    seed: u64,
) -> usize {
    let mut m = members(assign, clusters);
    let empty: Vec<usize> = (0..clusters).filter(|&c| m[c].is_empty()).collect();
    let mut rng = Rng::new(seed ^ 3);
    for &e in &empty {
        let donor = (0..clusters).max_by_key(|&c| m[c].len()).expect("clusters");
        let ids = std::mem::take(&mut m[donor]);
        assert!(
            ids.len() >= 2,
            "cannot split a cluster of {} points",
            ids.len()
        );
        let x = centered(
            ids.iter().map(|&id| {
                let mut v = vec![0f32; dim];
                vector(id as usize, &mut v);
                v
            }),
            dim,
        );
        let d = top_direction(&x, dim, SPLIT_POWER, &mut rng);
        let proj: Vec<f64> = x
            .chunks_exact(dim)
            .map(|row| row.iter().zip(&d).map(|(a, b)| a * b).sum())
            .collect();
        let mut sorted = proj.clone();
        sorted.sort_by(f64::total_cmp);
        let median = sorted[(sorted.len() - 1) / 2];
        let (mut stay, mut moved) = (Vec::new(), Vec::new());
        for (&id, &p) in ids.iter().zip(&proj) {
            if p > median {
                moved.push(id)
            } else {
                stay.push(id)
            }
        }
        if moved.is_empty() {
            // all projections equal: move the second half
            moved = stay.split_off(stay.len() / 2);
        }
        for &id in &moved {
            assign[id as usize] = e as u32;
        }
        m[donor] = stay;
        m[e] = moved;
    }
    empty.len()
}

/// The order of the clusters in the files: recursive bisection of their centroids along the top
/// principal direction. Returns the clusters in file order.
pub fn bisect_order(centroids: &[f32], dim: usize, seed: u64) -> Vec<u32> {
    fn bisect(ids: Vec<u32>, centroids: &[f32], dim: usize, seed: u64) -> Vec<u32> {
        if ids.len() <= 2 {
            return ids;
        }
        let mut rng = Rng::new(seed);
        let x = centered(
            ids.iter()
                .map(|&c| centroids[c as usize * dim..(c as usize + 1) * dim].to_vec()),
            dim,
        );
        let d = top_direction(&x, dim, ORDER_POWER, &mut rng);
        let mut keyed: Vec<(f64, u32)> = x
            .chunks_exact(dim)
            .zip(&ids)
            .map(|(row, &c)| (row.iter().zip(&d).map(|(a, b)| a * b).sum(), c))
            .collect();
        keyed.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
        let sorted: Vec<u32> = keyed.into_iter().map(|(_, c)| c).collect();
        let half = sorted.len() / 2;
        let (lo, hi) = (sorted[..half].to_vec(), sorted[half..].to_vec());
        let (s1, s2) = (splitmix64(seed ^ 1), splitmix64(seed ^ 2));
        let (mut a, b) = if lo.len() > 512 {
            rayon::join(
                || bisect(lo, centroids, dim, s1),
                || bisect(hi, centroids, dim, s2),
            )
        } else {
            (
                bisect(lo, centroids, dim, s1),
                bisect(hi, centroids, dim, s2),
            )
        };
        a.extend(b);
        a
    }
    let clusters = centroids.len() / dim;
    bisect((0..clusters as u32).collect(), centroids, dim, seed)
}

/// SOAR copies: `(point id, leaf)` for the `share` of the points with the smallest loss ratio.
/// `leaf_of` is every point's own leaf, `centroids` the leaf means (`leaves x dim`), `vector(i,
/// out)` writes point `i` of `count` (`dim` components) to `out`.
pub fn soar_copies(
    dim: usize,
    count: usize,
    vector: &(impl Fn(usize, &mut [f32]) + Sync),
    leaf_of: &[u32],
    centroids: &[f32],
    per_point: f64,
) -> (Vec<(u32, u32)>, SoarStats) {
    let n = count;
    let leaves = centroids.len() / dim;
    let t = std::time::Instant::now();
    let graph = build_graph(centroids, dim);
    let norms = norms_of(centroids, dim);
    let max_copies = SOAR_MAX_COPIES;
    // per point: (loss / |r|^2, leaf) of its first, second, ... copy
    let picks: Vec<Vec<(f32, u32)>> = (0..n as u32)
        .into_par_iter()
        .map_init(
            || (vec![0f32; dim], vec![0f32; SOAR_CANDIDATES * dim]),
            |(v, rest), id| {
                vector(id as usize, v);
                let own = leaf_of[id as usize] as usize;
                let c = &centroids[own * dim..(own + 1) * dim];
                let r: Vec<f32> = v.iter().zip(c).map(|(a, b)| a - b).collect();
                let r2 = dot(&r, &r).max(1e-12);
                let found = graph.search(
                    |l| {
                        2.0 * dot(v, &centroids[l as usize * dim..(l as usize + 1) * dim])
                            - norms[l as usize]
                    },
                    EF_SOAR,
                );
                let cands: Vec<u32> = found
                    .iter()
                    .filter(|s| s.id as usize != own)
                    .take(SOAR_CANDIDATES)
                    .map(|s| s.id)
                    .collect();
                // residuals r' to the candidates, |r'|^2 and the first loss
                let mut first: Vec<(f32, f32)> = Vec::with_capacity(cands.len());
                for (j, &l) in cands.iter().enumerate() {
                    let c2 = &centroids[l as usize * dim..(l as usize + 1) * dim];
                    let rp = &mut rest[j * dim..(j + 1) * dim];
                    let mut rr2 = 0f32;
                    let mut cross = 0f32;
                    for ((o, (x, a)), ri) in rp.iter_mut().zip(v.iter().zip(c2)).zip(&r) {
                        *o = x - a;
                        rr2 += *o * *o;
                        cross += ri * *o;
                    }
                    first.push((rr2 + cross * cross / r2, rr2));
                }
                let mut loss: Vec<f32> = first.iter().map(|f| f.0).collect();
                let mut taken = vec![false; cands.len()];
                let mut out: Vec<(f32, u32)> = Vec::with_capacity(max_copies);
                while out.len() < max_copies {
                    let Some(b) = (0..cands.len())
                        .filter(|&j| !taken[j])
                        .min_by(|&x, &y| loss[x].total_cmp(&loss[y]).then(x.cmp(&y)))
                    else {
                        break;
                    };
                    out.push((loss[b] / r2, cands[b]));
                    taken[b] = true;
                    let rb = &rest[b * dim..(b + 1) * dim];
                    let rb2 = first[b].1.max(1e-12);
                    for j in (0..cands.len()).filter(|&j| !taken[j]) {
                        let cross = dot(rb, &rest[j * dim..(j + 1) * dim]);
                        loss[j] += cross * cross / rb2;
                    }
                }
                out
            },
        )
        .collect();
    // (ratio, point, which copy)
    let mut all: Vec<(f32, u32, u8)> = Vec::with_capacity(max_copies * n);
    for (id, p) in picks.iter().enumerate() {
        for (which, &(ratio, leaf)) in p.iter().enumerate() {
            if leaf != u32::MAX && ratio.is_finite() {
                all.push((ratio, id as u32, which as u8));
            }
        }
    }
    let keep = ((per_point * n as f64).round() as usize).min(all.len());
    let cmp = |a: &(f32, u32, u8), b: &(f32, u32, u8)| {
        a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2))
    };
    if keep > 0 && keep < all.len() {
        all.select_nth_unstable_by(keep - 1, cmp);
    }
    all.truncate(keep);
    let largest_ratio = all.iter().map(|c| c.0).fold(0f32, f32::max);
    let seconds = all.iter().filter(|c| c.2 == 1).count();
    let mut copies: Vec<(u32, u32)> = all
        .iter()
        .map(|&(_, id, which)| (id, picks[id as usize][usize::from(which)].1))
        .collect();
    copies.sort_unstable();
    let with_copy = {
        let mut ids: Vec<u32> = copies.iter().map(|c| c.0).collect();
        ids.dedup();
        ids.len()
    };
    let stats = SoarStats {
        copies: copies.len(),
        second_copies: seconds,
        points_with_a_copy: with_copy,
        leaves,
        largest_kept_ratio: largest_ratio,
        seconds: t.elapsed().as_secs_f64(),
    };
    (copies, stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `count` unit vectors around `blobs` random unit centers.
    fn blobs(dim: usize, count: usize, blobs: usize, seed: u64) -> Vec<f32> {
        let mut rng = Rng::new(seed);
        let unit = |v: &mut [f32]| {
            let norm = dot(v, v).sqrt();
            v.iter_mut().for_each(|x| *x /= norm);
        };
        let mut centers: Vec<f32> = (0..blobs * dim)
            .map(|_| gaussian(&mut rng) as f32)
            .collect();
        centers.chunks_exact_mut(dim).for_each(unit);
        let mut data = vec![0f32; count * dim];
        for (i, row) in data.chunks_exact_mut(dim).enumerate() {
            let c = &centers[(i % blobs) * dim..(i % blobs + 1) * dim];
            for (o, &x) in row.iter_mut().zip(c) {
                *o = x + 0.08 * gaussian(&mut rng) as f32;
            }
            unit(row);
        }
        data
    }

    #[test]
    fn members_and_means_follow_the_assignment() {
        let (dim, count, clusters) = (6usize, 500usize, 7usize);
        let data = blobs(dim, count, 5, 2);
        let vector = |i: usize, out: &mut [f32]| out.copy_from_slice(&data[i * dim..(i + 1) * dim]);
        // cluster 3 stays empty
        let assign: Vec<u32> = (0..count as u32)
            .map(|i| if i % 7 == 3 { 0 } else { i % 7 })
            .collect();
        let m = members(&assign, clusters);
        assert_eq!(m.iter().map(Vec::len).sum::<usize>(), count);
        assert!(m[3].is_empty());
        for (c, ids) in m.iter().enumerate() {
            assert!(ids.windows(2).all(|w| w[0] < w[1]));
            assert!(ids.iter().all(|&id| assign[id as usize] as usize == c));
        }
        let got = means(dim, &vector, &m);
        for (c, ids) in m.iter().enumerate() {
            for d in 0..dim {
                let want = ids
                    .iter()
                    .map(|&id| f64::from(data[id as usize * dim + d]))
                    .sum::<f64>()
                    / ids.len().max(1) as f64;
                assert_eq!(got[c * dim + d], want as f32, "cluster {c}");
            }
        }
    }

    /// The last pass assigns every point to the nearest of the returned centroids (with few
    /// clusters the graph search is exhaustive), and the passes lower the objective.
    #[test]
    fn flat_kmeans_assigns_to_the_nearest_returned_centroid() {
        let (dim, count, clusters, iterations) = (16usize, 3000usize, 24usize, 5usize);
        let data = blobs(dim, count, clusters, 4);
        let vector = |i: usize, out: &mut [f32]| out.copy_from_slice(&data[i * dim..(i + 1) * dim]);
        let found = flat_kmeans(
            dim,
            count,
            &vector,
            clusters,
            iterations,
            11,
            TrainingSet::AllPoints,
        );
        assert_eq!(
            (
                found.assign.len(),
                found.centroids.len(),
                found.passes.len()
            ),
            (count, clusters * dim, iterations + 1)
        );
        let norms = norms_of(&found.centroids, dim);
        for (i, &a) in found.assign.iter().enumerate() {
            let x = &data[i * dim..(i + 1) * dim];
            let score =
                |c: usize| 2.0 * dot(x, &found.centroids[c * dim..(c + 1) * dim]) - norms[c];
            let best = (0..clusters).map(score).fold(f32::NEG_INFINITY, f32::max);
            assert_eq!(score(a as usize), best, "point {i}");
        }
        let last = &found.passes[iterations];
        assert_eq!(
            (last.iteration, last.ef, last.nearest_found_share),
            (iterations, EF_LAST, Some(1.0))
        );
        assert!(
            found.passes[..iterations]
                .iter()
                .all(|p| p.ef == EF_ITER && p.nearest_found_share.is_none())
        );
        assert!(
            last.objective < found.passes[0].objective,
            "{:?}",
            found.passes
        );
        let sizes = members(&found.assign, clusters);
        assert_eq!(last.empty, sizes.iter().filter(|m| m.is_empty()).count());
        assert_eq!(
            last.largest as usize,
            sizes.iter().map(Vec::len).max().unwrap()
        );
        // the same seed, the same answer (the graph of so few centroids is built in order)
        let again = flat_kmeans(
            dim,
            count,
            &vector,
            clusters,
            iterations,
            11,
            TrainingSet::AllPoints,
        );
        assert_eq!(found.assign, again.assign);
        assert_eq!(found.centroids, again.centroids);
        // no iterations: one assignment to the given centers
        let given = lloyd(dim, count, &vector, found.centroids.clone(), 0, 11);
        assert_eq!(given.assign, found.assign);
        assert_eq!(given.centroids, found.centroids);
        // centers learned on a sample: one more pass assigns every point to its nearest center
        let sampled = flat_kmeans(
            dim,
            count,
            &vector,
            clusters,
            iterations,
            11,
            TrainingSet::PointsPerCluster(count / clusters / 3),
        );
        assert_eq!(
            (sampled.assign.len(), sampled.passes.len()),
            (count, iterations + 2)
        );
        let norms = norms_of(&sampled.centroids, dim);
        for (i, &a) in sampled.assign.iter().enumerate() {
            let x = &data[i * dim..(i + 1) * dim];
            let score =
                |c: usize| 2.0 * dot(x, &sampled.centroids[c * dim..(c + 1) * dim]) - norms[c];
            let best = (0..clusters).map(score).fold(f32::NEG_INFINITY, f32::max);
            assert_eq!(score(a as usize), best, "point {i}");
        }
    }

    #[test]
    fn split_empty_fills_every_cluster() {
        let (dim, count, clusters) = (8usize, 600usize, 10usize);
        let data = blobs(dim, count, 3, 6);
        let vector = |i: usize, out: &mut [f32]| out.copy_from_slice(&data[i * dim..(i + 1) * dim]);
        // only three clusters have points
        let mut assign: Vec<u32> = (0..count as u32).map(|i| (i % 3) * 4).collect();
        let before = assign.clone();
        let splits = split_empty(dim, &vector, &mut assign, clusters, 9);
        assert_eq!(splits, clusters - 3);
        let m = members(&assign, clusters);
        assert!(m.iter().all(|ids| !ids.is_empty()));
        assert_eq!(m.iter().map(Vec::len).sum::<usize>(), count);
        // a point leaves its cluster only for one that was empty
        assert!(
            assign
                .iter()
                .zip(&before)
                .all(|(&a, &b)| a == b || !before.contains(&a))
        );
        assert_eq!(split_empty(dim, &vector, &mut assign, clusters, 9), 0);
    }

    #[test]
    fn bisect_order_is_a_permutation() {
        let (dim, clusters) = (12usize, 700usize);
        let centroids = blobs(dim, clusters, 9, 8);
        let order = bisect_order(&centroids, dim, 5);
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (0..clusters as u32).collect::<Vec<_>>());
        assert_eq!(order, bisect_order(&centroids, dim, 5));
    }

    #[test]
    fn soar_copies_go_to_other_leaves() {
        let (dim, count, clusters) = (16usize, 2000usize, 40usize);
        let data = blobs(dim, count, 10, 12);
        let vector = |i: usize, out: &mut [f32]| out.copy_from_slice(&data[i * dim..(i + 1) * dim]);
        let mut assign =
            flat_kmeans(dim, count, &vector, clusters, 3, 1, TrainingSet::AllPoints).assign;
        split_empty(dim, &vector, &mut assign, clusters, 1);
        let centroids = means(dim, &vector, &members(&assign, clusters));
        for per_point in [0.0, 0.5, 1.5, 2.0] {
            let (copies, stats) = soar_copies(dim, count, &vector, &assign, &centroids, per_point);
            assert_eq!(copies.len(), (per_point * count as f64).round() as usize);
            assert_eq!((stats.copies, stats.leaves), (copies.len(), clusters));
            assert!(
                copies.windows(2).all(|w| w[0] < w[1]),
                "sorted, no pair twice"
            );
            assert!(
                copies
                    .iter()
                    .all(|&(id, leaf)| (leaf as usize) < clusters && leaf != assign[id as usize])
            );
            let mut ids: Vec<u32> = copies.iter().map(|c| c.0).collect();
            ids.dedup();
            assert_eq!(stats.points_with_a_copy, ids.len());
            assert_eq!(stats.second_copies, copies.len() - ids.len());
        }
    }
}

/// In-memory HNSW over k-means centroids, the stand-in for the faiss `IndexHNSWFlat` that the
/// prototype's `tools/flat_kmeans_big.py` and `copies_soar_big.py` search for nearest centroids
/// (m=16, m0=32, `ef_construct` 100, heuristic neighbor selection, parallel insertion), with the
/// similarity negative squared L2 (`2 a.b - |a|^2 - |b|^2`): centroids are not unit vectors.
/// Searched with any scorer; node ids are centroid indexes.
mod graph {
    use std::cell::RefCell;
    use std::cmp::{Ordering, Reverse};
    use std::collections::BinaryHeap;
    use std::sync::{Mutex, RwLock};

    use rayon::prelude::*;

    use super::{dot, splitmix64};

    /// A scored node. Higher score is better; ties prefer the lower id.
    #[derive(Clone, Copy, Debug)]
    pub struct Scored {
        pub score: f32,
        pub id: u32,
    }

    impl PartialEq for Scored {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }

    impl Eq for Scored {}

    impl PartialOrd for Scored {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Scored {
        fn cmp(&self, other: &Self) -> Ordering {
            self.score
                .total_cmp(&other.score)
                .then_with(|| other.id.cmp(&self.id))
        }
    }

    /// The best `k` nodes seen so far.
    struct TopK {
        k: usize,
        heap: BinaryHeap<Reverse<Scored>>,
    }

    impl TopK {
        fn new(k: usize) -> Self {
            Self {
                k,
                heap: BinaryHeap::with_capacity(k + 1),
            }
        }

        fn push(&mut self, s: Scored) {
            if self.heap.len() < self.k {
                self.heap.push(Reverse(s));
            } else if let Some(Reverse(worst)) = self.heap.peek()
                && s > *worst
            {
                self.heap.pop();
                self.heap.push(Reverse(s));
            }
        }

        fn is_full(&self) -> bool {
            self.heap.len() >= self.k
        }

        /// The worst kept node, if any.
        fn worst(&self) -> Option<Scored> {
            self.heap.peek().map(|r| r.0)
        }

        /// Kept nodes, best first.
        fn into_sorted(self) -> Vec<Scored> {
            let mut v: Vec<Scored> = self.heap.into_iter().map(|r| r.0).collect();
            v.sort_unstable_by(|a, b| b.cmp(a));
            v
        }
    }

    const M: usize = 16;
    const M0: usize = 32;
    const EF_CONSTRUCT: usize = 100;
    /// Points inserted one by one before parallel insertion starts.
    const SEQUENTIAL: usize = 1000;
    const MAX_LEVEL: usize = 16;

    pub struct Graph {
        /// `links[node][level]`.
        links: Vec<Vec<Vec<u32>>>,
        entry: u32,
        max_level: usize,
    }

    thread_local! {
        /// Visit stamps per node, reused across searches on a thread.
        static VISITED: RefCell<(Vec<u32>, u32)> = const { RefCell::new((Vec::new(), 0)) };
    }

    fn level_of(id: u32) -> usize {
        let u = ((splitmix64(u64::from(id) ^ 42) >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
        ((-u.ln() / (M as f64).ln()) as usize).min(MAX_LEVEL)
    }

    fn capacity(level: usize) -> usize {
        if level == 0 { M0 } else { M }
    }

    /// Best-first search on one level from `entries`; returns up to `ef` nodes, best first.
    /// `score(node)` scores against the query; `neighbors(node, out)` fills the node's links.
    fn search_layer(
        nodes: usize,
        score: &impl Fn(u32) -> f32,
        neighbors: &impl Fn(u32, &mut Vec<u32>),
        entries: &[Scored],
        ef: usize,
    ) -> Vec<Scored> {
        VISITED.with(|v| {
            let (stamps, round) = &mut *v.borrow_mut();
            if stamps.len() < nodes {
                *stamps = vec![0; nodes];
            }
            *round = round.wrapping_add(1);
            if *round == 0 {
                stamps.fill(0);
                *round = 1;
            }
            let round = *round;
            let mut candidates: BinaryHeap<Scored> = BinaryHeap::new();
            let mut results = TopK::new(ef);
            for &e in entries {
                stamps[e.id as usize] = round;
                candidates.push(e);
                results.push(e);
            }
            let mut buf = Vec::new();
            while let Some(c) = candidates.pop() {
                if results.is_full() && results.worst().is_some_and(|w| c < w) {
                    break;
                }
                neighbors(c.id, &mut buf);
                for &n in &buf {
                    if stamps[n as usize] == round {
                        continue;
                    }
                    stamps[n as usize] = round;
                    let s = Scored {
                        score: score(n),
                        id: n,
                    };
                    if !results.is_full() || results.worst().is_some_and(|w| s > w) {
                        candidates.push(s);
                        results.push(s);
                    }
                }
            }
            results.into_sorted()
        })
    }

    impl Graph {
        /// The `ef` nodes nearest to the query, best first. `score(node)` scores a node.
        pub fn search(&self, score: impl Fn(u32) -> f32, ef: usize) -> Vec<Scored> {
            if self.links.is_empty() {
                return Vec::new();
            }
            let mut cur = Scored {
                score: score(self.entry),
                id: self.entry,
            };
            for level in (1..=self.max_level).rev() {
                loop {
                    let best = self.links[cur.id as usize]
                        .get(level)
                        .into_iter()
                        .flatten()
                        .map(|&n| Scored {
                            score: score(n),
                            id: n,
                        })
                        .max();
                    match best {
                        Some(b) if b > cur => cur = b,
                        _ => break,
                    }
                }
            }
            let neighbors = |n: u32, out: &mut Vec<u32>| {
                out.clear();
                out.extend_from_slice(&self.links[n as usize][0]);
            };
            search_layer(self.links.len(), &score, &neighbors, &[cur], ef)
        }
    }

    struct Builder<'a> {
        vectors: &'a [f32],
        /// Squared norms of the vectors.
        norms: Vec<f32>,
        dim: usize,
        links: Vec<Vec<RwLock<Vec<u32>>>>,
        /// (entry node, its level).
        entry: Mutex<(u32, usize)>,
    }

    impl Builder<'_> {
        fn vector(&self, id: u32) -> &[f32] {
            &self.vectors[id as usize * self.dim..(id as usize + 1) * self.dim]
        }

        /// Negative squared L2 distance.
        fn score(&self, a: u32, b: u32) -> f32 {
            2.0 * dot(self.vector(a), self.vector(b))
                - self.norms[a as usize]
                - self.norms[b as usize]
        }

        fn search_layer(&self, q: u32, entries: &[Scored], ef: usize, level: usize) -> Vec<Scored> {
            let score = |n: u32| self.score(q, n);
            let neighbors = |n: u32, out: &mut Vec<u32>| {
                out.clear();
                out.extend_from_slice(&self.links[n as usize][level].read().unwrap());
            };
            search_layer(self.links.len(), &score, &neighbors, entries, ef)
        }

        /// Qdrant's heuristic: keep a candidate only if it is closer to the base point than to
        /// every neighbor kept so far. `sorted` is best first, scored against the base point.
        fn select(&self, sorted: &[Scored], limit: usize) -> Vec<u32> {
            let mut kept: Vec<u32> = Vec::with_capacity(limit);
            for c in sorted {
                if kept.len() >= limit {
                    break;
                }
                if kept.iter().all(|&k| self.score(c.id, k) <= c.score) {
                    kept.push(c.id);
                }
            }
            kept
        }

        fn connect(&self, from: u32, to: u32, level: usize) {
            let mut links = self.links[from as usize][level].write().unwrap();
            if links.contains(&to) {
                return;
            }
            if links.len() < capacity(level) {
                links.push(to);
                return;
            }
            let mut cands: Vec<Scored> = links
                .iter()
                .chain(std::iter::once(&to))
                .map(|&n| Scored {
                    score: self.score(from, n),
                    id: n,
                })
                .collect();
            cands.sort_unstable_by(|a, b| b.cmp(a));
            *links = self.select(&cands, capacity(level));
        }

        fn insert(&self, q: u32) {
            let level = level_of(q);
            let (entry, entry_level) = *self.entry.lock().unwrap();
            if entry == q {
                return;
            }
            let mut eps = vec![Scored {
                score: self.score(q, entry),
                id: entry,
            }];
            for l in (level + 1..=entry_level).rev() {
                eps = self.search_layer(q, &eps, 1, l);
            }
            for l in (0..=level.min(entry_level)).rev() {
                let found = self.search_layer(q, &eps, EF_CONSTRUCT, l);
                let neighbors = self.select(&found, capacity(l));
                *self.links[q as usize][l].write().unwrap() = neighbors.clone();
                for n in neighbors {
                    self.connect(n, q, l);
                }
                eps = found;
            }
            if level > entry_level {
                let mut e = self.entry.lock().unwrap();
                if level > e.1 {
                    *e = (q, level);
                }
            }
        }
    }

    /// Build over vectors stored row-major in `vectors` (`n × dim`), by squared L2.
    pub fn build_graph(vectors: &[f32], dim: usize) -> Graph {
        let n = vectors.len() / dim;
        if n == 0 {
            return Graph {
                links: Vec::new(),
                entry: 0,
                max_level: 0,
            };
        }
        let links: Vec<Vec<RwLock<Vec<u32>>>> = (0..n as u32)
            .map(|i| {
                (0..=level_of(i))
                    .map(|l| RwLock::new(Vec::with_capacity(capacity(l))))
                    .collect()
            })
            .collect();
        let norms = vectors.chunks_exact(dim).map(|v| dot(v, v)).collect();
        let b = Builder {
            vectors,
            norms,
            dim,
            links,
            entry: Mutex::new((0, level_of(0))),
        };
        let first = SEQUENTIAL.min(n);
        for q in 1..first as u32 {
            b.insert(q);
        }
        (first as u32..n as u32)
            .into_par_iter()
            .for_each(|q| b.insert(q));
        let (entry, max_level) = *b.entry.lock().unwrap();
        Graph {
            links: b
                .links
                .into_iter()
                .map(|ls| ls.into_iter().map(|l| l.into_inner().unwrap()).collect())
                .collect(),
            entry,
            max_level,
        }
    }
}
