//! Hierarchical balanced k-means. A set of points is split into [`BRANCH`] children by k-means
//! with a penalty on the size of a cluster, and every child is split again until it holds its
//! share of the leaves; the last split caps the size of a leaf. The number of leaves is exactly
//! the number asked for: every split shares its leaves among its children in proportion to their
//! sizes.
//!
//! The iterations run on int8 rows in memory. A set of more than [`LOCAL`] points learns its
//! centers on a sample of that many, then all its points are read once and go to their centers. A
//! smaller set is loaded once and split down to its leaves in memory. So a point is read once per
//! level above [`LOCAL`] and once more, not on every iteration.

use rayon::prelude::*;

use super::super::byte_rows::{ByteRows, Rows, dots};
use super::super::pca::sample_ids;
use super::super::points::Points;
use super::super::rng::splitmix64;
use super::kmeans::{Rounds, Work, kmeans};

const BRANCH: usize = 32;
const ROUNDS: Rounds = Rounds {
    iterations: 8,
    balance: 0.25,
};
/// Points of a set held in memory (64 MB at 1,024 dimensions), and the size of a sample.
const LOCAL: usize = 65_536;

/// Exactly `leaves` sets of points (`1 <= leaves <= count`), neighbors one after the other.
pub fn partition(points: &impl Points, leaves: usize, seed: u64) -> Vec<Vec<u32>> {
    let count = points.count();
    assert!(
        (1..=count).contains(&leaves),
        "{leaves} leaves for {count} points"
    );
    split(points, (0..count as u32).collect(), leaves, seed)
}

/// Exactly `leaves` leaves of `ids` (`1 <= leaves <= ids.len()`).
fn split(points: &impl Points, ids: Vec<u32>, leaves: usize, seed: u64) -> Vec<Vec<u32>> {
    if leaves <= 1 {
        return vec![ids];
    }
    if ids.len() <= LOCAL || leaves <= BRANCH {
        let rows = ByteRows::load_par(points, &ids);
        let found = split_rows(&rows, (0..ids.len() as u32).collect(), leaves, seed);
        return found
            .into_iter()
            .map(|rows| rows.into_iter().map(|row| ids[row as usize]).collect())
            .collect();
    }
    let children = split_large(points, &ids, seed);
    drop(ids);
    let shares = shares(&children, leaves);
    children
        .into_par_iter()
        .zip(shares)
        .enumerate()
        .flat_map(|(i, (child, leaves))| split(points, child, leaves, splitmix64(seed ^ i as u64)))
        .collect()
}

/// The children of a set too large for memory: centers from a sample, then one pass over all.
fn split_large(points: &impl Points, ids: &[u32], seed: u64) -> Vec<Vec<u32>> {
    const TASK: usize = 4096;
    /// Points read and scored at a time.
    const READ: usize = 64;
    let sample: Vec<u32> = sample_ids(ids.len(), LOCAL, seed ^ 0x5A)
        .into_iter()
        .map(|i| ids[i as usize])
        .collect();
    let rows = ByteRows::load_par(points, &sample);
    let all: Vec<u32> = (0..rows.len() as u32).collect();
    let (centers, _) = kmeans(&rows, &all, BRANCH, ROUNDS, seed, &mut Work::default());
    drop(rows);
    let dim = points.dim();
    let mut assign = vec![0u32; ids.len()];
    assign
        .par_chunks_mut(TASK)
        .zip(ids.par_chunks(TASK))
        .for_each_init(
            || (vec![0f32; dim], ByteRows::new(dim), Work::default()),
            |(v, rows, work), (out, ids)| {
                for (out, ids) in out.chunks_mut(READ).zip(ids.chunks(READ)) {
                    rows.load(points, ids, v);
                    centers.assign(rows, Rows::All, work, out);
                }
            },
        );
    at_least_two(clusters(ids, &assign, BRANCH))
}

/// Exactly `leaves` leaves of the rows `ids` of `rows`.
fn split_rows(rows: &ByteRows, ids: Vec<u32>, leaves: usize, seed: u64) -> Vec<Vec<u32>> {
    if leaves <= 1 {
        return vec![ids];
    }
    if leaves <= BRANCH {
        return capped(rows, &ids, leaves, seed);
    }
    let (_, assign) = kmeans(rows, &ids, BRANCH, ROUNDS, seed, &mut Work::default());
    let children = at_least_two(clusters(&ids, &assign, BRANCH));
    drop(ids);
    let shares = shares(&children, leaves);
    children
        .into_par_iter()
        .zip(shares)
        .enumerate()
        .flat_map(|(i, (child, leaves))| {
            split_rows(rows, child, leaves, splitmix64(seed ^ i as u64))
        })
        .collect()
}

/// The last split: `leaves` leaves of at most the average size, rounded up. The pairs of a point
/// and a center are taken by distance, the closest first, while the center has room.
fn capped(rows: &ByteRows, ids: &[u32], leaves: usize, seed: u64) -> Vec<Vec<u32>> {
    let cap = ids.len().div_ceil(leaves);
    let (mut centers, _) = kmeans(rows, ids, leaves, ROUNDS, seed, &mut Work::default());
    centers.clear_penalty();
    let count = centers.count();
    let mut scores = vec![0f32; ids.len() * count];
    dots(rows, Rows::Of(ids), &centers.bytes, Rows::All, &mut scores);
    let mut pairs: Vec<(f32, u32, u32)> = Vec::with_capacity(scores.len());
    for (slot, scores) in scores.chunks_exact(count).enumerate() {
        for (center, (score, bias)) in scores.iter().zip(&centers.bias).enumerate() {
            pairs.push((bias - 2.0 * score, slot as u32, center as u32));
        }
    }
    pairs.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
    let mut assign = vec![u32::MAX; ids.len()];
    let mut sizes = vec![0usize; count];
    let mut left = ids.len();
    for (_, slot, center) in pairs {
        if assign[slot as usize] == u32::MAX && sizes[center as usize] < cap {
            sizes[center as usize] += 1;
            assign[slot as usize] = center;
            left -= 1;
            if left == 0 {
                break;
            }
        }
    }
    let mut out = clusters(ids, &assign, count);
    // Fewer clusters with points than asked for: halve the largest until the count holds
    while out.len() < leaves {
        let Some(largest) = (0..out.len()).max_by_key(|&c| out[c].len()) else {
            break;
        };
        let half = out[largest].len() / 2;
        let rest = out[largest].split_off(half);
        out.insert(largest + 1, rest);
    }
    out
}

/// The leaves of every child: in proportion to its size, at least one, at most its points,
/// `leaves` in all (largest remainders first).
fn shares(children: &[Vec<u32>], leaves: usize) -> Vec<usize> {
    let sizes: Vec<usize> = children.iter().map(Vec::len).collect();
    let total = sizes.iter().sum::<usize>() as f64;
    let ideal = |c: usize| sizes[c] as f64 / total * leaves as f64;
    let mut share: Vec<usize> = sizes
        .iter()
        .enumerate()
        .map(|(c, &size)| (ideal(c).floor() as usize).clamp(1, size))
        .collect();
    let mut order: Vec<usize> = (0..sizes.len()).collect();
    order.sort_by(|&a, &b| (ideal(b) - share[b] as f64).total_cmp(&(ideal(a) - share[a] as f64)));
    let mut sum: usize = share.iter().sum();
    let mut most_wanting = order.iter().cycle();
    while sum < leaves {
        let Some(&c) = most_wanting.next() else { break };
        if share[c] < sizes[c] {
            share[c] += 1;
            sum += 1;
        }
    }
    let mut least_wanting = order.iter().rev().cycle();
    while sum > leaves {
        let Some(&c) = least_wanting.next() else {
            break;
        };
        if share[c] > 1 {
            share[c] -= 1;
            sum -= 1;
        }
    }
    share
}

/// The rows of every cluster that has any.
fn clusters(rows: &[u32], assign: &[u32], count: usize) -> Vec<Vec<u32>> {
    let mut out: Vec<Vec<u32>> = vec![Vec::new(); count];
    for (&row, &cluster) in rows.iter().zip(assign) {
        out[cluster as usize].push(row);
    }
    out.retain(|cluster| !cluster.is_empty());
    out
}

/// A split that found one cluster is a cut in the middle.
fn at_least_two(mut children: Vec<Vec<u32>>) -> Vec<Vec<u32>> {
    if children.len() < 2 {
        let mut all = children.pop().unwrap_or_default();
        let rest = all.split_off(all.len() / 2);
        children = vec![all, rest];
    }
    children
}

#[cfg(test)]
mod tests {
    use super::super::super::points::Matrix;
    use super::super::tests::blobs;
    use super::*;

    #[test]
    fn leaves_hold_every_point_once() {
        let dim = 16;
        // Many equal points: k-means finds fewer clusters than asked for
        let equal = vec![0.5f32; 700 * dim];
        let spread = blobs(dim, 5000, 7, 3.0, 8);
        for (rows, leaves) in [(&equal, 50), (&spread, 1), (&spread, 20), (&spread, 300)] {
            let points = Matrix { dim, rows };
            let found = partition(&points, leaves, 3);
            assert_eq!(found.len(), leaves);
            assert!(found.iter().all(|leaf| !leaf.is_empty()));
            let mut all: Vec<u32> = found.into_iter().flatten().collect();
            all.sort_unstable();
            assert!(all.into_iter().eq(0..points.count() as u32));
        }
    }

    #[test]
    fn shares_add_up() {
        for (sizes, leaves) in [
            (vec![1usize, 1, 1000], 40),
            (vec![10, 10, 10], 3),
            (vec![500, 3, 3, 3], 509),
        ] {
            let children: Vec<Vec<u32>> = sizes.iter().map(|&size| vec![0; size]).collect();
            let shares = shares(&children, leaves);
            assert_eq!(shares.iter().sum::<usize>(), leaves);
            assert!(
                shares
                    .iter()
                    .zip(&sizes)
                    .all(|(s, size)| (1..=*size).contains(s))
            );
        }
    }
}
