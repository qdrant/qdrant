use rayon::prelude::*;

use super::super::byte_rows::{ByteRows, Rows, dots};
use super::super::pca::dot;
use super::super::points::Points;
use super::super::rng::{Rng, gaussian, splitmix64};
use super::members;

/// Power iterations for a top principal direction.
const ORDER_STEPS: usize = 20;
const SPLIT_STEPS: usize = 30;

/// Fills every empty cluster with half of the largest cluster of that moment, cut at the median of
/// the projections on its top principal direction; returns the number of splits.
pub fn split_empty(points: &impl Points, assign: &mut [u32], clusters: usize, seed: u64) -> usize {
    let mut lists = members(assign, clusters);
    let empty: Vec<usize> = (0..clusters).filter(|&c| lists[c].is_empty()).collect();
    let mut rng = Rng::new(seed ^ 3);
    for &target in &empty {
        let Some(donor) = (0..clusters).max_by_key(|&c| lists[c].len()) else {
            break;
        };
        let ids = std::mem::take(&mut lists[donor]);
        assert!(
            ids.len() >= 2,
            "cannot split a cluster of {} points",
            ids.len()
        );
        let rows: Vec<u32> = (0..ids.len() as u32).collect();
        let bytes = ByteRows::load_par(points, &ids);
        let along = top_projections(&bytes, &rows, SPLIT_STEPS, &mut rng);
        let mut sorted = along.clone();
        sorted.sort_by(f32::total_cmp);
        let median = sorted[(sorted.len() - 1) / 2];
        let (mut moved, mut stay): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        for (&id, &along) in ids.iter().zip(&along) {
            if along > median {
                moved.push(id);
            } else {
                stay.push(id);
            }
        }
        if moved.is_empty() {
            // All projections equal: move the second half
            moved = stay.split_off(stay.len() / 2);
        }
        for &id in &moved {
            assign[id as usize] = target as u32;
        }
        lists[donor] = stay;
        lists[target] = moved;
    }
    empty.len()
}

/// The order of the clusters in the files: recursive bisection of their centers along the top
/// principal direction. Returns the clusters in file order.
pub fn bisect_order(centers: &[f32], dim: usize, seed: u64) -> Vec<u32> {
    let clusters = (centers.len() / dim) as u32;
    bisect((0..clusters).collect(), &ByteRows::of(centers, dim), seed)
}

fn bisect(ids: Vec<u32>, centers: &ByteRows, seed: u64) -> Vec<u32> {
    /// Smaller halves are not worth another thread.
    const PARALLEL: usize = 64;
    if ids.len() <= 2 {
        return ids;
    }
    let along = top_projections(centers, &ids, ORDER_STEPS, &mut Rng::new(seed));
    let mut keyed: Vec<(f32, u32)> = along.into_iter().zip(ids).collect();
    keyed.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut low: Vec<u32> = keyed.into_iter().map(|(_, id)| id).collect();
    let high = low.split_off(low.len() / 2);
    let (low_seed, high_seed) = (splitmix64(seed ^ 1), splitmix64(seed ^ 2));
    let (mut order, rest) = if low.len() > PARALLEL {
        rayon::join(
            || bisect(low, centers, low_seed),
            || bisect(high, centers, high_seed),
        )
    } else {
        (
            bisect(low, centers, low_seed),
            bisect(high, centers, high_seed),
        )
    };
    order.extend(rest);
    order
}

/// The projections of the rows `ids` of `rows` on their top principal direction, less that of
/// their mean, by power iteration. The rows are read in fixed tasks whose sums are added in order,
/// so the result does not depend on the threads.
fn top_projections(rows: &ByteRows, ids: &[u32], steps: usize, rng: &mut Rng) -> Vec<f32> {
    const TASK: usize = 2048;
    let dim = rows.dim();
    // The sum of `weight(i) x row i`
    let weighted = |weights: Option<&[f32]>| -> Vec<f32> {
        let parts: Vec<Vec<f32>> = ids
            .par_chunks(TASK)
            .enumerate()
            .map(|(task, ids)| {
                let mut acc = vec![0f32; dim];
                for (i, &id) in ids.iter().enumerate() {
                    let weight = weights.map_or(1.0, |w| w[task * TASK + i]);
                    rows.add_weighted(id as usize, weight, &mut acc);
                }
                acc
            })
            .collect();
        let mut sum = vec![0f32; dim];
        for part in &parts {
            sum.iter_mut().zip(part).for_each(|(s, p)| *s += p);
        }
        sum
    };
    let mut mean = weighted(None);
    mean.iter_mut().for_each(|m| *m /= ids.len() as f32);
    let mut along = vec![0f32; ids.len()];
    let mut direction: Vec<f32> = (0..dim).map(|_| gaussian(rng) as f32).collect();
    for step in 0..=steps {
        let bytes = ByteRows::of(&direction, dim);
        let shift = dot(&direction, &mean);
        along
            .par_chunks_mut(TASK)
            .zip(ids.par_chunks(TASK))
            .for_each(|(along, ids)| {
                dots(rows, Rows::Of(ids), &bytes, Rows::All, along);
                along.iter_mut().for_each(|x| *x -= shift);
            });
        if step == steps {
            break;
        }
        // The sum over the centered rows
        let total: f32 = along.iter().sum();
        direction = weighted(Some(&along));
        direction
            .iter_mut()
            .zip(&mean)
            .for_each(|(d, m)| *d -= total * m);
        let length = dot(&direction, &direction).sqrt();
        if length > 0.0 && length.is_finite() {
            direction.iter_mut().for_each(|d| *d /= length);
        }
    }
    along
}

#[cfg(test)]
mod tests {
    use super::super::super::points::Matrix;
    use super::super::tests::blobs;
    use super::*;

    #[test]
    fn split_empty_fills_every_cluster() {
        let (dim, count, clusters) = (8usize, 600usize, 10usize);
        let rows = blobs(dim, count, 3, 1.0, 6);
        let points = Matrix { dim, rows: &rows };
        // Only three clusters have points
        let mut assign: Vec<u32> = (0..count as u32).map(|i| (i % 3) * 4).collect();
        let before = assign.clone();
        let splits = split_empty(&points, &mut assign, clusters, 9);
        assert_eq!(splits, clusters - 3);
        let lists = members(&assign, clusters);
        assert!(lists.iter().all(|ids| !ids.is_empty()));
        assert_eq!(lists.iter().map(Vec::len).sum::<usize>(), count);
        // A point leaves its cluster only for one that was empty
        assert!(
            assign
                .iter()
                .zip(&before)
                .all(|(a, b)| a == b || !before.contains(a))
        );
        assert_eq!(split_empty(&points, &mut assign, clusters, 9), 0);
    }

    #[test]
    fn bisect_order_is_a_permutation() {
        let (dim, clusters) = (12usize, 700usize);
        let centers = blobs(dim, clusters, 9, 1.0, 8);
        let order = bisect_order(&centers, dim, 5);
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert!(sorted.into_iter().eq(0..clusters as u32));
        assert_eq!(order, bisect_order(&centers, dim, 5));
        // The two sides of the first cut are apart along some direction: neighbors in the order
        // are closer than centers far from each other in it
        let near = |step: usize| -> f32 {
            let score = |a: u32, b: u32| {
                let row = |c: u32| &centers[c as usize * dim..(c as usize + 1) * dim];
                dot(row(a), row(b))
            };
            order
                .iter()
                .zip(&order[step..])
                .map(|(&a, &b)| score(a, b))
                .sum::<f32>()
                / (order.len() - step) as f32
        };
        assert!(near(1) > near(clusters / 2) + 0.1);
    }
}
