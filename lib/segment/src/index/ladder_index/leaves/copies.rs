use rayon::prelude::*;

use super::super::byte_rows::{ByteRows, Rows, argmin, dots};
use super::super::points::Points;
use super::BATCH;
use super::center_groups::{CenterGroups, ProbeWork};
use super::smallest::Smallest;

/// The most SOAR copies of one point.
const MAX_COPIES: usize = 2;
/// Nearest other centers a copy chooses from.
const CANDIDATES: usize = 48;
/// A point whose squared distance to the center of its leaf is at most this part of its squared length
/// gets no copies. Many equal points fill leaves with the same center: all their copies would go to one
/// of these, and none of them would lead a query to a point it does not find without.
const AT_CENTER: f32 = 1e-4;

/// A copy a point could get.
#[derive(Clone, Copy)]
struct Copy {
    /// The loss over `|r|^2`.
    ratio: f32,
    point: u32,
    /// Which of the copies of the point it is.
    which: u8,
    leaf: u32,
}

/// SOAR copies: `(point, leaf)`, ascending, `per_point` of them per point on average and up to
/// [`MAX_COPIES`] of one point.
///
/// The first copy of a point goes to the leaf with the smallest `|r'|^2 + (r . r')^2 / |r|^2` among
/// the [`CANDIDATES`] nearest ones, `r` and `r'` the residuals of the point to its own center and
/// to that one; a further copy adds the same term for every copy already placed. The copies of all
/// points are ranked together by loss over `|r|^2`, and the best are kept.
///
/// `lists` holds the points of every leaf, `centers` their means (`leaves x dim`), `probes` is the
/// number of groups of centers a point looks for its nearest ones in.
pub fn soar_copies(
    points: &impl Points,
    lists: &[Vec<u32>],
    centers: &[f32],
    per_point: f64,
    probes: usize,
) -> Vec<(u32, u32)> {
    let dim = points.dim();
    let groups = CenterGroups::new(centers, dim);
    let (ids, leaf_of): (Vec<u32>, Vec<u32>) = (0u32..)
        .zip(lists)
        .flat_map(|(leaf, ids)| ids.iter().map(move |&id| (id, leaf)))
        .unzip();
    let found: Vec<Vec<Copy>> = ids
        .par_chunks(BATCH)
        .zip(leaf_of.par_chunks(BATCH))
        .map_init(
            || CopyWork::new(dim),
            |work, (ids, own)| work.copies(points, &groups, ids, own, probes),
        )
        .collect();
    let mut all: Vec<Copy> = found.into_iter().flatten().collect();
    let keep = ((per_point * points.count() as f64).round() as usize).min(all.len());
    if keep > 0 && keep < all.len() {
        all.select_nth_unstable_by(keep - 1, |a, b| {
            a.ratio
                .total_cmp(&b.ratio)
                .then(a.point.cmp(&b.point))
                .then(a.which.cmp(&b.which))
        });
    }
    all.truncate(keep);
    let mut copies: Vec<(u32, u32)> = all.par_iter().map(|copy| (copy.point, copy.leaf)).collect();
    copies.par_sort_unstable();
    copies
}

/// Buffers of one thread.
struct CopyWork {
    vector: Vec<f32>,
    rows: ByteRows,
    probe: ProbeWork,
    near: Smallest,
    /// Per candidate leaf of a point: the leaf, `x . c`, and the loss of a copy there.
    leaf: Vec<u32>,
    score: Vec<f32>,
    loss: Vec<f32>,
}

impl CopyWork {
    fn new(dim: usize) -> Self {
        Self {
            vector: vec![0f32; dim],
            rows: ByteRows::new(dim),
            probe: ProbeWork::default(),
            near: Smallest::default(),
            leaf: Vec::new(),
            score: Vec::new(),
            loss: Vec::new(),
        }
    }

    /// Up to [`MAX_COPIES`] of every point of `ids`; `own` holds their leaves.
    fn copies(
        &mut self,
        points: &impl Points,
        groups: &CenterGroups,
        ids: &[u32],
        own: &[u32],
        probes: usize,
    ) -> Vec<Copy> {
        let Self {
            vector,
            rows,
            probe,
            near,
            leaf,
            score,
            loss,
        } = self;
        let CenterGroups { centers, norms, .. } = groups;
        rows.load(points, ids, vector);
        near.reset(ids.len(), CANDIDATES + 1);
        groups.probe(rows, probes, probe, |tile, ids, costs| {
            for (&p, costs) in tile.iter().zip(costs) {
                near.offer(p as usize, costs, ids);
            }
        });
        let mut out = Vec::with_capacity(ids.len() * MAX_COPIES);
        let mut products = [0f32; CANDIDATES + 1];
        for (i, (&point, &own)) in ids.iter().zip(own).enumerate() {
            let norm = rows.norm(i);
            leaf.clear();
            score.clear();
            loss.clear();
            for &(cost, center) in near.finish(i).iter().filter(|kept| kept.1 != own) {
                leaf.push(center);
                score.push((norms[center as usize] - cost) / 2.0);
                loss.push(norm + cost);
            }
            let products = &mut products[..leaf.len()];
            // `|x - c|^2`, kept off zero: a point can be the center of its leaf
            let distance = |score: f32, center: u32| {
                let squared = norm - 2.0 * score + norms[center as usize];
                squared.max(1e-6 * norm).max(f32::MIN_POSITIVE)
            };
            let mut own_score = [0f32];
            let own = [own];
            dots(
                rows,
                Rows::Of(&[i as u32]),
                centers,
                Rows::Of(&own),
                &mut own_score,
            );
            let own_distance = distance(own_score[0], own[0]);
            if own_distance <= (AT_CENTER * norm).max(f32::MIN_POSITIVE) {
                continue;
            }
            dots(centers, Rows::Of(&own), centers, Rows::Of(leaf), products);
            add_overlap(loss, score, products, norm - own_score[0], own_distance);
            for which in 0..MAX_COPIES.min(leaf.len()) {
                let (best, lowest) = argmin(loss);
                let ratio = lowest / own_distance;
                if !ratio.is_finite() {
                    break;
                }
                out.push(Copy {
                    ratio,
                    point,
                    which: which as u8,
                    leaf: leaf[best],
                });
                if which + 1 == MAX_COPIES {
                    break;
                }
                let taken = [leaf[best]];
                dots(centers, Rows::Of(&taken), centers, Rows::Of(leaf), products);
                add_overlap(
                    loss,
                    score,
                    products,
                    norm - score[best],
                    distance(score[best], taken[0]),
                );
                loss[best] = f32::INFINITY;
            }
        }
        out
    }
}

/// The loss of a copy in every candidate leaf `j` grows by `(r_b . r_j)^2 / |r_b|^2`, `r_b` the
/// residual of the point to a center it already has and `r_j` the one to the center of the
/// candidate. From scores alone: `r_b . r_j = |x|^2 - s_b - s_j + c_b . c_j`; `rest` is `|x|^2 -
/// s_b`, `products` holds the last term, `distance` is `|r_b|^2`.
fn add_overlap(loss: &mut [f32], score: &[f32], products: &[f32], rest: f32, distance: f32) {
    let inverse = 1.0 / distance;
    for ((loss, score), product) in loss.iter_mut().zip(score).zip(products) {
        let cross = rest - score + product;
        *loss += cross * cross * inverse;
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::pca::dot;
    use super::super::super::points::Matrix;
    use super::super::super::rng::Rng;
    use super::super::tests::blobs;
    use super::super::{means, members};
    use super::*;

    #[test]
    fn losses_from_scores_are_the_losses_of_the_residuals() {
        let dim = 64;
        let mut rng = Rng::new(8);
        let mut row = || -> Vec<f32> { (0..dim).map(|_| rng.unit() as f32 - 0.5).collect() };
        let x = row();
        let centers: Vec<Vec<f32>> = (0..5).map(|_| row()).collect();
        let score: Vec<f32> = centers.iter().map(|c| dot(&x, c)).collect();
        let products: Vec<f32> = centers.iter().map(|c| dot(&centers[0], c)).collect();
        let residual: Vec<Vec<f32>> = centers
            .iter()
            .map(|c| x.iter().zip(c).map(|(a, b)| a - b).collect())
            .collect();
        let distance = dot(&residual[0], &residual[0]);
        let mut loss: Vec<f32> = residual.iter().map(|r| dot(r, r)).collect();
        add_overlap(
            &mut loss,
            &score,
            &products,
            dot(&x, &x) - score[0],
            distance,
        );
        for (loss, r) in loss.iter().zip(&residual).skip(1) {
            let want = dot(r, r) + dot(&residual[0], r).powi(2) / distance;
            assert!((loss - want).abs() < 1e-3 * want, "{loss} for {want}");
        }
    }

    #[test]
    fn copies_go_to_other_leaves() {
        let (dim, count, leaves) = (16usize, 2000usize, 40usize);
        for length in [1.0, 300.0] {
            let rows = blobs(dim, count, leaves, length, 12);
            let points = Matrix { dim, rows: &rows };
            let own: Vec<u32> = (0..count).map(|i| (i % leaves) as u32).collect();
            let lists = members(&own, leaves);
            let centers = means(&points, &lists);
            for per_point in [0.0, 0.5, 1.5, 2.0] {
                let copies = soar_copies(&points, &lists, &centers, per_point, 32);
                assert_eq!(copies.len(), (per_point * count as f64).round() as usize);
                assert!(copies.is_sorted_by(|a, b| a < b), "a pair twice");
                assert!(copies.iter().all(|&(point, leaf)| {
                    (leaf as usize) < leaves && leaf != own[point as usize]
                }));
            }
        }
        // A single leaf has no room for copies
        let rows = blobs(dim, 50, 1, 1.0, 13);
        let points = Matrix { dim, rows: &rows };
        let lists = vec![(0..50).collect()];
        let centers = means(&points, &lists);
        assert!(soar_copies(&points, &lists, &centers, 1.5, 32).is_empty());
    }
}
