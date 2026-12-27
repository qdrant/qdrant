use std::sync::atomic::AtomicBool;

use rayon::prelude::*;

use super::super::byte_rows::{ByteRows, Rows, dots};
use super::super::leaves::kmeans::{Rounds, Work, kmeans};
use super::super::pca::{dot, sample_ids};
use super::super::points::Points;
use super::super::router::Router;
use super::super::tree::Tree;
use super::codes::{CellCodes, cell_dirs};
use super::strays::{Parted, part};
use super::table::Cells;
use super::{GROUPS, Spread, group_of};
use crate::common::operation_error::{OperationResult, check_process_stopped};

const ROUNDS: Rounds = Rounds {
    iterations: 8,
    balance: 0.0,
};
/// Points of the base that stand in for queries when the spread of the scores is measured.
const QUERIES: usize = 100;
/// Records a group of scores needs for a factor of its own.
const GROUP_RECORDS: f64 = 300.0;
/// Leaves divided by one task: a buffer per task, not per leaf.
const TASK: usize = 64;

/// What the leaves are divided by.
pub struct Divided<'a> {
    /// Leaf centers, `leaves x dim`, and their codes.
    pub centers: &'a [f32],
    pub router: &'a Router,
    /// The mean of the base.
    pub mean: &'a [f32],
    /// At least the coded principal directions, `rows x dim`, and how many are coded.
    pub dirs: &'a [f32],
    pub coded: usize,
    pub tree: &'a Tree,
    /// Records of a cell on average.
    pub cell_records: usize,
}

/// The queries the spread is measured on.
struct Queries {
    /// The point every query is, and the queries scaled to length one.
    ids: Vec<u32>,
    rows: ByteRows,
    /// Mean and spread of the scores of the leaves, per query.
    leaf_scores: Vec<(f64, f64)>,
}

/// The directions the centers are coded along.
struct Directions {
    rows: ByteRows,
    /// The projections of the mean of the base.
    mean: Vec<f32>,
}

/// The cells of the leaves of a task.
#[derive(Default)]
struct Group {
    /// Per leaf: its cells.
    cells: Vec<u16>,
    /// The points of the leaves, cell by cell.
    points: Vec<u32>,
    /// Per cell: its records.
    counts: Vec<u16>,
    /// Per cell: the projections of its center less those of its leaf.
    centers: Vec<f32>,
    /// Per cell and query: the mean score of the records and the summed squared deviations.
    means: Vec<f32>,
    deviations: Vec<f32>,
    /// Per cell: the scores measured.
    scored: Vec<f64>,
}

/// Buffers of one thread.
struct Scratch {
    vector: Vec<f32>,
    rows: ByteRows,
    work: Work,
}

/// Divides every leaf of `records` (the points of its records, copies included) into cells, puts
/// the records in the order of the cells and returns the table of the cells.
pub fn divide(
    points: &impl Points,
    records: &mut [Vec<u32>],
    by: &Divided<'_>,
    seed: u64,
    stopped: &AtomicBool,
) -> OperationResult<Cells> {
    let dim = points.dim();
    let dirs = cell_dirs(by.coded);
    let queries = Queries::sample(points, records, by, seed);
    let directions = Directions {
        rows: ByteRows::of(&by.dirs[..dirs * dim], dim),
        mean: by
            .dirs
            .chunks_exact(dim)
            .take(dirs)
            .map(|direction| dot(direction, by.mean))
            .collect(),
    };
    let groups: Vec<Group> = records
        .par_chunks(TASK)
        .enumerate()
        .map_init(
            || Scratch {
                vector: vec![0f32; dim],
                rows: ByteRows::new(dim),
                work: Work::default(),
            },
            |scratch, (task, leaves)| -> OperationResult<Group> {
                check_process_stopped(stopped)?;
                let mut out = Group::default();
                for (i, leaf) in leaves.iter().enumerate() {
                    let leaf_index = task * TASK + i;
                    let cells = divide_leaf(
                        points,
                        leaf,
                        by.cell_records,
                        seed ^ ((leaf_index as u64) << 8),
                        scratch,
                        &mut out,
                    );
                    let centers = cells.centers(dim);
                    project_centers(&centers, &directions, by.router, leaf_index, &mut out);
                    measure(&queries, leaf, &cells, &scratch.rows, &mut out);
                }
                Ok(out)
            },
        )
        .collect::<OperationResult<_>>()?;

    let spread = spread(&groups, &queries);
    let mut leaves = records.iter_mut();
    for group in &groups {
        let mut points = group.points.as_slice();
        for leaf in leaves.by_ref().take(group.cells.len()) {
            let (own, rest) = points.split_at(leaf.len());
            leaf.copy_from_slice(own);
            points = rest;
        }
    }
    let cells: Vec<u16> = groups
        .iter()
        .flat_map(|g| g.cells.iter().copied())
        .collect();
    let counts: Vec<u16> = groups
        .iter()
        .flat_map(|g| g.counts.iter().copied())
        .collect();
    let mut centers = Vec::with_capacity(counts.len() * dirs);
    for group in groups {
        centers.extend_from_slice(&group.centers);
    }
    let codes = CellCodes::build(&centers, &counts, dirs, by.tree);
    Ok(Cells::new(&cells, counts, codes, spread))
}

impl Queries {
    fn sample(points: &impl Points, records: &[Vec<u32>], by: &Divided<'_>, seed: u64) -> Self {
        let dim = points.dim();
        let ids = sample_ids(points.count(), QUERIES, seed ^ 0xCA11);
        let mut rows = ByteRows::new(dim);
        let mut vector = vec![0f32; dim];
        for &id in &ids {
            points.read(id as usize, &mut vector);
            let length = dot(&vector, &vector).sqrt();
            if length > 0.0 && length.is_finite() {
                vector.iter_mut().for_each(|x| *x /= length);
            }
            rows.push(&vector);
        }
        let leaves = by.centers.len() / dim;
        let mut scores = vec![0f32; ids.len() * leaves];
        dots(
            &rows,
            Rows::All,
            &ByteRows::of(by.centers, dim),
            Rows::All,
            &mut scores,
        );
        let weights: Vec<f64> = records.iter().map(|leaf| leaf.len() as f64).collect();
        let leaf_scores = scores
            .chunks_exact(leaves)
            .map(|scores| mean_and_spread(scores.iter().copied().zip(weights.iter().copied())))
            .collect();
        Self {
            ids,
            rows,
            leaf_scores,
        }
    }
}

/// Mean and standard deviation of weighted values.
pub(super) fn mean_and_spread(values: impl Iterator<Item = (f32, f64)> + Clone) -> (f64, f64) {
    let (sum, total) = values.clone().fold((0f64, 0f64), |(sum, total), (x, w)| {
        (sum + f64::from(x) * w, total + w)
    });
    let mean = sum / total.max(1.0);
    let squares: f64 = values.map(|(x, w)| w * (f64::from(x) - mean).powi(2)).sum();
    (mean, (squares / total.max(1.0)).sqrt().max(1e-12))
}

/// The cells of one leaf.
struct LeafCells {
    /// The cell of every record, in the order the leaf holds them.
    cell_of: Vec<u32>,
    counts: Vec<u32>,
    /// Sums of the records of every cell, `cells x dim`.
    sums: Vec<f32>,
}

impl LeafCells {
    fn centers(&self, dim: usize) -> Vec<f32> {
        let mut centers = self.sums.clone();
        for (center, &count) in centers.chunks_exact_mut(dim).zip(&self.counts) {
            center.iter_mut().for_each(|x| *x /= count as f32);
        }
        centers
    }
}

/// k-means of the records of a leaf, its strays apart, the cells in the order of [`axis_order`].
/// Adds the records by cell and their counts to `out`, and leaves the rows of the leaf in
/// `scratch`.
fn divide_leaf(
    points: &impl Points,
    leaf: &[u32],
    cell_records: usize,
    seed: u64,
    scratch: &mut Scratch,
    out: &mut Group,
) -> LeafCells {
    let Scratch { vector, rows, work } = scratch;
    let dim = points.dim();
    rows.load(points, leaf, vector);
    let Parted { alike, strays } = part(rows);
    let mut cell_of = vec![0u32; leaf.len()];
    let mut wanted = 0;
    let of_alike = ((alike.len() as f64 / cell_records.max(1) as f64).round() as usize)
        .clamp(1, usize::from(u16::MAX / 2));
    // A stray has a cell of its own, unless there are more of them than cells
    for (rows_of_part, cells) in [
        (&alike, of_alike.min(alike.len())),
        (&strays, of_alike.min(strays.len())),
    ] {
        let mut cell_of_part = vec![0u32; rows_of_part.len()];
        if cells > 1 {
            let (centers, _) = kmeans(rows, rows_of_part, cells, ROUNDS, seed, work);
            centers.assign(rows, Rows::Of(rows_of_part), work, &mut cell_of_part);
        }
        for (&row, cell) in rows_of_part.iter().zip(cell_of_part) {
            cell_of[row as usize] = wanted as u32 + cell;
        }
        wanted += cells;
    }
    let mut counts = vec![0u32; wanted];
    // The table holds the size of a cell as `u16`, and the k-means does not part equal records however
    // many there are: a full cell goes on as another one
    let mut goes_on: Vec<u32> = (0..wanted as u32).collect();
    for cell in &mut cell_of {
        let at = &mut goes_on[*cell as usize];
        if counts[*at as usize] == u32::from(u16::MAX) {
            *at = counts.len() as u32;
            counts.push(0);
        }
        counts[*at as usize] += 1;
        *cell = *at;
    }
    let wanted = counts.len();
    let mut sums = vec![0f32; wanted * dim];
    for (row, &cell) in cell_of.iter().enumerate() {
        let cell = cell as usize;
        rows.add_to(row, &mut sums[cell * dim..(cell + 1) * dim]);
    }
    let order = axis_order(&sums, &counts, dim);
    let mut place = vec![u32::MAX; wanted];
    for (at, &cell) in order.iter().enumerate() {
        place[cell] = at as u32;
    }
    cell_of
        .iter_mut()
        .for_each(|cell| *cell = place[*cell as usize]);
    let cells = LeafCells {
        counts: order.iter().map(|&cell| counts[cell]).collect(),
        sums: order
            .iter()
            .flat_map(|&cell| sums[cell * dim..(cell + 1) * dim].iter().copied())
            .collect(),
        cell_of,
    };
    let mut by_cell: Vec<(u32, u32)> = cells
        .cell_of
        .iter()
        .copied()
        .zip(leaf.iter().copied())
        .collect();
    by_cell.sort_by_key(|&(cell, _)| cell);
    out.points.extend(by_cell.iter().map(|&(_, point)| point));
    out.cells.push(cells.counts.len() as u16);
    out.counts
        .extend(cells.counts.iter().map(|&count| count as u16));
    cells
}

/// The cells that have records, by the projections of their centers on the first principal
/// direction of the centers (weighted by their records): neighbors in this order are close, so a
/// range of cells is a compact part of the leaf.
fn axis_order(sums: &[f32], counts: &[u32], dim: usize) -> Vec<usize> {
    const STEPS: usize = 20;
    let cells: Vec<usize> = (0..counts.len()).filter(|&c| counts[c] > 0).collect();
    let k = cells.len();
    let total: u32 = counts.iter().sum();
    let mut mean = vec![0f32; dim];
    for sum in sums.chunks_exact(dim) {
        mean.iter_mut().zip(sum).for_each(|(m, x)| *m += x);
    }
    mean.iter_mut().for_each(|m| *m /= total.max(1) as f32);
    let rows: Vec<f32> = cells
        .iter()
        .flat_map(|&c| {
            let inverse = 1.0 / counts[c] as f32;
            sums[c * dim..(c + 1) * dim]
                .iter()
                .zip(&mean)
                .map(move |(x, m)| x * inverse - m)
        })
        .collect();
    let row = |i: usize| &rows[i * dim..(i + 1) * dim];
    // The direction is a sum of the centers, so their products with each other are enough
    let mut products = vec![0f32; k * k];
    for i in 0..k {
        for j in 0..=i {
            let product = dot(row(i), row(j));
            products[i * k + j] = product;
            products[j * k + i] = product;
        }
    }
    let project = |weights: &[f32]| -> Vec<f32> {
        products
            .chunks_exact(k.max(1))
            .map(|row| dot(row, weights))
            .collect()
    };
    let longest = (0..k).max_by(|&a, &b| products[a * k + a].total_cmp(&products[b * k + b]));
    let start: Vec<f32> = (0..k)
        .map(|c| f32::from(u8::from(Some(c) == longest)))
        .collect();
    let mut along = project(&start);
    for _ in 0..STEPS {
        let weighted: Vec<f32> = along
            .iter()
            .zip(&cells)
            .map(|(x, &c)| x * counts[c] as f32)
            .collect();
        let next = project(&weighted);
        let length = dot(&weighted, &next).sqrt();
        if !(length > 0.0 && length.is_finite()) {
            break;
        }
        along = next.iter().map(|x| x / length).collect();
    }
    let mut order: Vec<usize> = (0..k).collect();
    order.sort_by(|&a, &b| along[a].total_cmp(&along[b]).then(a.cmp(&b)));
    order.into_iter().map(|i| cells[i]).collect()
}

/// Adds the projections of the cell centers less the mean of the base and the decoded code of their
/// leaf.
fn project_centers(
    centers: &[f32],
    directions: &Directions,
    router: &Router,
    leaf: usize,
    out: &mut Group,
) {
    let Directions { rows, mean } = directions;
    let centers = ByteRows::of(centers, rows.dim());
    let first = out.centers.len();
    out.centers.resize(first + centers.len() * mean.len(), 0.0);
    let projections = &mut out.centers[first..];
    dots(&centers, Rows::All, rows, Rows::All, projections);
    let decoded = router.decode(leaf);
    for row in projections.chunks_exact_mut(mean.len()) {
        row.iter_mut().zip(mean).for_each(|(x, m)| *x -= m);
        row.iter_mut().zip(&decoded).for_each(|(x, d)| *x -= d);
    }
}

/// Adds the scores of the records of a leaf for the queries, cell by cell.
fn measure(queries: &Queries, leaf: &[u32], cells: &LeafCells, rows: &ByteRows, out: &mut Group) {
    let (count, asked) = (cells.counts.len(), queries.ids.len());
    let mut scores = vec![0f32; asked * leaf.len()];
    dots(&queries.rows, Rows::All, rows, Rows::All, &mut scores);
    let first = out.scored.len();
    out.scored.resize(first + count, 0.0);
    out.means.resize((first + count) * asked, f32::NAN);
    out.deviations.resize((first + count) * asked, 0.0);
    let mut sums = vec![[0f64; 3]; count];
    for (q, (&query, scores)) in queries
        .ids
        .iter()
        .zip(scores.chunks_exact(leaf.len().max(1)))
        .enumerate()
    {
        sums.fill([0.0; 3]);
        for ((&point, &cell), &score) in leaf.iter().zip(&cells.cell_of).zip(scores) {
            // A query is not a neighbor of itself
            if point != query {
                let score = f64::from(score);
                let sum = &mut sums[cell as usize];
                sum[0] += 1.0;
                sum[1] += score;
                sum[2] += score * score;
            }
        }
        for (cell, &[n, sum, squares]) in sums.iter().enumerate() {
            if n > 0.0 {
                let at = (first + cell) * asked + q;
                let mean = sum / n;
                out.means[at] = mean as f32;
                out.deviations[at] = (squares - mean * mean * n).max(0.0) as f32;
                out.scored[first + cell] += n;
            }
        }
    }
}

/// The variance of every cell over all queries, and how many times larger it is for the scores of
/// every group.
fn spread(groups: &[Group], queries: &Queries) -> Spread {
    let asked = queries.ids.len();
    let raw: Vec<f32> = groups
        .iter()
        .flat_map(|group| group.deviations.chunks_exact(asked).zip(&group.scored))
        .map(|(deviations, scored)| {
            let sum: f64 = deviations.iter().map(|&d| f64::from(d)).sum();
            (sum / scored.max(1.0)) as f32
        })
        .collect();
    // A cell of one record has no spread of its own: none is below a share of the median
    let mut sorted = raw.clone();
    sorted.sort_by(f32::total_cmp);
    let floor = (0.25 * sorted.get(sorted.len() / 2).copied().unwrap_or(0.0)).max(1e-12);
    let variances: Vec<f32> = raw.iter().map(|v| v + floor).collect();

    let mut sums = [[0f64; 2]; GROUPS];
    let mut variance_of = variances.iter();
    for group in groups {
        let rows = group
            .means
            .chunks_exact(asked)
            .zip(group.deviations.chunks_exact(asked))
            .zip(&group.scored);
        for (((means, deviations), &scored), &variance) in rows.zip(variance_of.by_ref()) {
            let per_query = scored / asked as f64;
            for ((&mean, &deviation), &(middle, width)) in
                means.iter().zip(deviations).zip(&queries.leaf_scores)
            {
                if mean.is_nan() {
                    continue;
                }
                let z = (f64::from(mean) - middle) / width;
                let sum = &mut sums[group_of(z as f32)];
                sum[0] += per_query;
                sum[1] += f64::from(deviation) / f64::from(variance);
            }
        }
    }
    let mut factors = [1f32; GROUPS];
    for g in 0..GROUPS {
        let [scored, relative] = sums[g];
        factors[g] = if scored >= GROUP_RECORDS && relative > 0.0 && relative < f64::from(f32::MAX)
        {
            (relative / scored) as f32
        } else if g > 0 {
            factors[g - 1]
        } else {
            1.0
        };
    }
    Spread { variances, factors }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cells_along_a_line_are_in_order() {
        // Centers on a line in a shuffled order, one cell without records
        let dim = 5;
        let at = [3.0f32, -1.0, 0.0, 7.0, 5.0];
        let counts = [4u32, 2, 0, 1, 3];
        let sums: Vec<f32> = at
            .iter()
            .zip(&counts)
            .flat_map(|(&x, &n)| (0..dim).map(move |d| (x * (d as f32 - 2.0) + 1.0) * n as f32))
            .collect();
        let order = axis_order(&sums, &counts, dim);
        assert!(order == [1, 0, 4, 3] || order == [3, 4, 0, 1], "{order:?}");
    }
}
