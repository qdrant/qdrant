use rayon::prelude::*;

use super::super::byte_rows::{BLOCK, ByteRows, Rows, Scores, blocks, costs};
use super::super::pca::dot;
use super::kmeans::{Rounds, Work, kmeans};
use super::smallest::Smallest;

/// Groups of the centers, times the square root of their number. More and smaller groups follow a
/// point closer: at 10M points 4 with 24 probes find as many nearest centers as 1 with 16, for
/// 2,600 scores per point and not 4,400.
const GROUPS: f64 = 4.0;
/// Points scored against a group at a time. They are read once per block of centers, so they have
/// to stay in L2, which two threads share: 128 KB at 1,024 dimensions.
const TILE: usize = 128;

/// The centers of the leaves in groups by a k-means of their own.
///
/// A point is scored against the centers of its nearest groups only. The points of neighboring
/// leaves come together: they share most of their groups, so the points that want a group are
/// scored against it in one go. A center is then read from memory once for all of them, while a
/// graph search per point reads every center it looks at from memory again.
///
/// The groups are chosen per point, not per leaf: the centers near the center of a leaf are not
/// the ones near its outlying points.
pub struct CenterGroups {
    pub centers: ByteRows,
    /// `|c|^2` of the centers.
    pub norms: Vec<f32>,
    /// The centers of the groups and their `|c|^2`.
    hubs: ByteRows,
    hub_norms: Vec<f32>,
    /// The centers of every group.
    groups: Vec<Vec<u32>>,
}

/// Buffers of [`CenterGroups::probe`].
#[derive(Default)]
pub struct ProbeWork {
    /// Per point its nearest groups.
    hubs: Smallest,
    /// Per group the points that want it.
    wanted: Vec<Vec<u32>>,
    scores: Vec<Scores>,
    costs: Vec<Scores>,
}

impl CenterGroups {
    /// Groups the rows of `centers`.
    pub fn new(centers: &[f32], dim: usize) -> Self {
        const ROUNDS: Rounds = Rounds {
            iterations: 8,
            balance: 0.25,
        };
        const TASK: usize = 1024;
        const SEED: u64 = 0x6B0;
        let bytes = ByteRows::of(centers, dim);
        let n = bytes.len();
        let norms = centers.par_chunks_exact(dim).map(|c| dot(c, c)).collect();
        let ids: Vec<u32> = (0..n as u32).collect();
        let count = ((n as f64).sqrt() * GROUPS).round().clamp(1.0, n as f64) as usize;
        let (mut hubs, _) = kmeans(&bytes, &ids, count, ROUNDS, SEED, &mut Work::default());
        hubs.clear_penalty();
        let mut group_of = vec![0u32; n];
        group_of
            .par_chunks_mut(TASK)
            .zip(ids.par_chunks(TASK))
            .for_each_init(Work::default, |work, (out, ids)| {
                hubs.assign(&bytes, Rows::Of(ids), work, out);
            });
        // A group without centers would take a probe from the others
        let mut groups = super::members(&group_of, count);
        let (hub_rows, hub_norms): (Vec<&[f32]>, Vec<f32>) = hubs
            .rows()
            .chunks_exact(dim)
            .zip(&hubs.bias)
            .zip(&groups)
            .filter(|(_, group)| !group.is_empty())
            .map(|((hub, &norm), _)| (hub, norm))
            .unzip();
        groups.retain(|group| !group.is_empty());
        Self {
            centers: bytes,
            norms,
            hubs: ByteRows::of(&hub_rows.concat(), dim),
            hub_norms,
            groups,
        }
    }

    /// Scores the points against the centers of their `probes` nearest groups: `each(points, ids,
    /// costs)` gets, for some of the points, the costs `|c|^2 - 2 x . c` of up to [`BLOCK`]
    /// centers. An infinite cost stands for no center.
    pub fn probe(
        &self,
        points: &ByteRows,
        probes: usize,
        work: &mut ProbeWork,
        mut each: impl FnMut(&[u32], &[u32; BLOCK], &[Scores]),
    ) {
        let ProbeWork {
            hubs,
            wanted,
            scores,
            costs,
        } = work;
        hubs.reset(points.len(), probes.clamp(1, self.groups.len()));
        let all: Vec<u32> = (0..points.len() as u32).collect();
        for tile in all.chunks(TILE) {
            blocks(
                points,
                Rows::Of(tile),
                &self.hubs,
                Rows::All,
                scores,
                |j, count, scores| {
                    let ids: [u32; BLOCK] = std::array::from_fn(|r| (j + r) as u32);
                    costs_of(scores, &self.hub_norms[j..j + count], costs);
                    for (&p, costs) in tile.iter().zip(costs.iter()) {
                        hubs.offer(p as usize, costs, &ids);
                    }
                },
            );
        }
        wanted.resize(self.groups.len(), Vec::new());
        wanted.iter_mut().for_each(Vec::clear);
        for &p in &all {
            for &(_, group) in hubs.finish(p as usize) {
                wanted[group as usize].push(p);
            }
        }
        for (points_of_group, group) in wanted.iter().zip(&self.groups) {
            for tile in points_of_group.chunks(TILE) {
                blocks(
                    points,
                    Rows::Of(tile),
                    &self.centers,
                    Rows::Of(group),
                    scores,
                    |j, count, scores| {
                        let ids: [u32; BLOCK] =
                            std::array::from_fn(|r| group[j + if r < count { r } else { 0 }]);
                        let norms: Scores = ids.map(|c| self.norms[c as usize]);
                        costs_of(scores, &norms[..count], costs);
                        each(tile, &ids, costs);
                    },
                );
            }
        }
    }
}

/// `|c|^2 - 2 x . c` for the centers of a block; infinite past the last one.
fn costs_of(scores: &[Scores], norms: &[f32], out: &mut Vec<Scores>) {
    let mut bias = [f32::INFINITY; BLOCK];
    bias[..norms.len()].copy_from_slice(norms);
    out.clear();
    out.resize(scores.len(), [0.0; BLOCK]);
    costs(scores, &bias, out);
}

#[cfg(test)]
mod tests {
    use super::super::tests::blobs;
    use super::*;

    #[test]
    fn probing_every_group_finds_the_exact_nearest() {
        let (n, dim) = (700, 64);
        let rows = blobs(dim, n, 90, 1.0, 4);
        let groups = CenterGroups::new(&rows, dim);
        assert_eq!(groups.groups.iter().map(Vec::len).sum::<usize>(), n);
        let queries = blobs(dim, 40, 40, 1.0, 5);
        let points = ByteRows::of(&queries, dim);
        let nearest = |probes: usize| -> Vec<Vec<u32>> {
            let mut near = Smallest::default();
            near.reset(points.len(), 5);
            groups.probe(
                &points,
                probes,
                &mut ProbeWork::default(),
                |tile, ids, costs| {
                    for (&p, costs) in tile.iter().zip(costs) {
                        near.offer(p as usize, costs, ids);
                    }
                },
            );
            (0..points.len())
                .map(|p| near.finish(p).iter().map(|kept| kept.1).collect())
                .collect()
        };
        for (p, found) in nearest(usize::MAX).iter().enumerate() {
            let query = &queries[p * dim..(p + 1) * dim];
            let score = |c: &usize| dot(query, &rows[c * dim..(c + 1) * dim]);
            let best = (0..n).max_by(|a, b| score(a).total_cmp(&score(b))).unwrap();
            assert!(found.len() == 5 && found.contains(&(best as u32)), "{p}");
        }
        // Two groups hold about 13 centers, sometimes fewer than asked for
        assert!(nearest(2).iter().all(|found| !found.is_empty()));
    }
}
