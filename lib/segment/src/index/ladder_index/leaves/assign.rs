use rayon::prelude::*;

use super::super::byte_rows::ByteRows;
use super::super::points::Points;
use super::BATCH;
use super::center_groups::{CenterGroups, ProbeWork};

/// The nearest center of every point, among those of its `probes` nearest groups. `lists` holds
/// every point once, neighbors one after the other.
pub fn assign(
    points: &impl Points,
    lists: &[Vec<u32>],
    centers: &[f32],
    probes: usize,
) -> Vec<u32> {
    let dim = points.dim();
    let groups = CenterGroups::new(centers, dim);
    let ids: Vec<u32> = lists.iter().flatten().copied().collect();
    let found: Vec<Vec<u32>> = ids
        .par_chunks(BATCH)
        .map_init(
            || (vec![0f32; dim], ByteRows::new(dim), ProbeWork::default()),
            |(v, rows, work), ids| {
                rows.load(points, ids, v);
                let mut best = vec![(f32::INFINITY, 0u32); ids.len()];
                groups.probe(rows, probes, work, |tile, ids, costs| {
                    for (&p, costs) in tile.iter().zip(costs) {
                        let best = &mut best[p as usize];
                        for (&cost, &id) in costs.iter().zip(ids) {
                            if (cost, id) < *best {
                                *best = (cost, id);
                            }
                        }
                    }
                });
                best.into_iter().map(|(_, center)| center).collect()
            },
        )
        .collect();
    let mut out = vec![0u32; points.count()];
    for (&id, &center) in ids.iter().zip(found.iter().flatten()) {
        out[id as usize] = center;
    }
    out
}
