//! Payload links for the blocks over the budget, from the main graph.
//!
//! A payload block gets a graph of its own: every point of the block is searched among the
//! points of the block. The cost grows with the sum of the block sizes, so a field has a
//! budget, see [`super::block_budget`], and the blocks over it get no graph. A filter on such
//! a block is searched through the main graph alone, and loses recall.
//!
//! Here those blocks get links from the finished main graph, without a search. The points near
//! a point in the main graph are near it in space, so the points of its blocks among them are
//! good candidates for its links:
//!
//! 1. For every point, the points up to two links away from it in the main graph that share
//!    a block with it are scored. Each becomes a candidate of every block it shares.
//! 2. A block of the point that has few candidates takes more steps, from its nearest
//!    candidates. Only points of such blocks are scored then. See [`FILL_ROUNDS`].
//! 3. The heuristic picks the links of each block from its candidates, like it does in a
//!    block graph, and the picked points link back.
//!
//! The steps of a point are bounded by its neighborhood in the main graph, not by the number
//! or the size of its blocks, so the cost stays near that of the main graph however many
//! blocks a field has.
//!
//! These links are not as good as a block graph: on the same block, a filtered search finds
//! less with them. So only blocks that would get no links at all are linked this way, and the
//! blocks within the budget keep their graphs.
//!
//! The links are kept per point, without duplicates, and capped, see [`MAX_LINKS_FACTOR`]. A
//! build holds them, the points of the blocks of one field, and the table of their
//! memberships, see [`Memberships`].

mod candidates;
mod memberships;

use std::sync::atomic::{AtomicU64, Ordering};

use common::ambient::ThreadPoolExt;
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use log::debug;
use parking_lot::Mutex;
use rayon::prelude::*;

use self::candidates::Candidates;
use self::memberships::Memberships;
use super::block_budget::{block_budget, over_budget_blocks};
use super::local_builder::LocalBuilder;
use super::payload_blocks::{BlockLoader, PayloadBlock, field_payload_blocks};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::entry_points::{EntryPoint, EntryPoints};
use crate::index::hnsw_index::graph_layers::GraphLayersBase;
use crate::index::hnsw_index::hnsw::old_index::OldIndex;
use crate::index::hnsw_index::links_container::LinksContainer;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::types::{PayloadFieldSchema, PayloadKeyType};
use crate::vector_storage::VectorStorageRead as _;

/// Candidates that the heuristic picks the links of one block from. It keeps about a third of
/// them. Larger sets were measured to add links and build time, and no recall.
const CANDIDATES_PER_BLOCK: usize = 24;

/// Rounds of extra steps for the blocks of a point that have fewer than
/// [`CANDIDATES_PER_BLOCK`] candidates after the first two steps. These are its small blocks:
/// few of the points around it are in them. Three rounds leave almost no block short, as
/// measured.
const FILL_ROUNDS: usize = 3;

/// Candidates of a short block that a round steps from: its nearest ones that were not
/// stepped from yet.
const STEPS_PER_ROUND: usize = 4;

/// A point gets at most this many times `payload_m0` links from the blocks of one field.
///
/// A field at its budget holds every point in this many blocks on average, and each of their
/// graphs gives the point up to `payload_m0` links. So a field over the budget adds no more
/// links to a point than a field at the budget may. Without the cap, the links of a point
/// would grow with the number of its blocks.
const MAX_LINKS_FACTOR: usize = 8;

#[derive(Clone, Copy)]
struct LinkParams {
    /// Links of a point in one block, at most.
    block_m0: usize,
    /// Links of a point that a step follows. The main graph links come first, so this keeps
    /// the steps in the main graph.
    main_m0: usize,
    /// Links of a point from the blocks of one field, at most.
    max_links: usize,
}

/// Payload links found by [`find_over_budget_links`], not in the graph yet.
pub(super) struct OverBudgetLinks {
    /// New links of every point on level 0, without duplicates.
    links: Vec<Vec<PointOffsetType>>,
    /// One point per block, for a filtered search to enter the graph at.
    entry_points: Vec<EntryPoint>,
}

/// Find links for the blocks of `fields` that their budget leaves out, from the main graph of
/// `local`. `None` if the budget leaves out no block, or there is no main graph.
///
/// Call after the main graph is built and before any block graph is merged into it. The graph
/// is not changed: [`OverBudgetLinks::merge`] adds the links. Between the two, the block graphs
/// are built and checked for connectivity against a graph that has no links from here.
///
/// The blocks left out are those that [`super::block_budget::retain_within_budget`] removes
/// when the block graphs of the field are built: the same blocks, with the same `old_index`.
pub(super) fn find_over_budget_links<'f>(
    local: &mut LocalBuilder<'_>,
    fields: impl IntoIterator<Item = (&'f PayloadKeyType, &'f PayloadFieldSchema)>,
    loader: BlockLoader<'_>,
    old_index: Option<&OldIndex<'_>>,
    payload_m: HnswM,
) -> OperationResult<Option<OverBudgetLinks>> {
    if !local.ctx.has_main_graph() {
        return Ok(None);
    }
    let total = local.ctx.vector_storage.total_vector_count();
    let budget = block_budget(total, local.ctx.has_main_graph());
    let params = LinkParams {
        block_m0: payload_m.m0,
        main_m0: local.ctx.main_params.hnsw_m.m0,
        max_links: MAX_LINKS_FACTOR * payload_m.m0,
    };

    let mut found: Option<OverBudgetLinks> = None;
    for (field, schema) in fields {
        let blocks = field_payload_blocks(
            field,
            schema,
            loader.payload_index,
            old_index,
            loader.config,
            loader.stopped,
        )?;
        let over_budget = over_budget_blocks(blocks, budget, |cardinality| local.fits(cardinality));
        if over_budget.is_empty() {
            continue;
        }

        let mut blocks = Vec::with_capacity(over_budget.len());
        for block in over_budget {
            if let Some(block) = loader.load(block)? {
                blocks.push(block);
            }
        }
        if blocks.is_empty() {
            continue;
        }
        let entry_points = blocks
            .iter()
            .filter_map(|block| block.points.first())
            .map(|&point_id| EntryPoint { point_id, level: 0 });
        let pending = found.get_or_insert_with(|| OverBudgetLinks {
            links: Vec::new(),
            entry_points: Vec::new(),
        });
        pending.entry_points.extend(entry_points);

        debug!(
            "field {field}: linking {} payload blocks over the budget from the main graph",
            blocks.len(),
        );
        let field_links = link_blocks(local, blocks, params)?;
        pending.add(field_links);
    }
    Ok(found)
}

/// Links between the points of `blocks`, for every point of the segment.
fn link_blocks(
    local: &LocalBuilder<'_>,
    blocks: Vec<PayloadBlock>,
    params: LinkParams,
) -> OperationResult<Vec<Vec<PointOffsetType>>> {
    let LinkParams {
        block_m0,
        main_m0,
        max_links,
    } = params;
    let total = local.ctx.vector_storage.total_vector_count();
    let memberships = Memberships::new(total, &blocks);
    // Only the memberships are needed from here on
    drop(blocks);
    let links: Vec<Mutex<Vec<PointOffsetType>>> =
        (0..total).map(|_| Mutex::new(Vec::new())).collect();

    let graph = &local.graph;
    let not_deleted = local.ctx.not_deleted();
    let vector_storage = local.ctx.vector_storage;
    let quantized_vectors = local.ctx.quantized_vectors;
    let stopped = local.ctx.stopped;
    let counters = Counters::default();

    let link_point = |&point: &PointOffsetType| -> OperationResult<()> {
        check_process_stopped(stopped)?;
        if memberships.of(point).is_empty() {
            return Ok(());
        }
        let mut scorer = FilteredScorer::new_internal(
            point,
            vector_storage,
            quantized_vectors,
            None,
            not_deleted,
        )?;

        let mut visited = graph.get_visited_list_from_pool();
        visited.check_and_update_visited(point);
        // The main graph links of `from` that were not met yet
        let mut step = |from: PointOffsetType, into: &mut Vec<PointOffsetType>| {
            let mut links_seen = 0;
            graph.for_each_link(from, 0, |link| {
                links_seen += 1;
                if links_seen <= main_m0 && !visited.check_and_update_visited(link) {
                    into.push(link);
                }
            });
        };

        // Two steps from the point
        let mut candidates = Candidates::new(&memberships, point);
        let mut met: Vec<PointOffsetType> = Vec::new();
        step(point, &mut met);
        let mut stepped_from = met.clone();
        for &from in &stepped_from {
            step(from, &mut met);
        }
        met.retain(|&other| candidates.shares_block(other));
        candidates.score(&mut scorer, &met)?;
        let mut scored = met.len();

        // More steps for the blocks that are short of candidates
        for _ in 0..FILL_ROUNDS {
            let short = candidates.short_blocks(CANDIDATES_PER_BLOCK);
            if !short.contains(&true) {
                break;
            }
            let nearest = candidates.take_nearest(&short, STEPS_PER_ROUND, &mut stepped_from);
            if nearest.is_empty() {
                // Every candidate of the short blocks was stepped from
                break;
            }
            met.clear();
            for from in nearest {
                step(from, &mut met);
            }
            // Before the score: most of the points met are in no short block
            met.retain(|&other| candidates.shares_wanted_block(other, &short));
            // With nothing met, the next round steps from the candidates that are left
            candidates.score(&mut scorer, &met)?;
            scored += met.len();
        }
        drop(visited);

        let (own, own_dropped) = pick_links(
            candidates.into_nearest(CANDIDATES_PER_BLOCK),
            block_m0,
            max_links,
            |a, b| scorer.score_internal(a, b),
        );
        let back_dropped = store_links(&links, point, &own, max_links);

        counters.add(&Counters {
            points: 1.into(),
            scored: (scored as u64).into(),
            own: (own.len() as u64).into(),
            dropped: ((own_dropped + back_dropped) as u64).into(),
        });
        Ok(())
    };

    let points = &local.points;
    local.pool.get()?.ambient_install(|handoff| {
        points.par_iter().with_max_len(64).try_for_each(|point| {
            let _scope = handoff.enter_guard();
            link_point(point)
        })
    })?;

    counters.log();
    Ok(links.into_iter().map(Mutex::into_inner).collect())
}

/// The links of one point: what the heuristic picks for each of its blocks from the
/// `candidates` of the block, which are sorted, the nearest first. A point picked for several
/// blocks is linked once.
///
/// At most `max_links` in all. The nearest pick of every block comes first, then the second
/// of every block, and so on, so a point with more picks than that keeps links in each of its
/// blocks. Also returns how many picks did not fit.
fn pick_links(
    candidates: Vec<Vec<ScoredPointOffset>>,
    block_m0: usize,
    max_links: usize,
    mut score: impl FnMut(PointOffsetType, PointOffsetType) -> ScoreType,
) -> (Vec<PointOffsetType>, usize) {
    let mut picked = LinksContainer::with_capacity(block_m0);
    let picks: Vec<Vec<PointOffsetType>> = candidates
        .into_iter()
        .map(|block_candidates| {
            picked.fill_from_sorted_with_heuristic(
                block_candidates.into_iter(),
                block_m0,
                &mut score,
            );
            picked.links().to_vec()
        })
        .collect();

    let mut links: Vec<PointOffsetType> = Vec::new();
    let mut dropped = 0;
    let most_picks = picks.iter().map(Vec::len).max().unwrap_or(0);
    for rank in 0..most_picks {
        for &link in picks.iter().filter_map(|block_picks| block_picks.get(rank)) {
            if links.contains(&link) {
                continue;
            }
            if links.len() < max_links {
                links.push(link);
            } else {
                dropped += 1;
            }
        }
    }
    (links, dropped)
}

/// Store the links that `point` picked, `own`, and link each of them back to it. Returns how
/// many links did not fit under `max_links`.
///
/// The links a point picked come before the links back to it, which other points added
/// before, and those give way when the list is full: a point needs its own picks to be left
/// through each of its blocks, while a link back that is dropped still leads to the point from
/// the other side.
fn store_links(
    links: &[Mutex<Vec<PointOffsetType>>],
    point: PointOffsetType,
    own: &[PointOffsetType],
    max_links: usize,
) -> usize {
    let mut dropped = 0;
    // One lock at a time
    {
        let mut point_links = links[point as usize].lock();
        let links_back = std::mem::replace(&mut *point_links, own.to_vec());
        for link in links_back {
            if own.contains(&link) {
                continue;
            }
            if point_links.len() < max_links {
                point_links.push(link);
            } else {
                dropped += 1;
            }
        }
    }
    for &other in own {
        let mut other_links = links[other as usize].lock();
        if other_links.contains(&point) {
            continue;
        }
        if other_links.len() < max_links {
            other_links.push(point);
        } else {
            dropped += 1;
        }
    }
    dropped
}

impl OverBudgetLinks {
    /// Add the links of one more field.
    fn add(&mut self, field_links: Vec<Vec<PointOffsetType>>) {
        if self.links.is_empty() {
            self.links = field_links;
            return;
        }
        for (point_links, new_links) in self.links.iter_mut().zip(field_links) {
            for link in new_links {
                if !point_links.contains(&link) {
                    point_links.push(link);
                }
            }
        }
    }

    /// Add the links to the graph of `local`, after the links it has. Returns how many were
    /// new.
    #[must_use = "the number of links added should be logged"]
    pub fn merge(self, local: &LocalBuilder<'_>) -> usize {
        let Self {
            links,
            entry_points,
        } = self;
        let mut added = 0;
        for (point, point_links) in links.into_iter().enumerate() {
            if point_links.is_empty() {
                continue;
            }
            let mut current = local.graph.links_mut(point as PointOffsetType, 0);
            for link in point_links {
                if !current.links().contains(&link) {
                    current.push(link);
                    added += 1;
                }
            }
        }
        local
            .graph
            .get_entry_points()
            .merge_from_other(EntryPoints::from_parts(entry_points, Vec::new(), 1));
        added
    }
}

/// What linking the blocks of one field did, for the log.
#[derive(Default)]
struct Counters {
    /// Points that are in a block.
    points: AtomicU64,
    /// Points scored against them.
    scored: AtomicU64,
    /// Links they picked, without the links back.
    own: AtomicU64,
    /// Links over the cap of a point.
    dropped: AtomicU64,
}

impl Counters {
    fn add(&self, other: &Counters) {
        let Self {
            points,
            scored,
            own,
            dropped,
        } = self;
        points.fetch_add(other.points.load(Ordering::Relaxed), Ordering::Relaxed);
        scored.fetch_add(other.scored.load(Ordering::Relaxed), Ordering::Relaxed);
        own.fetch_add(other.own.load(Ordering::Relaxed), Ordering::Relaxed);
        dropped.fetch_add(other.dropped.load(Ordering::Relaxed), Ordering::Relaxed);
    }

    fn log(self) {
        let Self {
            points,
            scored,
            own,
            dropped,
        } = self;
        let points = points.into_inner();
        let per_point = |count: AtomicU64| count.into_inner() as f64 / points.max(1) as f64;
        debug!(
            "linked {points} points of blocks over the budget: {:.0} points scored and {:.1} links picked per point, {} links over the cap of a point dropped",
            per_point(scored),
            per_point(own),
            dropped.into_inner(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scored(points: &[(PointOffsetType, ScoreType)]) -> Vec<ScoredPointOffset> {
        points
            .iter()
            .map(|&(idx, score)| ScoredPointOffset { idx, score })
            .collect()
    }

    /// A score between candidates that makes the heuristic keep every one of them.
    fn far_apart(_: PointOffsetType, _: PointOffsetType) -> ScoreType {
        ScoreType::MIN
    }

    #[test]
    fn point_picked_for_several_blocks_is_linked_once() {
        let candidates = vec![scored(&[(1, 0.9), (2, 0.8)]), scored(&[(2, 0.8), (3, 0.7)])];
        let (links, dropped) = pick_links(candidates, 32, 100, far_apart);
        // The nearest of each block, then the second of each
        assert_eq!(links, [1, 2, 3]);
        assert_eq!(dropped, 0);
    }

    #[test]
    fn every_block_keeps_its_nearest_picks_under_the_cap() {
        let candidates = vec![
            scored(&[(1, 0.9), (2, 0.8), (3, 0.7)]),
            scored(&[(4, 0.6), (5, 0.5), (6, 0.4)]),
        ];
        let (links, dropped) = pick_links(candidates, 32, 4, far_apart);
        assert_eq!(links, [1, 4, 2, 5]);
        assert_eq!(dropped, 2);
    }

    #[test]
    fn block_picks_are_limited_by_the_links_of_a_block() {
        let candidates = vec![scored(&[(1, 0.9), (2, 0.8), (3, 0.7)])];
        let (links, dropped) = pick_links(candidates, 2, 100, far_apart);
        assert_eq!(links, [1, 2]);
        assert_eq!(dropped, 0);
    }

    fn lists(count: usize) -> Vec<Mutex<Vec<PointOffsetType>>> {
        (0..count).map(|_| Mutex::new(Vec::new())).collect()
    }

    fn links_of(links: &[Mutex<Vec<PointOffsetType>>], point: usize) -> Vec<PointOffsetType> {
        links[point].lock().clone()
    }

    #[test]
    fn picked_points_link_back() {
        let links = lists(4);
        assert_eq!(store_links(&links, 0, &[1, 2], 8), 0);
        assert_eq!(store_links(&links, 1, &[0, 3], 8), 0);
        assert_eq!(links_of(&links, 0), [1, 2]);
        // Point 1 was linked back from point 0, which it then picked itself
        assert_eq!(links_of(&links, 1), [0, 3]);
        assert_eq!(links_of(&links, 2), [0]);
        assert_eq!(links_of(&links, 3), [1]);
    }

    #[test]
    fn own_links_come_before_links_back_and_replace_them_at_the_cap() {
        let links = lists(6);
        let max_links = 2;
        // Points 1 and 2 link back to point 0, which fills its list
        assert_eq!(store_links(&links, 1, &[0], max_links), 0);
        assert_eq!(store_links(&links, 2, &[0], max_links), 0);
        assert_eq!(links_of(&links, 0), [1, 2]);
        // A third link back does not fit
        assert_eq!(store_links(&links, 3, &[0], max_links), 1);
        assert_eq!(links_of(&links, 0), [1, 2]);
        assert_eq!(links_of(&links, 3), [0]);

        // The picks of point 0 itself take the places of the links back
        assert_eq!(store_links(&links, 0, &[4, 5], max_links), 2);
        assert_eq!(links_of(&links, 0), [4, 5]);
        assert_eq!(links_of(&links, 4), [0]);
        assert_eq!(links_of(&links, 5), [0]);
    }

    #[test]
    fn links_of_several_fields_are_merged_without_duplicates() {
        let mut links = OverBudgetLinks {
            links: Vec::new(),
            entry_points: Vec::new(),
        };
        links.add(vec![vec![1, 2], vec![0], vec![0]]);
        links.add(vec![vec![2], vec![2], vec![0, 1]]);
        assert_eq!(links.links, [vec![1, 2], vec![0, 2], vec![0, 1]]);
    }
}
