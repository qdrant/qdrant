//! Payload links from a search in the main graph.
//!
//! A payload block usually gets a graph of its own: every point of the block is searched
//! among the points of the block and linked to what the search finds. The cost grows with the
//! sum of the block sizes, which is many times the segment for a text field.
//!
//! Here every point is searched once, in the finished main graph, for all of its blocks. Next
//! to the queue of its nearest points, the search keeps one queue per block of the point: the
//! nearest points it scored that share the block. The heuristic then picks the links for the
//! block from that queue, like it does in a block graph, and the picked points link back.
//!
//! This works for blocks large enough that the search meets their points. A block that holds
//! a small share of the segment is met too rarely to fill its queue, and still needs its own
//! graph. Such blocks are also the cheap ones to build: see [`min_block_size`].
//!
//! The links are kept per point, deduplicated over its blocks, so the build holds nothing
//! beyond what ends up in the graph and the table of block memberships.

use std::cmp::Ordering;
use std::sync::atomic::AtomicBool;

use common::ambient::ThreadPoolExt;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};
use parking_lot::Mutex;
use rayon::prelude::*;

use super::local_builder::LocalBuilder;
use super::payload_blocks::PayloadBlock;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::index::hnsw_index::entry_points::{EntryPoint, EntryPoints};
use crate::index::hnsw_index::graph_layers::GraphLayersBase;
use crate::index::hnsw_index::links_container::LinksContainer;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::vector_storage::VectorStorageRead as _;

/// A search scores on the order of a thousand points. A block holding one point in this many
/// has about as many of them scored as a point gets links.
const MIN_BLOCK_SHARE: usize = 32;

/// Candidates kept per block. More than the links per block, so the heuristic has a choice;
/// larger queues were measured to add cost and no recall.
const QUEUE_SIZE: usize = 48;

/// The smallest block that gets its links from the search, in a segment of `total` points.
/// Smaller blocks get a graph of their own.
pub(super) fn min_block_size(total: usize) -> usize {
    total / MIN_BLOCK_SHARE
}

pub(super) struct SearchLinksParams {
    /// Beam of the search in the main graph.
    pub ef: usize,
    /// Links per point and block.
    pub m: usize,
    /// Links of a point the search follows. The main graph links come first, so this keeps
    /// the search in the main graph.
    pub main_links: usize,
}

/// Blocks of each point, ascending.
///
/// This is the pair check of the method: two points need a link for every block they share.
struct Memberships {
    offsets: Vec<usize>,
    blocks: Vec<u32>,
}

impl Memberships {
    fn new(total: usize, blocks: &[PayloadBlock]) -> Self {
        let mut offsets = vec![0usize; total + 1];
        for block in blocks {
            for &point in &block.points {
                offsets[point as usize + 1] += 1;
            }
        }
        for point in 0..total {
            offsets[point + 1] += offsets[point];
        }
        let mut next = offsets.clone();
        let mut ids = vec![0u32; offsets[total]];
        // Blocks in order, so every point gets its blocks ascending
        for (block_id, block) in blocks.iter().enumerate() {
            for &point in &block.points {
                ids[next[point as usize]] = block_id as u32;
                next[point as usize] += 1;
            }
        }
        Self {
            offsets,
            blocks: ids,
        }
    }

    fn of(&self, point: PointOffsetType) -> &[u32] {
        &self.blocks[self.offsets[point as usize]..self.offsets[point as usize + 1]]
    }

    /// Calls `f` with the position, among the blocks of `point`, of every block that `other`
    /// shares.
    fn for_each_shared(
        &self,
        point: PointOffsetType,
        other: PointOffsetType,
        mut f: impl FnMut(usize),
    ) {
        let point_blocks = self.of(point);
        let other_blocks = self.of(other);
        let (mut i, mut j) = (0, 0);
        while i < point_blocks.len() && j < other_blocks.len() {
            match point_blocks[i].cmp(&other_blocks[j]) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    f(i);
                    i += 1;
                    j += 1;
                }
            }
        }
    }
}

/// Payload links found by [`find_search_links`], not in the graph yet.
pub(super) struct SearchLinks {
    /// New links of every point, deduplicated.
    links: Vec<Vec<PointOffsetType>>,
    /// One point per block, for a filtered search to enter the graph at.
    entry_points: Vec<EntryPoint>,
}

/// Find the links of the points of `blocks`, from one search per point in the main graph of
/// `local`.
///
/// Call after the main graph is built. The graph is not changed: [`SearchLinks::merge`] adds
/// the links. Between the two, block graphs can be built and checked for connectivity against
/// a graph that has no links from here.
pub(super) fn find_search_links(
    local: &LocalBuilder<'_>,
    blocks: Vec<PayloadBlock>,
    params: &SearchLinksParams,
) -> OperationResult<SearchLinks> {
    let SearchLinksParams { ef, m, main_links } = *params;
    let total = local.ctx.vector_storage.total_vector_count();
    let memberships = Memberships::new(total, &blocks);
    let entry_points = blocks
        .iter()
        .filter_map(|block| block.points.first())
        .map(|&point_id| EntryPoint { point_id, level: 0 })
        .collect();
    // Only the memberships are needed from here on
    drop(blocks);
    let links: Vec<Mutex<Vec<PointOffsetType>>> =
        (0..total).map(|_| Mutex::new(Vec::new())).collect();

    let graph = &local.graph;
    let not_deleted = local.ctx.not_deleted();
    let vector_storage = local.ctx.vector_storage;
    let quantized_vectors = local.ctx.quantized_vectors;
    let stopped = local.ctx.stopped;
    // The search of the upper levels takes a flag of its own
    let never_stopped = AtomicBool::new(false);

    let link_point = |&point: &PointOffsetType| {
        check_process_stopped(stopped)?;
        let point_blocks = memberships.of(point);
        if point_blocks.is_empty() {
            return Ok::<_, OperationError>(());
        }
        let mut scorer = FilteredScorer::new_internal(
            point,
            vector_storage,
            quantized_vectors,
            None,
            not_deleted,
        )?;
        let entry_point = graph
            .get_entry_points()
            .get_entry_point(|candidate| scorer.filters().check_vector(candidate));
        let Some(entry_point) = entry_point else {
            return Ok(());
        };
        let level_entry = graph.search_entry(
            entry_point.point_id,
            entry_point.level,
            0,
            &mut scorer,
            &never_stopped,
        )?;

        let mut queues: Vec<FixedLengthPriorityQueue<ScoredPointOffset>> = point_blocks
            .iter()
            .map(|_| FixedLengthPriorityQueue::new(QUEUE_SIZE))
            .collect();
        graph.search_on_level_observed(
            &[level_entry],
            0,
            ef,
            &mut scorer,
            main_links,
            |candidate| {
                if candidate.idx != point {
                    memberships.for_each_shared(point, candidate.idx, |position| {
                        queues[position].push(candidate);
                    });
                }
            },
        )?;

        // A point picked for several blocks is linked once
        let mut picked = LinksContainer::with_capacity(m);
        let mut new_links: Vec<PointOffsetType> = Vec::new();
        for queue in queues {
            picked.fill_from_sorted_with_heuristic(queue.into_iter_sorted(), m, |a, b| {
                scorer.score_internal(a, b)
            });
            for &link in picked.links() {
                if !new_links.contains(&link) {
                    new_links.push(link);
                }
            }
        }

        // One lock at a time
        {
            let mut point_links = links[point as usize].lock();
            for &link in &new_links {
                if !point_links.contains(&link) {
                    point_links.push(link);
                }
            }
        }
        for &other in &new_links {
            let mut other_links = links[other as usize].lock();
            if !other_links.contains(&point) {
                other_links.push(point);
            }
        }
        Ok(())
    };

    let points = &local.points;
    local.pool.ambient_install(|handoff| {
        points.par_iter().with_max_len(64).try_for_each(|point| {
            let _scope = handoff.enter_guard();
            link_point(point)
        })
    })?;

    Ok(SearchLinks {
        links: links.into_iter().map(Mutex::into_inner).collect(),
        entry_points,
    })
}

impl SearchLinks {
    /// Add the links to the graph of `local`, after the links it has. Returns how many were
    /// new.
    pub fn merge(self, local: &mut LocalBuilder<'_>) -> usize {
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
