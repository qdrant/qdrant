//! Helpers shared by the batched searches.

use common::condition_checker::CheckItem;
use common::types::PointOffsetType;

use crate::index::hnsw_index::search_context::SearchContext;
use crate::index::visited_pool::VisitedListHandle;

/// A named pair that ties `p.id` and `batch[p.position]` somehow.
#[derive(Clone, Copy, Debug)]
pub(super) struct Link {
    pub(super) id: PointOffsetType,
    /// Position within an array.
    pub(super) position: u32,
}

impl CheckItem for Link {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

/// A link of one of several nodes read together.
#[derive(Clone, Copy, Debug)]
pub(super) struct SourceLink {
    pub(super) id: PointOffsetType,
    /// Position of the node in the array of nodes read.
    pub(super) source: u32,
    /// Position among the links read. Links of one node keep their storage order.
    pub(super) rank: u32,
}

impl CheckItem for SourceLink {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}

/// Pop up to `batch_size` candidates to process in this round.
/// Returns `true` if there is at least one candidate to process.
pub(super) fn pop_batch(
    ctx: &mut SearchContext,
    batch: &mut Vec<PointOffsetType>,
    batch_size: usize,
) -> bool {
    batch.clear();
    while batch.len() < batch_size
        && let Some(candidate) = ctx.candidates.pop()
        && candidate.score >= ctx.lower_bound()
    {
        batch.push(candidate.idx);
    }
    !batch.is_empty()
}

/// Call `on_admit` for the first `quota` links of each of the `sources` nodes, in storage order.
pub(super) fn admit_matches(
    arena: &stumpalo::Arena,
    matches: &mut [SourceLink],
    sources: usize,
    quota: usize,
    visited_list: &mut VisitedListHandle,
    mut on_admit: impl FnMut(PointOffsetType),
) {
    // The filter returns its matches in an order that depends on how it is evaluated. Restore the
    // storage order, so that the result of the search doesn't: neither which links fit in the
    // quota, nor which of the links with equal scores is kept.
    matches.sort_unstable_by_key(|link| link.rank);
    // How many outgoing links we can process from each source position.
    let quotas = arena.alloc_slice_fill_with(sources, |_| quota);
    for &link in &*matches {
        let quota = &mut quotas[link.source as usize];
        if *quota == 0 {
            // Over the quota limit.
            // Unvisit so it can be rediscovered and scored in the next round.
            visited_list.unvisit(link.id);
        } else {
            *quota -= 1;
            on_admit(link.id);
        }
    }
}

// TODO: `ChunksExact` is an implementation detail of `links_with_vectors`.
// Perhaps it should return some kind of a structure to avoid ugly functions
// like these.
pub(super) fn nth<'a>(link_vectors: &std::slice::ChunksExact<'a, u8>, position: usize) -> &'a [u8] {
    link_vectors.clone().nth(position).unwrap()
}
