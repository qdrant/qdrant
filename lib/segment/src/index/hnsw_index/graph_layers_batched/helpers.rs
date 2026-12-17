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

/// A link of the node at `batch[source]`, at `rank` in its links.
#[derive(Clone, Copy, Debug)]
pub(super) struct BatchLink {
    pub(super) id: PointOffsetType,
    pub(super) source: u32,
    pub(super) rank: u32,
}

impl CheckItem for BatchLink {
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

/// Call `on_admit` for each link unless it's over the `quota`.
pub(super) fn admit_matches(
    matches: &[Link],
    quotas: &mut [usize],
    visited_list: &mut VisitedListHandle,
    mut on_admit: impl FnMut(PointOffsetType),
) {
    for &link in matches {
        // How many outgoing links we can process from this source position.
        let quota = &mut quotas[link.position as usize];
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
