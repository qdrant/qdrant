//! Batched-IO ACORN-1 search on one level.

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{Link, SourceLink, admit_matches, pop_batch};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::graph_layers::evenly_spaced;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::index::hnsw_index::search_context::SearchContext;

impl<S: UniversalRead> GraphLayersBatched<S> {
    /// Batched version of
    /// [`crate::index::hnsw_index::graph_layers::GraphLayersBase::search_on_level_acorn`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_on_level_acorn(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        points_scorer: &mut FilteredScorer,
        links_batch_size: usize,
        is_stopped: &AtomicBool,
        arena: &mut stumpalo::Arena,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        // See `GraphLayers::search_on_level_acorn` for the invariants of the
        // two visited lists.
        let mut hop1_visited_list = self.visited_pool.get(self.num_points());
        let mut hop2_visited_list = self.visited_pool.get(self.num_points());

        let mut search_context =
            SearchContext::with_entries(ef, level_entries, &mut hop1_visited_list);

        // Limits are per every explored 1-hop or 2-hop neighbors, not total.
        let m = self.hnsw_m.level_m(level);
        let (hop1_limit, hop2_limit, capacity);
        if m != 0 {
            hop1_limit = m;
            hop2_limit = m;
            capacity = hop1_limit * links_batch_size;
        } else {
            // `m = 0` graphs only have payload links: take all, as `search_on_level` does.
            hop1_limit = usize::MAX;
            hop2_limit = usize::MAX;
            capacity = 16 * links_batch_size; // Guess: payload_m = 16
        }

        let mut batch = Vec::with_capacity(links_batch_size);
        // See `GraphLayers::search_on_level_acorn`.
        let hop1_tail_limit = hop1_limit;

        #[derive(Clone, Copy)]
        struct Hop1Link {
            id: PointOffsetType,
            source_idx: u32,
            dest_idx: u32,
            is_match: bool,
        }

        let mut hop1_links = Vec::with_capacity(2 * capacity);
        let mut unchecked_hop1 = Vec::with_capacity(2 * capacity);
        let mut unchecked_hop2 = Vec::with_capacity(2 * capacity);
        let mut to_score = Vec::with_capacity(capacity);
        let mut to_explore = Vec::with_capacity(capacity);
        let mut tail_bridges = Vec::new();

        let mut round = 0;
        while pop_batch(&mut search_context, &mut batch, links_batch_size) {
            check_process_stopped(is_stopped)?;
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            hop1_links.clear();
            unchecked_hop1.clear();

            // Collect 1-hop neighbors (direct neighbors)
            self.links
                .links(arena, &batch, level, |source_idx, links_iter| {
                    for (dest_idx, hop1) in links_iter.enumerate() {
                        if !hop1_visited_list.check_and_update_visited(hop1) {
                            unchecked_hop1.push(Link {
                                id: hop1,
                                position: hop1_links.len() as u32,
                            });
                            hop1_links.push(Hop1Link {
                                id: hop1,
                                source_idx: source_idx as u32,
                                dest_idx: dest_idx as u32,
                                is_match: false,
                            });
                        }
                    }
                })?;

            // Split 1-hop neighbors into matches and non-matches.
            let n = points_scorer.filters().check_batched(
                &mut unchecked_hop1,
                Select::Matches,
                Rest::Discard,
            )?;
            for link in &unchecked_hop1[..n] {
                hop1_links[link.position as usize].is_match = true;
            }

            // Select 1-hop neighbors per candidate
            //
            // - first `hop1_limit` matches → `to_score`, rest matches → unvisit
            // - head non-matches → `to_explore`
            // - tail non-matches → `to_explore` evenly spaced, the rest → unvisit
            //
            //            ┌─head──┬─tail────────────────┐┌─head──┬─tail────────┐
            //            │○ × ● ○│◌ ◌ ● ◌ ◌ ◌ ◌ ◌ ◌ ◌ ◌││● ○ ● ●│◌ ◌ ◌ ● ◌ ● ◌│
            // to_score        ●       ●                  ●   ● ●       ●
            // to_explore  ○     ○ ◌     ◌     ◌   ◌        ○     ◌ ◌ ◌
            // unvisit               ◌     ◌ ◌   ◌   ◌ ◌                  ◌ ● ◌
            //
            // ● match  ○ head non-match  ◌ tail non-match  × visited earlier
            to_score.clear();
            to_explore.clear();
            for links in hop1_links.chunk_by(|a, b| a.source_idx == b.source_idx) {
                let mut matches = 0;
                tail_bridges.clear();
                for l in links {
                    if matches == hop1_limit {
                        hop1_visited_list.unvisit(l.id);
                    } else if l.is_match {
                        matches += 1;
                        to_score.push(l.id);
                    } else if (l.dest_idx as usize) < hop1_limit {
                        to_explore.push(l.id);
                    } else {
                        tail_bridges.push(l.id);
                    }
                }
                for &id in &tail_bridges {
                    hop1_visited_list.unvisit(id);
                }
                for hop1 in evenly_spaced(&tail_bridges, hop1_tail_limit) {
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_explore.push(hop1);
                }
            }

            // Collect 2-hop neighbors (neighbors of neighbors)
            if !to_explore.is_empty() {
                unchecked_hop2.clear();
                self.links
                    .links(arena, &to_explore, level, |position, links_iter| {
                        let source = position as u32;
                        for hop2 in links_iter {
                            if !hop1_visited_list.check(hop2)
                                && !hop2_visited_list.check_and_update_visited(hop2)
                            {
                                unchecked_hop2.push(SourceLink {
                                    id: hop2,
                                    source,
                                    rank: unchecked_hop2.len() as u32,
                                });
                            }
                        }
                    })?;

                let n = points_scorer.filters().check_batched(
                    &mut unchecked_hop2,
                    Select::Matches,
                    Rest::Discard,
                )?;
                admit_matches(
                    arena,
                    &mut unchecked_hop2[..n],
                    to_explore.len(),
                    hop2_limit,
                    &mut hop2_visited_list,
                    |id| {
                        hop1_visited_list.check_and_update_visited(id);
                        to_score.push(id);
                    },
                );
            }

            points_scorer
                .score_points_unfiltered(&to_score)?
                .for_each(|score_point| search_context.process_candidate(score_point));
        }

        Ok(search_context.nearest)
    }
}
