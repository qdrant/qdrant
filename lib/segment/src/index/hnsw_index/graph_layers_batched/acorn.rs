//! Batched-IO ACORN-1 search on one level.

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{Link, admit_matches, pop_batch};
use crate::common::operation_error::{OperationError, check_process_stopped};
use crate::index::hnsw_index::graph_layers::{
    AcornTraversalBudget, GraphSearchError, evenly_spaced,
};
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
    ) -> Result<FixedLengthPriorityQueue<ScoredPointOffset>, GraphSearchError> {
        // See `GraphLayers::search_on_level_acorn` for the invariants of the
        // two visited lists.
        let mut hop1_visited_list = self.visited_pool.get(self.num_points());
        let mut hop2_visited_list = self.visited_pool.get(self.num_points());

        let mut search_context =
            SearchContext::with_entries(ef, level_entries, &mut hop1_visited_list);

        // Limits are per every explored 1-hop or 2-hop neighbors, not total.
        let m = self.hnsw_m.level_m(level);
        let mut budget = AcornTraversalBudget::new(ef, m, points_scorer.filters());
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
        let mut unchecked_links = Vec::with_capacity(2 * capacity);
        let mut to_score = Vec::with_capacity(capacity);
        let mut to_explore = Vec::with_capacity(capacity);
        let mut tail_bridges = Vec::new();
        let expand_deleted = !points_scorer.filters().has_payload_filter();
        let bridge_batch_size = if expand_deleted {
            links_batch_size
        } else {
            usize::MAX
        };

        let mut round = 0;
        while pop_batch(&mut search_context, &mut batch, links_batch_size) {
            check_process_stopped(is_stopped).map_err(OperationError::from)?;
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            hop1_links.clear();
            unchecked_links.clear();

            // Collect 1-hop neighbors (direct neighbors)
            self.links
                .links(arena, &batch, level, |source_idx, links_iter| {
                    for (dest_idx, hop1) in links_iter.enumerate() {
                        // Without a payload filter, defer deduplication until admission.
                        // Another source in this batch may still have quota for this link.
                        let visited = if expand_deleted {
                            hop1_visited_list.check(hop1)
                        } else {
                            hop1_visited_list.check_and_update_visited(hop1)
                        };
                        if !visited {
                            unchecked_links.push(Link {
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
                &mut unchecked_links,
                Select::Matches,
                Rest::Discard,
            )?;
            for link in &unchecked_links[..n] {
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
                    if expand_deleted {
                        // Deleted bridges are independent of the live-neighbor quota.
                        if (l.is_match && matches == hop1_limit)
                            || hop1_visited_list.check_and_update_visited(l.id)
                        {
                            continue;
                        }
                    } else if matches == hop1_limit {
                        hop1_visited_list.unvisit(l.id);
                        continue;
                    }

                    if l.is_match {
                        matches += 1;
                        to_score.push(l.id);
                    } else if (l.dest_idx as usize) < hop1_limit {
                        if !budget.visit_deleted() {
                            break;
                        }
                        to_explore.push(l.id);
                    } else {
                        tail_bridges.push(l.id);
                    }
                }
                for &id in &tail_bridges {
                    hop1_visited_list.unvisit(id);
                }
                for hop1 in evenly_spaced(&tail_bridges, hop1_tail_limit) {
                    if !budget.visit_deleted() {
                        break;
                    }
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_explore.push(hop1);
                }
            }

            budget.check()?;

            // Keep payload filtering two-hop; bypass chains of tombstones only when unfiltered.
            let mut explored = 0;
            while explored < to_explore.len() {
                check_process_stopped(is_stopped).map_err(OperationError::from)?;
                arena.reset();
                let end = to_explore
                    .len()
                    .min(explored.saturating_add(bridge_batch_size));
                let bridge_count = end - explored;
                unchecked_links.clear();
                self.links.links(
                    arena,
                    &to_explore[explored..end],
                    level,
                    |position, links_iter| {
                        let position = position as u32;
                        for hop2 in links_iter {
                            if !budget.visit_link() {
                                break;
                            }
                            // A live point can exceed one bridge's quota but fit another's.
                            if !hop1_visited_list.check(hop2)
                                && (expand_deleted
                                    || !hop2_visited_list.check_and_update_visited(hop2))
                            {
                                unchecked_links.push(Link { id: hop2, position });
                            }
                        }
                    },
                )?;
                budget.check()?;

                let quotas = arena.alloc_slice_fill_with(bridge_count, |_| hop2_limit);
                if expand_deleted {
                    // Only deletion bits matter here. Check them in link order:
                    // partitioning with Rest::Keep can move a tail link ahead of
                    // an earlier live neighbor and consume its quota.
                    for link in &unchecked_links {
                        if points_scorer.filters().check_vector(link.id) {
                            let quota = &mut quotas[link.position as usize];
                            if *quota > 0 && !hop1_visited_list.check_and_update_visited(link.id) {
                                *quota -= 1;
                                to_score.push(link.id);
                            }
                        } else if !hop1_visited_list.check_and_update_visited(link.id) {
                            if !budget.visit_deleted() {
                                break;
                            }
                            to_explore.push(link.id);
                        }
                    }
                    budget.check()?;
                } else {
                    let n = points_scorer.filters().check_batched(
                        &mut unchecked_links,
                        Select::Matches,
                        Rest::Discard,
                    )?;
                    admit_matches(
                        &unchecked_links[..n],
                        quotas,
                        &mut hop2_visited_list,
                        |id| {
                            hop1_visited_list.check_and_update_visited(id);
                            to_score.push(id);
                        },
                    );
                }
                explored = end;
            }

            points_scorer
                .score_points_unfiltered(&to_score)?
                .for_each(|score_point| search_context.process_candidate(score_point));
        }

        Ok(search_context.nearest)
    }
}
