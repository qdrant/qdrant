//! [`GraphLayersBase`]: search functions shared by all graph layers.

use std::ops::ControlFlow;
use std::sync::atomic::AtomicBool;

use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};

use super::{AcornTraversalBudget, GraphSearchError};
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::common::utils::rev_range;
use crate::index::hnsw_index::link_budget::{RankedLink, budget_end, link_budget};
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::index::hnsw_index::search_context::SearchContext;
use crate::index::visited_pool::VisitedListHandle;

pub trait GraphLayersBase {
    fn get_visited_list_from_pool(&self) -> VisitedListHandle<'_>;

    fn for_each_link<F>(&self, point_id: PointOffsetType, level: usize, f: F)
    where
        F: FnMut(PointOffsetType);

    fn try_for_each_link<F>(
        &self,
        point_id: PointOffsetType,
        level: usize,
        f: F,
    ) -> ControlFlow<(), ()>
    where
        F: FnMut(PointOffsetType) -> ControlFlow<(), ()>;

    /// Get M based on current level
    fn get_m(&self, level: usize) -> usize;

    /// Beam search for closest points within a single graph layer.
    ///
    /// See [module docs](super) for comparison with other search functions.
    fn search_on_level(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        points_scorer: &mut FilteredScorer,
        is_stopped: &AtomicBool,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        let mut visited_list = self.get_visited_list_from_pool();
        let mut search_context = SearchContext::with_entries(ef, level_entries, &mut visited_list);

        // See `link_budget` for how a node spends it.
        let limit = self.get_m(level);
        let budget = link_budget(limit);
        let mut links: Vec<RankedLink> = Vec::with_capacity(2 * limit);
        let mut spent: Vec<u32> = Vec::with_capacity(2 * limit);
        let mut points_ids: Vec<PointOffsetType> = Vec::with_capacity(limit);

        while let Some(candidate) = search_context.candidates.pop() {
            check_process_stopped(is_stopped)?;

            if candidate.score < search_context.lower_bound() {
                break;
            }

            links.clear();
            spent.clear();
            let mut rank = 0;
            self.for_each_link(candidate.idx, level, |id| {
                if visited_list.check(id) {
                    // Only scored points are visited here, so this link passed the filter.
                    spent.push(rank);
                } else {
                    links.push(RankedLink { id, rank });
                }
                rank += 1;
            });

            // The filter reorders the links, so the budget is resolved by rank.
            let n = points_scorer.filters().check_batched(
                &mut links,
                Select::Matches,
                Rest::Discard,
            )?;
            let matches = &links[..n];
            spent.extend(matches.iter().map(|link| link.rank));
            let end = budget_end(&mut spent, budget);

            points_ids.clear();
            points_ids.extend(
                matches
                    .iter()
                    .filter(|link| link.rank < end)
                    .map(|link| link.id),
            );

            points_scorer
                .score_points_unfiltered(&points_ids)?
                .for_each(|score_point| {
                    search_context.process_candidate(score_point);
                    visited_list.check_and_update_visited(score_point.idx);
                });
        }

        Ok(search_context.nearest)
    }

    /// Variation of [`GraphLayersBase::search_on_level`] that implements the
    /// ACORN-1 algorithm.
    ///
    /// See [module docs](super) for comparison with other search functions.
    fn search_on_level_acorn(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        points_scorer: &mut FilteredScorer,
        is_stopped: &AtomicBool,
    ) -> Result<FixedLengthPriorityQueue<ScoredPointOffset>, GraphSearchError> {
        // Each node in `hop1_visited_list` either:
        // a) Non-deleted node that going to be scored and added to
        //    `search_context` for further expansion. (or already added)
        // b) Deleted node that scheduled for exploration for 2-hop neighbors.
        let mut hop1_visited_list = self.get_visited_list_from_pool();

        // Nodes in `hop2_visited_list` are already explored as 2-hop neighbors.
        // Being in this list doesn't prevent the node to be handled again as
        // 1-hop neighbor.
        let mut hop2_visited_list = self.get_visited_list_from_pool();

        let mut search_context =
            SearchContext::with_entries(ef, level_entries, &mut hop1_visited_list);

        // Limits are per every explored 1-hop or 2-hop neighbors, not total.
        // This is necessary to avoid over-scoring when there are many
        // additional graph links.
        let m = self.get_m(level);
        let mut budget = AcornTraversalBudget::new(ef, m, points_scorer.filters());
        let (hop1_limit, hop2_limit, capacity);
        if m != 0 {
            hop1_limit = m;
            hop2_limit = m;
            capacity = hop1_limit * hop2_limit.min(16);
        } else {
            // `m = 0` graphs only have payload links: take all, as `search_on_level` does.
            hop1_limit = usize::MAX;
            hop2_limit = usize::MAX;
            capacity = 16 * 16; // Guess: payload_m = 16
        }

        // Non-matches past the first `hop1_limit` links (the payload-block
        // tail) share this budget, evenly spaced.
        let hop1_tail_limit = hop1_limit;

        let mut to_score = Vec::with_capacity(capacity);
        let mut to_explore = Vec::with_capacity(capacity);
        let mut tail_bridges = Vec::new();
        let expand_deleted = !points_scorer.filters().has_payload_filter();

        while let Some(candidate) = search_context.candidates.pop() {
            check_process_stopped(is_stopped).map_err(OperationError::from)?;

            if candidate.score < search_context.lower_bound() {
                break;
            }

            to_explore.clear();
            to_score.clear();
            tail_bridges.clear();

            // Collect 1-hop neighbors (direct neighbors)
            let mut rank = 0;
            _ = self.try_for_each_link(candidate.idx, level, |hop1| {
                let is_head = rank < hop1_limit;
                rank += 1;

                if hop1_visited_list.check(hop1) {
                    return ControlFlow::Continue(());
                }

                if points_scorer.filters().check_vector(hop1) {
                    // Payload links can still contain deleted bridges after the live quota.
                    if to_score.len() >= hop1_limit {
                        return ControlFlow::Continue(());
                    }
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_score.push(hop1);
                    if !expand_deleted && to_score.len() >= hop1_limit {
                        return ControlFlow::Break(());
                    }
                } else if is_head {
                    if !budget.visit_deleted() {
                        return ControlFlow::Break(());
                    }
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_explore.push(hop1);
                } else {
                    tail_bridges.push(hop1);
                }
                ControlFlow::Continue(())
            });
            budget.check()?;
            for hop1 in evenly_spaced(&tail_bridges, hop1_tail_limit) {
                if !budget.visit_deleted() {
                    break;
                }
                hop1_visited_list.check_and_update_visited(hop1);
                to_explore.push(hop1);
            }

            budget.check()?;

            // Filtered ACORN stays two-hop. Without a payload predicate, continue through
            // consecutive deleted nodes, which must never be scored.
            let mut explored = 0;
            while explored < to_explore.len() {
                check_process_stopped(is_stopped).map_err(OperationError::from)?;
                let hop1 = to_explore[explored];
                explored += 1;

                let total_limit = to_score.len().saturating_add(hop2_limit);
                _ = self.try_for_each_link(hop1, level, |hop2| {
                    if !budget.visit_link() {
                        return ControlFlow::Break(());
                    }
                    if hop1_visited_list.check(hop2)
                        || hop2_visited_list.check_and_update_visited(hop2)
                    {
                        return ControlFlow::Continue(());
                    }

                    if points_scorer.filters().check_vector(hop2) {
                        if to_score.len() >= total_limit {
                            hop2_visited_list.unvisit(hop2);
                            return ControlFlow::Continue(());
                        }
                        hop1_visited_list.check_and_update_visited(hop2);
                        to_score.push(hop2);
                        if !expand_deleted && to_score.len() >= total_limit {
                            return ControlFlow::Break(());
                        }
                    } else if expand_deleted {
                        if !budget.visit_deleted() {
                            return ControlFlow::Break(());
                        }
                        hop1_visited_list.check_and_update_visited(hop2);
                        to_explore.push(hop2);
                    }
                    ControlFlow::Continue(())
                });
                budget.check()?;
            }

            points_scorer
                .score_points_unfiltered(&to_score)?
                .for_each(|score_point| search_context.process_candidate(score_point));
        }

        Ok(search_context.nearest)
    }

    /// Greedy searches for entry point of level `target_level`.
    /// Beam size is 1.
    fn search_entry(
        &self,
        entry_point: PointOffsetType,
        top_level: usize,
        target_level: usize,
        points_scorer: &mut FilteredScorer,
        is_stopped: &AtomicBool,
    ) -> OperationResult<ScoredPointOffset> {
        let mut links_buffer = Vec::new();
        let mut current_point = ScoredPointOffset {
            idx: entry_point,
            score: points_scorer.score_point(entry_point)?,
        };
        for level in rev_range(top_level, target_level) {
            check_process_stopped(is_stopped)?;
            current_point =
                self.search_entry_on_level(current_point, level, points_scorer, &mut links_buffer)?;
        }
        Ok(current_point)
    }

    /// Simplified version of `search_on_level` that uses beam size of 1.
    ///
    /// See [module docs](super) for comparison with other search functions.
    fn search_entry_on_level(
        &self,
        entry_point: ScoredPointOffset,
        level: usize,
        points_scorer: &mut FilteredScorer,
        // Temporary buffer for links to avoid unnecessary allocations.
        // 'links' is reused if `search_entry_on_level` is called multiple times.
        links: &mut Vec<PointOffsetType>,
    ) -> OperationResult<ScoredPointOffset> {
        let limit = self.get_m(level);

        links.clear();
        links.reserve(2 * self.get_m(0));

        let mut changed = true;
        let mut current_point = entry_point;
        while changed {
            changed = false;

            links.clear();
            self.for_each_link(current_point.idx, level, |link| {
                links.push(link);
            });

            points_scorer
                .score_points(links, limit)?
                .for_each(|score_point| {
                    if score_point.score > current_point.score {
                        changed = true;
                        current_point = score_point;
                    }
                });
        }
        Ok(current_point)
    }
}

/// Up to `limit` evenly spaced elements of `items`.
pub(in crate::index::hnsw_index) fn evenly_spaced<T: Copy>(
    items: &[T],
    limit: usize,
) -> impl Iterator<Item = T> {
    let picks = items.len().min(limit);
    (0..picks).map(move |j| items[j * items.len() / picks])
}
