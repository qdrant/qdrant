//! Batched-IO beam search on one level (HNSW).

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{Link, nth, pop_batch};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::link_budget::link_budget;
use crate::index::hnsw_index::point_scorer::{FilteredBytesScorer, FilteredScorer};
use crate::index::hnsw_index::search_context::SearchContext;
use crate::vector_storage::query_scorer::QueryScorerBytes;

impl<S: UniversalRead> GraphLayersBatched<S> {
    /// Batched version of
    /// [`crate::index::hnsw_index::graph_layers::GraphLayersWithVectors::search_on_level_with_vectors`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_on_level_with_vectors(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        links_scorer: &FilteredBytesScorer,
        base_scorer: &dyn QueryScorerBytes,
        links_batch_size: usize,
        is_stopped: &AtomicBool,
        arena: &mut stumpalo::Arena,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        let mut visited_list = self.visited_pool.get(self.num_points());
        let mut links_search_context =
            SearchContext::with_entries(ef, level_entries, &mut visited_list);
        let mut base_search_context = SearchContext::new(ef);

        // Links that failed the filter. They are in `visited_list` too, so as not to check them
        // again, but unlike the other visited links they don't use the link budget.
        let mut rejected_list = self.visited_pool.get(self.num_points());

        let limit = self.hnsw_m.level_m(level);
        let mut batch = Vec::with_capacity(links_batch_size);
        let mut links: Vec<Link> = Vec::with_capacity(2 * limit);
        let mut unvisited: Vec<PointOffsetType> = Vec::with_capacity(2 * limit);

        let mut round = 0;
        loop {
            check_process_stopped(is_stopped)?;

            batch.clear();
            let mut terminal = false;
            while !terminal
                && batch.len() < links_batch_size
                && let Some(candidate) = links_search_context.candidates.pop()
            {
                terminal = candidate.score < links_search_context.lower_bound();
                batch.push(candidate.idx);
            }
            if batch.is_empty() {
                break;
            }
            let expand_count = batch.len() - usize::from(terminal);
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            self.links.links_with_vectors(
                arena,
                &batch,
                level,
                |position, base_vector, links_iter, link_vectors| {
                    base_search_context.process_candidate(ScoredPointOffset {
                        idx: batch[position],
                        score: base_scorer.score_bytes(base_vector),
                    });
                    if position >= expand_count {
                        return Ok(());
                    }

                    links.clear();
                    links.reserve(links_iter.size_hint().0);
                    unvisited.clear();
                    for (position, id) in links_iter.enumerate() {
                        let position = position as u32;
                        links.push(Link { id, position });
                        if !visited_list.check(id) {
                            unvisited.push(id);
                        }
                    }

                    let n = links_scorer.filters.check_batched(
                        &mut unvisited,
                        Select::Matches,
                        Rest::Keep,
                    )?;
                    for &id in &unvisited[n..] {
                        visited_list.check_and_update_visited(id);
                        rejected_list.check_and_update_visited(id);
                    }

                    // See `link_budget` for how a node spends it.
                    let mut budget = link_budget(limit);
                    for &Link { id, position } in &links {
                        if budget == 0 {
                            break;
                        }
                        if rejected_list.check(id) {
                            continue;
                        }
                        budget -= 1;
                        if !visited_list.check_and_update_visited(id) {
                            links_search_context.process_candidate(ScoredPointOffset {
                                idx: id,
                                score: links_scorer
                                    .scorer_bytes
                                    .score_bytes(nth(&link_vectors, position as usize)),
                            });
                        }
                    }
                    Ok(())
                },
            )?;

            if expand_count == 0 {
                break;
            }
        }

        Ok(base_search_context.nearest)
    }

    /// Batched version of
    /// [`crate::index::hnsw_index::graph_layers::GraphLayersBase::search_on_level`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_on_level(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        points_scorer: &mut FilteredScorer,
        links_batch_size: usize,
        is_stopped: &AtomicBool,
        arena: &mut stumpalo::Arena,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        let mut visited_list = self.visited_pool.get(self.num_points());
        let mut search_context = SearchContext::with_entries(ef, level_entries, &mut visited_list);

        // Links that failed the filter. They are in `visited_list` too, so as not to check them
        // again, but unlike the other visited links they don't use the link budget.
        let mut rejected_list = self.visited_pool.get(self.num_points());

        let limit = self.hnsw_m.level_m(level);

        let mut batch = Vec::with_capacity(links_batch_size);
        // All links of the batch, in storage order for each node.
        let mut links: Vec<Link> = Vec::with_capacity(2 * limit * links_batch_size);
        let mut unvisited: Vec<PointOffsetType> = Vec::with_capacity(2 * limit * links_batch_size);
        let mut points_ids = Vec::with_capacity(limit * links_batch_size);

        let mut round = 0;
        while pop_batch(&mut search_context, &mut batch, links_batch_size) {
            check_process_stopped(is_stopped)?;
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            links.clear();
            unvisited.clear();
            points_ids.clear();

            self.links
                .links(arena, &batch, level, |position, links_iter| {
                    let position = position as u32;
                    for id in links_iter {
                        links.push(Link { id, position });
                        // Q: Why `check_and_update_visited` instead of `check`?
                        // A: To deduplicate ids before passing them to filters.
                        if !visited_list.check_and_update_visited(id) {
                            unvisited.push(id);
                        }
                    }
                })?;

            let n = points_scorer.filters().check_batched(
                &mut unvisited,
                Select::Matches,
                Rest::Keep,
            )?;
            let (matches, rejects) = unvisited.split_at(n);
            for &id in rejects {
                rejected_list.check_and_update_visited(id);
            }
            // A match is visited again when a node takes it below. If it fits in no budget, it
            // can be found again in the next rounds.
            for &id in matches {
                visited_list.unvisit(id);
            }

            // See `link_budget` for how a node spends it.
            let budgets = arena.alloc_slice_fill_with(batch.len(), |_| link_budget(limit));
            for &Link { id, position } in &links {
                let budget = &mut budgets[position as usize];
                if *budget == 0 || rejected_list.check(id) {
                    continue;
                }
                *budget -= 1;
                if !visited_list.check_and_update_visited(id) {
                    points_ids.push(id);
                }
            }
            trace::mark!("round links done ({} to score)", points_ids.len());

            points_scorer
                .score_points_unfiltered(&points_ids)?
                .for_each(|scored_point| search_context.process_candidate(scored_point));
        }

        Ok(search_context.nearest)
    }
}
