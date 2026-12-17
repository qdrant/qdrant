//! Batched-IO beam search on one level (HNSW).

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::ScoredPointOffset;
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{BatchLink, Link, nth, pop_batch};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::link_budget::{budget_end, budget_ends, source_rank_key};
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

        // Links that failed the filter. They stay in `visited_list`, so as not to check them again,
        // but unlike the other visited links they don't use the link budget, see `link_budget`.
        let mut rejected_list = self.visited_pool.get(self.num_points());

        let limit = self.hnsw_m.level_m(level);
        let mut batch = Vec::with_capacity(links_batch_size);
        let mut links = Vec::with_capacity(2 * limit);
        let mut spent: Vec<u32> = Vec::with_capacity(2 * limit);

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
                    spent.clear();
                    for (position, id) in links_iter.enumerate() {
                        let position = position as u32;
                        if !visited_list.check_and_update_visited(id) {
                            links.push(Link { id, position });
                        } else if !rejected_list.check(id) {
                            spent.push(position);
                        }
                    }

                    let n = links_scorer.filters.check_batched(
                        &mut links,
                        Select::Matches,
                        Rest::Keep,
                    )?;
                    let (matches, rejects) = links.split_at(n);
                    for link in rejects {
                        rejected_list.check_and_update_visited(link.id);
                    }
                    spent.extend(matches.iter().map(|link| link.position));
                    let end = budget_end(&mut spent, limit);

                    for link in matches {
                        if link.position >= end {
                            // Over the budget: it can be found again through another node.
                            visited_list.unvisit(link.id);
                            continue;
                        }
                        links_search_context.process_candidate(ScoredPointOffset {
                            idx: link.id,
                            score: links_scorer
                                .scorer_bytes
                                .score_bytes(nth(&link_vectors, link.position as usize)),
                        });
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

        // Links that failed the filter. They stay in `visited_list`, so as not to check them again,
        // but unlike the other visited links they don't use the link budget, see `link_budget`.
        let mut rejected_list = self.visited_pool.get(self.num_points());

        let limit = self.hnsw_m.level_m(level);

        let mut batch = Vec::with_capacity(links_batch_size);
        let mut links: Vec<BatchLink> = Vec::with_capacity(2 * limit * links_batch_size);
        let mut seen: Vec<BatchLink> = Vec::with_capacity(2 * limit * links_batch_size);
        let mut spent: Vec<u64> = Vec::with_capacity(2 * limit * links_batch_size);
        let mut points_ids = Vec::with_capacity(limit * links_batch_size);

        let mut round = 0;
        while pop_batch(&mut search_context, &mut batch, links_batch_size) {
            check_process_stopped(is_stopped)?;
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            links.clear();
            seen.clear();
            spent.clear();
            points_ids.clear();

            self.links
                .links(arena, &batch, level, |position, links_iter| {
                    let source = position as u32;
                    for (rank, id) in links_iter.enumerate() {
                        let link = BatchLink {
                            id,
                            source,
                            rank: rank as u32,
                        };
                        // Q: Why `check_and_update_visited` instead of `check`?
                        // A: To deduplicate ids before passing them to filters.
                        if !visited_list.check_and_update_visited(id) {
                            links.push(link);
                        } else {
                            seen.push(link);
                        }
                    }
                })?;

            let n =
                points_scorer
                    .filters()
                    .check_batched(&mut links, Select::Matches, Rest::Keep)?;
            let (matches, rejects) = links.split_at(n);
            for link in rejects {
                rejected_list.check_and_update_visited(link.id);
            }

            // Visited links use the budget unless they failed the filter, see `link_budget`.
            spent.extend(
                matches
                    .iter()
                    .chain(seen.iter().filter(|link| !rejected_list.check(link.id)))
                    .map(|link| source_rank_key(link.source, link.rank)),
            );
            let ends = arena.alloc_slice_fill_with(batch.len(), |_| u32::MAX);
            budget_ends(&mut spent, limit, ends);

            for link in matches {
                if link.rank < ends[link.source as usize] {
                    points_ids.push(link.id);
                } else {
                    // Over the budget: it can be found again in the next rounds.
                    visited_list.unvisit(link.id);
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
