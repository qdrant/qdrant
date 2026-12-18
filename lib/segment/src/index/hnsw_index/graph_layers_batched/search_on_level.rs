//! Batched-IO beam search on one level (HNSW).

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::ScoredPointOffset;
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{Link, admit_matches, nth, pop_batch};
use crate::common::operation_error::{OperationResult, check_process_stopped};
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

        let limit = self.hnsw_m.level_m(level);
        let member_limit = if limit == 0 { usize::MAX } else { limit };
        let mut batch = Vec::with_capacity(links_batch_size);
        let mut links = Vec::with_capacity(2 * limit);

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
                    for (position, id) in links_iter.enumerate() {
                        let position = position as u32;
                        if !visited_list.check_and_update_visited(id) {
                            links.push(Link { id, position });
                        }
                    }

                    let n = links_scorer.filters.check_batched(
                        &mut links,
                        Select::Matches,
                        Rest::Discard,
                    )?;
                    let scored = n.min(member_limit);
                    for link in &links[scored..n] {
                        visited_list.unvisit(link.id);
                    }

                    for link in &links[..scored] {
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

        let limit = self.hnsw_m.level_m(level);
        let member_limit = if limit == 0 { usize::MAX } else { limit };

        let mut batch = Vec::with_capacity(links_batch_size);
        let mut links = Vec::with_capacity(2 * limit * links_batch_size);
        let mut points_ids = Vec::with_capacity(limit * links_batch_size);

        // Without main links (`m` = 0), a graph has only payload links.
        let main_only = points_scorer.filters().is_unfiltered() && limit != 0;
        let mut round = 0;
        while pop_batch(&mut search_context, &mut batch, links_batch_size) {
            check_process_stopped(is_stopped)?;
            trace::mark!("round {round} begin ({} points)", batch.len());
            round += 1;

            arena.reset();
            links.clear();
            points_ids.clear();

            self.links
                .links(arena, &batch, level, |position, links_iter| {
                    let position = position as u32;
                    let links_iter = if main_only {
                        links_iter.sorted_only()
                    } else {
                        links_iter
                    };
                    for id in links_iter {
                        // Q: Why `check_and_update_visited` instead of `check`?
                        // A: To deduplicate ids before passing them to filters.
                        if !visited_list.check_and_update_visited(id) {
                            links.push(Link { id, position });
                        }
                    }
                })?;

            let n = points_scorer.filters().check_batched(
                &mut links,
                Select::Matches,
                Rest::Discard,
            )?;
            let (matches, _) = links.split_at(n);

            let quotas = arena.alloc_slice_fill_with(batch.len(), |_| member_limit);
            admit_matches(matches, quotas, &mut visited_list, |id| points_ids.push(id));
            trace::mark!("round links done ({} to score)", points_ids.len());

            points_scorer
                .score_points_unfiltered(&points_ids)?
                .for_each(|scored_point| search_context.process_candidate(scored_point));
        }

        Ok(search_context.nearest)
    }
}
