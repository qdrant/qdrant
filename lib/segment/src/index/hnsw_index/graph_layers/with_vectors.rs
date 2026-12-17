//! [`GraphLayersWithVectors`]: search functions for graphs with inline vectors.

use std::sync::atomic::AtomicBool;

use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoredPointOffset};

use super::{GraphLayersBase, evenly_spaced};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::common::utils::rev_range;
use crate::index::hnsw_index::link_budget::LinkBudget;
use crate::index::hnsw_index::point_scorer::FilteredBytesScorer;
use crate::index::hnsw_index::search_context::SearchContext;
use crate::vector_storage::RawScorer;
use crate::vector_storage::query_scorer::QueryScorerBytes;

pub trait GraphLayersWithVectors: GraphLayersBase {
    /// Returns `true` if the current graph format contains vectors.
    fn has_inline_vectors(&self) -> bool;

    /// # Panics
    ///
    /// Panics when using a format that does not support vectors.
    /// Check with [`Self::has_inline_vectors()`] before calling this method.
    fn links_with_vectors(
        &self,
        point_id: PointOffsetType,
        level: usize,
    ) -> (&[u8], impl Iterator<Item = (PointOffsetType, &[u8])> + '_);

    /// Similar to [`GraphLayersBase::search_on_level`].
    ///
    /// See [module docs](super) for comparison with other search functions.
    fn search_on_level_with_vectors(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        links_scorer: &FilteredBytesScorer,
        base_scorer: &dyn QueryScorerBytes,
        is_stopped: &AtomicBool,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        let mut visited_list = self.get_visited_list_from_pool();
        let mut links_search_context =
            SearchContext::with_entries(ef, level_entries, &mut visited_list);
        let mut base_search_context = SearchContext::new(ef);

        let limit = self.get_m(level);
        let link_budget = self.link_budget();
        let mut points: Vec<(PointOffsetType, &[u8])> = Vec::with_capacity(limit);

        while let Some(candidate) = links_search_context.candidates.pop() {
            check_process_stopped(is_stopped)?;

            if candidate.score < links_search_context.lower_bound() {
                let (base_vector, _) = self.links_with_vectors(candidate.idx, level);
                base_search_context.process_candidate(ScoredPointOffset {
                    idx: candidate.idx,
                    score: base_scorer.score_bytes(base_vector),
                });
                break;
            }

            points.clear();
            let (base_vector, links_iter) = self.links_with_vectors(candidate.idx, level);
            // See `link_budget`: visited links and links that pass the filter use the budget.
            let mut spent = 0;
            for (link, link_vector) in links_iter {
                if limit != 0 && spent >= limit {
                    break;
                }
                if visited_list.check(link) {
                    // Only scored points are marked visited here, so they passed the filter.
                    match link_budget {
                        LinkBudget::FirstLinks => spent += 1,
                        LinkBudget::UnvisitedLinks => {}
                    }
                } else if links_scorer.filters.check_vector(link) {
                    spent += 1;
                    points.push((link, link_vector));
                }
            }
            base_search_context.process_candidate(ScoredPointOffset {
                idx: candidate.idx,
                score: base_scorer.score_bytes(base_vector),
            });

            for &(link, link_vector) in &points {
                links_search_context.process_candidate(ScoredPointOffset {
                    idx: link,
                    score: links_scorer.scorer_bytes.score_bytes(link_vector),
                });
                visited_list.check_and_update_visited(link);
            }
        }

        Ok(base_search_context.nearest)
    }

    /// Like [`GraphLayersBase::search_on_level_acorn`], but for graphs with
    /// inline vectors: neighbors are scored with the link vectors stored in
    /// the entry they were found in, and results are scored with the base
    /// vectors, as [`Self::search_on_level_with_vectors`] does.
    ///
    /// 1-hop neighbors are scored with the link vectors of the candidate
    /// entry, 2-hop neighbors with the link vectors of the 1-hop neighbor
    /// (bridge) entry they were reached through, so no extra vector reads are
    /// needed.
    ///
    /// See [module docs](super) for comparison with other search functions.
    #[allow(clippy::too_many_arguments)]
    fn search_on_level_acorn_with_vectors(
        &self,
        level_entries: &[ScoredPointOffset],
        level: usize,
        ef: usize,
        links_scorer: &FilteredBytesScorer,
        base_scorer: &dyn QueryScorerBytes,
        is_stopped: &AtomicBool,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        // Same invariants as in `GraphLayersBase::search_on_level_acorn`.
        let mut hop1_visited_list = self.get_visited_list_from_pool();
        let mut hop2_visited_list = self.get_visited_list_from_pool();

        let mut links_search_context =
            SearchContext::with_entries(ef, level_entries, &mut hop1_visited_list);
        let mut base_search_context = SearchContext::new(ef);

        // Same limits as in `GraphLayersBase::search_on_level_acorn`.
        let m = self.get_m(level);
        let (hop1_limit, hop2_limit) = if m != 0 {
            (m, m)
        } else {
            (usize::MAX, usize::MAX)
        };
        let hop1_tail_limit = hop1_limit;

        let mut to_score: Vec<ScoredPointOffset> = Vec::new();
        let mut to_explore: Vec<PointOffsetType> = Vec::new();
        let mut tail_bridges: Vec<PointOffsetType> = Vec::new();

        while let Some(candidate) = links_search_context.candidates.pop() {
            check_process_stopped(is_stopped)?;

            let (base_vector, links_iter) = self.links_with_vectors(candidate.idx, level);
            base_search_context.process_candidate(ScoredPointOffset {
                idx: candidate.idx,
                score: base_scorer.score_bytes(base_vector),
            });

            if candidate.score < links_search_context.lower_bound() {
                break;
            }

            to_explore.clear();
            to_score.clear();
            tail_bridges.clear();

            // Collect 1-hop neighbors (direct neighbors)
            for (rank, (hop1, link_vector)) in links_iter.enumerate() {
                if hop1_visited_list.check(hop1) {
                    continue;
                }

                if links_scorer.filters.check_vector(hop1) {
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_score.push(ScoredPointOffset {
                        idx: hop1,
                        score: links_scorer.scorer_bytes.score_bytes(link_vector),
                    });
                    if to_score.len() >= hop1_limit {
                        break;
                    }
                } else if rank < hop1_limit {
                    hop1_visited_list.check_and_update_visited(hop1);
                    to_explore.push(hop1);
                } else {
                    tail_bridges.push(hop1);
                }
            }
            for hop1 in evenly_spaced(&tail_bridges, hop1_tail_limit) {
                hop1_visited_list.check_and_update_visited(hop1);
                to_explore.push(hop1);
            }

            // Collect 2-hop neighbors (neighbors of neighbors)
            for &hop1 in &to_explore {
                check_process_stopped(is_stopped)?;

                let total_limit = to_score.len().saturating_add(hop2_limit);
                let (_, links_iter) = self.links_with_vectors(hop1, level);
                for (hop2, link_vector) in links_iter {
                    if hop1_visited_list.check(hop2)
                        || hop2_visited_list.check_and_update_visited(hop2)
                    {
                        continue;
                    }

                    if links_scorer.filters.check_vector(hop2) {
                        hop1_visited_list.check_and_update_visited(hop2);
                        to_score.push(ScoredPointOffset {
                            idx: hop2,
                            score: links_scorer.scorer_bytes.score_bytes(link_vector),
                        });
                        if to_score.len() >= total_limit {
                            break;
                        }
                    }
                }
            }

            for &scored_point in &to_score {
                links_search_context.process_candidate(scored_point);
            }
        }

        Ok(base_search_context.nearest)
    }

    /// Similar to [`GraphLayersBase::search_entry`].
    fn search_entry_with_vectors(
        &self,
        entry_point: PointOffsetType,
        top_level: usize,
        target_level: usize,
        links_scorer_raw: &dyn RawScorer,
        links_scorer: &FilteredBytesScorer,
        is_stopped: &AtomicBool,
    ) -> OperationResult<ScoredPointOffset> {
        let mut links_buffer = Vec::new();
        let mut current_point = ScoredPointOffset {
            idx: entry_point,
            score: links_scorer_raw.score_point(entry_point)?,
        };
        for level in rev_range(top_level, target_level) {
            check_process_stopped(is_stopped)?;
            current_point = self.search_entry_on_level_with_vectors(
                current_point,
                level,
                links_scorer,
                &mut links_buffer,
            )?;
        }
        Ok(current_point)
    }

    /// Similar to [`GraphLayersBase::search_entry_on_level`].
    ///
    /// See [module docs](super) for comparison with other search functions.
    fn search_entry_on_level_with_vectors<'a>(
        &'a self,
        entry_point: ScoredPointOffset,
        level: usize,
        links_scorer: &FilteredBytesScorer,
        links: &mut Vec<(PointOffsetType, &'a [u8])>,
    ) -> OperationResult<ScoredPointOffset> {
        let limit = self.get_m(level);

        links.clear();
        links.reserve(limit);

        let mut changed = true;
        let mut current_point = entry_point;
        while changed {
            changed = false;

            links.clear();
            let (_, links_iter) = self.links_with_vectors(current_point.idx, level);
            links_iter.for_each(|(link, vector)| links.push((link, vector)));

            links_scorer
                .score_points(links, limit)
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
