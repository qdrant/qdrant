//! Batched-IO ACORN-1 search on one level, for graphs with inline vectors.

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{CheckItem, ConditionChecker, Rest, Select};
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::types::{PointOffsetType, ScoreType, ScoredPointOffset};
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::Link;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::graph_layers::evenly_spaced;
use crate::index::hnsw_index::point_scorer::FilteredBytesScorer;
use crate::index::hnsw_index::search_context::SearchContext;
use crate::vector_storage::query_scorer::QueryScorerBytes;

impl<S: UniversalRead> GraphLayersBatched<S> {
    /// Batched version of
    /// [`crate::index::hnsw_index::graph_layers::GraphLayersWithVectors::search_on_level_acorn_with_vectors`].
    ///
    /// Same rounds as [`Self::search_on_level_acorn`], but neighbors are
    /// scored with the link vectors of the entry they were found in (the
    /// candidate for 1-hop, the bridge for 2-hop neighbors), and results are
    /// scored with base vectors, as [`Self::search_on_level_with_vectors`]
    /// does. Link vectors are only available while an entry is parsed, so
    /// every unvisited neighbor is scored then, before filtering.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_on_level_acorn_with_vectors(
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
        // See `GraphLayers::search_on_level_acorn` for the invariants of the
        // two visited lists.
        let mut hop1_visited_list = self.visited_pool.get(self.num_points());
        let mut hop2_visited_list = self.visited_pool.get(self.num_points());

        let mut links_search_context =
            SearchContext::with_entries(ef, level_entries, &mut hop1_visited_list);
        let mut base_search_context = SearchContext::new(ef);

        // Same limits as in `search_on_level_acorn`.
        let m = self.hnsw_m.level_m(level);
        let (hop1_limit, hop2_limit, capacity);
        if m != 0 {
            hop1_limit = m;
            hop2_limit = m;
            capacity = hop1_limit * links_batch_size;
        } else {
            hop1_limit = usize::MAX;
            hop2_limit = usize::MAX;
            capacity = 16 * links_batch_size; // Guess: payload_m = 16
        }
        let hop1_tail_limit = hop1_limit;

        #[derive(Clone, Copy)]
        struct Hop1Link {
            id: PointOffsetType,
            source_idx: u32,
            dest_idx: u32,
            is_match: bool,
            score: ScoreType,
        }

        let mut batch = Vec::with_capacity(links_batch_size);
        let mut hop1_links = Vec::with_capacity(2 * capacity);
        let mut unchecked_hop1 = Vec::with_capacity(2 * capacity);
        let mut unchecked_hop2 = Vec::with_capacity(2 * capacity);
        let mut to_score = Vec::with_capacity(capacity);
        let mut to_explore = Vec::with_capacity(capacity);
        let mut tail_bridges = Vec::new();

        let mut round = 0;
        loop {
            check_process_stopped(is_stopped)?;

            // Same as in `search_on_level_with_vectors`: the first candidate
            // below the lower bound is read too, for its base vector.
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
            hop1_links.clear();
            unchecked_hop1.clear();

            // Score base vectors, collect and score 1-hop neighbors.
            self.links.links_with_vectors(
                arena,
                &batch,
                level,
                |source_idx, base_vector, links_iter, link_vectors| {
                    base_search_context.process_candidate(ScoredPointOffset {
                        idx: batch[source_idx],
                        score: base_scorer.score_bytes(base_vector),
                    });
                    if source_idx >= expand_count {
                        return Ok(());
                    }
                    for ((dest_idx, hop1), link_vector) in links_iter.enumerate().zip(link_vectors)
                    {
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
                                score: links_scorer.scorer_bytes.score_bytes(link_vector),
                            });
                        }
                    }
                    Ok(())
                },
            )?;
            if expand_count == 0 {
                break;
            }

            // Split 1-hop neighbors into matches and non-matches.
            let n = links_scorer.filters.check_batched(
                &mut unchecked_hop1,
                Select::Matches,
                Rest::Discard,
            )?;
            for link in &unchecked_hop1[..n] {
                hop1_links[link.position as usize].is_match = true;
            }

            // Select 1-hop neighbors per candidate, as in `search_on_level_acorn`.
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
                        to_score.push(ScoredPointOffset {
                            idx: l.id,
                            score: l.score,
                        });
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

            // Collect and score 2-hop neighbors (neighbors of neighbors)
            if !to_explore.is_empty() {
                unchecked_hop2.clear();
                self.links.links_with_vectors(
                    arena,
                    &to_explore,
                    level,
                    |bridge_idx, _base_vector, links_iter, link_vectors| {
                        for (hop2, link_vector) in links_iter.zip(link_vectors) {
                            if !hop1_visited_list.check(hop2)
                                && !hop2_visited_list.check_and_update_visited(hop2)
                            {
                                unchecked_hop2.push(ScoredLink {
                                    id: hop2,
                                    source: bridge_idx as u32,
                                    rank: unchecked_hop2.len() as u32,
                                    score: links_scorer.scorer_bytes.score_bytes(link_vector),
                                });
                            }
                        }
                        Ok(())
                    },
                )?;

                let n = links_scorer.filters.check_batched(
                    &mut unchecked_hop2,
                    Select::Matches,
                    Rest::Discard,
                )?;

                // Same as `admit_matches`, but keeps the scores.
                let matches = &mut unchecked_hop2[..n];
                matches.sort_unstable_by_key(|link| link.rank);
                let quotas = arena.alloc_slice_fill_with(to_explore.len(), |_| hop2_limit);
                for link in &*matches {
                    let quota = &mut quotas[link.source as usize];
                    if *quota == 0 {
                        hop2_visited_list.unvisit(link.id);
                    } else {
                        *quota -= 1;
                        hop1_visited_list.check_and_update_visited(link.id);
                        to_score.push(ScoredPointOffset {
                            idx: link.id,
                            score: link.score,
                        });
                    }
                }
            }

            for &scored_point in &to_score {
                links_search_context.process_candidate(scored_point);
            }
        }

        Ok(base_search_context.nearest)
    }
}

/// A [`SourceLink`](super::helpers::SourceLink) scored with its link vector.
#[derive(Clone, Copy, Debug)]
struct ScoredLink {
    id: PointOffsetType,
    /// Position of the bridge in the array of bridges read.
    source: u32,
    /// Position among the links read. Links of one bridge keep their storage order.
    rank: u32,
    score: ScoreType,
}

impl CheckItem for ScoredLink {
    fn point_id(self) -> PointOffsetType {
        self.id
    }
}
