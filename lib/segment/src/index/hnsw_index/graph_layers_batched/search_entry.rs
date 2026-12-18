//! Greedy descent through the upper levels to the entry point of level 0.

use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::condition_checker::{ConditionChecker, Rest, Select};
use common::types::ScoredPointOffset;
use common::universal_io::UniversalRead;

use super::GraphLayersBatched;
use super::helpers::{Link, nth};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::common::utils::rev_range;
use crate::index::hnsw_index::entry_points::EntryPoint;
use crate::index::hnsw_index::point_scorer::{FilteredBytesScorer, FilteredScorer};
use crate::vector_storage::RawScorer;

impl<S: UniversalRead> GraphLayersBatched<S> {
    /// Counterpart of [`crate::index::hnsw_index::graph_layers::GraphLayersBase::search_entry`].
    pub(super) fn search_entry(
        &self,
        entry_point: EntryPoint,
        target_level: usize,
        points_scorer: &mut FilteredScorer,
        is_stopped: &AtomicBool,
        arena: &mut stumpalo::Arena,
    ) -> OperationResult<ScoredPointOffset> {
        let mut links = Vec::with_capacity(2 * self.hnsw_m.level_m(0));
        let unfiltered = points_scorer.filters().is_unfiltered();
        let mut current_point = ScoredPointOffset {
            idx: entry_point.point_id,
            score: points_scorer.score_point(entry_point.point_id)?,
        };
        for level in rev_range(entry_point.level, target_level) {
            trace::mark!("entry_level {level} begin");
            let limit = self.hnsw_m.level_m(level);
            // Without main links (`m` = 0), a graph has only payload links.
            let main_only = unfiltered && limit != 0;

            let mut changed = true;
            while changed {
                changed = false;
                check_process_stopped(is_stopped)?;

                arena.reset();
                links.clear();
                self.links
                    .links(arena, &[current_point.idx], level, |_, links_it| {
                        if main_only {
                            links.extend(links_it.sorted_only())
                        } else {
                            links.extend(links_it)
                        }
                    })?;

                points_scorer
                    .score_points(&mut links, limit)?
                    .for_each(|score_point| {
                        if score_point.score > current_point.score {
                            changed = true;
                            current_point = score_point;
                        }
                    });
            }
        }
        Ok(current_point)
    }

    /// Batched version of
    /// [`crate::index::hnsw_index::graph_layers::GraphLayersWithVectors::search_entry_with_vectors`].
    pub(super) fn search_entry_with_vectors(
        &self,
        entry_point: EntryPoint,
        target_level: usize,
        links_scorer_raw: &dyn RawScorer,
        links_scorer: &FilteredBytesScorer,
        is_stopped: &AtomicBool,
        arena: &mut stumpalo::Arena,
    ) -> OperationResult<ScoredPointOffset> {
        let mut links = Vec::with_capacity(2 * self.hnsw_m.level_m(0));
        let mut current_point = ScoredPointOffset {
            idx: entry_point.point_id,
            score: links_scorer_raw.score_point(entry_point.point_id)?,
        };
        for level in rev_range(entry_point.level, target_level) {
            trace::mark!("entry_level {level} begin");
            let limit = self.hnsw_m.level_m(level);
            let member_limit = if limit == 0 { usize::MAX } else { limit };

            let mut changed = true;
            while changed {
                changed = false;
                check_process_stopped(is_stopped)?;

                arena.reset();
                self.links.links_with_vectors(
                    arena,
                    &[current_point.idx],
                    level,
                    |_, _base_vector, links_iter, link_vectors| {
                        links.clear();
                        links.reserve(links_iter.size_hint().0);
                        for (position, id) in links_iter.enumerate() {
                            let position = position as u32;
                            links.push(Link { id, position });
                        }

                        let n = links_scorer.filters.check_batched(
                            &mut links,
                            Select::Matches,
                            Rest::Discard,
                        )?;

                        for link in &links[..n.min(member_limit)] {
                            let score = links_scorer
                                .scorer_bytes
                                .score_bytes(nth(&link_vectors, link.position as usize));
                            if score > current_point.score {
                                changed = true;
                                current_point = ScoredPointOffset {
                                    idx: link.id,
                                    score,
                                };
                            }
                        }
                        Ok(())
                    },
                )?;
            }
        }
        Ok(current_point)
    }
}
