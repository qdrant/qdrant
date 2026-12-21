use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use common::ambient::ThreadPoolExt;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::generic_consts::Random;
use common::types::{PointOffsetType, ScoredPointOffset};
use parking_lot::RwLock;
use rayon::ThreadPool;
use rayon::iter::{IndexedParallelIterator as _, IntoParallelIterator as _, ParallelIterator as _};

use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::graph_layers::GraphLayers;
use crate::index::hnsw_index::graph_layers_builder::{GraphLayersBuilder, LockedLayersContainer};
use crate::index::hnsw_index::hnsw::HNSW_BUILD_MAX_PAR_LEN;
use crate::index::hnsw_index::links_container::{ItemsBuffer, LinksContainer};
use crate::index::visited_pool::VisitedPool;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;
use crate::vector_storage::{RawScorer, VectorStorageEnum, VectorStorageRead, new_raw_scorer};

pub struct GraphLayersHealer<'a> {
    links_layers: Vec<LockedLayersContainer>,
    to_heal: Vec<(PointOffsetType, usize)>,
    old_to_new: &'a [Option<PointOffsetType>],
    hnsw_m: HnswM,
    ef_construct: usize,
    visited_pool: VisitedPool,
}

impl<'a> GraphLayersHealer<'a> {
    pub fn new(
        graph_layers: &GraphLayers,
        old_to_new: &'a [Option<PointOffsetType>],
        ef_construct: usize,
    ) -> Self {
        let mut to_heal = Vec::new();
        let links_layers = {
            graph_layers.links.to_edges_impl(|point_id, level| {
                let level_m = graph_layers.hnsw_m.level_m(level);
                let mut container = LinksContainer::with_capacity(level_m);
                container.fill_from(graph_layers.links.links(point_id, level).take(level_m));
                if container
                    .iter()
                    .any(|neighbor| old_to_new[neighbor as usize].is_none())
                {
                    to_heal.push((point_id, level));
                }
                RwLock::new(container)
            })
        };

        Self {
            links_layers,
            to_heal,
            old_to_new,
            hnsw_m: graph_layers.hnsw_m,
            ef_construct,
            visited_pool: VisitedPool::new(),
        }
    }

    /// Number of `(point, level)` pairs [`Self::heal`] is going to process.
    pub fn to_heal_count(&self) -> usize {
        self.to_heal.len()
    }

    fn point_deleted(&self, point: PointOffsetType) -> bool {
        self.old_to_new[point as usize].is_none()
    }

    /// Greedy search for non-deleted points accessible through deleted points.
    ///
    /// Unlike the regular search ([`search_on_level`]) which:
    /// - BFS (queue-based).
    /// - Deleted points are ignored.
    /// - Non-deleted points are added into the result AND the search queue.
    ///
    /// This method:
    /// - DFS (stack-based).
    /// - Deleted points are added into the search queue, but not into the
    ///   result.
    /// - Non-deleted points are added into the result, but not into the search
    ///   queue.
    ///
    /// In other words, we search in the scope of deleted points, but
    /// we want to use points on the border between deleted and non-deleted as candidates
    /// for the shortcut.
    ///
    /// [`search_on_level`]: crate::index::hnsw_index::graph_layers::GraphLayersBase::search_on_level
    fn search_shortcuts_on_level(
        &self,
        offset: PointOffsetType,
        level: usize,
        scorer: &dyn RawScorer,
    ) -> OperationResult<FixedLengthPriorityQueue<ScoredPointOffset>> {
        let mut visited_list = self.visited_pool.get(self.links_layers.len());

        // Result of the search is stored here.
        let mut nearest = FixedLengthPriorityQueue::<ScoredPointOffset>::new(self.ef_construct);

        let limit = self.hnsw_m.level_m(level);

        let mut neighbours: Vec<PointOffsetType> = Vec::with_capacity(2 * limit);
        let mut scores_buffer = Vec::with_capacity(limit);

        // Candidates for the search stack.
        // ToDo: Try later, instead of using stack, we can use proper priority queue
        // ToDo: So that in the deleted sub-graph we can navigate towards the point with better scores
        let mut pending = Vec::new();

        // Find entry into "deleted" sub-graph, do not consider non-deleted neighbors
        // as they already connected to the "healing" point.
        visited_list.check_and_update_visited(offset);
        {
            let links = self.links_layers[offset as usize][level].read();
            for &point in links.links() {
                if self.point_deleted(point) {
                    neighbours.push(point);
                } else {
                    visited_list.check_and_update_visited(point);
                }
            }
        }
        if scores_buffer.len() < neighbours.len() {
            scores_buffer.resize(neighbours.len(), 0.0);
        }
        scorer.score_points_scattered(&neighbours, &mut scores_buffer[..neighbours.len()])?;
        pending.extend(
            neighbours
                .iter()
                .zip(&scores_buffer)
                .map(|(&idx, &score)| ScoredPointOffset { idx, score }),
        );

        // At this moment `pending` is initialized with at least one deleted point,
        // now we need to find borders of all "deleted" points sub-graphs
        while let Some(candidate) = pending.pop() {
            if nearest.is_full() && candidate.score < nearest.top().unwrap().score {
                // Stop the search branch early, if it is not promising
                continue;
            }
            if visited_list.check_and_update_visited(candidate.idx) {
                continue;
            }

            neighbours.clear();
            neighbours.extend(
                self.links_layers[candidate.idx as usize][level]
                    .read()
                    .links()
                    .iter()
                    .filter(|&&link| !visited_list.check(link)),
            );

            if scores_buffer.len() < neighbours.len() {
                scores_buffer.resize(neighbours.len(), 0.0);
            }

            scorer.score_points_scattered(&neighbours, &mut scores_buffer[..neighbours.len()])?;
            for (&idx, &score) in neighbours.iter().zip(&scores_buffer) {
                if !self.point_deleted(idx) {
                    // This point is on the "border", as it is reachable from the deleted
                    // And is not deleted itself. Mark it visited: it can be reachable
                    // from several deleted points, and must become a candidate only once.
                    visited_list.check_and_update_visited(idx);
                    nearest.push(ScoredPointOffset { idx, score });
                } else {
                    // This is just another deleted point
                    pending.push(ScoredPointOffset { idx, score });
                }
            }
        }

        Ok(nearest)
    }

    fn heal_point_on_level(
        &self,
        offset: PointOffsetType,
        level: usize,
        scorer: &dyn RawScorer,
    ) -> OperationResult<()> {
        let level_m = self.hnsw_m.level_m(level);

        // Get current links and filter out deleted ones
        let mut valid_links = Vec::with_capacity(level_m);
        valid_links.extend(
            self.links_layers[offset as usize][level]
                .read()
                .links()
                .iter()
                .filter(|&&idx| !self.point_deleted(idx)),
        );

        // First: generate list of candidates using shortcuts search
        let shortcuts = self.search_shortcuts_on_level(offset, level, scorer)?;

        // Second: process list of candidates with heuristic
        let mut container = LinksContainer::with_capacity(level_m);
        let scorer_fn = |a, b| scorer.score_internal(a, b);
        // Points are healed in parallel, and healing another point can insert a backlink into
        // this point's links after `valid_links` were read. A shortcut search started after
        // that does not see it as a neighbor, so the shortcuts can repeat a valid link.
        container.fill_from_sorted_with_heuristic(
            shortcuts
                .into_iter_sorted()
                .filter(|shortcut| !valid_links.contains(&shortcut.idx)),
            level_m - valid_links.len(),
            scorer_fn,
        );
        for &link in &valid_links {
            container.push(link);
        }
        let container = container.into_vec();

        self.links_layers[offset as usize][level]
            .write()
            .fill_from(container.iter().copied());

        // Insert backlinks.
        let mut items = ItemsBuffer::default();
        for other_point in container {
            let mut other_container = self.links_layers[other_point as usize][level].write();
            if !other_container.iter().any(|link| link == offset) {
                other_container.connect_with_heuristic(
                    offset,
                    other_point,
                    level_m,
                    scorer_fn,
                    &mut items,
                );
            }
        }
        Ok(())
    }

    pub fn heal(
        &mut self,
        pool: &ThreadPool,
        vector_storage: &VectorStorageEnum,
        quantized_vectors: Option<&QuantizedVectors>,
        stopped: &AtomicBool,
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        let to_heal = std::mem::take(&mut self.to_heal);
        pool.ambient_install(|handoff| {
            to_heal
                .into_par_iter()
                .with_max_len(HNSW_BUILD_MAX_PAR_LEN)
                .try_for_each(|(offset, level)| {
                    check_process_stopped(stopped)?;

                    let _scope = handoff.enter_guard();
                    let query = vector_storage
                        .get_vector::<Random>(offset)
                        .as_vec_ref()
                        .into();
                    let scorer = if let Some(quantized_vectors) = quantized_vectors {
                        quantized_vectors.raw_scorer(query)?
                    } else {
                        new_raw_scorer(query, vector_storage)?
                    };
                    self.heal_point_on_level(offset, level, scorer.as_ref())?;
                    counter.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
        })
    }

    pub fn save_into_builder(self, builder: &GraphLayersBuilder) {
        for (old_offset, layers) in self.links_layers.into_iter().enumerate() {
            let Some(new_offset) = self.old_to_new[old_offset] else {
                continue;
            };

            let links_by_level = layers
                .into_iter()
                .map(|layer| {
                    layer
                        .into_inner()
                        .into_vec()
                        .into_iter()
                        .filter_map(|link| self.old_to_new[link as usize])
                        .collect()
                })
                .collect();

            builder.add_new_point(new_offset, links_by_level);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_types::vectors::{QueryVector, VectorRef};
    use crate::types::Distance;
    use crate::vector_storage::VectorStorage as _;
    use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;

    /// A live point reachable from the healed point through several deleted points must become
    /// a single link. With `Dot`, the link heuristic does not drop a repeated candidate `x`
    /// when `x·x < x·p`, so a repeat would end up in the graph, and a graph search would then
    /// return that point once per copy.
    #[test]
    fn border_point_reachable_through_several_deleted_points_is_linked_once() {
        let _scope = common::ambient::test_guard();

        const HEALED: PointOffsetType = 0;
        const DELETED_A: PointOffsetType = 1;
        const DELETED_B: PointOffsetType = 2;
        const BORDER: PointOffsetType = 3;

        // `border·healed` (10) is larger than `border·border` (1).
        let vectors: [[f32; 2]; 4] = [[10.0, 0.0], [0.5, 0.5], [0.6, 0.4], [1.0, 0.0]];
        let mut storage = new_volatile_dense_vector_storage(2, Distance::Dot);
        for (offset, vector) in vectors.iter().enumerate() {
            storage
                .insert_vector(offset as PointOffsetType, VectorRef::from(&vector[..]))
                .unwrap();
        }

        // Level 0 only: the healed point reaches the border point through both deleted points.
        let links: [&[PointOffsetType]; 4] = [
            &[DELETED_A, DELETED_B],
            &[HEALED, BORDER],
            &[HEALED, BORDER],
            &[DELETED_A, DELETED_B],
        ];
        let links_layers = links
            .iter()
            .map(|point_links| {
                let mut container = LinksContainer::with_capacity(4);
                container.fill_from(point_links.iter().copied());
                vec![RwLock::new(container)]
            })
            .collect();
        let old_to_new = [Some(0), None, None, Some(1)];
        let healer = GraphLayersHealer {
            links_layers,
            to_heal: vec![(HEALED, 0)],
            old_to_new: &old_to_new,
            hnsw_m: HnswM::new(4, 4),
            ef_construct: 16,
            visited_pool: VisitedPool::new(),
        };

        let query = QueryVector::from(vectors[HEALED as usize].to_vec());
        let scorer = new_raw_scorer(query, &storage).unwrap();

        let shortcuts = healer
            .search_shortcuts_on_level(HEALED, 0, scorer.as_ref())
            .unwrap()
            .into_iter_sorted()
            .map(|scored| scored.idx)
            .collect::<Vec<_>>();
        assert_eq!(shortcuts, vec![BORDER]);

        healer
            .heal_point_on_level(HEALED, 0, scorer.as_ref())
            .unwrap();
        let healed_links = healer.links_layers[HEALED as usize][0]
            .read()
            .links()
            .to_vec();
        assert_eq!(healed_links, vec![BORDER]);
    }
}
