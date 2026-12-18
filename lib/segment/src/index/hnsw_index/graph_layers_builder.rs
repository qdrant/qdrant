use std::borrow::Cow;
use std::cmp::{max, min};
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use bitvec::vec::BitVec;
use common::bitvec::BitSliceExt;
use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
use common::flags::feature_flags;
use common::fs::{atomic_save, atomic_save_bin};
use common::types::{PointOffsetType, ScoredPointOffset};
use common::universal_io::MmapFs;
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use rand::distr::Uniform;
use rand::{Rng, RngExt};

use super::HnswM;
use super::graph_layers::GraphLayerData;
use super::graph_links::{GraphLinks, GraphLinksFormatParam};
use super::links_container::{ItemsBuffer, LinksContainer};
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::entry_points::EntryPoints;
#[cfg(test)]
use crate::index::hnsw_index::graph_layers::SearchAlgorithm;
use crate::index::hnsw_index::graph_layers::{GraphLayers, GraphLayersBase};
use crate::index::hnsw_index::graph_links::{
    GraphLinksFormat, GraphLinksResidency, UpperReindexFile, save_upper_reindex,
    serialize_graph_links,
};
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::index::visited_pool::{VisitedListHandle, VisitedPool};
use crate::vector_storage::InternalScoreEquivalence;

pub type LockedLinkContainer = RwLock<LinksContainer>;
pub type LockedLayersContainer = Vec<LockedLinkContainer>;

/// Same as `GraphLayers`,  but allows to build in parallel
/// Convertible to `GraphLayers`
pub struct GraphLayersBuilder {
    max_level: AtomicUsize,
    hnsw_m: HnswM,
    ef_construct: usize,
    // Factor of level probability
    level_factor: f64,
    // Exclude points according to "not closer than base" heuristic?
    use_heuristic: bool,
    links_layers: Vec<LockedLayersContainer>,
    entry_points: Mutex<EntryPoints>,

    // Fields used on construction phase only
    visited_pool: VisitedPool,

    // List of bool flags, which defines if the point is already indexed or not
    ready_list: BitVec<AtomicUsize>,
}

impl GraphLayersBase for GraphLayersBuilder {
    fn get_visited_list_from_pool(&self) -> VisitedListHandle<'_> {
        self.visited_pool.get(self.num_points())
    }

    fn for_each_link<F>(&self, point_id: PointOffsetType, level: usize, mut f: F)
    where
        F: FnMut(PointOffsetType),
    {
        let links = self.links_layers[point_id as usize][level].read();
        for link in links.iter() {
            if self.ready_list[link as usize] {
                f(link);
            }
        }
    }

    fn try_for_each_link<F>(
        &self,
        point_id: PointOffsetType,
        level: usize,
        mut f: F,
    ) -> ControlFlow<(), ()>
    where
        F: FnMut(PointOffsetType) -> ControlFlow<(), ()>,
    {
        let links = self.links_layers[point_id as usize][level].read();
        for link in links.iter() {
            if self.ready_list[link as usize] {
                f(link)?;
            }
        }
        ControlFlow::Continue(())
    }

    fn get_m(&self, level: usize) -> usize {
        self.hnsw_m.level_m(level)
    }
}

/// Budget of how many checks have to be done at minimum to consider subgraph-connectivity approximation correct.
const SUBGRAPH_CONNECTIVITY_SEARCH_BUDGET: usize = 64;

impl GraphLayersBuilder {
    pub fn get_entry_points(&self) -> MutexGuard<'_, EntryPoints> {
        self.entry_points.lock()
    }

    /// For a given sub-graph defined by points, returns connectivity estimation.
    /// How it works:
    ///  - Select entry point, it would be a point with the highest level. If there are several, pick first one.
    ///  - Start Breadth-First Search (BFS) from the entry point, on each edge flip a coin to decide if the edge is removed or not.
    ///  - Count number of nodes reachable from the entry point.
    ///  - Use visited points as entry points for the next layer below and repeat until layer 0 has reached.
    ///  - Return the fraction of reachable nodes to the total number of nodes in the sub-graph.
    ///
    /// Coin probability `q` is a parameter of this function. By default, it is 0.5.
    pub fn subgraph_connectivity<R: Rng + ?Sized>(
        &self,
        rng: &mut R,
        points: &[PointOffsetType],
        q: f32,
    ) -> f32 {
        if points.is_empty() {
            return 1.0;
        }

        let max_point_id = *points.iter().max().unwrap();

        let mut visited: BitVec = BitVec::repeat(false, max_point_id as usize + 1);
        let mut point_selection: BitVec = BitVec::repeat(false, max_point_id as usize + 1);

        for point_id in points {
            point_selection.set(*point_id as usize, true);
        }

        // Try to get entry point from the entry points list
        // If not found, select the point with the highest level
        let entry_point = self
            .entry_points
            .lock()
            .get_random_entry_point(rng, |point_id| {
                point_selection.get_bit(point_id as usize).unwrap_or(false)
            })
            .map(|ep| ep.point_id);

        // Select entry point by selecting the point with the highest level
        let entry_point = entry_point.unwrap_or_else(|| {
            points
                .iter()
                .max_by_key(|point_id| self.links_layers[**point_id as usize].len())
                .cloned()
                .unwrap()
        });
        let entry_layer = self.get_point_level(entry_point);

        let mut queue: Vec<u32> = vec![];

        // Amount of points reached when searching the graph.
        let mut reached_points = 1;

        // Total points visited (also across retries).
        let mut spent_budget = 0;

        // Retry loop, in case some budget is left.
        loop {
            let budget_before_iteration = spent_budget;
            visited.set(entry_point as usize, true);

            // Points visited in the previous layer (Get used as entry point in the iteration over the next layer)
            let mut previous_visited_points = vec![entry_point];

            // For each layer in HNSW lower than the entry point layer
            for current_layer in (0..=entry_layer).rev() {
                // Set entry points to visited points of previous layer.
                queue.extend_from_slice(&previous_visited_points);

                // Do BFS through all points on the current layer.
                while let Some(current_point) = queue.pop() {
                    let links = self.links_layers[current_point as usize][current_layer].read();

                    for link in links.iter() {
                        spent_budget += 1;

                        // Flip a coin to decide if the edge is removed or not
                        let coin_flip = rng.random_range(0.0..1.0);
                        if coin_flip < q {
                            continue;
                        }

                        let is_selected = point_selection.get_bit(link as usize).unwrap_or(false);
                        let is_visited = visited.get_bit(link as usize).unwrap_or(false);

                        if !is_visited && is_selected {
                            visited.set(link as usize, true);
                            reached_points += 1;
                            queue.push(link);
                            previous_visited_points.push(link);
                        }
                    }
                }
            }

            // Budget exhausted, don't retry. Also stop if this iteration made no
            // progress: BFS traversed zero edges, so retrying cannot discover more
            // (the graph is immutable and coin flips only gate enumerated links).
            if spent_budget > SUBGRAPH_CONNECTIVITY_SEARCH_BUDGET
                || spent_budget == budget_before_iteration
            {
                break;
            }

            queue.clear();
            reached_points = 1; // Reset reached points
            visited.fill(false);
        }

        reached_points as f32 / points.len() as f32
    }

    pub fn into_graph_layers(
        self,
        path: &Path,
        format_param: GraphLinksFormatParam,
        cold: bool,
    ) -> OperationResult<GraphLayers> {
        let links_path = GraphLayers::get_links_path(path, format_param.as_format());

        let edges = Self::links_layers_to_edges(self.links_layers);
        // Save memory by serializing directly to disk, then re-loading as mmap.
        atomic_save(&links_path, |writer| {
            serialize_graph_links(edges, format_param, self.hnsw_m, writer)
        })?;
        // Keep the links cold (lazily on disk) when configured so; otherwise
        // pre-populate the page cache (cheap: the pages were just written).
        // Never pin the links in heap here, so that the just-built index has
        // the same, single-copy residency as one loaded from disk.
        let residency = if cold {
            GraphLinksResidency::Cold
        } else {
            GraphLinksResidency::Cached
        };
        let links =
            GraphLinks::load_universal(&MmapFs, &links_path, format_param.as_format(), residency)?;
        // The batched reader (`GraphLinksFile`) of serverless deployments
        // loads the reindex entries of levels > 0 from a compact sidecar.
        // It only reads compressed formats.
        let upper_reindex_file = if feature_flags().serverless_compatible() {
            match format_param.as_format() {
                GraphLinksFormat::Compressed | GraphLinksFormat::CompressedWithVectors => {
                    save_upper_reindex(path, &links)?;
                    UpperReindexFile::Present
                }
                GraphLinksFormat::Plain => UpperReindexFile::Absent,
            }
        } else {
            UpperReindexFile::Absent
        };

        let entry_points = self.entry_points.into_inner();

        let data = GraphLayerData {
            m: self.hnsw_m.m,
            m0: self.hnsw_m.m0,
            ef_construct: self.ef_construct,
            entry_points: Cow::Borrowed(&entry_points),
        };
        atomic_save_bin(&GraphLayers::get_path(path), &data)?;

        Ok(GraphLayers {
            hnsw_m: self.hnsw_m,
            links,
            entry_points,
            visited_pool: self.visited_pool,
            residency,
            upper_reindex_file,
        })
    }

    #[cfg(feature = "testing")]
    pub fn into_graph_layers_ram(self, format_param: GraphLinksFormatParam<'_>) -> GraphLayers {
        let edges = Self::links_layers_to_edges(self.links_layers);
        GraphLayers {
            hnsw_m: self.hnsw_m,
            links: GraphLinks::new_from_edges(edges, format_param, self.hnsw_m).unwrap(),
            entry_points: self.entry_points.into_inner(),
            visited_pool: self.visited_pool,
            residency: GraphLinksResidency::Pinned,
            upper_reindex_file: UpperReindexFile::Absent,
        }
    }

    fn links_layers_to_edges(link_layers: Vec<LockedLayersContainer>) -> Vec<Vec<Vec<u32>>> {
        link_layers
            .into_iter()
            .map(|l| l.into_iter().map(|l| l.into_inner().into_vec()).collect())
            .collect()
    }

    #[cfg(feature = "gpu")]
    pub fn hnsw_m(&self) -> HnswM {
        self.hnsw_m
    }

    #[cfg(feature = "gpu")]
    pub fn ef_construct(&self) -> usize {
        self.ef_construct
    }

    #[cfg(feature = "gpu")]
    pub fn links_layers(&self) -> &[LockedLayersContainer] {
        &self.links_layers
    }

    #[cfg(feature = "gpu")]
    pub fn fill_ready_list(&mut self) {
        self.ready_list.fill(true);
    }

    #[cfg(feature = "gpu")]
    pub fn set_ready(&mut self, point_id: PointOffsetType) -> bool {
        self.ready_list.replace(point_id as usize, true)
    }

    pub fn new_with_params(
        num_vectors: usize, // Initial number of points in index
        hnsw_m: HnswM,
        ef_construct: usize,
        entry_points_num: usize, // Depends on number of points
        use_heuristic: bool,
        reserve: bool,
    ) -> Self {
        let links_layers = std::iter::repeat_with(|| {
            let capacity = if reserve { hnsw_m.m0 } else { 0 };
            vec![RwLock::new(LinksContainer::with_capacity(capacity))]
        })
        .take(num_vectors)
        .collect();

        let ready_list = BitVec::repeat(false, num_vectors);

        Self {
            max_level: AtomicUsize::new(0),
            hnsw_m,
            ef_construct,
            level_factor: 1.0 / (max(hnsw_m.m, 2) as f64).ln(),
            use_heuristic,
            links_layers,
            entry_points: Mutex::new(EntryPoints::new(entry_points_num)),
            visited_pool: VisitedPool::new(),
            ready_list,
        }
    }

    pub fn new(
        num_vectors: usize, // Initial number of points in index
        hnsw_m: HnswM,
        ef_construct: usize,
        entry_points_num: usize, // Depends on number of points
        use_heuristic: bool,
    ) -> Self {
        Self::new_with_params(
            num_vectors,
            hnsw_m,
            ef_construct,
            entry_points_num,
            use_heuristic,
            true,
        )
    }

    pub fn merge_from_other(&mut self, other: GraphLayersBuilder) {
        self.max_level.fetch_max(
            other.max_level.into_inner(),
            std::sync::atomic::Ordering::Relaxed,
        );
        let mut visited_list = self.visited_pool.get(self.num_points());
        if other.links_layers.len() > self.links_layers.len() {
            self.links_layers
                .resize_with(other.links_layers.len(), Vec::new);
        }
        for (point_id, layers) in other.links_layers.into_iter().enumerate() {
            Self::merge_point_links(
                &mut self.links_layers[point_id],
                layers.into_iter().map(RwLock::into_inner),
                &mut visited_list,
            );
        }
        self.entry_points
            .get_mut()
            .merge_from_other(other.entry_points.into_inner());
    }

    /// Append `other_layers` to one point's `current_layers`, skipping links it already has.
    fn merge_point_links(
        current_layers: &mut LockedLayersContainer,
        other_layers: impl IntoIterator<Item = LinksContainer>,
        visited_list: &mut VisitedListHandle,
    ) {
        for (level, other_links) in other_layers.into_iter().enumerate() {
            if current_layers.len() <= level {
                current_layers.push(RwLock::new(other_links));
                continue;
            }
            visited_list.next_iteration();
            let current_links = current_layers[level].get_mut();
            current_links.iter().for_each(|x| {
                visited_list.check_and_update_visited(x);
            });
            for other_link in other_links.into_vec() {
                if !visited_list.check_and_update_visited(other_link) {
                    current_links.push(other_link);
                }
            }
        }
    }

    /// Merge the links of a payload block built in its own id space: `block` numbers the
    /// block's points `0..to_global.len()`, and `to_global` maps them to segment ids.
    ///
    /// Same result as merging a segment-sized builder with [`Self::merge_from_other`], but visits
    /// only the block's points.
    pub fn merge_block(&mut self, block: GraphLayersBuilder, to_global: &[PointOffsetType]) {
        debug_assert_eq!(block.links_layers.len(), to_global.len());
        for (local_id, layers) in block.links_layers.into_iter().enumerate() {
            let current_layers = &mut self.links_layers[to_global[local_id] as usize];
            for (level, block_links) in layers.into_iter().enumerate() {
                let current_links = current_layers[level].get_mut();
                for local_link in block_links.into_inner().into_vec() {
                    let link = to_global[local_link as usize];
                    // A point holds a few dozen links at most, so a scan is cheap.
                    if !current_links.links().contains(&link) {
                        current_links.push(link);
                    }
                }
            }
        }
        self.entry_points
            .get_mut()
            .merge_translated(block.entry_points.into_inner(), to_global);
    }

    fn num_points(&self) -> usize {
        self.links_layers.len()
    }

    /// Number of points the builder has links for.
    #[cfg(feature = "remote-indexing")]
    pub(crate) fn links_layers_len(&self) -> usize {
        self.links_layers.len()
    }

    /// Replace the entry points, e.g. with those of a graph built elsewhere.
    #[cfg(feature = "remote-indexing")]
    pub(crate) fn set_entry_points(&mut self, entry_points: EntryPoints) {
        *self.entry_points.get_mut() = entry_points;
    }

    /// Generate random level for a new point, according to geometric distribution
    pub fn get_random_layer<R>(&self, rng: &mut R) -> usize
    where
        R: Rng + ?Sized,
    {
        let distribution = Uniform::new(0.0, 1.0).unwrap();
        let sample: f64 = rng.sample(distribution);
        Self::level_from_sample(sample, self.level_factor)
    }

    /// Map a uniform `[0, 1)` sample to a geometric level.
    ///
    /// With `level_factor = 1 / ln(m)`, `floor` gives `P(level >= l) = m^-l`,
    /// the distribution from the HNSW paper: 1 in `m` points reaches level 1.
    /// Rounding instead would give `m^-(l - 0.5)`, putting 4x as many points on
    /// level 1 at `m = 16` and growing the upper layers with no search benefit.
    ///
    /// `Uniform::new(0.0, 1.0)` is half-open, so `sample` can be exactly `0.0`.
    /// `ln(0.0)` is `-inf`, and `(-(-inf) * factor).floor() as usize` saturates
    /// to `usize::MAX`, which then makes `set_levels` allocate unboundedly.
    /// Clamp to the smallest positive `f64` so the level stays bounded.
    fn level_from_sample(sample: f64, level_factor: f64) -> usize {
        let sample = sample.max(f64::MIN_POSITIVE);
        (-sample.ln() * level_factor).floor() as usize
    }

    pub(crate) fn get_point_level(&self, point_id: PointOffsetType) -> usize {
        self.links_layers[point_id as usize].len() - 1
    }

    pub fn set_levels(&mut self, point_id: PointOffsetType, level: usize) {
        if self.links_layers.len() <= point_id as usize {
            while self.links_layers.len() <= point_id as usize {
                self.links_layers.push(vec![]);
            }
        }
        let point_layers = &mut self.links_layers[point_id as usize];
        while point_layers.len() <= level {
            let links = LinksContainer::with_capacity(self.hnsw_m.level_m(level));
            point_layers.push(RwLock::new(links));
        }
        self.max_level
            .fetch_max(level, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn link_new_point(&self, point_id: PointOffsetType, mut points_scorer: FilteredScorer) {
        // Check if there is an suitable entry point
        //   - entry point level if higher or equal
        //   - it satisfies filters

        let level = self.get_point_level(point_id);

        let entry_point_opt = self
            .entry_points
            .lock()
            .get_entry_point(|point_id| points_scorer.filters().check_vector(point_id));
        if let Some(entry_point) = entry_point_opt {
            let mut level_entry = if entry_point.level > level {
                // The entry point is higher than a new point
                // Let's find closest one on same level

                // greedy search for a single closest point
                self.search_entry(
                    entry_point.point_id,
                    entry_point.level,
                    level,
                    &mut points_scorer,
                    &AtomicBool::new(false),
                )
                .unwrap()
            } else {
                ScoredPointOffset {
                    idx: entry_point.point_id,
                    score: points_scorer.score_internal(point_id, entry_point.point_id),
                }
            };
            // minimal common level for entry points
            let linking_level = min(level, entry_point.level);

            for curr_level in (0..=linking_level).rev() {
                level_entry = self.link_new_point_on_level(
                    point_id,
                    curr_level,
                    &mut points_scorer,
                    level_entry,
                );
            }
        } else {
            // New point is a new empty entry (for this filter, at least)
            // We can't do much here, so just quit
        }
        debug_assert!(
            !self.ready_list[point_id as usize],
            "Point {point_id} was already marked as ready"
        );
        self.ready_list.set_aliased(point_id as usize, true);
        self.entry_points
            .lock()
            .new_point(point_id, level, |point_id| {
                points_scorer.filters().check_vector(point_id)
            });
    }

    /// Add a new point using pre-existing links.
    /// Mutually exclusive with [`Self::link_new_point`].
    pub fn add_new_point(
        &self,
        point_id: PointOffsetType,
        links_by_level: Vec<Vec<PointOffsetType>>,
    ) {
        let level = self.get_point_level(point_id);
        debug_assert_eq!(links_by_level.len(), level + 1);

        for (level, neighbours) in links_by_level.iter().enumerate() {
            let mut links = self.links_layers[point_id as usize][level].write();
            links.fill_from(neighbours.iter().copied());
        }

        debug_assert!(
            !self.ready_list[point_id as usize],
            "Point {point_id} was already marked as ready"
        );
        self.ready_list.set_aliased(point_id as usize, true);
        self.entry_points
            .lock()
            .new_point(point_id, level, |_| true);
    }

    /// Links of a point on a level, including links to points that are not marked ready.
    pub(crate) fn links(
        &self,
        point_id: PointOffsetType,
        level: usize,
    ) -> RwLockReadGuard<'_, LinksContainer> {
        self.links_layers[point_id as usize][level].read()
    }

    /// Links of a point on a level, to change.
    pub(crate) fn links_mut(
        &self,
        point_id: PointOffsetType,
        level: usize,
    ) -> RwLockWriteGuard<'_, LinksContainer> {
        self.links_layers[point_id as usize][level].write()
    }

    /// Link a new point on a specific level.
    /// Returns an entry point for the level below.
    fn link_new_point_on_level(
        &self,
        point_id: PointOffsetType,
        curr_level: usize,
        points_scorer: &mut FilteredScorer,
        mut level_entry: ScoredPointOffset,
    ) -> ScoredPointOffset {
        let nearest = self
            .search_on_level(
                &[level_entry],
                curr_level,
                self.ef_construct,
                points_scorer,
                &AtomicBool::new(false),
            )
            .unwrap();

        if let Some(the_nearest) = nearest.iter_unsorted().max() {
            level_entry = *the_nearest;
        }

        if self.use_heuristic {
            self.link_with_heuristic(point_id, curr_level, points_scorer, nearest);
        } else {
            self.link_without_heuristic(point_id, curr_level, points_scorer, nearest);
        }

        level_entry
    }

    fn link_with_heuristic(
        &self,
        point_id: PointOffsetType,
        curr_level: usize,
        points_scorer: &FilteredScorer,
        nearest: FixedLengthPriorityQueue<ScoredPointOffset>,
    ) {
        let level_m = self.hnsw_m.level_m(curr_level);
        let scorer = |a, b| points_scorer.score_internal(a, b);

        let selected_nearest = {
            let iter = nearest.into_iter_sorted();
            let mut existing_links = self.links_layers[point_id as usize][curr_level].write();
            existing_links.fill_from_sorted_with_heuristic(iter, level_m, scorer);
            match points_scorer.internal_score_equivalence() {
                InternalScoreEquivalence::Equivalent => {}
                InternalScoreEquivalence::Divergent => existing_links.invalidate_heuristic_cache(),
            }
            existing_links.links().to_vec()
        };

        // Insert backlinks.
        let mut items = ItemsBuffer::default();
        for &other_point in &selected_nearest {
            self.links_layers[other_point as usize][curr_level]
                .write()
                .connect_with_heuristic(point_id, other_point, level_m, scorer, &mut items);
        }
    }

    fn link_without_heuristic(
        &self,
        point_id: PointOffsetType,
        curr_level: usize,
        points_scorer: &FilteredScorer,
        nearest: FixedLengthPriorityQueue<ScoredPointOffset>,
    ) {
        let level_m = self.hnsw_m.level_m(curr_level);
        let scorer = |a, b| points_scorer.score_internal(a, b);
        for nearest_point in nearest.iter_unsorted() {
            {
                let mut links = self.links_layers[point_id as usize][curr_level].write();
                links.connect(nearest_point.idx, point_id, level_m, scorer);
            }

            {
                let mut links = self.links_layers[nearest_point.idx as usize][curr_level].write();
                links.connect(point_id, nearest_point.idx, level_m, scorer);
            }
        }
    }

    /// This function returns average number of links per node in HNSW graph
    /// on specified level.
    ///
    /// Useful for:
    /// - estimating memory consumption
    /// - percolation threshold estimation
    /// - debugging
    pub fn get_average_connectivity_on_level(&self, level: usize) -> f32 {
        let mut sum = 0;
        let mut count = 0;
        for links in &self.links_layers {
            if links.len() > level {
                sum += links[level].read().links().len();
                count += 1;
            }
        }
        if count == 0 {
            0.0
        } else {
            sum as f32 / count as f32
        }
    }
}

#[cfg(test)]
mod tests {
    use common::ambient;
    use common::fixed_length_priority_queue::FixedLengthPriorityQueue;
    use itertools::Itertools;
    use rand::SeedableRng;
    use rand::prelude::SmallRng;
    use rstest::rstest;

    use super::*;
    use crate::fixtures::index_fixtures::{TestRawScorerProducer, random_vector};
    use crate::index::hnsw_index::graph_links::{GraphLinksFormat, normalize_links};
    use crate::index::hnsw_index::tests::create_graph_layer_fixture;
    use crate::types::Distance;
    use crate::vector_storage::{DEFAULT_STOPPED, VectorStorageRead as _};

    const M: usize = 8;

    #[test]
    fn get_random_layer_handles_zero_sample() {
        // A zero uniform sample used to make ln(0) = -inf and saturate the
        // level to usize::MAX; the clamp must keep it bounded.
        let level_factor = 1.0 / (M as f64).ln();
        let level = GraphLayersBuilder::level_from_sample(0.0, level_factor);
        assert!(
            level < 1024,
            "zero sample produced an unbounded level: {level}"
        );
        // A normal mid-range sample still yields a small level.
        assert!(GraphLayersBuilder::level_from_sample(0.5, level_factor) < 1024);
    }

    #[test]
    fn level_from_sample_level_boundaries() {
        // A point reaches level `l` exactly when `sample <= m^-l`.
        let m = M as f64;
        let level_factor = 1.0 / m.ln();
        let level = |sample: f64| GraphLayersBuilder::level_from_sample(sample, level_factor);

        assert_eq!(level(0.99), 0);
        assert_eq!(level(1.1 / m), 0);
        assert_eq!(level(0.9 / m), 1);
        assert_eq!(level(1.1 / (m * m)), 1);
        assert_eq!(level(0.9 / (m * m)), 2);
        // Rounding would put this sample on level 1 (`-ln(0.2) / ln(8) = 0.77`).
        assert_eq!(level(0.2), 0);
    }

    #[test]
    fn get_random_layer_follows_geometric_distribution() {
        let level_factor = 1.0 / (M as f64).ln();
        let distribution = Uniform::new(0.0, 1.0).unwrap();
        let mut rng = SmallRng::seed_from_u64(42);
        let samples: u32 = 1_000_000;

        let mut at_or_above = [0usize; 4];
        for _ in 0..samples {
            let sample: f64 = rng.sample(distribution);
            let level = GraphLayersBuilder::level_from_sample(sample, level_factor);
            for (l, count) in at_or_above.iter_mut().enumerate() {
                if level >= l {
                    *count += 1;
                }
            }
        }

        // `P(level >= l) = M^-l`
        for (l, &count) in at_or_above.iter().enumerate().skip(1) {
            let expected = f64::from(samples) * (M as f64).powi(-i32::try_from(l).unwrap());
            let observed = count as f64;
            let tolerance = 5.0 * expected.sqrt() + 1.0;
            assert!(
                (observed - expected).abs() <= tolerance,
                "level >= {l}: observed {observed}, expected {expected:.0} +- {tolerance:.0}",
            );
        }
    }

    #[cfg(not(windows))]
    fn parallel_graph_build<R>(
        num_vectors: usize,
        dim: usize,
        use_heuristic: bool,
        use_quantization: bool,
        distance: Distance,
        rng: &mut R,
    ) -> (TestRawScorerProducer, GraphLayersBuilder)
    where
        R: Rng + ?Sized,
    {
        use rayon::prelude::{IntoParallelIterator, ParallelIterator};
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();

        let m = M;
        let ef_construct = 16;
        let entry_points_num = 10;

        let vector_holder =
            TestRawScorerProducer::new(dim, distance, num_vectors, use_quantization, rng);

        let mut graph_layers = GraphLayersBuilder::new(
            num_vectors,
            HnswM::new2(m),
            ef_construct,
            entry_points_num,
            use_heuristic,
        );

        for idx in 0..(num_vectors as PointOffsetType) {
            let level = graph_layers.get_random_layer(rng);
            graph_layers.set_levels(idx, level);
        }
        pool.install(|| {
            (0..(num_vectors as PointOffsetType))
                .into_par_iter()
                .for_each(|idx| {
                    let _scope = ambient::test_guard();
                    let scorer = vector_holder.internal_scorer(idx);
                    graph_layers.link_new_point(idx, scorer);
                });
        });

        (vector_holder, graph_layers)
    }

    fn create_graph_layer<R>(
        num_vectors: usize,
        dim: usize,
        use_heuristic: bool,
        use_quantization: bool,
        distance: Distance,
        rng: &mut R,
    ) -> (TestRawScorerProducer, GraphLayersBuilder)
    where
        R: Rng + ?Sized,
    {
        let m = M;
        let ef_construct = 16;
        let entry_points_num = 10;

        let vector_holder =
            TestRawScorerProducer::new(dim, distance, num_vectors, use_quantization, rng);

        let mut graph_layers = GraphLayersBuilder::new(
            num_vectors,
            HnswM::new2(m),
            ef_construct,
            entry_points_num,
            use_heuristic,
        );

        for idx in 0..(num_vectors as PointOffsetType) {
            let level = graph_layers.get_random_layer(rng);
            graph_layers.set_levels(idx, level);
        }

        let _scope = ambient::test_guard();
        for idx in 0..(num_vectors as PointOffsetType) {
            let scorer = vector_holder.internal_scorer(idx);
            graph_layers.link_new_point(idx, scorer);
        }

        (vector_holder, graph_layers)
    }

    #[cfg(not(windows))] // https://github.com/qdrant/qdrant/issues/1452
    #[rstest]
    #[case::uncompressed(GraphLinksFormat::Plain)]
    #[case::compressed(GraphLinksFormat::Compressed)]
    #[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
    fn test_parallel_graph_build(#[case] format: GraphLinksFormat) {
        let distance = Distance::Cosine;
        let num_vectors = 1000;
        let dim = 8;

        let mut rng = SmallRng::seed_from_u64(42);

        // let (vector_holder, graph_layers_builder) =
        //     create_graph_layer::<M, _>(num_vectors, dim, false, &mut rng);

        let (vector_holder, graph_layers_builder) = parallel_graph_build(
            num_vectors,
            dim,
            false,
            format.is_with_vectors(),
            distance,
            &mut rng,
        );

        let main_entry = graph_layers_builder
            .entry_points
            .lock()
            .get_entry_point(|_x| true)
            .expect("Expect entry point to exists");

        assert!(main_entry.level > 0);

        let num_levels = graph_layers_builder
            .links_layers
            .iter()
            .map(|x| x.len())
            .max()
            .unwrap();
        assert_eq!(main_entry.level + 1, num_levels);

        let total_links_0: usize = graph_layers_builder
            .links_layers
            .iter()
            .map(|x| x[0].read().links().len())
            .sum();

        assert!(total_links_0 > 0);

        eprintln!("total_links_0 = {total_links_0:#?}");
        eprintln!("num_vectors = {num_vectors:#?}");

        assert!(total_links_0 as f64 / num_vectors as f64 > M as f64);

        let top = 5;
        let query = random_vector(&mut rng, dim);
        let _scope = ambient::test_guard();
        let scorer = vector_holder.scorer(query.clone());
        let mut reference_top = FixedLengthPriorityQueue::new(top);
        for idx in 0..vector_holder.storage().total_vector_count() as PointOffsetType {
            let score = scorer.score_point(idx).unwrap();
            reference_top.push(ScoredPointOffset { idx, score });
        }

        let graph = graph_layers_builder.into_graph_layers_ram(
            format.with_param_for_tests(vector_holder.graph_links_vectors().as_ref()),
        );

        let mut scorer = vector_holder.scorer(query);
        let ef = 16;
        let graph_search = graph
            .search(
                top,
                ef,
                SearchAlgorithm::Hnsw,
                &mut scorer,
                &graph.unfiltered_entry_point(),
                &DEFAULT_STOPPED,
            )
            .unwrap();

        assert_eq!(reference_top.into_sorted_vec(), graph_search);
    }

    #[rstest]
    #[case::uncompressed(GraphLinksFormat::Plain)]
    #[case::compressed(GraphLinksFormat::Compressed)]
    #[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
    fn test_add_points(#[case] format: GraphLinksFormat) {
        let distance = Distance::Cosine;
        let num_vectors = 1000;
        let dim = 8;

        let mut rng = SmallRng::seed_from_u64(42);
        let mut rng2 = SmallRng::seed_from_u64(42);

        let (vector_holder, graph_layers_builder) = create_graph_layer(
            num_vectors,
            dim,
            false,
            format.is_with_vectors(),
            distance,
            &mut rng,
        );

        let (_vector_holder_orig, graph_layers_orig) = create_graph_layer_fixture(
            num_vectors,
            M,
            dim,
            format,
            false,
            format.is_with_vectors(),
            distance,
            &mut rng2,
        );

        // check is graph_layers_builder links are equal to graph_layers_orig
        let orig_len = graph_layers_orig.links.num_points();
        let builder_len = graph_layers_builder.links_layers.len();

        assert_eq!(orig_len, builder_len);

        for (idx, layers) in graph_layers_builder.links_layers.iter().enumerate() {
            let links_orig = &graph_layers_orig
                .links
                .links(idx as PointOffsetType, 0)
                .collect_vec();
            let links_builder = layers[0].read();
            let link_container_from_builder = links_builder.links().to_vec();
            let m = match format {
                GraphLinksFormat::Plain => 0,
                GraphLinksFormat::Compressed | GraphLinksFormat::CompressedWithVectors => M * 2,
            };
            assert_eq!(
                normalize_links(m, links_orig.clone()),
                normalize_links(m, link_container_from_builder),
            );
        }

        let main_entry = graph_layers_builder
            .entry_points
            .lock()
            .get_entry_point(|_x| true)
            .expect("Expect entry point to exists");

        assert!(main_entry.level > 0);

        let num_levels = graph_layers_builder
            .links_layers
            .iter()
            .map(|x| x.len())
            .max()
            .unwrap();
        assert_eq!(main_entry.level + 1, num_levels);

        let total_links_0: usize = graph_layers_builder
            .links_layers
            .iter()
            .map(|x| x[0].read().links().len())
            .sum();

        assert!(total_links_0 > 0);

        eprintln!("total_links_0 = {total_links_0:#?}");
        eprintln!("num_vectors = {num_vectors:#?}");

        assert!(total_links_0 as f64 / num_vectors as f64 > M as f64);

        let top = 5;
        let query = random_vector(&mut rng, dim);
        let _scope = ambient::test_guard();
        let scorer = vector_holder.scorer(query.clone());
        let mut reference_top = FixedLengthPriorityQueue::new(top);
        for idx in 0..vector_holder.storage().total_vector_count() as PointOffsetType {
            let score = scorer.score_point(idx).unwrap();
            reference_top.push(ScoredPointOffset { idx, score });
        }

        let graph = graph_layers_builder.into_graph_layers_ram(
            format.with_param_for_tests(vector_holder.graph_links_vectors().as_ref()),
        );

        let mut scorer = vector_holder.scorer(query);
        let ef = 16;
        let graph_search = graph
            .search(
                top,
                ef,
                SearchAlgorithm::Hnsw,
                &mut scorer,
                &graph.unfiltered_entry_point(),
                &DEFAULT_STOPPED,
            )
            .unwrap();
        assert_eq!(reference_top.into_sorted_vec(), graph_search);
    }

    #[rstest]
    #[case::uncompressed(GraphLinksFormat::Plain)]
    #[case::compressed(GraphLinksFormat::Compressed)]
    #[case::compressed_with_vectors(GraphLinksFormat::CompressedWithVectors)]
    fn test_hnsw_graph_properties(#[case] format: GraphLinksFormat) {
        const NUM_VECTORS: usize = 1_000;
        const DIM: usize = 16;
        const M: usize = 16;
        const EF_CONSTRUCT: usize = 64;
        const USE_HEURISTIC: bool = true;

        let mut rng = SmallRng::seed_from_u64(42);

        let vector_holder = TestRawScorerProducer::new(
            DIM,
            Distance::Cosine,
            NUM_VECTORS,
            format.is_with_vectors(),
            &mut rng,
        );
        let mut graph_layers_builder =
            GraphLayersBuilder::new(NUM_VECTORS, HnswM::new2(M), EF_CONSTRUCT, 10, USE_HEURISTIC);
        let _scope = ambient::test_guard();
        for idx in 0..(NUM_VECTORS as PointOffsetType) {
            let scorer = vector_holder.internal_scorer(idx);
            let level = graph_layers_builder.get_random_layer(&mut rng);
            graph_layers_builder.set_levels(idx, level);
            graph_layers_builder.link_new_point(idx, scorer);
        }
        let graph_layers = graph_layers_builder.into_graph_layers_ram(
            format.with_param_for_tests(vector_holder.graph_links_vectors().as_ref()),
        );

        let num_points = graph_layers.links.num_points();
        eprintln!("number_points = {num_points:#?}");

        let max_layer = (0..NUM_VECTORS)
            .map(|i| graph_layers.links.point_level(i as PointOffsetType))
            .max()
            .unwrap();
        eprintln!("max_layer = {:#?}", max_layer + 1);

        let layers910 = graph_layers.links.point_level(910);
        let links910 = (0..layers910 + 1)
            .map(|i| graph_layers.links.links(910, i).collect())
            .collect::<Vec<Vec<_>>>();
        eprintln!("graph_layers.links_layers[910] = {links910:#?}",);

        let total_edges: usize = (0..NUM_VECTORS)
            .map(|i| graph_layers.links.links(i as PointOffsetType, 0).len())
            .sum();
        let avg_connectivity = total_edges as f64 / NUM_VECTORS as f64;
        eprintln!("avg_connectivity = {avg_connectivity:#?}");
    }

    /// Regression test: `subgraph_connectivity` must not hang when the chosen
    /// entry point has no outgoing links on any of its layers. In that case the
    /// inner BFS iterates zero edges, so `spent_budget` stays at 0 and the
    /// retry `loop` never observes `spent_budget > SUBGRAPH_CONNECTIVITY_SEARCH_BUDGET`.
    ///
    /// The state is reachable through normal graph construction: the very first
    /// point inserted via `link_new_point` has no pre-existing neighbors, so it
    /// is registered in `EntryPoints` with empty `links_layers` on every layer.
    #[test]
    fn test_subgraph_connectivity_isolated_entry_point_does_not_hang() {
        use std::sync::Arc;
        use std::thread;
        use std::time::{Duration, Instant};

        const DIM: usize = 4;
        let mut rng = SmallRng::seed_from_u64(42);

        // Build a one-point graph the normal way. `link_new_point` sees an
        // empty entry-points list, takes the "new empty entry" branch, and
        // registers point 0 with no outgoing links on any of its layers.
        let vector_holder = TestRawScorerProducer::new(DIM, Distance::Cosine, 1, false, &mut rng);
        let mut builder = GraphLayersBuilder::new(1, HnswM::new2(M), 16, 10, false);
        let level = builder.get_random_layer(&mut rng);
        builder.set_levels(0, level);
        builder.link_new_point(0, vector_holder.internal_scorer(0));
        let builder = Arc::new(builder);

        // Run on a background thread so the test can bound wall-clock time
        // rather than hanging the whole test runner.
        let builder_clone = Arc::clone(&builder);
        let handle = thread::spawn(move || {
            let mut rng = rand::rng();
            builder_clone.subgraph_connectivity(&mut rng, &[0], 0.5)
        });

        let deadline = Instant::now() + Duration::from_secs(2);
        while !handle.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(20));
        }

        assert!(
            handle.is_finished(),
            "subgraph_connectivity hung on an isolated entry point",
        );
        handle
            .join()
            .expect("subgraph_connectivity thread panicked");
    }

    #[test]
    fn test_link_new_point_with_pq_invalidates_stale_prefix() {
        use crate::data_types::vectors::VectorRef;
        use crate::types::{
            CompressionRatio, Memory, ProductQuantizationConfig, QuantizationConfig,
        };
        use crate::vector_storage::VectorStorage as _;
        use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
        use crate::vector_storage::quantized::quantized_vectors::{
            QuantizedVectors, QuantizedVectorsStorageType,
        };

        let _scope = ambient::test_guard();
        let dir = tempfile::tempdir().unwrap();

        let mut storage = new_volatile_dense_vector_storage(2, Distance::Euclid);
        storage
            .insert_vector(0, VectorRef::from(&[0.0f32, 0.0][..]))
            .unwrap();
        storage
            .insert_vector(1, VectorRef::from(&[1.0f32, 1.0][..]))
            .unwrap();
        storage
            .insert_vector(2, VectorRef::from(&[3.0f32, 0.0][..]))
            .unwrap();
        storage
            .insert_vector(3, VectorRef::from(&[0.0f32, -4.0][..]))
            .unwrap();
        storage
            .insert_vector(4, VectorRef::from(&[1.25f32, -0.5][..]))
            .unwrap();

        // Delete point 4 before calibrating PQ so exact centroids come from {0, 1, 2, 3}
        // while all 5 vectors are encoded (4 snaps strictly to centroid (0, 0)).
        storage.delete_vector(4).unwrap();

        #[expect(deprecated, reason = "always_ram")]
        let pq_config = QuantizationConfig::from(ProductQuantizationConfig {
            compression: CompressionRatio::X8,
            memory: Some(Memory::Pinned),
            always_ram: None,
        });
        let quantized = QuantizedVectors::create(
            &storage,
            &pq_config,
            QuantizedVectorsStorageType::Immutable,
            dir.path(),
            1,
            &DEFAULT_STOPPED,
        )
        .unwrap();

        // Re-insert 4 to clear its deleted flag while PQ keeps its centroid (0, 0) encoding.
        storage
            .insert_vector(4, VectorRef::from(&[1.25f32, -0.5][..]))
            .unwrap();

        // Exclude dummy centroid 0 from graph search.
        let mut point_deleted = BitVec::repeat(false, 5);
        point_deleted.set(0, true);

        let make_scorer = |point_id: PointOffsetType| {
            FilteredScorer::new_internal(
                point_id,
                &storage,
                Some(&quantized),
                None,
                storage.not_deleted_checker(&point_deleted),
            )
            .unwrap()
        };

        let scorer_4 = make_scorer(4);
        assert_eq!(
            scorer_4.internal_score_equivalence(),
            InternalScoreEquivalence::Divergent,
        );
        let adc_4_2 = scorer_4.raw_scorer().score_point(2).unwrap();
        let sdc_1_2 = scorer_4.score_internal(1, 2);
        let sdc_4_1 = scorer_4.score_internal(4, 1);
        let sdc_4_2 = scorer_4.score_internal(4, 2);
        let sdc_4_3 = scorer_4.score_internal(4, 3);
        assert_eq!(adc_4_2, -3.3125);
        assert_eq!(sdc_1_2, -5.0);
        assert_eq!(sdc_4_1, -2.0);
        assert_eq!(sdc_4_2, -9.0);
        assert_eq!(sdc_4_3, -16.0);
        assert!(adc_4_2 > sdc_1_2 && sdc_1_2 > sdc_4_2);
        assert!(sdc_4_1 > sdc_4_2 && sdc_4_2 > sdc_4_3);

        let builder = GraphLayersBuilder::new(5, HnswM::new(1, 2), 16, 4, true);
        builder.link_new_point(1, make_scorer(1));
        builder.link_new_point(2, make_scorer(2));
        builder.link_new_point(4, scorer_4);
        assert_eq!(builder.links(4, 0).links(), &[1, 2]);

        builder.link_new_point(3, make_scorer(3));
        assert_eq!(builder.links(4, 0).links(), &[1, 3]);
    }
}
