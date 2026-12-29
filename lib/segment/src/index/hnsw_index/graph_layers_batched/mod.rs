//! Batched-IO counterpart of [`GraphLayers`].

mod acorn;
mod acorn_with_vectors;
mod helpers;
mod search_entry;
mod search_on_level;

use std::cmp::max;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use common::ambient::trace;
use common::types::ScoredPointOffset;
use common::universal_io::{OkNotFound, Populate, UniversalRead, UniversalReadFs, read_bin_via};
use itertools::Itertools;

use super::entry_points::EntryPoints;
use super::graph_layers::{
    GraphLayerData, GraphLayers, GraphSearchError, SearchAlgorithm, SearchEntry,
};
use super::graph_links::{GraphLinks, GraphLinksFile, GraphLinksResidency, upper_reindex_path};
use super::point_scorer::FilteredScorer;
use super::{GraphWithVectorsScorers, HnswM};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::visited_pool::VisitedPool;

pub struct GraphLayersBatched<S: UniversalRead> {
    pub(super) hnsw_m: HnswM,
    pub(super) links: GraphLinksFile<S>,
    pub(super) entry_points: EntryPoints,
    pub(super) visited_pool: VisitedPool,
    pub(super) residency: GraphLinksResidency,
}

impl<S: UniversalRead> std::fmt::Debug for GraphLayersBatched<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphLayersBatched").finish_non_exhaustive()
    }
}

impl<S: UniversalRead> GraphLayersBatched<S> {
    pub fn open(
        fs: &impl UniversalReadFs<File = S>,
        dir: &Path,
        residency: GraphLinksResidency,
    ) -> OperationResult<Self> {
        let graph_data: GraphLayerData = read_bin_via(fs, GraphLayers::get_path(dir))?;
        let format = GraphLayers::probe_links_format(fs, dir)?
            .ok_or_else(|| OperationError::service_error("No links file found"))?;
        let links_path = GraphLayers::get_links_path(dir, format);
        let file = fs.open(
            &links_path,
            GraphLinks::open_options(residency),
            GraphLinksFile::<S>::open_extra(format),
        )?;
        let upper_reindex_file = fs
            .open(
                upper_reindex_path(dir),
                GraphLinksFile::<S>::upper_reindex_open_options(Populate::Blocking),
                Default::default(),
            )
            .ok_not_found()?;
        let links = GraphLinksFile::open(file, format, upper_reindex_file)?;
        trace::file_sections(&links_path.to_string_lossy(), links.uio_trace_sections());
        Ok(Self {
            hnsw_m: HnswM::new(graph_data.m, graph_data.m0),
            links,
            entry_points: graph_data.entry_points.into_owned(),
            visited_pool: VisitedPool::new(),
            residency,
        })
    }

    pub fn num_points(&self) -> usize {
        self.links.num_points()
    }

    /// Batched-IO version of [`GraphLayers::search`].
    #[allow(clippy::too_many_arguments)]
    pub fn search(
        &self,
        top: usize,
        ef: usize,
        algorithm: SearchAlgorithm,
        scorer: &mut FilteredScorer,
        entry: &SearchEntry,
        batch_size: usize,
        is_stopped: &AtomicBool,
    ) -> Result<Vec<ScoredPointOffset>, GraphSearchError> {
        let mut arena = stumpalo::Arena::new();

        let entry: &[_] = match entry {
            SearchEntry::Point(entry_point) => {
                trace::mark!("search_entry begin (from level {})", entry_point.level);
                &[self.search_entry(*entry_point, 0, scorer, is_stopped, &mut arena)?]
            }
            SearchEntry::Seeds(seeds) => seeds,
        };
        let ef = max(ef, top);
        trace::mark!("level0 begin (bs={batch_size})");
        let nearest = match algorithm {
            SearchAlgorithm::Hnsw => {
                self.search_on_level(entry, 0, ef, scorer, batch_size, is_stopped, &mut arena)?
            }
            SearchAlgorithm::Acorn => self
                .search_on_level_acorn(entry, 0, ef, scorer, batch_size, is_stopped, &mut arena)?,
        };
        Ok(nearest.into_iter_sorted().take(top).collect_vec())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search_with_vectors(
        &self,
        top: usize,
        ef: usize,
        algorithm: SearchAlgorithm,
        scorers: GraphWithVectorsScorers,
        entry: &SearchEntry,
        links_batch_size: usize,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let mut arena = stumpalo::Arena::new();
        let level_entries: &[_] = match entry {
            SearchEntry::Point(entry_point) => {
                trace::mark!("search_entry begin (from level {})", entry_point.level);
                &[self.search_entry_with_vectors(
                    *entry_point,
                    0,
                    scorers.links.raw_scorer(),
                    scorers.links_bytes,
                    is_stopped,
                    &mut arena,
                )?]
            }
            SearchEntry::Seeds(seeds) => seeds,
        };
        trace::mark!("level0 begin (bs={links_batch_size}, inline vectors, {algorithm:?})");
        let ef = max(top, ef);
        let nearest = match algorithm {
            SearchAlgorithm::Hnsw => self.search_on_level_with_vectors(
                level_entries,
                0,
                ef,
                scorers.links_bytes,
                scorers.base,
                links_batch_size,
                is_stopped,
                &mut arena,
            ),
            SearchAlgorithm::Acorn => self.search_on_level_acorn_with_vectors(
                level_entries,
                0,
                ef,
                scorers.links_bytes,
                scorers.base,
                links_batch_size,
                is_stopped,
                &mut arena,
            ),
        }?;
        Ok(nearest.into_iter_sorted().take(top).collect_vec())
    }
}

#[cfg(test)]
mod tests;
