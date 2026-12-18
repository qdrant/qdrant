//! # Search on level functions
//!
//! This module contains multiple variations of the SEARCH-LAYER function.
//! All of them implement a beam (greedy) search for closest points within a
//! single graph layer.
//!
//! - [`GraphLayersBase::search_on_level`]
//!   Regular search, as described in the original HNSW paper.
//!   Usually used on layer 0.
//!
//! - [`GraphLayersBase::search_on_level_acorn`]
//!   Variation of `search_on_level` that implements the ACORN-1 algorithm.
//!   Usually used on layer 0.
//!
//! - [`GraphLayersBase::search_entry_on_level`]
//!   Simplified version of `search_on_level` that uses beam size of 1.
//!   Usually used on all levels above level 0.
//!
//! - [`GraphLayersWithVectors::search_on_level_with_vectors`]
//!   Like `search_on_level`, but for graphs with [inline storage].
//!
//! - [`GraphLayersWithVectors::search_on_level_acorn_with_vectors`]
//!   Like `search_on_level_acorn`, but for graphs with [inline storage].
//!
//! - [`GraphLayersWithVectors::search_entry_on_level_with_vectors`]
//!   Like `search_entry_on_level`, but for graphs with [inline storage].
//!
//! [inline storage]: crate::types::HnswConfig::inline_storage

mod base;
mod load;
mod with_vectors;

use std::borrow::Cow;
use std::cmp::max;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use common::types::{PointOffsetType, ScoredPointOffset};
use itertools::Itertools;
use serde::{Deserialize, Serialize};

use super::entry_points::{EntryPoint, EntryPoints};
use super::graph_links::{
    GraphLinks, GraphLinksFormat, GraphLinksResidency, UpperReindexFile, upper_reindex_path,
};
use super::{GraphWithVectorsScorers, HnswM};
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::index::visited_pool::{VisitedListHandle, VisitedPool};

pub const HNSW_GRAPH_FILE: &str = "graph.bin";

pub const HNSW_LINKS_FILE: &str = "links.bin";
pub const COMPRESSED_HNSW_LINKS_FILE: &str = "links_compressed.bin";
pub const COMPRESSED_WITH_VECTORS_HNSW_LINKS_FILE: &str = "links_comp_vec.bin";

/// Contents of the `graph.bin` file.
#[derive(Deserialize, Serialize, Debug)]
pub(super) struct GraphLayerData<'a> {
    pub(super) m: usize,
    pub(super) m0: usize,
    pub(super) ef_construct: usize,
    pub(super) entry_points: Cow<'a, EntryPoints>,
}

#[derive(Debug)]
pub struct GraphLayers {
    pub(super) hnsw_m: HnswM,
    pub(super) links: GraphLinks,
    pub(super) entry_points: EntryPoints,
    pub(super) visited_pool: VisitedPool,
    pub(super) residency: GraphLinksResidency,
    /// Checked on the storage the graph was loaded from, so that
    /// [`Self::files`] doesn't depend on the local filesystem.
    pub(super) upper_reindex_file: UpperReindexFile,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum SearchAlgorithm {
    Hnsw,
    Acorn,
}

/// Where a search enters the graph.
#[derive(Debug, Clone)]
pub enum SearchEntry {
    /// Descend from this point down to level 0. Classic HNSW.
    Point(EntryPoint),
    /// Start level 0 from all of these points at once.
    Seeds(Vec<ScoredPointOffset>),
}

pub use base::GraphLayersBase;
pub(super) use base::evenly_spaced;
pub use with_vectors::GraphLayersWithVectors;

impl GraphLayersBase for GraphLayers {
    fn get_visited_list_from_pool(&self) -> VisitedListHandle<'_> {
        self.visited_pool.get(self.links.num_points())
    }

    fn for_each_link<F>(&self, point_id: PointOffsetType, level: usize, f: F)
    where
        F: FnMut(PointOffsetType),
    {
        self.links.links(point_id, level).for_each(f);
    }

    fn for_each_main_link<F>(&self, point_id: PointOffsetType, level: usize, f: F)
    where
        F: FnMut(PointOffsetType),
    {
        self.links.main_links(point_id, level).for_each(f);
    }

    fn try_for_each_link<F>(
        &self,
        point_id: PointOffsetType,
        level: usize,
        f: F,
    ) -> ControlFlow<(), ()>
    where
        F: FnMut(PointOffsetType) -> ControlFlow<(), ()>,
    {
        self.links.links(point_id, level).try_for_each(f)
    }

    fn get_m(&self, level: usize) -> usize {
        self.hnsw_m.level_m(level)
    }
}

impl GraphLayersWithVectors for GraphLayers {
    fn has_inline_vectors(&self) -> bool {
        self.links.format().is_with_vectors()
    }

    fn links_with_vectors(
        &self,
        point_id: PointOffsetType,
        level: usize,
    ) -> (&[u8], impl Iterator<Item = (PointOffsetType, &[u8])> + '_) {
        self.links.links_with_vectors(point_id, level)
    }
}

/// Object contains links between nodes for HNSW search
///
/// Assume all scores are similarities. Larger score = closer points
impl GraphLayers {
    /// Returns the highest level this point is included in
    pub fn point_level(&self, point_id: PointOffsetType) -> usize {
        self.links.point_level(point_id)
    }

    #[cfg(any(test, feature = "testing"))]
    pub fn unfiltered_entry_point(&self) -> SearchEntry {
        SearchEntry::Point(self.entry_points.get_entry_point(|_| true).unwrap())
    }

    pub fn search(
        &self,
        top: usize,
        ef: usize,
        algorithm: SearchAlgorithm,
        points_scorer: &mut FilteredScorer,
        entry: &SearchEntry,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let level_entries: &[_] = match entry {
            SearchEntry::Point(entry_point) => &[self.search_entry(
                entry_point.point_id,
                entry_point.level,
                0,
                points_scorer,
                is_stopped,
            )?],
            SearchEntry::Seeds(seeds) => seeds,
        };
        let ef = max(ef, top);
        let nearest = match algorithm {
            SearchAlgorithm::Hnsw => {
                self.search_on_level(level_entries, 0, ef, points_scorer, is_stopped)
            }
            SearchAlgorithm::Acorn => {
                self.search_on_level_acorn(level_entries, 0, ef, points_scorer, is_stopped)
            }
        }?;
        Ok(nearest.into_iter_sorted().take(top).collect_vec())
    }

    pub fn search_with_vectors(
        &self,
        top: usize,
        ef: usize,
        algorithm: SearchAlgorithm,
        scorers: GraphWithVectorsScorers,
        entry: &SearchEntry,
        is_stopped: &AtomicBool,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let level_entries: &[_] = match entry {
            SearchEntry::Point(entry_point) => &[self.search_entry_with_vectors(
                entry_point.point_id,
                entry_point.level,
                0,
                scorers.links.raw_scorer(),
                scorers.links_bytes,
                is_stopped,
            )?],
            SearchEntry::Seeds(seeds) => seeds,
        };
        let ef = max(top, ef);
        let nearest = match algorithm {
            SearchAlgorithm::Hnsw => self.search_on_level_with_vectors(
                level_entries,
                0,
                ef,
                scorers.links_bytes,
                scorers.base,
                is_stopped,
            ),
            SearchAlgorithm::Acorn => self.search_on_level_acorn_with_vectors(
                level_entries,
                0,
                ef,
                scorers.links_bytes,
                scorers.base,
                is_stopped,
            ),
        }?;
        Ok(nearest.into_iter_sorted().take(top).collect_vec())
    }

    pub fn get_path(path: &Path) -> PathBuf {
        path.join(HNSW_GRAPH_FILE)
    }

    pub fn get_links_path(path: &Path, format: GraphLinksFormat) -> PathBuf {
        match format {
            GraphLinksFormat::Plain => path.join(HNSW_LINKS_FILE),
            GraphLinksFormat::Compressed => path.join(COMPRESSED_HNSW_LINKS_FILE),
            GraphLinksFormat::CompressedWithVectors => {
                path.join(COMPRESSED_WITH_VECTORS_HNSW_LINKS_FILE)
            }
        }
    }

    pub fn files(&self, path: &Path) -> Vec<PathBuf> {
        let mut files = vec![
            GraphLayers::get_path(path),
            GraphLayers::get_links_path(path, self.links.format()),
        ];
        // Not read by this reader, but part of the index: see
        // `GraphLayersBatched`.
        match self.upper_reindex_file {
            UpperReindexFile::Present => files.push(upper_reindex_path(path)),
            UpperReindexFile::Absent => {}
        }
        files
    }

    /// Heap RAM held by the graph links, in bytes.
    /// Zero when the links are backed by a live (mmap-backed) file handle;
    /// see [`GraphLinks::heap_size_bytes`].
    pub fn links_heap_size_bytes(&self) -> usize {
        self.links.heap_size_bytes()
    }
}

#[cfg(test)]
mod tests;
