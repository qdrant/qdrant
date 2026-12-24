//! Loading [`GraphLayers`] from disk.

use std::path::Path;

use common::fs::atomic_save;
use common::universal_io::{MmapFs, UniversalReadFs, read_bin_via};
use fs_err as fs;

use super::{GraphLayerData, GraphLayers};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::graph_links::{
    GraphLinks, GraphLinksFormat, GraphLinksFormatParam, GraphLinksResidency, UpperReindexFile,
    serialize_graph_links, upper_reindex_path,
};
use crate::index::visited_pool::VisitedPool;

impl GraphLayers {
    /// Load via local mmap, optionally converting the links to the compressed
    /// format first. Used by the (mutable) on-disk HNSW index.
    ///
    /// `residency` controls how the links reside in memory after loading;
    /// see [`GraphLinksResidency`].
    pub fn load(
        dir: &Path,
        residency: GraphLinksResidency,
        compress: bool,
    ) -> OperationResult<Self> {
        if compress {
            // `convert_to_compressed` writes data, and we don't have a
            // `UniversalWriteFs` yet, so it stays on local mmap IO. It is not
            // enabled as per `crate::index::hnsw_index::hnsw::LINK_COMPRESSION_CONVERT_EXISTING`.
            let graph_data: GraphLayerData = read_bin_via(&MmapFs, GraphLayers::get_path(dir))?;
            Self::convert_to_compressed(dir, HnswM::new(graph_data.m, graph_data.m0))?;
        }

        Self::load_universal(&MmapFs, dir, residency)
    }

    /// Format of the links file present in `dir`, probed in the same order as
    /// [`Self::load_universal`] reads it.
    pub(in crate::index::hnsw_index) fn probe_links_format(
        fs: &impl UniversalReadFs,
        dir: &Path,
    ) -> OperationResult<Option<GraphLinksFormat>> {
        for format in [
            GraphLinksFormat::CompressedWithVectors,
            GraphLinksFormat::Compressed,
            GraphLinksFormat::Plain,
        ] {
            if fs.exists(&Self::get_links_path(dir, format))? {
                return Ok(Some(format));
            }
        }
        Ok(None)
    }

    /// Load purely through universal IO, without the format conversion path of
    /// [`Self::load`]. Used by the read-only index.
    ///
    /// `residency` controls how the links reside in memory after loading;
    /// see [`GraphLinksResidency`].
    pub fn load_universal<Fs>(
        fs: &Fs,
        dir: &Path,
        residency: GraphLinksResidency,
    ) -> OperationResult<Self>
    where
        Fs: UniversalReadFs,
        Fs::File: 'static,
    {
        let graph_data: GraphLayerData = read_bin_via(fs, GraphLayers::get_path(dir))?;
        let upper_reindex_file = if fs.exists(&upper_reindex_path(dir))? {
            UpperReindexFile::Present
        } else {
            UpperReindexFile::Absent
        };

        Ok(Self {
            hnsw_m: HnswM::new(graph_data.m, graph_data.m0),
            links: Self::load_links_universal(fs, dir, residency)?,
            entry_points: graph_data.entry_points.into_owned(),
            visited_pool: VisitedPool::new(),
            residency,
            upper_reindex_file,
        })
    }

    fn load_links_universal<Fs>(
        fs: &Fs,
        dir: &Path,
        residency: GraphLinksResidency,
    ) -> OperationResult<GraphLinks>
    where
        Fs: UniversalReadFs,
        Fs::File: 'static,
    {
        let format = Self::probe_links_format(fs, dir)?
            .ok_or_else(|| OperationError::service_error("No links file found"))?;
        GraphLinks::load_universal(fs, &Self::get_links_path(dir, format), format, residency)
    }

    /// Convert the "plain" format into the "compressed" format.
    /// Note: conversion into the "compressed with vectors" format is not
    /// supported at the moment, though it is possible to implement.
    /// As far as [`crate::index::hnsw_index::hnsw::LINK_COMPRESSION_CONVERT_EXISTING`] is false,
    /// this code is not used in production.
    fn convert_to_compressed(dir: &Path, hnsw_m: HnswM) -> OperationResult<()> {
        let plain_path = Self::get_links_path(dir, GraphLinksFormat::Plain);
        let compressed_path = Self::get_links_path(dir, GraphLinksFormat::Compressed);
        let compressed_with_vectors_path =
            Self::get_links_path(dir, GraphLinksFormat::CompressedWithVectors);

        if compressed_path.exists() || compressed_with_vectors_path.exists() {
            return Ok(());
        }

        let start = std::time::Instant::now();

        let links = GraphLinks::load_universal(
            &MmapFs,
            &plain_path,
            GraphLinksFormat::Plain,
            GraphLinksResidency::Cold,
        )?;
        let original_size = fs::metadata(&plain_path)?.len();
        atomic_save(&compressed_path, |writer| {
            let edges = links.to_edges();
            serialize_graph_links(edges, GraphLinksFormatParam::Compressed, hnsw_m, writer)
        })?;
        let new_size = fs::metadata(&compressed_path)?.len();

        // Remove the original file
        fs::remove_file(&plain_path)?;

        log::debug!(
            "Compressed HNSW graph links in {:.1?}: {:.1}MB -> {:.1}MB ({:.1}%)",
            start.elapsed(),
            original_size as f64 / 1024.0 / 1024.0,
            new_size as f64 / 1024.0 / 1024.0,
            new_size as f64 / original_size as f64 * 100.0,
        );

        Ok(())
    }

    #[cfg(feature = "testing")]
    pub fn compress_ram(&mut self) {
        assert_eq!(self.links.format(), GraphLinksFormat::Plain);
        let dummy =
            GraphLinks::new_from_edges(Vec::new(), GraphLinksFormatParam::Plain, HnswM::new2(0))
                .unwrap();
        let links = std::mem::replace(&mut self.links, dummy);
        self.links = GraphLinks::new_from_edges(
            links.to_edges(),
            GraphLinksFormatParam::Compressed,
            self.hnsw_m,
        )
        .unwrap();
    }
}
