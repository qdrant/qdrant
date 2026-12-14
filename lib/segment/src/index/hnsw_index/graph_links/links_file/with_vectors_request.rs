//! Reading single entries of graph links with inline vectors
//! ([`CompressionInfo::CompressedWithVectors`]), for callers that schedule
//! the reads themselves (the streaming HNSW search).

use std::alloc::Layout;
use std::num::NonZero;
use std::ops::Range;
use std::slice::ChunksExact;

use common::bitpacking_links::PackedLinksIterator;
use common::types::PointOffsetType;
use common::universal_io::UniversalRead;

use super::{CompressionInfo, GraphLinksFile};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::graph_links::view_utils::parse_links_with_vectors;

/// Where to read one entry (base vector, links, link vectors) of graph links
/// with inline vectors from, and how to parse it.
///
/// Only created by [`GraphLinksFile::links_with_vectors_request`], so it
/// always describes links with vectors.
#[derive(Debug, Clone)]
pub(crate) struct LinksWithVectorsRequest {
    /// Byte range within the file.
    pub range: Range<u64>,
    /// Alignment of the data to read.
    pub align: usize,
    /// Absolute offset of the entry within the neighbors data.
    start: u64,
    /// `None` on levels > 0, which have no base vector.
    base_vector_layout: Option<Layout>,
    bits_per_unsorted: u8,
    sorted_count: usize,
    link_vector_size: NonZero<usize>,
    link_vector_alignment: u8,
}

impl<S: UniversalRead> GraphLinksFile<S> {
    /// Where to read the entry of `point_id` at `level` from.
    ///
    /// Fails if the links have no inline vectors.
    pub(crate) fn links_with_vectors_request(
        &self,
        point_id: PointOffsetType,
        level: usize,
    ) -> OperationResult<LinksWithVectorsRequest> {
        let CompressionInfo::CompressedWithVectors {
            base_vector_layout,
            link_vector_size,
            link_vector_alignment,
        } = self.compression
        else {
            return Err(OperationError::service_error(
                "Links with vectors requests are only supported for graph links with vectors",
            ));
        };
        let index = if level == 0 {
            point_id as usize
        } else {
            let reindexed = self.reindexed(point_id)?;
            self.level_offsets[level] as usize + self.check_on_level(point_id, reindexed, level)?
        };
        let (start, end) = self
            .offsets()
            .read_pair(index)
            .ok_or_else(|| OperationError::service_error("Offset out of bounds"))?;
        Ok(LinksWithVectorsRequest {
            range: self.neighbors_offset + start..self.neighbors_offset + end,
            align: std::cmp::max(base_vector_layout.align(), link_vector_alignment as usize),
            start,
            base_vector_layout: (level == 0).then_some(base_vector_layout),
            bits_per_unsorted: self.bits_per_unsorted,
            sorted_count: self.hnsw_m.level_m(level),
            link_vector_size,
            link_vector_alignment,
        })
    }

    /// The file to read [`LinksWithVectorsRequest::range`] from.
    pub(crate) fn file(&self) -> &S {
        &self.file
    }
}

impl LinksWithVectorsRequest {
    /// Parse the data read for this request: base vector (empty above level 0),
    /// links, and link vectors.
    pub(crate) fn parse<'d>(
        &self,
        data: &'d [u8],
    ) -> (&'d [u8], PackedLinksIterator<'d>, ChunksExact<'d, u8>) {
        parse_links_with_vectors(
            data,
            self.start as usize,
            self.base_vector_layout,
            self.bits_per_unsorted,
            self.sorted_count,
            self.link_vector_size,
            self.link_vector_alignment,
        )
    }
}
