//! Search and read operations over all segments of a local shard.

/// BM25 ranking over a text index: [`SegmentsSearcher::score_bm25`]
mod bm25;
/// Shard-wide statistics gathered before a search: [`SegmentsSearcher::prepare_query_context`]
mod query_context;
/// Formula rescoring: [`SegmentsSearcher::rescore_with_formula`]
mod rescore;
/// Point reads: [`SegmentsSearcher::retrieve`], [`SegmentsSearcher::read_filtered`]
mod retrieve;
/// Probabilistic per-segment limit
mod sampling;
/// Batch search across segments and merging of their results: [`SegmentsSearcher::search`]
mod search;
/// Batch search within one segment
mod segment_search;
/// Rescoring of quantized results once per shard, after merging the segments (`by_shard`)
mod shard_rescore;
#[cfg(test)]
mod shard_rescore_tests;
#[cfg(test)]
mod shared_filter_tests;
#[cfg(test)]
mod tests;

use crate::operations::types::CollectionResult;

type BatchOffset = usize;
type SegmentOffset = usize;

// Results of a batch search in one segment, one entry per request
type SegmentSearchExecutedResult = CollectionResult<Vec<segment_search::SegmentResult>>;

/// Simple implementation of segment manager
///  - rebuild segment for memory optimization purposes
#[derive(Default)]
pub struct SegmentsSearcher;
