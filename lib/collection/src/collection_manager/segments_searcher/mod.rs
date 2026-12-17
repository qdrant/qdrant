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
/// How each segment is searched for a request: every execution strategy and its rules
mod search_plan;
/// Batch search within one segment
mod segment_search;
/// Quantization configs of the segments, for candidates to be compared
mod shard_quantization;
/// Rescoring of the best candidates of the shard (`SegmentSearch::Candidates`)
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
