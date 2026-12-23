//! Streaming HNSW search over graph links with inline vectors, for network
//! backends (object storage).
//!
//! The batched search ([`GraphLayersBatched::search_with_vectors`]) works in
//! lock-step rounds: pop up to `batch_size` candidates, read all of them, wait
//! for the *slowest* read, expand, repeat. On object storage every round costs
//! the tail latency of `batch_size` requests, and every hop of the upper-level
//! descent is a separate round trip.
//!
//! The streaming search keeps up to [`WINDOW`] reads in flight and consumes
//! them in completion order. Whenever a read completes, the neighbors are
//! scored with the inline link vectors, and the best eligible candidate is
//! scheduled right away. During the upper-level descent, the entries of the
//! current point at *all* levels below are requested at once, so going down a
//! level, and starting level 0, costs no extra round trip. When the search
//! starts from seeds (filtered points, if no entry point passes the filter),
//! level 0 starts from all of them at once.
//!
//! ACORN ([`SearchAlgorithm::Acorn`]) streams the same way on level 0 (see
//! [`acorn`]): an expansion reads the candidate's entry, then the entries of
//! its bridges (1-hop neighbors that don't match the filter) for 2-hop
//! neighbors. Up to [`WINDOW`] expansions are in progress, and 2-hop
//! neighbors are processed as soon as each bridge arrives, not after the
//! whole round.
//!
//! The algorithm ([`search::search_core`]) reads entries through
//! [`LinksStream`], which blocks the search thread in
//! [`ReadPipeline::wait`](common::universal_io::ReadPipeline::wait).
//!
//! Used only when all of these hold (see [`HnswGraph::search`]); every other
//! search takes the existing paths unchanged:
//! - the graph is read through UIO ([`HnswGraph::Batched`]),
//! - the links have inline vectors ([`SearchScorers::WithVectors`]),
//! - the backend is network-based ([`is_used_for`]).
//!
//! [`GraphLayersBatched::search_with_vectors`]: super::graph_layers_batched::GraphLayersBatched::search_with_vectors
//! [`HnswGraph::search`]: super::graph::HnswGraph::search
//! [`HnswGraph::Batched`]: super::graph::HnswGraph::Batched
//! [`SearchScorers::WithVectors`]: super::graph::SearchScorers::WithVectors

mod acorn;
mod entry_stream;
mod search;
#[cfg(test)]
mod tests;

use std::sync::atomic::AtomicBool;

use common::types::ScoredPointOffset;
use common::universal_io::{UniversalKind, UniversalRead};
pub(super) use entry_stream::LinksStream;

use super::GraphWithVectorsScorers;
use super::graph_layers::{SearchAlgorithm, SearchEntry};
use super::graph_layers_batched::GraphLayersBatched;
use crate::common::operation_error::OperationResult;

/// Maximum number of level-0 reads in flight per search. Same as the batch
/// size of the batched search on network backends, so a search sends about
/// the same number of concurrent requests as before.
pub(super) const WINDOW: usize = 16;

/// Whether the streaming search is used for this algorithm on a backend of this kind.
pub(super) fn is_used_for(kind: UniversalKind, algorithm: SearchAlgorithm) -> bool {
    // Both have a streaming level 0. A new algorithm must opt in here.
    let streams_algorithm = match algorithm {
        SearchAlgorithm::Hnsw | SearchAlgorithm::Acorn => true,
    };
    let streams_kind = match kind {
        // Local disk: round trips are cheap, keep the batched search.
        UniversalKind::IoUring | UniversalKind::Mmap => false,
        // Network-based backends.
        UniversalKind::DiskCache
        | UniversalKind::SimpleDiskCache
        | UniversalKind::CachedBlob
        | UniversalKind::S3
        | UniversalKind::Gcs
        | UniversalKind::Azure
        | UniversalKind::UioGrpc => true,
    };
    streams_algorithm && streams_kind
}

/// Streaming search: blocks the calling thread while reads are in flight.
#[allow(clippy::too_many_arguments)]
pub(super) fn search_with_vectors<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    algorithm: SearchAlgorithm,
    scorers: GraphWithVectorsScorers,
    entry: &SearchEntry,
    window: usize,
    is_stopped: &AtomicBool,
) -> OperationResult<Vec<ScoredPointOffset>> {
    let stream = LinksStream::new(&graph.links)?;
    // Scored after the first reads are scheduled, so it overlaps with them.
    let entry_score = |point_id| scorers.links.raw_scorer().score_point(point_id);
    search::search_core(
        graph,
        top,
        ef,
        algorithm,
        scorers,
        entry,
        window,
        is_stopped,
        stream,
        entry_score,
    )
}
