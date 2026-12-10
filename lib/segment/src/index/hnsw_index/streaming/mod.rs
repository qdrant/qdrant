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
//! level, and starting level 0, costs no extra round trip.
//!
//! The algorithm ([`search::search_core`]) is written against
//! [`EntryStream`], so it does not depend on how the reads are awaited.
//! [`LinksStream`] is the synchronous implementation: it blocks the search
//! thread in [`ReadPipeline::wait`](common::universal_io::ReadPipeline::wait).
//! [`AsyncLinksStream`] is the asynchronous one: it frees the thread while
//! reads are in flight. It is not used by the search path yet, only by the
//! experiment hooks in [`bench`].
//!
//! Used only when all of these hold (see [`HnswGraph::search`]); every other
//! search takes the existing paths unchanged:
//! - the graph is read through UIO ([`HnswGraph::Batched`]),
//! - the links have inline vectors ([`SearchScorers::WithVectors`]),
//! - the backend is network-based ([`is_used_for`]),
//! - the search starts from a single entry point.
//!
//! [`GraphLayersBatched::search_with_vectors`]: super::graph_layers_batched::GraphLayersBatched::search_with_vectors
//! [`HnswGraph::search`]: super::graph::HnswGraph::search
//! [`HnswGraph::Batched`]: super::graph::HnswGraph::Batched
//! [`SearchScorers::WithVectors`]: super::graph::SearchScorers::WithVectors

mod async_stream;
mod bench;
mod entry_stream;
mod search;
#[cfg(test)]
mod tests;

use std::sync::atomic::AtomicBool;

pub(super) use async_stream::AsyncLinksStream;
use common::types::{ScoreType, ScoredPointOffset};
use common::universal_io::{UniversalKind, UniversalRead, UniversalReadAsync};
pub(super) use entry_stream::{EntryStream, LinksStream};
use tokio::sync::Semaphore;

use super::GraphWithVectorsScorers;
use super::entry_points::EntryPoint;
use super::graph_layers_batched::GraphLayersBatched;
use crate::common::operation_error::OperationResult;

/// Maximum number of level-0 reads in flight per search. Same as the batch
/// size of the batched search on network backends, so a search sends about
/// the same number of concurrent requests as before.
pub(super) const WINDOW: usize = 16;

/// Whether the streaming search is used for a backend of this kind.
pub(super) fn is_used_for(kind: UniversalKind) -> bool {
    match kind {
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
    }
}

/// Streaming search with the synchronous driver: blocks the calling thread
/// while reads are in flight.
pub(super) fn search_with_vectors<S: UniversalRead>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    scorers: GraphWithVectorsScorers,
    entry_point: EntryPoint,
    window: usize,
    is_stopped: &AtomicBool,
) -> OperationResult<Vec<ScoredPointOffset>> {
    let stream = LinksStream::new(&graph.links)?;
    // Scored after the first reads are scheduled, so it overlaps with them.
    let entry_score = || scorers.links.raw_scorer().score_point(entry_point.point_id);
    // `LinksStream` never yields: its futures are always ready, so a trivial
    // executor is enough. It doesn't enter any async runtime context.
    futures::executor::block_on(search::search_core(
        graph,
        top,
        ef,
        scorers,
        entry_point,
        window,
        is_stopped,
        stream,
        entry_score,
    ))
}

/// Streaming search with the asynchronous driver: the thread is free while
/// reads are in flight.
///
/// Doesn't score the entry point itself (that is a blocking read of its
/// quantized vector): `entry_score` is used instead.
#[allow(clippy::too_many_arguments)]
pub(super) async fn search_with_vectors_async<S: UniversalReadAsync>(
    graph: &GraphLayersBatched<S>,
    top: usize,
    ef: usize,
    scorers: GraphWithVectorsScorers<'_>,
    entry_point: EntryPoint,
    entry_score: ScoreType,
    window: usize,
    inflight_limit: Option<&Semaphore>,
    is_stopped: &AtomicBool,
) -> OperationResult<Vec<ScoredPointOffset>> {
    let stream = AsyncLinksStream::new(&graph.links, inflight_limit);
    search::search_core(
        graph,
        top,
        ef,
        scorers,
        entry_point,
        window,
        is_stopped,
        stream,
        || Ok(entry_score),
    )
    .await
}
