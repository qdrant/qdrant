//! Experiment hooks: run the streaming search with the synchronous or the
//! asynchronous driver, so the two thread models can be compared under the
//! same thread budget (`edge-shard-query search --bench-mode`). Not used by
//! the search path.

use std::sync::atomic::AtomicBool;

use common::types::{ScoreType, ScoredPointOffset};
use common::universal_io::{UniversalRead, UniversalReadAsync};
use tokio::sync::Semaphore;

use super::{LinksStream, search, search_with_vectors_async};
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::GraphWithVectorsScorers;
use crate::index::hnsw_index::entry_points::EntryPoint;
use crate::index::hnsw_index::graph::HnswGraph;
use crate::index::hnsw_index::graph_layers_batched::GraphLayersBatched;

/// Entry score used by both drivers, so that neither does the blocking read
/// of the entry point's quantized vector.
const BENCH_ENTRY_SCORE: ScoreType = ScoreType::MIN;

impl<S: UniversalRead> HnswGraph<S> {
    fn bench_graph(&self) -> OperationResult<(&GraphLayersBatched<S>, EntryPoint)> {
        let HnswGraph::Batched(graph) = self else {
            return Err(OperationError::service_error(
                "bench: expected a graph read through UIO",
            ));
        };
        if !graph.links.is_with_vectors() {
            return Err(OperationError::service_error(
                "bench: expected graph links with inline vectors",
            ));
        }
        let entry = graph
            .entry_points
            .get_entry_point(|_| true)
            .ok_or_else(|| OperationError::service_error("bench: empty graph"))?;
        Ok((graph, entry))
    }

    /// Streaming search, synchronous driver. Experiment hook.
    pub fn bench_streaming_sync(
        &self,
        top: usize,
        ef: usize,
        scorers: GraphWithVectorsScorers,
        window: usize,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let (graph, entry) = self.bench_graph()?;
        let stream = LinksStream::new(&graph.links)?;
        let stopped = AtomicBool::new(false);
        futures::executor::block_on(search::search_core(
            graph,
            top,
            ef,
            scorers,
            entry,
            window,
            &stopped,
            stream,
            || Ok(BENCH_ENTRY_SCORE),
        ))
    }

    /// Streaming search, asynchronous driver. Experiment hook.
    pub async fn bench_streaming_async(
        &self,
        top: usize,
        ef: usize,
        scorers: GraphWithVectorsScorers<'_>,
        window: usize,
        inflight_limit: Option<&Semaphore>,
    ) -> OperationResult<Vec<ScoredPointOffset>>
    where
        S: UniversalReadAsync,
    {
        let (graph, entry) = self.bench_graph()?;
        let stopped = AtomicBool::new(false);
        search_with_vectors_async(
            graph,
            top,
            ef,
            scorers,
            entry,
            BENCH_ENTRY_SCORE,
            window,
            inflight_limit,
            &stopped,
        )
        .await
    }
}
