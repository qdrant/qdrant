//! Experiment hooks for comparing a synchronous and an asynchronous IO driver
//! of the streaming HNSW search (links with inline vectors). See
//! [`HnswGraph::bench_streaming_sync`]. Not used by the search path.
//!
//! [`HnswGraph::bench_streaming_sync`]: crate::index::hnsw_index::HnswGraph::bench_streaming_sync

use common::types::ScoredPointOffset;
use common::universal_io::UniversalReadAsync;

use super::ReadOnlyHNSWIndex;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::data_types::vectors::{DenseVector, QueryVector};
use crate::id_tracker::IdTrackerRead;
use crate::index::UniversalReadExt;
use crate::index::hnsw_index::GraphWithVectorsScorers;
use crate::index::hnsw_index::point_scorer::FilteredScorer;
use crate::vector_storage::RawScorerBuilder;

/// Builds `scorers` for `$query` over `$self`'s storages, then evaluates `$body`.
macro_rules! with_scorers {
    ($self:ident, $query:ident, |$scorers:ident| $body:expr) => {{
        let id_tracker = $self.id_tracker.borrow();
        let vector_storage = $self.vector_storage.borrow();
        let quantized_vectors = $self.quantized_vectors.borrow();
        let quantized_vectors = quantized_vectors
            .as_ref()
            .ok_or_else(|| OperationError::service_error("bench: no quantized vectors"))?;
        let query = QueryVector::from(DenseVector::from($query.to_vec()));
        let links = FilteredScorer::new(
            query.clone(),
            &*vector_storage,
            Some(quantized_vectors),
            None,
            id_tracker.deleted_point_bitslice(),
        )?;
        let links_bytes = links
            .scorer_bytes()
            .ok_or_else(|| OperationError::service_error("bench: no links bytes scorer"))?;
        let base = vector_storage.build_raw_scorer(query)?;
        let base = base
            .scorer_bytes()
            .ok_or_else(|| OperationError::service_error("bench: no base bytes scorer"))?;
        let $scorers = GraphWithVectorsScorers {
            links: &links,
            links_bytes: &links_bytes,
            base,
        };
        $body
    }};
}

impl<S: UniversalReadExt + 'static> ReadOnlyHNSWIndex<S> {
    /// Streaming search, sync driver: blocks the calling thread on IO.
    pub fn bench_streaming_sync(
        &self,
        query: &[f32],
        top: usize,
        ef: usize,
        window: usize,
    ) -> OperationResult<Vec<ScoredPointOffset>> {
        let graph = self.graph()?;
        with_scorers!(self, query, |scorers| graph
            .bench_streaming_sync(top, ef, scorers, window))
    }

    /// Streaming search, async driver: yields while IO is in flight.
    pub async fn bench_streaming_async(
        &self,
        query: &[f32],
        top: usize,
        ef: usize,
        window: usize,
        inflight_limit: Option<&tokio::sync::Semaphore>,
    ) -> OperationResult<Vec<ScoredPointOffset>>
    where
        S: UniversalReadAsync,
    {
        let graph = self.graph()?;
        with_scorers!(self, query, |scorers| graph
            .bench_streaming_async(top, ef, scorers, window, inflight_limit)
            .await)
    }
}
