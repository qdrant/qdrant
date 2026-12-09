use std::ops::Deref as _;
use std::sync::atomic::{AtomicU64, Ordering};

use common::ambient::ThreadPoolExt;
use common::progress_tracker::ProgressTracker;
use common::types::PointOffsetType;
use log::debug;
use rayon::prelude::*;

use super::block::Block;
use super::context::{GraphBuildContext, MainGraphProgress};
use super::graph_builder::GraphBuilderMethod;
use super::local_builder::LocalBuilder;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::hnsw::{
    FINISH_MAIN_GRAPH_LOG_MESSAGE, HNSW_BUILD_MAX_PAR_LEN, SINGLE_THREADED_HNSW_BUILD_THRESHOLD,
};
use crate::index::hnsw_index::point_scorer::FilteredScorer;

/// Inserts points one at a time, searching the graph built so far.
/// Healing wraps it and uses it for everything but its own main graph.
pub(super) struct HnswBuilder<'a>(pub LocalBuilder<'a>);

impl HnswBuilder<'_> {
    /// Insert `points` into the main graph: the first few on one thread, to avoid disconnected
    /// components, the rest in parallel. Also used by healing (for the points it lacks) and as
    /// the GPU fallback.
    pub fn insert(
        &self,
        points: &[PointOffsetType],
        progress: ProgressTracker,
    ) -> OperationResult<()> {
        // Parts of the builder, so that the inserts do not borrow the rng, which is not `Sync`
        let local = &self.0;
        let graph = &local.graph;
        let not_deleted = local.ctx.not_deleted();
        let GraphBuildContext {
            id_tracker: _,
            vector_storage,
            vector_deleted: _,
            quantized_vectors,
            progress: _,
            main_params: _,
            block_params: _,
            stopped,
        } = local.ctx;

        progress.start();
        let counter = progress.track_progress(Some(points.len() as u64));
        let counter = counter.deref();

        let insert_point = |&vector_id: &PointOffsetType| {
            check_process_stopped(stopped)?;

            let points_scorer = FilteredScorer::new_internal(
                vector_id,
                vector_storage,
                quantized_vectors,
                None,
                not_deleted,
            )?;

            graph.link_new_point(vector_id, points_scorer);

            counter.fetch_add(1, Ordering::Relaxed);

            Ok::<_, OperationError>(())
        };

        let (first_few, rest) =
            points.split_at(points.len().min(SINGLE_THREADED_HNSW_BUILD_THRESHOLD));
        first_few.iter().try_for_each(insert_point)?;
        if !rest.is_empty() {
            local.pool.get()?.ambient_install(|handoff| {
                rest.par_iter()
                    .with_max_len(HNSW_BUILD_MAX_PAR_LEN)
                    .try_for_each(|vector_id| {
                        let _scope = handoff.enter_guard();
                        insert_point(vector_id)
                    })
            })?;
        }

        drop(progress);
        Ok(())
    }
}

impl GraphBuilderMethod for HnswBuilder<'_> {
    fn build_block(
        &mut self,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        let block = Block::new(&self.0.ctx, points);
        let local_ids = (0..points.len() as PointOffsetType).collect::<Vec<_>>();
        block.insert(&local_ids, self.0.pool.get()?, counter)?;
        block.merge_into(&mut self.0.graph);
        Ok(())
    }

    fn build_main(&mut self) -> OperationResult<()> {
        if !self.0.ctx.has_main_graph() {
            // No main graph
            return Ok(());
        }
        let progress = self.0.ctx.progress.take().expect("main graph built once");
        let MainGraphProgress {
            migrate,
            main_graph,
        } = progress;
        // Nothing to heal
        drop(migrate);
        let timer = std::time::Instant::now();
        self.insert(&self.0.points, main_graph)?;
        debug!(
            "{FINISH_MAIN_GRAPH_LOG_MESSAGE} {:?} with HNSW from {} vectors",
            timer.elapsed(),
            self.0.ctx.scored_vectors(),
        );
        Ok(())
    }

    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)> {
        Ok(self.0.finalize())
    }

    fn seeds_payload_blocks(&self) -> bool {
        false
    }
}
