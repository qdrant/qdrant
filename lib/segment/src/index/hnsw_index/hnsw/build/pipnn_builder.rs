use std::sync::atomic::AtomicU64;
use std::time::Instant;

use common::flags::feature_flags;
use common::types::PointOffsetType;
use log::debug;
use rand::RngExt as _;

use super::block::Block;
use super::context::MainGraphProgress;
use super::graph_builder::GraphBuilderMethod;
use super::local_builder::LocalBuilder;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::index::hnsw_index::graph_algorithm::{MainGraphAlgorithm, PipnnSettings};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::hnsw::FINISH_MAIN_GRAPH_LOG_MESSAGE;
use crate::index::hnsw_index::pipnn::vectors::IndexBuildVectors;
use crate::index::hnsw_index::pipnn::{self, PipnnParams};
use crate::types::{IndexingAlgorithm, IndexingEffort};
use crate::vector_storage::matrix_scorer::MatrixScorer;

/// Fewest points for a PiPNN main graph. At 5,000 points PiPNN built slower than HNSW, and
/// level 0 graphs of about 1,025 to 4,000 points come out much worse than HNSW's.
const PIPNN_MIN_POINTS: usize = 30_000;

#[cfg(feature = "testing")]
thread_local! {
    /// Set by [`with_pipnn_min_points`]. Thread-local, so tests running in parallel don't see
    /// each other's: the selection runs on the thread that calls the build.
    static MIN_POINTS_OVERRIDE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

/// The main graph algorithm of a build started on this thread, also sent to a remote indexer:
/// HNSW if the HNSW config asks for [`IndexingAlgorithm::Hnsw`] or PiPNN is switched off,
/// otherwise PiPNN with the settings of `effort`.
pub(super) fn main_graph_algorithm(
    algorithm: IndexingAlgorithm,
    effort: IndexingEffort,
) -> MainGraphAlgorithm {
    match algorithm {
        IndexingAlgorithm::Auto if enabled() => MainGraphAlgorithm::Pipnn(effort.pipnn_settings()),
        IndexingAlgorithm::Auto | IndexingAlgorithm::Hnsw => MainGraphAlgorithm::Hnsw,
    }
}

/// Whether PiPNN may build on this thread: the `pipnn_graph_building` feature flag, or
/// always within [`with_pipnn_min_points`].
fn enabled() -> bool {
    #[cfg(feature = "testing")]
    if MIN_POINTS_OVERRIDE.get().is_some() {
        return true;
    }
    feature_flags().pipnn_graph_building
}

/// Fewest points for a PiPNN main graph on this thread.
fn min_points() -> usize {
    #[cfg(feature = "testing")]
    if let Some(min_points) = MIN_POINTS_OVERRIDE.get() {
        return min_points;
    }
    PIPNN_MIN_POINTS
}

/// Run `f` with PiPNN enabled and its minimum segment size lowered to `min_points` on this
/// thread, so that tests can build small segments with PiPNN, whatever the feature flag says.
/// `usize::MAX` keeps every build on HNSW.
#[cfg(feature = "testing")]
pub fn with_pipnn_min_points<R>(min_points: usize, f: impl FnOnce() -> R) -> R {
    /// Restores the previous value, also when `f` panics.
    struct Restore(Option<usize>);
    impl Drop for Restore {
        fn drop(&mut self) {
            MIN_POINTS_OVERRIDE.set(self.0);
        }
    }
    let _restore = Restore(MIN_POINTS_OVERRIDE.replace(Some(min_points)));
    f()
}

/// Builds every level of the main graph with PiPNN: from overlapping leaves scored with matrix
/// products, without searching the graph. Payload blocks are built with HNSW.
pub(super) struct PipnnBuilder<'a> {
    pub local: LocalBuilder<'a>,
    /// The vectors HNSW scores: the quantized ones where configured. Every phase of the PiPNN
    /// main graph reads these and no others. Payload blocks are built with HNSW insertion, which
    /// reads the original vector of each point to make its query where the quantization can't
    /// encode a stored point as one (TurboQuant).
    source: IndexBuildVectors<'a>,
    /// Scores `source`.
    scorer: MatrixScorer<'a>,
    settings: PipnnSettings,
}

impl<'a> PipnnBuilder<'a> {
    /// PiPNN for the main graph of `local`, if it applies: the main graph is still to be built,
    /// it has at least `PIPNN_MIN_POINTS` points, and their vectors have a matrix scorer.
    /// Otherwise `local` comes back.
    ///
    /// Boxed: `LocalBuilder` is large enough to trip `clippy::result_large_err`.
    pub fn new(
        local: LocalBuilder<'a>,
        settings: PipnnSettings,
    ) -> Result<Self, Box<LocalBuilder<'a>>> {
        // No main graph (`m == 0`): blocks are HNSW either way
        if !local.ctx.has_main_graph() {
            return Err(Box::new(local));
        }
        if local.points.len() < min_points() {
            debug!(
                "No PiPNN: {} points, fewer than {}",
                local.points.len(),
                min_points(),
            );
            return Err(Box::new(local));
        }
        let source = IndexBuildVectors::new(local.ctx.vector_storage, local.ctx.quantized_vectors);
        let Some(scorer) = source.matrix_scorer() else {
            debug!("No PiPNN: no matrix scorer for these vectors");
            return Err(Box::new(local));
        };
        Ok(Self {
            local,
            source,
            scorer,
            settings,
        })
    }
}

impl GraphBuilderMethod for PipnnBuilder<'_> {
    fn build_main(&mut self) -> OperationResult<()> {
        // `new` only picks PiPNN for a main graph, and a GPU that built it doesn't call this
        let progress = self
            .local
            .ctx
            .progress
            .take()
            .expect("main graph built once");
        let MainGraphProgress {
            migrate,
            main_graph,
        } = progress;
        // Nothing to heal
        drop(migrate);

        // The first draw after the levels, which `LocalBuilder::new` drew from the same rng
        let params = PipnnParams::new(self.settings.clone(), self.local.rng.random());

        let timer = Instant::now();
        // Parts of the builder, so that the build does not borrow the rng, which is not `Sync`
        let local = &self.local;
        let (ctx, points, graph) = (&local.ctx, &local.points, &local.graph);
        let not_deleted = ctx.not_deleted();
        let links = local.pool.get()?.install(|| {
            pipnn::build_links(
                self.source,
                &not_deleted,
                &self.scorer,
                points,
                |point| graph.get_point_level(point),
                ctx.main_params.hnsw_m,
                &params,
                ctx.stopped,
                &main_graph,
            )
        })?;
        let links = links.ok_or_else(|| {
            OperationError::service_error("PiPNN can't sketch the vectors it was selected for")
        })?;
        check_process_stopped(ctx.stopped)?;
        // In point order: the entry points keep the first point they see of each top level, so
        // only a fixed order makes the graph independent of the threads
        for (&point, point_links) in std::iter::zip(points, links) {
            check_process_stopped(ctx.stopped)?;
            graph.add_new_point(point, point_links);
        }
        drop(main_graph);
        debug!(
            "{FINISH_MAIN_GRAPH_LOG_MESSAGE} {:?} with PiPNN",
            timer.elapsed()
        );
        Ok(())
    }

    fn build_block(
        &mut self,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        let block = Block::new(&self.local.ctx, points);
        let local_ids = (0..points.len() as PointOffsetType).collect::<Vec<_>>();
        block.insert(&local_ids, self.local.pool.get()?, counter)?;
        block.merge_into(&mut self.local.graph);
        Ok(())
    }

    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)> {
        Ok(self.local.finalize())
    }

    fn seeds_payload_blocks(&self) -> bool {
        // Never heals: picked without an old index, or when the old one covers too few points
        false
    }
}
