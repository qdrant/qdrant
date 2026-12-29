#[cfg(feature = "gpu")]
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use common::flags::feature_flags;
use common::types::PointOffsetType;
use log::debug;
use rand::RngExt as _;

use super::block::Block;
use super::block_seeder::BlockSeeder;
use super::context::MainGraphProgress;
use super::graph_builder::GraphBuilderMethod;
use super::local_builder::LocalBuilder;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::gpu::gpu_devices_manager::LockedGpuDevice;
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::gpu::pipnn::prune::GpuPrune;
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::gpu::pipnn::stats::GpuStats;
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::gpu::pipnn::vectors::VramLimits;
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::gpu::pipnn::{GpuScorer, new_gpu_matrix_scorer};
use crate::index::hnsw_index::graph_algorithm::{MainGraphAlgorithm, PipnnSettings};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::hnsw::FINISH_MAIN_GRAPH_LOG_MESSAGE;
use crate::index::hnsw_index::hnsw::old_index::OldIndex;
#[cfg(feature = "gpu")]
use crate::index::hnsw_index::pipnn::prune_backend::PruneBackend;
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
pub(in crate::index::hnsw_index::hnsw) fn main_graph_algorithm(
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

#[cfg(all(feature = "gpu", feature = "testing"))]
thread_local! {
    /// Set by [`with_gpu_pipnn_share_bytes`]. Thread-local as [`MIN_POINTS_OVERRIDE`] is.
    static GPU_SHARE_BYTES_OVERRIDE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// Counted by [`PipnnBuilder::build_main`], read by [`gpu_pipnn_builds`].
    static GPU_PIPNN_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Run `f` with the VRAM a GPU PiPNN build may take set to `share_bytes` on this thread, in
/// place of its share of the device, so that tests can make the vectors not fit.
#[cfg(all(feature = "gpu", feature = "testing"))]
pub fn with_gpu_pipnn_share_bytes<R>(share_bytes: u64, f: impl FnOnce() -> R) -> R {
    /// Restores the previous value, also when `f` panics.
    struct Restore(Option<u64>);
    impl Drop for Restore {
        fn drop(&mut self) {
            GPU_SHARE_BYTES_OVERRIDE.set(self.0);
        }
    }
    let _restore = Restore(GPU_SHARE_BYTES_OVERRIDE.replace(Some(share_bytes)));
    f()
}

/// Main graphs built on this thread whose GPU scorer ran at least one launch, whose final prune
/// ran at least one batch on the GPU, and which never failed on the GPU.
#[cfg(all(feature = "gpu", feature = "testing"))]
pub fn gpu_pipnn_builds() -> usize {
    GPU_PIPNN_BUILDS.get()
}

/// What a GPU PiPNN build on this thread may take from `device`, see
/// [`with_gpu_pipnn_share_bytes`].
#[cfg(feature = "gpu")]
fn vram_limits(device: &gpu::Device) -> VramLimits {
    let limits = VramLimits::of_device(device);
    #[cfg(feature = "testing")]
    if let Some(share_bytes) = GPU_SHARE_BYTES_OVERRIDE.get() {
        let VramLimits {
            share_bytes: _,
            max_buffer_bytes,
            max_storage_bindings,
        } = limits;
        return VramLimits {
            share_bytes,
            max_buffer_bytes,
            max_storage_bindings,
        };
    }
    limits
}

/// Counts a main graph for [`gpu_pipnn_builds`] if its GPU scorer and its GPU prune both ran on
/// the GPU without an error.
#[cfg(all(feature = "gpu", feature = "testing"))]
fn count_gpu_pipnn_build(stats: &GpuStats) {
    use std::sync::atomic::Ordering;

    if stats.launches.load(Ordering::Relaxed) > 0
        && stats.prune_batches.load(Ordering::Relaxed) > 0
        && !stats.failed.load(Ordering::Relaxed)
    {
        GPU_PIPNN_BUILDS.set(GPU_PIPNN_BUILDS.get() + 1);
    }
}

/// Builds every level of the main graph with PiPNN: from overlapping leaves scored with matrix
/// products, without searching the graph. Payload blocks are built with HNSW, starting from the
/// links of an old graph if one is given, see [`Self::seed_blocks_from`].
pub(super) struct PipnnBuilder<'a> {
    pub local: LocalBuilder<'a>,
    /// The vectors HNSW scores: the quantized ones where configured. Every phase of the PiPNN
    /// main graph reads these and no others. Payload blocks are built with HNSW insertion, which
    /// reads the original vector of each point to make its query where the quantization can't
    /// encode a stored point as one (TurboQuant).
    source: IndexBuildVectors<'a>,
    /// Scores `source`, on the CPU or, after [`Self::with_gpu`], on the GPU. Taken by
    /// [`GraphBuilderMethod::build_main`], which drops it. The vectors of a GPU scorer
    /// leave VRAM only after both the scorer and `gpu_prune` are dropped.
    scorer: Option<MatrixScorer<'a>>,
    /// The final prune on the GPU, if `scorer` is a GPU scorer, over its vectors. Taken and
    /// dropped by [`GraphBuilderMethod::build_main`] together with `scorer`.
    #[cfg(feature = "gpu")]
    gpu_prune: Option<GpuPrune>,
    /// The counters of the GPU scorer and the GPU prune, if `scorer` is a GPU scorer.
    #[cfg(feature = "gpu")]
    gpu_stats: Option<Arc<GpuStats>>,
    settings: PipnnSettings,
    /// Starts payload blocks from the links of an old graph, if set.
    blocks: Option<Box<BlockSeeder<'a>>>,
}

impl<'a> PipnnBuilder<'a> {
    /// Start the payload blocks from the links of `old`, the graph of an older segment that
    /// this build replaces instead of healing it.
    pub fn seed_blocks_from(&mut self, old: &'a OldIndex<'a>) {
        self.blocks = Some(Box::new(BlockSeeder::new(old)));
    }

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
            scorer: Some(scorer),
            #[cfg(feature = "gpu")]
            gpu_prune: None,
            #[cfg(feature = "gpu")]
            gpu_stats: None,
            settings,
            blocks: None,
        })
    }

    /// Scores the main graph on `device` and prunes its levels there, if the GPU takes the
    /// vectors: it needs a score form for them, room for them in this build's share of its
    /// VRAM, and the limits of the kernels. Otherwise, and after any GPU error, the CPU scores
    /// and prunes. Uploads the vectors on the build's pool. Fails only when stopped.
    #[cfg(feature = "gpu")]
    pub fn with_gpu(mut self, device: &LockedGpuDevice<'_>) -> OperationResult<Self> {
        let Some(cpu) = self.scorer.take() else {
            // The main graph is built already
            return Ok(self);
        };
        let device = device.device();
        // On this thread, whose thread-locals the pool doesn't see
        let limits = vram_limits(&device);
        let scorer = new_gpu_matrix_scorer(
            self.source,
            cpu,
            device,
            limits,
            self.local.pool.get()?,
            self.local.ctx.stopped,
        )?;
        self.scorer = Some(match scorer {
            Ok(GpuScorer {
                scorer,
                prune,
                stats,
            }) => {
                self.gpu_prune = Some(prune);
                self.gpu_stats = Some(stats);
                scorer
            }
            Err(cpu) => cpu,
        });
        Ok(self)
    }
}

impl GraphBuilderMethod for PipnnBuilder<'_> {
    fn build_main(&mut self) -> OperationResult<()> {
        // `new` only picks PiPNN for a main graph still to be built, which only this builds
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
        let scorer = self.scorer.take().expect("main graph built once");
        #[cfg(feature = "gpu")]
        let gpu_prune = self.gpu_prune.take();
        #[cfg(feature = "gpu")]
        let prune_backend = gpu_prune.as_ref().map(|prune| prune as &dyn PruneBackend);
        #[cfg(not(feature = "gpu"))]
        let prune_backend = None;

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
                &scorer,
                prune_backend,
                points,
                |point| graph.get_point_level(point),
                ctx.main_params.hnsw_m,
                &params,
                ctx.stopped,
                &main_graph,
            )
        });
        // Frees the VRAM of a GPU scorer and its prune for the rest of the build
        drop(scorer);
        #[cfg(feature = "gpu")]
        drop(gpu_prune);
        // Also when the build failed or was stopped
        #[cfg(feature = "gpu")]
        let gpu_stats = self.gpu_stats.take();
        #[cfg(feature = "gpu")]
        if let Some(stats) = &gpu_stats {
            stats.log();
        }
        let links = links?.ok_or_else(|| {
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
        // Only now: a build stopped above has no main graph
        #[cfg(all(feature = "gpu", feature = "testing"))]
        if let Some(stats) = &gpu_stats {
            count_gpu_pipnn_build(stats);
        }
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
        if let Some(blocks) = &mut self.blocks
            && blocks.applies(&self.local)
        {
            return blocks.build_block(&mut self.local, points, counter);
        }
        let block = Block::new(&self.local.ctx, points);
        let local_ids = (0..points.len() as PointOffsetType).collect::<Vec<_>>();
        block.insert(&local_ids, self.local.pool.get()?, counter)?;
        block.merge_into(&mut self.local.graph);
        Ok(())
    }

    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)> {
        if let Some(blocks) = &self.blocks {
            blocks.log();
        }
        Ok(self.local.finalize())
    }

    fn seeds_payload_blocks(&self) -> bool {
        self.blocks
            .as_ref()
            .is_some_and(|blocks| blocks.applies(&self.local))
    }
}
