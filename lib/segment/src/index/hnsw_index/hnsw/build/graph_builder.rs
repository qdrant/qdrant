use std::sync::atomic::AtomicU64;

use common::types::PointOffsetType;
use log::debug;
use rand::Rng;

use super::block_budget::retain_within_budget;
use super::block_filter::BlockSkip;
use super::build_pool::BuildPool;
use super::context::GraphBuildContext;
#[cfg(feature = "gpu")]
use super::gpu_builder::{GpuBuilder, GpuState};
use super::healing_builder::HealingBuilder;
use super::hnsw_builder::HnswBuilder;
use super::local_builder::LocalBuilder;
use super::payload_blocks::{FieldBlocks, PayloadBlock};
use super::pipnn_builder::PipnnBuilder;
#[cfg(feature = "remote-indexing")]
use super::remote_builder::RemoteBuilder;
use super::remote_steps::{self, RemoteBuildArgs};
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::gpu::gpu_devices_manager::LockedGpuDevice;
use crate::index::hnsw_index::graph_algorithm::MainGraphAlgorithm;
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::hnsw::SINGLE_THREADED_HNSW_BUILD_THRESHOLD;
use crate::index::hnsw_index::hnsw::old_index::{OldIndex, payload_links_reusable};
#[cfg(feature = "gpu")]
use crate::vector_storage::VectorStorageRead as _;

/// How the graphs of a vector index get built.
pub(super) enum GraphBuilder<'a> {
    Hnsw(HnswBuilder<'a>),
    Healing(HealingBuilder<'a>),
    Pipnn(PipnnBuilder<'a>),
    #[cfg(feature = "gpu")]
    Gpu(Box<GpuBuilder<'a>>),
    #[cfg(feature = "remote-indexing")]
    Remote(Box<RemoteBuilder<'a>>),
}

/// The steps of a graph build. Implemented by every method.
pub(super) trait GraphBuilderMethod {
    /// Build the main graph once, consuming its progress phases from the context.
    /// Without a main graph (`m == 0`), nothing is linked.
    fn build_main(&mut self) -> OperationResult<()>;

    /// Link one payload block in its own id space and merge it into the graph.
    fn build_block(
        &mut self,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()>;

    /// The finished graph, plus the number of indexed vectors.
    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)>;

    /// Whether payload blocks start from the links of the old graph. The shared code then
    /// keeps the block ranges of the old index, so that the blocks match the old ones.
    fn seeds_payload_blocks(&self) -> bool;
}

/// What `select` decides with.
pub(super) struct GraphBuildOptions<'a> {
    /// The graph of an older segment that `OldIndexCandidate::evaluate` found fit for healing.
    /// `select` may still build from scratch, see its rule 3.
    pub old_index: Option<&'a OldIndex<'a>>,
    pub gpu_device: Option<&'a LockedGpuDevice<'a>>,
    /// Payload indexes whose blocks will be linked: the indexed fields with HNSW enabled, none
    /// when `payload_m == 0`. Without a main graph and blocks, nothing is built anywhere.
    pub payload_indexes: usize,
    /// Set if a remote indexer is configured and the vector data is large enough (§4.2).
    /// Never set without the `remote-indexing` feature.
    pub remote: Option<RemoteBuildArgs>,
    /// The algorithm of the main graph, where it applies. A remote build sends it to the
    /// indexer, which builds with it.
    pub main_graph: MainGraphAlgorithm,
}

/// About how many HNSW insertions replacing the links to one point missing in the new index
/// takes, see [`FromScratchMethod::worth_healing`]. It grows with the share of the old graph
/// that is missing, as the searches for replacements cross more missing points: measured at 0.8
/// to 2 with 5% missing, and 1.7 to 2.4 with 15 to 20%. With 2, a graph holding every point of
/// the new index is healed while it lost at most a tenth as many: healing broke even with PiPNN
/// at 6 to 14%.
const MISSING_POINT_INSERTIONS: f64 = 2.0;

/// A PiPNN build takes about as long as this many HNSW insertions per point of the segment:
/// healing an old graph that lacks this share of the points takes as long as a PiPNN build.
/// Measured on 100,000 to 1,000,000 points of 25 to 2048 dimensions, with original, int8 and
/// 4-bit TurboQuant vectors, healing broke even at 14 to 29% of the points lacking. With 0.2,
/// every measured build that healing did faster heals, and PiPNN builds the rest, up to 3 times
/// faster with half of the points lacking.
const PIPNN_INSERTIONS_PER_POINT: f64 = 0.2;

/// The least share of the points of the new index an old graph must hold for healing to be
/// picked over PiPNN because it starts the payload blocks from the old links, see
/// [`FromScratchMethod::worth_healing`]. Healing seeds only the points the old graph holds, so
/// it saves less on the blocks the fewer it holds: with 10 to 20 tenants, healing broke even
/// with PiPNN at 45 to 60% coverage.
const MIN_PAYLOAD_SEEDING_COVERAGE: f64 = 0.5;

/// How `select` builds the graph from scratch, without the old one: PiPNN if `main_graph` asks
/// for it and it applies, see [`PipnnBuilder::new`], HNSW if not. Points keep their levels from
/// the old graph.
enum FromScratchMethod<'a> {
    Hnsw(HnswBuilder<'a>),
    Pipnn(PipnnBuilder<'a>),
}

impl<'a> FromScratchMethod<'a> {
    fn new(local: LocalBuilder<'a>, main_graph: MainGraphAlgorithm) -> Self {
        match main_graph {
            MainGraphAlgorithm::Pipnn(settings) => match PipnnBuilder::new(local, settings) {
                Ok(builder) => Self::Pipnn(builder),
                Err(local) => Self::Hnsw(HnswBuilder(*local)),
            },
            MainGraphAlgorithm::Hnsw => Self::Hnsw(HnswBuilder(local)),
        }
    }

    /// Whether to heal `old` instead. Over HNSW always: healing inserts only the points the old
    /// graph lacks, HNSW all of them.
    ///
    /// Over PiPNN, if healing takes at most as long, counted in HNSW insertions: one for each
    /// point the old graph lacks, and [`MISSING_POINT_INSERTIONS`] for each of its points missing
    /// in the new index, against [`PIPNN_INSERTIONS_PER_POINT`] for each point. Also when
    /// healing starts the payload blocks of the `payload_indexes` fields from the links of `old`,
    /// which it does where the payload links keep their size, and `old` holds at least
    /// [`MIN_PAYLOAD_SEEDING_COVERAGE`] of the points: PiPNN builds the blocks from scratch, and
    /// they can take longer than the main graph. With one tenant field, healing a graph holding
    /// half of the points was already about as fast as PiPNN, and twice as fast at 80%.
    fn worth_healing(&self, old: &OldIndex<'_>, payload_indexes: usize) -> bool {
        let local = match self {
            Self::Hnsw(_) => return true,
            Self::Pipnn(builder) => &builder.local,
        };
        let points = local.points.len();
        if payload_indexes > 0
            && payload_links_reusable(local.ctx.block_params.hnsw_m, &old.index.config)
            && old.reused_points() as f64 >= MIN_PAYLOAD_SEEDING_COVERAGE * points as f64
        {
            debug!("Healing: payload blocks start from the links of the old graph");
            return true;
        }
        let inserted = points.saturating_sub(old.reused_points());
        let healing = inserted as f64 + MISSING_POINT_INSERTIONS * old.missing_points() as f64;
        let pipnn = PIPNN_INSERTIONS_PER_POINT * points as f64;
        let worth = healing <= pipnn;
        debug!(
            "Healing takes about {healing:.0} HNSW insertions, PiPNN {pipnn:.0}: {}",
            if worth { "healing" } else { "PiPNN" },
        );
        worth
    }

    fn local(&self) -> &LocalBuilder<'a> {
        match self {
            Self::Hnsw(builder) => &builder.0,
            Self::Pipnn(builder) => &builder.local,
        }
    }

    fn into_local(self) -> LocalBuilder<'a> {
        match self {
            Self::Hnsw(builder) => builder.0,
            Self::Pipnn(builder) => builder.local,
        }
    }
}

impl<'a> From<FromScratchMethod<'a>> for GraphBuilder<'a> {
    fn from(from_scratch: FromScratchMethod<'a>) -> Self {
        match from_scratch {
            FromScratchMethod::Hnsw(builder) => Self::Hnsw(builder),
            FromScratchMethod::Pipnn(builder) => Self::Pipnn(builder),
        }
    }
}

impl<'a> GraphBuilder<'a> {
    /// Select the method to use.
    ///
    /// The methods are tried in this order:
    /// 1. Small segments, or nothing to build: HNSW, or healing if there is an old graph.
    ///    Nothing else would pay off.
    /// 2. A GPU: if rules 3 to 5 pick PiPNN, PiPNN with the GPU scorer, see
    ///    [`PipnnBuilder::with_gpu`]. It keeps the CPU scorer if the GPU can't take the
    ///    vectors, and falls back to it after a GPU error, never to GPU HNSW. Otherwise GPU
    ///    HNSW, even if the old graph could be healed. Points keep their levels from the old
    ///    graph, and what fails on the GPU is built by the method of rules 3 and 5, which the
    ///    GPU method keeps for the whole build: the old graph is healed if the GPU fails.
    /// 3. An old graph worth healing: healing. Where rule 4 picks PiPNN, only an old graph that
    ///    lacks few of the points and lost few is, or one holding at least half of the points
    ///    whose payload links seed the payload blocks: healing one that lacks or lost more of
    ///    them takes longer than a PiPNN build, see [`FromScratchMethod::worth_healing`].
    /// 4. PiPNN, if `options.main_graph` is PiPNN and it applies, see [`PipnnBuilder::new`].
    ///    The caller resolves `main_graph` from the `indexing_algorithm` and `indexing_effort`
    ///    of the HNSW config and the `pipnn_graph_building` feature flag.
    /// 5. Otherwise, HNSW.
    ///
    /// With remote indexing, rule 3 comes before rule 2, followed by: a remote indexer, if
    /// `options.remote` is set (D11, D12). Healing always stays local, but only an old graph
    /// worth healing by rule 3 and holding at least `min_healing_coverage` of the points is
    /// healed then: any other is ignored, and the segment is built remotely from scratch. The
    /// remote method keeps the method of rules 4 and 5 as its local fallback; it does not hold
    /// a GPU while it waits.
    pub fn select(
        ctx: GraphBuildContext<'a>,
        pool: &'a BuildPool<'a>,
        rng: &'a mut dyn Rng,
        options: GraphBuildOptions<'a>,
    ) -> OperationResult<Self> {
        let GraphBuildOptions {
            old_index,
            gpu_device,
            payload_indexes,
            remote,
            main_graph,
        } = options;
        let has_payload_blocks = payload_indexes > 0;

        let local = LocalBuilder::new(ctx, pool, rng, old_index)?;
        let from_scratch = FromScratchMethod::new(local, main_graph.clone());
        let worth_healing =
            old_index.filter(|old| from_scratch.worth_healing(old, payload_indexes));

        if let Some(remote) = remote {
            let local = from_scratch.local();
            let heals = worth_healing
                .is_some_and(|old| remote_steps::heals_locally(&remote, old, local.points.len()));
            if heals {
                // Healing stays local (D12)
                remote_steps::kept_local_for_healing();
            } else if (local.ctx.has_main_graph() || has_payload_blocks)
                && local.points.len() >= SINGLE_THREADED_HNSW_BUILD_THRESHOLD
            {
                // An old graph not worth healing, or covering too few of the points for healing
                // to pay off locally, is not healed: the indexer builds from scratch
                if old_index.is_some() {
                    remote_steps::remote_over_healing();
                }
                return Ok(remote_steps::remote_builder(
                    Self::from(from_scratch),
                    remote,
                    payload_indexes,
                    main_graph,
                ));
            }
        }

        #[cfg(feature = "gpu")]
        if let Some(gpu_device) = gpu_device
            && (from_scratch.local().ctx.has_main_graph() || has_payload_blocks)
            && from_scratch.local().ctx.vector_storage.total_vector_count()
                >= SINGLE_THREADED_HNSW_BUILD_THRESHOLD
        {
            return match Self::without_gpu(from_scratch, worth_healing) {
                Self::Pipnn(pipnn) => Ok(Self::Pipnn(pipnn.with_gpu(gpu_device)?)),
                // `without_gpu` picks neither `Gpu` nor `Remote`
                cpu @ (Self::Hnsw(_) | Self::Healing(_) | Self::Gpu(_)) => {
                    Self::gpu_hnsw(cpu, gpu_device)
                }
                #[cfg(feature = "remote-indexing")]
                cpu @ Self::Remote(_) => Self::gpu_hnsw(cpu, gpu_device),
            };
        }
        #[cfg(not(feature = "gpu"))]
        let _ = (gpu_device, has_payload_blocks);

        Ok(Self::without_gpu(from_scratch, worth_healing))
    }

    /// GPU HNSW, with `cpu` building what the GPU fails to build. `cpu` alone if the GPU fails
    /// to take the vectors.
    #[cfg(feature = "gpu")]
    fn gpu_hnsw(mut cpu: Self, gpu_device: &LockedGpuDevice<'_>) -> OperationResult<Self> {
        Ok(match GpuState::new(&cpu.local().ctx, gpu_device)? {
            Some(gpu) => Self::Gpu(Box::new(GpuBuilder { cpu, gpu })),
            None => cpu,
        })
    }

    /// The method `select` picks without a GPU: healing `old_index` if given, `from_scratch` if
    /// not.
    fn without_gpu(
        from_scratch: FromScratchMethod<'a>,
        old_index: Option<&'a OldIndex<'a>>,
    ) -> Self {
        match old_index {
            Some(old_index) => Self::Healing(HealingBuilder::from_local(
                from_scratch.into_local(),
                old_index,
            )),
            None => Self::from(from_scratch),
        }
    }

    /// Link the blocks of one field worth building, given the graph built so far. Call once per
    /// field, in build order.
    pub fn build_field_blocks(&mut self, field: FieldBlocks<'_>) -> OperationResult<()> {
        let FieldBlocks {
            field,
            progress,
            skip,
            budget,
            mut blocks,
            loader,
        } = field;
        let counter = progress.track_progress(None);
        let over_budget = retain_within_budget(&mut blocks, budget, |cardinality| {
            self.local().fits(cardinality)
        });
        over_budget.log(field, budget);
        for block in blocks {
            check_process_stopped(self.local().ctx.stopped)?;
            // Read the points of one block at a time, and only of blocks small enough to build
            if !self.local().fits(block.cardinality) {
                continue;
            }
            let Some(block) = loader.load(block)? else {
                continue;
            };
            if self.local().should_build(&block, skip) {
                self.build_block(&block.points, &counter)?;
            }
        }
        Ok(())
    }

    /// Like [`Self::build_field_blocks`], for blocks whose points were read already: streamed
    /// to the indexer, or prepared for a remote build that fell back. `counter` counts the
    /// points linked, over all calls for a field.
    #[cfg_attr(not(feature = "remote-indexing"), expect(dead_code))]
    pub fn build_loaded_field_blocks(
        &mut self,
        counter: &AtomicU64,
        skip: BlockSkip,
        blocks: impl IntoIterator<Item = PayloadBlock>,
    ) -> OperationResult<()> {
        for block in blocks {
            check_process_stopped(self.local().ctx.stopped)?;
            if !self.local().fits(block.cardinality) {
                continue;
            }
            if self.local().should_build(&block, skip) {
                self.build_block(&block.points, counter)?;
            }
        }
        Ok(())
    }

    /// The remote method, if this is it.
    #[cfg(feature = "remote-indexing")]
    pub(super) fn remote(&mut self) -> Option<&mut RemoteBuilder<'a>> {
        match self {
            GraphBuilder::Hnsw(_) | GraphBuilder::Healing(_) | GraphBuilder::Pipnn(_) => None,
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(_) => None,
            GraphBuilder::Remote(builder) => Some(builder),
        }
    }

    /// The state the method builds on.
    pub(super) fn local(&mut self) -> &mut LocalBuilder<'a> {
        match self {
            GraphBuilder::Hnsw(builder) => &mut builder.0,
            GraphBuilder::Healing(builder) => builder.local(),
            GraphBuilder::Pipnn(builder) => &mut builder.local,
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(builder) => builder.cpu.local(),
            #[cfg(feature = "remote-indexing")]
            GraphBuilder::Remote(builder) => builder.cpu.local(),
        }
    }
}

impl GraphBuilderMethod for GraphBuilder<'_> {
    fn build_main(&mut self) -> OperationResult<()> {
        match self {
            GraphBuilder::Hnsw(builder) => builder.build_main(),
            GraphBuilder::Healing(builder) => builder.build_main(),
            GraphBuilder::Pipnn(builder) => builder.build_main(),
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(builder) => builder.build_main(),
            #[cfg(feature = "remote-indexing")]
            GraphBuilder::Remote(builder) => builder.build_main(),
        }
    }

    fn build_block(
        &mut self,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        match self {
            GraphBuilder::Hnsw(builder) => builder.build_block(points, counter),
            GraphBuilder::Healing(builder) => builder.build_block(points, counter),
            GraphBuilder::Pipnn(builder) => builder.build_block(points, counter),
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(builder) => builder.build_block(points, counter),
            #[cfg(feature = "remote-indexing")]
            GraphBuilder::Remote(builder) => builder.build_block(points, counter),
        }
    }

    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)> {
        match self {
            GraphBuilder::Hnsw(builder) => builder.finalize(),
            GraphBuilder::Healing(builder) => builder.finalize(),
            GraphBuilder::Pipnn(builder) => builder.finalize(),
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(builder) => builder.finalize(),
            #[cfg(feature = "remote-indexing")]
            GraphBuilder::Remote(builder) => builder.finalize(),
        }
    }

    fn seeds_payload_blocks(&self) -> bool {
        match self {
            GraphBuilder::Hnsw(builder) => builder.seeds_payload_blocks(),
            GraphBuilder::Healing(builder) => builder.seeds_payload_blocks(),
            GraphBuilder::Pipnn(builder) => builder.seeds_payload_blocks(),
            #[cfg(feature = "gpu")]
            GraphBuilder::Gpu(builder) => builder.seeds_payload_blocks(),
            #[cfg(feature = "remote-indexing")]
            GraphBuilder::Remote(builder) => builder.seeds_payload_blocks(),
        }
    }
}
