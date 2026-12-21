use std::ops::Deref as _;
use std::sync::atomic::AtomicU64;

use common::types::PointOffsetType;
use log::debug;

use super::block_seeder::BlockSeeder;
use super::context::MainGraphProgress;
use super::graph_builder::GraphBuilderMethod;
use super::hnsw_builder::HnswBuilder;
use super::local_builder::LocalBuilder;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::graph_layers_healer::GraphLayersHealer;
use crate::index::hnsw_index::hnsw::FINISH_MAIN_GRAPH_LOG_MESSAGE;
use crate::index::hnsw_index::hnsw::old_index::OldIndex;

/// Heals the graph of an older segment, then inserts the points it lacks with HNSW.
///
/// Payload blocks start from the links their points had to each other in the old graph, if it
/// has payload links of the same size; see [`BlockSeeder`]. The rest is built with HNSW.
pub(super) struct HealingBuilder<'a> {
    hnsw: HnswBuilder<'a>,
    old: &'a OldIndex<'a>,
    blocks: BlockSeeder<'a>,
}

impl<'a> HealingBuilder<'a> {
    /// `local` must have the levels of `old`: points keep their level from the old graph.
    pub fn from_local(local: LocalBuilder<'a>, old: &'a OldIndex<'a>) -> Self {
        Self {
            hnsw: HnswBuilder(local),
            old,
            blocks: BlockSeeder::new(old),
        }
    }

    /// The state the method builds on.
    pub fn local(&mut self) -> &mut LocalBuilder<'a> {
        &mut self.hnsw.0
    }
}

impl GraphBuilderMethod for HealingBuilder<'_> {
    fn build_main(&mut self) -> OperationResult<()> {
        if !self.hnsw.0.ctx.has_main_graph() {
            // No main graph
            return Ok(());
        }
        let progress = self
            .hnsw
            .0
            .ctx
            .progress
            .take()
            .expect("main graph built once");
        let MainGraphProgress {
            migrate,
            main_graph,
        } = progress;
        let local = &self.hnsw.0;
        let old = self.old;

        // Outside the phase, which times the healing. A stop during it must not wait for the
        // healer to copy the old graph.
        old.populate_links();
        check_process_stopped(local.ctx.stopped)?;

        migrate.start();

        let timer = std::time::Instant::now();

        let mut healer = GraphLayersHealer::new(
            old.graph(),
            &old.old_to_new,
            local.ctx.main_params.ef_construct,
        );
        let old_vector_storage = old.index.vector_storage.borrow();
        let old_quantized_vectors = old.index.quantized_vectors.borrow();

        let counter = migrate.track_progress(Some(healer.to_heal_count() as u64));
        healer.heal(
            local.pool.get()?,
            &old_vector_storage,
            old_quantized_vectors.as_ref(),
            local.ctx.stopped,
            counter.deref(),
        )?;
        check_process_stopped(local.ctx.stopped)?;
        healer.save_into_builder(&local.graph);

        let missing_points = local
            .points
            .iter()
            .copied()
            .filter(|&point_id| old.new_to_old[point_id as usize].is_none())
            .collect::<Vec<_>>();

        debug!("Migrated in {:?}", timer.elapsed());
        drop(migrate);

        let timer = std::time::Instant::now();
        self.hnsw.insert(&missing_points, main_graph)?;
        debug!(
            "{FINISH_MAIN_GRAPH_LOG_MESSAGE} {:?} with healing",
            timer.elapsed()
        );
        Ok(())
    }

    fn finalize(self) -> OperationResult<(GraphLayersBuilder, usize)> {
        self.blocks.log();
        self.hnsw.finalize()
    }

    fn seeds_payload_blocks(&self) -> bool {
        self.blocks.applies(&self.hnsw.0)
    }

    /// Points that kept enough links to the block in the old graph start with them, the rest
    /// are inserted by search.
    fn build_block(
        &mut self,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        if !self.seeds_payload_blocks() {
            return self.hnsw.build_block(points, counter);
        }
        self.blocks.build_block(&mut self.hnsw.0, points, counter)
    }
}
