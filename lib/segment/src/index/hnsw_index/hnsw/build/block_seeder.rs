mod seeds;

use std::sync::atomic::AtomicU64;

use common::types::PointOffsetType;
use log::debug;

use self::seeds::BlockSeeds;
use super::block::Block;
use super::local_builder::LocalBuilder;
use crate::common::operation_error::{OperationResult, check_process_stopped};
use crate::index::hnsw_index::hnsw::old_index::{OldIndex, payload_links_reusable};
use crate::vector_storage::VectorStorageRead as _;

/// Builds payload blocks starting from the links their points had to each other in an old
/// graph, see [`BlockSeeds`]: the points that kept enough of them start with them, the rest are
/// inserted by search. Works over any main graph: healing the old graph, or one built from
/// scratch with PiPNN.
pub(super) struct BlockSeeder<'a> {
    old: &'a OldIndex<'a>,
    /// Allocated at the first block.
    seeds: Option<BlockSeeds<'a>>,
    /// Points of the blocks built, for the log.
    block_points: usize,
    /// Of them, the points that kept their links from the old graph.
    seeded_points: usize,
}

impl<'a> BlockSeeder<'a> {
    pub fn new(old: &'a OldIndex<'a>) -> Self {
        Self {
            old,
            seeds: None,
            block_points: 0,
            seeded_points: 0,
        }
    }

    /// Whether the blocks of `local` can start from the old graph: it has payload links of the
    /// same size.
    pub fn applies(&self, local: &LocalBuilder<'_>) -> bool {
        payload_links_reusable(local.ctx.block_params.hnsw_m, &self.old.index.config)
    }

    /// Link the block of `points` into the graph of `local`. Call only where [`Self::applies`].
    pub fn build_block(
        &mut self,
        local: &mut LocalBuilder<'_>,
        points: &[PointOffsetType],
        counter: &AtomicU64,
    ) -> OperationResult<()> {
        self.old.populate_links();
        check_process_stopped(local.ctx.stopped)?;
        let old = self.old;
        let seeds = self.seeds.get_or_insert_with(|| {
            BlockSeeds::new(
                old,
                local.ctx.block_params.hnsw_m,
                local.ctx.vector_storage.total_vector_count(),
            )
        });
        let block = Block::new(&local.ctx, points);
        let to_insert = seeds.seed_block(&block, &local.graph, local.pool.get()?, counter)?;
        self.block_points += points.len();
        self.seeded_points += points.len() - to_insert.len();
        block.insert(&to_insert, local.pool.get()?, counter)?;
        block.merge_into(&mut local.graph);
        Ok(())
    }

    /// Log how many block points were seeded, if any block was built.
    pub fn log(&self) {
        if self.seeds.is_some() {
            debug!(
                "seeded {} of {} payload block points from the old graph",
                self.seeded_points, self.block_points,
            );
        }
    }
}
