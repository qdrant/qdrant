use std::ops::Deref as _;
use std::path::Path;
use std::sync::Arc;
use std::thread;

use common::bitvec::BitSlice;
#[cfg(target_os = "linux")]
use common::cpu::linux_low_thread_priority;
use common::types::PointOffsetType;
use fs_err as fs;
use log::debug;
use rand::Rng;
use rayon::ThreadPool;

use super::old_index::{OldIndexCandidate, payload_hnsw_m};
use super::telemetry::HNSWSearchesTelemetry;
use super::{HNSWIndex, HnswIndexOpenArgs, derive_config};
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::index::hnsw_index::HnswM;
use crate::index::hnsw_index::config::HnswGraphConfig;
use crate::index::hnsw_index::graph::HnswGraph;
use crate::index::hnsw_index::graph_layers::GraphLayers;
use crate::index::hnsw_index::graph_layers_builder::GraphLayersBuilder;
use crate::index::hnsw_index::graph_links::{GraphLinksFormatParam, StorageGraphLinksVectors};
use crate::segment_constructor::VectorIndexBuildArgs;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead};

mod block;
mod block_budget;
mod block_filter;
mod build_pool;
mod context;
#[cfg(feature = "gpu")]
mod gpu_builder;
mod graph_builder;
mod healing_builder;
mod hnsw_builder;
mod local_builder;
mod payload_blocks;
mod pipnn_builder;
#[cfg(feature = "remote-indexing")]
mod remote_builder;
#[cfg(feature = "remote-indexing")]
pub(crate) mod remote_executor;
// Without the feature, the remote steps do nothing, so that `build` needs no `cfg`
#[cfg(feature = "remote-indexing")]
mod remote_steps;
#[cfg(not(feature = "remote-indexing"))]
#[path = "build/no_remote_steps.rs"]
mod remote_steps;
mod search_links;

use self::block_filter::BlockSkip;
use self::build_pool::{BuildPool, CpuLending};
use self::context::{GraphBuildContext, GraphParams, MainGraphProgress};
use self::graph_builder::{GraphBuildOptions, GraphBuilder, GraphBuilderMethod};
use self::payload_blocks::{
    BlockLoader, FieldBlocks, field_over_budget_without_main_graph, field_payload_blocks,
    payload_block_fields,
};
#[cfg(feature = "testing")]
pub use self::pipnn_builder::with_pipnn_min_points;
#[cfg(all(feature = "gpu", feature = "testing"))]
pub use self::pipnn_builder::{gpu_pipnn_builds, with_gpu_pipnn_share_bytes};

impl HNSWIndex {
    pub fn build<R: Rng + ?Sized>(
        open_args: HnswIndexOpenArgs<'_>,
        build_args: VectorIndexBuildArgs<'_, R>,
    ) -> OperationResult<Self> {
        if HnswGraphConfig::get_config_path(open_args.path).exists()
            || GraphLayers::get_path(open_args.path).exists()
        {
            log::warn!(
                "HNSW index already exists at {:?}, skipping building",
                open_args.path
            );
            debug_assert!(false);
            return Self::open(open_args);
        }

        let HnswIndexOpenArgs {
            path,
            id_tracker,
            vector_storage,
            quantized_vectors,
            payload_index,
            hnsw_config,
        } = open_args;
        let VectorIndexBuildArgs {
            permit,
            old_indices,
            gpu_device,
            rng,
            stopped,
            hnsw_global_config,
            feature_flags,
            inline_vectors,
            progress,
        } = build_args;

        fs::create_dir_all(path)?;

        let id_tracker_ref = id_tracker.borrow();
        let vector_storage_ref = vector_storage.borrow();
        let quantized_vectors_ref = quantized_vectors.borrow();
        let payload_index_ref = payload_index.borrow();

        let total_vector_count = vector_storage_ref.total_vector_count();
        let mut config = derive_config(&hnsw_config, &*vector_storage_ref, total_vector_count);

        let payload_m = payload_hnsw_m(&config);
        let payload_block_fields = payload_block_fields(&payload_index_ref, payload_m);

        // No main graph was asked for, but the payload blocks of a field are too many to build
        // without one: build it, with the `m` of the payload links.
        //
        // Decided before anything else: the method to build with, the remote task and the old
        // graph to reuse all follow the `m` of the graph that is built. It is saved with the
        // graph, so the next build compares against it.
        if config.m == 0
            && let Some(field) = field_over_budget_without_main_graph(
                &payload_block_fields,
                &payload_index_ref,
                &config,
                total_vector_count,
                stopped,
            )?
        {
            let HnswM { m, m0 } = payload_m;
            log::info!(
                "building a main HNSW graph with m = {m} at {path:?}, though m = 0 is set: the payload blocks of field {field} hold more points than their budget"
            );
            config.m = m;
            config.m0 = m0;
        }

        let num_entries = std::cmp::max(
            1,
            total_vector_count
                .checked_div(config.full_scan_threshold)
                .unwrap_or(0)
                * 10,
        );
        let mut ctx = GraphBuildContext {
            id_tracker: &id_tracker_ref,
            vector_storage: &vector_storage_ref,
            vector_deleted: vector_storage_ref.deleted_vector_bitslice(),
            quantized_vectors: quantized_vectors_ref.as_ref(),
            progress: None,
            main_params: GraphParams {
                hnsw_m: HnswM::new(config.m, config.m0),
                ef_construct: config.ef_construct,
                entry_points_num: num_entries,
            },
            block_params: GraphParams {
                hnsw_m: payload_m,
                ef_construct: config.ef_construct,
                entry_points_num: 1,
            },
            stopped,
        };

        if !ctx.has_main_graph() {
            debug!("skip building main HNSW graph");
        }

        // Progress subtasks, created before any work so that every phase is listed from the start
        ctx.progress = ctx.has_main_graph().then(|| MainGraphProgress {
            migrate: progress.subtask("migrate"),
            main_graph: progress.subtask("main_graph"),
        });

        // Remote indexing, if configured and the vector data is large enough (§4.2)
        let remote = remote_steps::build_args(
            path,
            &vector_storage,
            &vector_storage_ref,
            &quantized_vectors,
            quantized_vectors_ref.as_ref(),
            &progress,
        );
        let progress_payload_blocks = (!payload_block_fields.is_empty()).then(|| {
            let progress_additional_links = progress.subtask("additional_links");
            let fields = payload_block_fields
                .into_iter()
                .map(|(field, payload_schema)| {
                    let subtask_name = format!("{}:{field}", payload_schema.name());
                    let field_progress = progress_additional_links.subtask(subtask_name);
                    (field_progress, field, payload_schema)
                })
                .collect::<Vec<_>>();
            (progress_additional_links, fields)
        });

        let old_index = old_indices
            .iter()
            .filter_map(|old_index| {
                OldIndexCandidate::evaluate(
                    &feature_flags,
                    old_index,
                    &config,
                    hnsw_global_config,
                    &vector_storage_ref,
                    &quantized_vectors_ref,
                    id_tracker_ref.deref(),
                )
            })
            .max_by_key(|old_index| old_index.valid_points)
            .map(|old_index| old_index.reuse(total_vector_count));

        debug!(
            "building HNSW for {total_vector_count} vectors with {} CPUs",
            permit.full_cpus(),
        );

        // The segment holds its GPU for all of its vector indices, whichever method builds
        // this one
        let lending = match gpu_device {
            Some(_) => CpuLending::Never,
            None => CpuLending::Allowed,
        };
        let pool = BuildPool::for_permit(permit, stopped, lending);

        // `R` may be unsized, while `&mut R` is not
        let mut rng = rng;
        let mut builder = GraphBuilder::select(
            ctx,
            &pool,
            &mut rng as &mut dyn Rng,
            GraphBuildOptions {
                old_index: old_index.as_ref(),
                gpu_device,
                payload_indexes: progress_payload_blocks
                    .as_ref()
                    .map_or(0, |(_, fields)| fields.len()),
                remote,
                main_graph: pipnn_builder::main_graph_algorithm(
                    hnsw_config.indexing_algorithm(),
                    hnsw_config.indexing_effort(),
                ),
            },
        )?;

        // A remote builder submits first: the indexer builds the main graph while the payload
        // blocks are prepared here and streamed to it
        remote_steps::start(
            &mut builder,
            progress_payload_blocks
                .iter()
                .flat_map(|(_, fields)| fields.iter().map(|(_, field, schema)| (field, schema))),
            &payload_index_ref,
            &vector_storage_ref,
            &config,
            stopped,
        )?;

        // Links nothing when `m == 0`
        builder.build_main()?;

        // Linked by the remote indexer already
        let progress_payload_blocks =
            progress_payload_blocks.filter(|_| !remote_steps::blocks_linked(&mut builder));
        // A remote build that fell back prepared the blocks already
        let fallback_blocks = remote_steps::fallback_blocks(&mut builder);

        check_process_stopped(stopped)?;

        // Blocks keep the ranges of the old index only if the builder starts them from its links
        let payload_seed = old_index
            .as_ref()
            .filter(|_| builder.seeds_payload_blocks());

        // Large blocks get their links from one search per point in the main graph, instead of
        // a graph each. Not when the blocks are the only links, or were prepared for a remote
        // build
        let min_search_block_size = search_links::min_block_size(total_vector_count);
        let mut pending_search_links = None;
        if let Some((_, fields)) = &progress_payload_blocks
            && fallback_blocks.is_none()
            && builder.local().ctx.has_main_graph()
        {
            let loader = BlockLoader {
                payload_index: &payload_index_ref,
                vector_storage: &vector_storage_ref,
                config: &config,
                stopped,
            };
            let mut large_blocks = Vec::new();
            for (_, field, payload_schema) in fields {
                let blocks = field_payload_blocks(
                    field,
                    payload_schema,
                    &payload_index_ref,
                    payload_seed,
                    &config,
                    stopped,
                )?;
                for block in blocks {
                    if block.cardinality < min_search_block_size
                        || !builder.local().fits(block.cardinality)
                    {
                        continue;
                    }
                    if let Some(block) = loader.load(block)? {
                        large_blocks.push(block);
                    }
                }
            }
            debug!(
                "searching the links of {} payload blocks in the main graph",
                large_blocks.len()
            );
            pending_search_links = Some(search_links::find_search_links(
                builder.local(),
                large_blocks,
                &search_links::SearchLinksParams {
                    ef: config.ef_construct,
                    m: payload_m.m0,
                    main_links: config.m0,
                },
            )?);
        }

        if let Some((progress_additional_links, fields)) = progress_payload_blocks {
            progress_additional_links.start();
            for (index_pos, (field_progress, field, payload_schema)) in
                fields.into_iter().enumerate()
            {
                field_progress.start();

                debug!("building additional index for field {field}");

                let skip = BlockSkip::for_field(index_pos, payload_index_ref.is_tenant(&field));

                if let Some(plan) = &fallback_blocks {
                    remote_steps::build_fallback_field_blocks(
                        &mut builder,
                        plan,
                        &field,
                        &field_progress,
                        skip,
                    )?;
                    continue;
                }

                let blocks = field_payload_blocks(
                    &field,
                    &payload_schema,
                    &payload_index_ref,
                    payload_seed,
                    &config,
                    stopped,
                )?;
                // The rest are linked by the search
                let blocks: Vec<_> = blocks
                    .into_iter()
                    .filter(|block| {
                        pending_search_links.is_none() || block.cardinality < min_search_block_size
                    })
                    .collect();

                builder.build_field_blocks(FieldBlocks {
                    field: &field,
                    progress: field_progress,
                    skip,
                    blocks,
                    loader: BlockLoader {
                        payload_index: &payload_index_ref,
                        vector_storage: &vector_storage_ref,
                        config: &config,
                        stopped,
                    },
                })?;
            }
        } else {
            debug!("skip building additional HNSW links");
        }

        // Last, so that the connectivity check of the block graphs sees none of these links:
        // it is calibrated on the main graph, and would skip nearly every block in a graph
        // this dense
        if let Some(search_links) = pending_search_links {
            let added = search_links.merge(builder.local());
            debug!("added {added} payload links found by the search");
        }

        // Consumes the builder: what it holds is released before the graph is saved
        let (graph_layers_builder, indexed_vectors) = builder.finalize()?;
        drop(old_index);

        config.indexed_vector_count.replace(indexed_vectors);

        // Always skip loading graph to RAM on build
        // as it will be discarded anyway
        let cold = true;

        let graph = save_graph(
            graph_layers_builder,
            path,
            inline_vectors,
            &vector_storage_ref,
            quantized_vectors_ref.as_ref(),
            cold,
        )?;
        debug_assert!(
            deleted_points_unlinked(&graph, vector_storage_ref.deleted_vector_bitslice()),
            "Deleted point in the graph"
        );

        debug!("finish additional payload field indexing");

        config.save(&HnswGraphConfig::get_config_path(path))?;

        drop(id_tracker_ref);
        drop(vector_storage_ref);
        drop(quantized_vectors_ref);
        drop(payload_index_ref);

        Ok(HNSWIndex {
            id_tracker,
            vector_storage,
            quantized_vectors,
            payload_index,
            config,
            path: path.to_owned(),
            graph: HnswGraph::Direct(Arc::new(graph)),
            searches_telemetry: HNSWSearchesTelemetry::new(),
        })
    }
}

/// Rayon pool for graph construction. On Linux its threads run at low priority so they
/// interfere less with serving traffic.
fn build_thread_pool(num_threads: usize) -> OperationResult<ThreadPool> {
    let pool = rayon::ThreadPoolBuilder::new()
        .thread_name(|idx| format!("hnsw-build-{idx}"))
        .num_threads(num_threads)
        .spawn_handler(|thread| {
            let mut b = thread::Builder::new();
            if let Some(name) = thread.name() {
                b = b.name(name.to_owned());
            }
            if let Some(stack_size) = thread.stack_size() {
                b = b.stack_size(stack_size);
            }
            b.spawn(|| {
                #[cfg(target_os = "linux")]
                if let Err(err) = linux_low_thread_priority() {
                    log::debug!(
                        "Failed to set low thread priority for HNSW building, ignoring: {err}"
                    );
                }

                thread.run()
            })?;
            Ok(())
        })
        .build()?;
    Ok(pool)
}

/// Write the graph links to `path`. With `inline_vectors`, the quantized vectors are stored
/// next to the links, which the storages must be able to provide.
fn save_graph(
    graph_layers_builder: GraphLayersBuilder,
    path: &Path,
    inline_vectors: bool,
    vector_storage: &VectorStorageEnum,
    quantized_vectors: Option<&QuantizedVectors>,
    cold: bool,
) -> OperationResult<GraphLayers> {
    let graph_links_vectors = inline_vectors
        .then(|| {
            StorageGraphLinksVectors::try_new(vector_storage, quantized_vectors).ok_or_else(|| {
                OperationError::service_error(
                    "Inline vectors requested, but the storages cannot provide them",
                )
            })
        })
        .transpose()?;
    let format_param = match graph_links_vectors.as_ref() {
        Some(v) => GraphLinksFormatParam::CompressedWithVectors(v),
        None => GraphLinksFormatParam::Compressed,
    };
    graph_layers_builder.into_graph_layers(path, format_param, cold)
}

/// Whether no deleted point has links on level 0.
fn deleted_points_unlinked(graph: &GraphLayers, deleted_bitslice: &BitSlice) -> bool {
    deleted_bitslice
        .iter_ones()
        .all(|idx| graph.links.links_empty(idx as PointOffsetType, 0))
}
