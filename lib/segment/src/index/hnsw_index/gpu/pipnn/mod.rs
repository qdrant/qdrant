//! Resident GPU PiPNN: every vector of a build lives in VRAM, and the kernels score blocks of them.
//!
//! Two parts share the vectors, the counters, and the failure flag ([`GpuStats`]):
//! - the matrix scorer ([`GpuMatrix`]), which scores partitioning and the leaf k-NN;
//! - the final prune ([`prune::GpuPrune`]), which prunes the levels it takes in batches, each
//!   point's candidates gathered from the vectors and scored pair by pair with the scorer's score
//!   form, then cut down by the HNSW heuristic.
//!
//! After any GPU error of either, every later phase, batch, and level runs on the CPU.

pub(crate) mod capacity;
pub(crate) mod kernels;
pub(crate) mod launch;
mod layout;
pub(crate) mod matrix;
mod packing;
mod phase;
pub(crate) mod prune;
pub(crate) mod prune_kernels;
pub(crate) mod prune_launch;
pub(crate) mod stats;
pub(crate) mod vectors;

#[cfg(test)]
mod test_util;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rayon::ThreadPool;

use self::capacity::LaunchCapacity;
use self::kernels::{MAX_GPU_K, Tile};
use self::matrix::GpuMatrix;
use self::prune::GpuPrune;
use self::stats::GpuStats;
use self::vectors::{GpuBuildVectors, VramLimits};
use crate::common::operation_error::OperationResult;
use crate::index::hnsw_index::pipnn::PartitionParams;
use crate::index::hnsw_index::pipnn::vectors::IndexBuildVectors;
use crate::vector_storage::VectorStorageRead as _;
use crate::vector_storage::matrix_scorer::MatrixScorer;

/// The GPU scorer of a build, its final prune, and their counters. The vectors stay in VRAM
/// until both are dropped.
pub(crate) struct GpuScorer<'a> {
    pub scorer: MatrixScorer<'a>,
    pub prune: GpuPrune,
    pub stats: Arc<GpuStats>,
}

/// The GPU scorer of `source` and its final prune, or `cpu` back (logged) when there's no score
/// form, too little VRAM within `limits`, a missing device limit, or a GPU error. `cpu` must
/// score `source`, and scores what the GPU doesn't. `Err` only when stopped.
///
/// Uploads the vectors on `pool`. `cpu` stays on the calling thread: a scorer is `Sync`, not
/// `Send`.
pub(crate) fn new_gpu_matrix_scorer<'a>(
    source: IndexBuildVectors<'a>,
    cpu: MatrixScorer<'a>,
    device: Arc<gpu::Device>,
    limits: VramLimits,
    pool: &ThreadPool,
    stopped: &AtomicBool,
) -> OperationResult<Result<GpuScorer<'a>, MatrixScorer<'a>>> {
    let Some(tile) = Tile::for_device(&device) else {
        log::warn!(
            "GPU PiPNN: {} lacks the limits of the kernels, the build goes on with the CPU scorer",
            device.name(),
        );
        return Ok(Err(cpu));
    };
    let Some(dim) = source.f32_reader().map(|reader| reader.dim()) else {
        log::debug!("GPU PiPNN: the vectors have no f32 reader");
        return Ok(Err(cpu));
    };
    // VRAM for a launch of the largest leaf, so that the leaf k-NN has room to run
    let leaf = PartitionParams::with_fanout(Vec::new()).max_leaf_size;
    let row_bytes = GpuBuildVectors::row_bytes_of_dim(dim);
    let reserve_bytes = LaunchCapacity::rows_job_bytes(row_bytes, tile, MAX_GPU_K, leaf);

    let upload = || GpuBuildVectors::new(source, device.clone(), limits, reserve_bytes, stopped);
    let vectors = match pool.install(upload) {
        Ok(Some(vectors)) => vectors,
        Ok(None) => return Ok(Err(cpu)),
        Err(error) => {
            if stopped.load(Ordering::Relaxed) {
                return Err(error);
            }
            log::warn!(
                "GPU PiPNN: reading the vectors failed, the build goes on with the CPU scorer: \
                 {error}",
            );
            return Ok(Err(cpu));
        }
    };
    log::debug!(
        "GPU PiPNN: scoring {} on {} as {:?}, tile {tile:?}",
        format_name(source),
        device.name(),
        vectors.form(),
    );
    let matrix = GpuMatrix::new(Arc::new(vectors), tile, cpu);
    let stats = matrix.stats();
    let prune = GpuPrune::new(matrix.vectors().clone(), matrix.stats());
    Ok(Ok(GpuScorer {
        scorer: MatrixScorer::from_dyn(matrix),
        prune,
        stats,
    }))
}

/// What `source` is, for the log.
fn format_name(source: IndexBuildVectors<'_>) -> String {
    match source {
        IndexBuildVectors::Original(storage) => {
            format!("original {:?} vectors", storage.datatype())
        }
        IndexBuildVectors::Quantized(quantized) => {
            format!(
                "quantized vectors ({:?})",
                quantized.config().quantization_config,
            )
        }
    }
}
