//! Resident GPU PiPNN: every vector of a build lives in VRAM, and the kernels score blocks of them.
//!
//! Two parts share the vectors, the counters, and the failure flag ([`GpuStats`]):
//! - the matrix scorer ([`GpuMatrix`]), which scores partitioning and the leaf k-NN;
//! - the final prune ([`prune::GpuPrune`]), which prunes the levels it takes in batches, each
//!   point's candidates read from the vectors and scored pair by pair with the scorer's score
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
pub(crate) mod rows;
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
use self::rows::RowFormat;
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
    let Some(format) = RowFormat::of(source) else {
        log::debug!("GPU PiPNN: the vectors have no f32 reader");
        return Ok(Err(cpu));
    };
    let Some(tile) = Tile::for_device(&device, format) else {
        log::warn!(
            "GPU PiPNN: {} lacks the limits of the kernels, the build goes on with the CPU scorer",
            device.name(),
        );
        return Ok(Err(cpu));
    };
    // VRAM for a launch of the largest leaf, so that the leaf k-NN has room to run
    let leaf = PartitionParams::with_fanout(Vec::new()).max_leaf_size;
    let row_bytes = format.row_bytes();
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use common::types::PointOffsetType;
    use parking_lot::Mutex;
    use rstest::rstest;

    use super::rows::RowFormat;
    use super::test_util::{test_device, unlimited};
    use super::{GpuScorer, new_gpu_matrix_scorer};
    use crate::index::hnsw_index::pipnn::vectors::test_fixture::{Fixture, POINTS, binary, scalar};
    use crate::types::{BinaryQuantizationEncoding, Distance};
    use crate::vector_storage::matrix_scorer::{MatrixCols, MatrixJob, MatrixScorer};

    /// Each job's rows of (column position, score), best first.
    fn picks(scorer: &MatrixScorer<'_>, jobs: &[MatrixJob<'_>]) -> Vec<Vec<Vec<(u32, f32)>>> {
        let picks = Mutex::new(vec![Vec::new(); jobs.len()]);
        scorer
            .phase(10)
            .for_each_top_k(
                jobs.iter().copied().enumerate().map(|(i, job)| (job, i)),
                &AtomicBool::new(false),
                |_, _| {},
                |job, job_picks| {
                    picks.lock()[job] = (0..job_picks.rows())
                        .map(|r| {
                            let (cols, scores) = job_picks.row(r);
                            std::iter::zip(cols.iter().copied(), scores.iter().copied()).collect()
                        })
                        .collect();
                    Ok(())
                },
            )
            .unwrap();
        picks.into_inner()
    }

    /// Binary quantization is uploaded as its codes, and the kernels count their differing
    /// bits as the CPU does: the same picks with the same scores, ties included, for every
    /// encoding and distance.
    #[rstest]
    fn binary_codes_match_the_cpu(
        #[values(
            BinaryQuantizationEncoding::OneBit,
            BinaryQuantizationEncoding::TwoBits,
            BinaryQuantizationEncoding::OneAndHalfBits
        )]
        encoding: BinaryQuantizationEncoding,
        #[values(Distance::Dot, Distance::Euclid, Distance::Manhattan)] distance: Distance,
    ) {
        let fixture = Fixture::new(&binary(encoding), distance, false);
        let format = RowFormat::of(fixture.source()).unwrap();
        assert!(
            matches!(format, RowFormat::Bits { .. }),
            "uploaded as {format:?}",
        );
        assert_picks_of_the_cpu(&fixture);
    }

    /// Scalar quantization is uploaded as its codes, and the kernels multiply their bytes in
    /// integers and combine the offsets as the CPU does: the same picks with the same scores,
    /// ties included.
    #[rstest]
    fn scalar_codes_match_the_cpu(
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
    ) {
        let fixture = Fixture::new(&scalar(), distance, false);
        let format = RowFormat::of(fixture.source()).unwrap();
        assert!(
            matches!(format, RowFormat::Bytes { .. }),
            "uploaded as {format:?}",
        );
        assert_picks_of_the_cpu(&fixture);
    }

    /// The GPU scorer of the fixture's vectors picks what their CPU scorer picks, with the
    /// same scores.
    fn assert_picks_of_the_cpu(fixture: &Fixture) {
        let source = fixture.source();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let gpu = new_gpu_matrix_scorer(
            source,
            source.matrix_scorer().unwrap(),
            test_device(),
            unlimited(),
            &pool,
            &AtomicBool::new(false),
        )
        .unwrap();
        let Ok(GpuScorer {
            scorer,
            prune: _,
            stats,
        }) = gpu
        else {
            panic!("the codes have a GPU scorer");
        };

        let all: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let (rows, cols) = all.split_at(POINTS / 3);
        let jobs = [
            MatrixJob {
                rows: &all,
                cols: MatrixCols::Rows,
                k: 10,
            },
            MatrixJob {
                rows,
                cols: MatrixCols::Other(cols),
                k: 7,
            },
        ];
        let cpu = source.matrix_scorer().unwrap();
        let (got, want) = pool.install(|| (picks(&scorer, &jobs), picks(&cpu, &jobs)));
        assert_eq!(got, want);
        assert!(
            stats.launches.load(Ordering::Relaxed) > 0,
            "scored on the CPU"
        );
        assert!(!stats.failed.load(Ordering::Relaxed));
    }
}
