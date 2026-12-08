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
        log::debug!("GPU PiPNN: the vectors have no rows the kernels score");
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
    if vectors.format() != format {
        // The tile is one for `format`
        log::warn!(
            "GPU PiPNN: the vectors are uploaded as {:?}, not as {format:?}, the build goes on \
             with the CPU scorer",
            vectors.format(),
        );
        return Ok(Err(cpu));
    }
    if vectors.score().divides() && !device.has_double_precision() {
        log::warn!(
            "GPU PiPNN: {} has no doubles, its scores may be a few floats off the CPU's",
            device.name(),
        );
    }
    log::debug!(
        "GPU PiPNN: scoring {} on {} as {:?}, tile {tile:?}",
        format_name(source),
        device.name(),
        vectors.score(),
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

    use common::types::{PointOffsetType, ScoredPointOffset};
    use parking_lot::Mutex;
    use quantization::turboquant::TQBits;
    use rand::prelude::*;
    use rand_distr::StandardNormal;
    use rstest::rstest;

    use super::rows::RowFormat;
    use super::test_util::{test_device, unlimited};
    use super::{GpuScorer, new_gpu_matrix_scorer};
    use crate::data_types::vectors::{VectorElementType, VectorRef};
    use crate::index::hnsw_index::pipnn::prune_backend::{
        PruneBackend as _, PruneBatch, heuristic_links,
    };
    use crate::index::hnsw_index::pipnn::vectors::IndexBuildVectors;
    use crate::index::hnsw_index::pipnn::vectors::test_fixture::{
        COPIES, DIM, Fixture, POINTS, binary, scalar, turbo,
    };
    use crate::types::{
        BinaryQuantizationEncoding, Distance, QuantizationConfig, TurboQuantBitSize,
    };
    use crate::vector_storage::matrix_scorer::{MatrixCols, MatrixJob, MatrixScorer};
    use crate::vector_storage::turbo::appendable_turbo_vector_storage::open_appendable_turbo_vector_storage;
    use crate::vector_storage::{VectorStorage as _, VectorStorageEnum};

    /// Each job's rows of (column position, score), best first.
    fn picks(scorer: &MatrixScorer<'_>, jobs: &[MatrixJob<'_>]) -> Vec<Vec<Vec<(u32, f32)>>> {
        picks_of_phase(scorer, jobs, 10)
    }

    /// [`picks`] of a phase of `k`.
    fn picks_of_phase(
        scorer: &MatrixScorer<'_>,
        jobs: &[MatrixJob<'_>],
        k: usize,
    ) -> Vec<Vec<Vec<(u32, f32)>>> {
        let picks = Mutex::new(vec![Vec::new(); jobs.len()]);
        scorer
            .phase(k)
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
        assert_picks_of_the_cpu(fixture.source());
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
        assert_picks_of_the_cpu(fixture.source());
    }

    /// TurboQuant is uploaded as the rows its matrix scorer multiplies, bits or signed bytes,
    /// with the values of each vector, and the kernels make the score of them as the CPU
    /// does: the same picks with the same scores, ties included, for every width and
    /// distance, TQ+ corrections included.
    #[rstest]
    fn turbo_rows_match_the_cpu(
        #[values(
            TurboQuantBitSize::Bits1,
            TurboQuantBitSize::Bits1_5,
            TurboQuantBitSize::Bits2,
            TurboQuantBitSize::Bits4,
            TurboQuantBitSize::Bits8
        )]
        bits: TurboQuantBitSize,
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
    ) {
        let fixture = Fixture::new(&turbo(bits), distance, false);
        let format = RowFormat::of(fixture.source()).unwrap();
        let expected = match bits {
            TurboQuantBitSize::Bits1 | TurboQuantBitSize::Bits1_5 => {
                matches!(format, RowFormat::Bits { .. })
            }
            TurboQuantBitSize::Bits2 | TurboQuantBitSize::Bits4 | TurboQuantBitSize::Bits8 => {
                matches!(format, RowFormat::Bytes { .. })
            }
        };
        assert!(expected, "uploaded as {format:?}");
        assert_picks_of_the_cpu(fixture.source());
    }

    /// A storage of TurboQuant vectors is uploaded as its codes too, signed bytes scored as
    /// the CPU scores them. But for 16 bits, whose values no row of bytes holds: half floats.
    #[rstest]
    fn turbo_storages_match_the_cpu(
        #[values(TQBits::Bits4, TQBits::Bits8, TQBits::Bits16)] bits: TQBits,
        #[values(Distance::Dot, Distance::Cosine, Distance::Euclid)] distance: Distance,
    ) {
        let _scope = common::ambient::test_guard();
        let dir = tempfile::tempdir().unwrap();
        let mut storage = VectorStorageEnum::DenseTurboAppendableMemmap(Box::new(
            open_appendable_turbo_vector_storage(dir.path(), DIM, distance, bits, true).unwrap(),
        ));
        let mut rng = StdRng::seed_from_u64(7);
        let vectors: Vec<Vec<f32>> = (0..POINTS - COPIES)
            .map(|_| (0..DIM).map(|_| rng.sample(StandardNormal)).collect())
            .collect();
        // Copies of the first vectors last: ties
        let copies = vectors[..COPIES].to_vec();
        for (id, vector) in vectors.into_iter().chain(copies).enumerate() {
            let vector = distance.preprocess_vector::<VectorElementType>(vector);
            storage
                .insert_vector(id as PointOffsetType, VectorRef::from(&vector))
                .unwrap();
        }
        let source = IndexBuildVectors::Original(&storage);
        let format = RowFormat::of(source).unwrap();
        match bits {
            TQBits::Bits4 | TQBits::Bits8 => {
                assert!(matches!(format, RowFormat::Bytes { .. }), "{format:?}");
                assert_picks_of_the_cpu(source);
            }
            TQBits::Bits16 => assert!(matches!(format, RowFormat::Halves { .. }), "{format:?}"),
            TQBits::Bits1 | TQBits::Bits1_5 | TQBits::Bits2 => unreachable!(),
        }
    }

    /// The GPU prune of quantized vectors links what the heuristic links with the pair scores
    /// of their CPU scorer: the prune kernel makes the scores of scalar codes and of every
    /// kind of TurboQuant rows, values and angular table included, as the CPU does.
    #[rstest]
    #[case::scalar(scalar(), Distance::Dot)]
    #[case::scalar_euclid(scalar(), Distance::Euclid)]
    #[case::binary(binary(BinaryQuantizationEncoding::OneBit), Distance::Dot)]
    #[case::turbo_signs(turbo(TurboQuantBitSize::Bits1), Distance::Cosine)]
    #[case::turbo_angular(turbo(TurboQuantBitSize::Bits1_5), Distance::Euclid)]
    #[case::turbo_corrected(turbo(TurboQuantBitSize::Bits2), Distance::Euclid)]
    #[case::turbo_corrected_dot(turbo(TurboQuantBitSize::Bits4), Distance::Dot)]
    #[case::turbo_sum(turbo(TurboQuantBitSize::Bits8), Distance::Euclid)]
    fn prune_of_quantized_vectors_matches_the_cpu(
        #[case] config: QuantizationConfig,
        #[case] distance: Distance,
    ) {
        const MAX_CANDIDATES: usize = 40;
        const LEVEL_M: usize = 8;

        let fixture = Fixture::new(&config, distance, false);
        let source = fixture.source();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();
        let cpu = source.matrix_scorer().unwrap();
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
            scorer: _,
            prune,
            stats,
        }) = gpu
        else {
            panic!("the codes have a GPU scorer");
        };

        // Every pair's score on the CPU, and each point's candidates of them: its best
        let all: Vec<PointOffsetType> = (0..POINTS as PointOffsetType).collect();
        let job = MatrixJob {
            rows: &all,
            cols: MatrixCols::Rows,
            k: POINTS,
        };
        let rows = pool
            .install(|| picks_of_phase(&cpu, &[job], POINTS))
            .remove(0);
        let mut scores = vec![vec![f32::NAN; POINTS]; POINTS];
        let mut lists = Vec::with_capacity(POINTS);
        for (point, row) in rows.iter().enumerate() {
            for &(col, score) in row {
                scores[point][col as usize] = score;
            }
            let list: Vec<ScoredPointOffset> = row
                .iter()
                .filter(|&&(col, _)| col as usize != point)
                .take(MAX_CANDIDATES)
                .map(|&(idx, score)| ScoredPointOffset { idx, score })
                .collect();
            assert_eq!(list.len(), MAX_CANDIDATES);
            lists.push(list);
        }

        let mut pruner = prune.level(POINTS, MAX_CANDIDATES, LEVEL_M).unwrap();
        let mut dropped = false;
        for chunk in lists.chunks(pruner.batch_points().min(70)) {
            let batch = PruneBatch::from_lists(chunk.to_vec(), LEVEL_M);
            let expected = heuristic_links(&batch, |a, b| scores[a as usize][b as usize]);
            assert_eq!(pruner.prune(&batch).unwrap(), expected);
            for (i, links) in expected.iter().enumerate() {
                dropped |= !batch.candidates(i).0.starts_with(links);
            }
        }
        assert!(dropped, "no point dropped a candidate");
        assert!(!stats.failed.load(Ordering::Relaxed));
    }

    /// The GPU scorer of the vectors picks what their CPU scorer picks, with the same scores.
    fn assert_picks_of_the_cpu(source: IndexBuildVectors<'_>) {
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
