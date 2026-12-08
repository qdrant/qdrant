//! The final prune of a build on the GPU, as PiPNN's [`PruneBackend`].
//!
//! Prunes against the vectors the GPU scorer uploaded, with its score form, so that on a level
//! whose leaf k-NN ran on the GPU the pair scores share the scale of the reservoir scores. A
//! level gets its own launcher, whose buffers live until the level's prune ends: PiPNN prunes a
//! level after its leaf k-NN is done, so they never coexist with a matrix phase's. One thread
//! prunes a level, so there's no launcher lock. The picks of a batch become links on rayon.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use common::types::PointOffsetType;
use parking_lot::Mutex;

use super::prune_kernels::{PruneKernels, prune_fits_device, prune_slots};
use super::prune_launch::{PruneCapacity, PruneLauncher};
use super::stats::{GpuStats, add_nanos_since};
use super::vectors::GpuBuildVectors;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::index::hnsw_index::pipnn::prune_backend::{LevelPruner, PruneBackend, PruneBatch};

/// The final prune on the GPU, over the vectors and the counters of the build's GPU scorer.
/// Declines a level past the kernel's or the device's limits, without room for one point, or
/// after any GPU error, the scorer's included; a GPU error of its own fails the scorer too.
pub(crate) struct GpuPrune {
    vectors: Arc<GpuBuildVectors>,
    /// Shared with the GPU scorer: [`GpuStats::failed`] sends both to the CPU.
    stats: Arc<GpuStats>,
    /// The kernels of each slot count so far, compiled by the first level that needs them.
    kernels: Mutex<HashMap<usize, Arc<PruneKernels>>>,
    /// Tests only: see [`Self::set_max_batch_points`].
    #[cfg(test)]
    max_batch_points: AtomicUsize,
    /// Tests only: see [`Self::fail_after_batches`].
    #[cfg(test)]
    fail_after_batches: AtomicUsize,
}

impl GpuPrune {
    pub fn new(vectors: Arc<GpuBuildVectors>, stats: Arc<GpuStats>) -> Self {
        Self {
            vectors,
            stats,
            kernels: Mutex::new(HashMap::new()),
            #[cfg(test)]
            max_batch_points: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            fail_after_batches: AtomicUsize::new(usize::MAX),
        }
    }

    /// Tests only: caps the points of a batch.
    #[cfg(test)]
    pub fn set_max_batch_points(&self, points: usize) {
        self.max_batch_points.store(points, Ordering::Relaxed);
    }

    /// Tests only: every batch after the first `batches` fails as a GPU error would.
    #[cfg(test)]
    pub fn fail_after_batches(&self, batches: usize) {
        self.fail_after_batches.store(batches, Ordering::Relaxed);
    }

    /// Tests only: the error a test injects in place of the next batch, see
    /// [`Self::fail_after_batches`].
    #[cfg(test)]
    fn injected_failure(&self) -> OperationResult<()> {
        let batches = self.stats.prune_batches.load(Ordering::Relaxed);
        if batches >= self.fail_after_batches.load(Ordering::Relaxed) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: a test fails the prune batch after {batches}",
            )));
        }
        Ok(())
    }

    /// The pruner of a level, or why the CPU prunes it: `Ok(None)` for a level the GPU doesn't
    /// take, `Err` for a GPU error.
    fn pruner(
        &self,
        points: usize,
        max_candidates: usize,
        level_m: usize,
    ) -> OperationResult<Option<GpuLevelPruner<'_>>> {
        if self.stats.failed.load(Ordering::Relaxed) {
            log::debug!("GPU PiPNN: the CPU prunes a level, after a GPU error");
            return Ok(None);
        }
        if level_m == 0 || points == 0 {
            log::debug!("GPU PiPNN: the CPU prunes a level of {points} points of {level_m} links");
            return Ok(None);
        }
        let Some(slots) = prune_slots(max_candidates) else {
            log::debug!(
                "GPU PiPNN: the CPU prunes a level of {max_candidates} candidates per point, \
                 past the prune kernel's",
            );
            return Ok(None);
        };
        if !prune_fits_device(self.vectors.device(), slots) {
            log::debug!(
                "GPU PiPNN: the CPU prunes a level of {slots} candidate slots, past the limits \
                 of the device",
            );
            return Ok(None);
        }
        let max_points = PruneCapacity::of(&self.vectors, max_candidates, level_m).max_points();
        if max_points == 0 {
            log::debug!(
                "GPU PiPNN: the CPU prunes a level of {max_candidates} candidates per point, no \
                 room for one point",
            );
            return Ok(None);
        }
        let batch_points = max_points.min(points);
        #[cfg(test)]
        let batch_points = batch_points.min(self.max_batch_points.load(Ordering::Relaxed));
        let kernels = self.kernels(slots)?;
        let launcher = PruneLauncher::new(
            self.vectors.clone(),
            kernels,
            batch_points,
            max_candidates,
            level_m,
        )?;
        log::debug!(
            "GPU PiPNN: pruning {points} points of {max_candidates} candidates in batches of \
             {batch_points}",
        );
        Ok(Some(GpuLevelPruner {
            backend: self,
            launcher: Some(launcher),
            batch_points,
        }))
    }

    /// The kernels of `slots` slots, compiled on first use. The lock is held only here.
    fn kernels(&self, slots: usize) -> OperationResult<Arc<PruneKernels>> {
        match self.kernels.lock().entry(slots) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                let kernels = PruneKernels::new(&self.vectors, slots)?;
                Ok(entry.insert(Arc::new(kernels)).clone())
            }
        }
    }
}

impl PruneBackend for GpuPrune {
    fn level(
        &self,
        points: usize,
        max_candidates: usize,
        level_m: usize,
    ) -> Option<Box<dyn LevelPruner + '_>> {
        let timer = Instant::now();
        let pruner = self
            .pruner(points, max_candidates, level_m)
            .unwrap_or_else(|error| {
                self.stats.fail(&error);
                None
            });
        add_nanos_since(&self.stats.prune_nanos, timer);
        match pruner {
            Some(pruner) => Some(Box::new(pruner)),
            None => {
                self.stats.cpu_prunes.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }
}

/// The GPU prune of one level, batch after batch on its own launcher.
struct GpuLevelPruner<'p> {
    /// For the counters, the failure flag, and the test knobs.
    backend: &'p GpuPrune,
    /// `None` only while the level's end releases it, see the `Drop`.
    launcher: Option<PruneLauncher>,
    batch_points: usize,
}

impl Drop for GpuLevelPruner<'_> {
    /// Counts the release of the level's buffers in `prune_nanos`.
    fn drop(&mut self) {
        let timer = Instant::now();
        drop(self.launcher.take());
        add_nanos_since(&self.backend.stats.prune_nanos, timer);
    }
}

impl GpuLevelPruner<'_> {
    fn run(&mut self, batch: &PruneBatch) -> OperationResult<Vec<Vec<PointOffsetType>>> {
        #[cfg(test)]
        self.backend.injected_failure()?;
        let launcher = self.launcher.as_mut().ok_or_else(|| {
            OperationError::service_error("GPU PiPNN: the prune launcher is already released")
        })?;
        launcher.run(batch)?.links(batch)
    }
}

impl LevelPruner for GpuLevelPruner<'_> {
    fn batch_points(&self) -> usize {
        self.batch_points
    }

    fn prune(&mut self, batch: &PruneBatch) -> OperationResult<Vec<Vec<PointOffsetType>>> {
        let stats = &self.backend.stats;
        let timer = Instant::now();
        let links = self.run(batch);
        add_nanos_since(&stats.prune_nanos, timer);
        match &links {
            Ok(_) => {
                stats.prune_batches.fetch_add(1, Ordering::Relaxed);
                stats
                    .prune_points
                    .fetch_add(batch.points(), Ordering::Relaxed);
            }
            Err(error) => stats.fail(error),
        }
        links
    }
}

#[cfg(test)]
mod tests {
    use common::types::ScoredPointOffset;
    use rand::SeedableRng as _;
    use rand::rngs::StdRng;

    use super::*;
    use crate::index::hnsw_index::gpu::pipnn::prune_kernels::MAX_PRUNE_SLOTS;
    use crate::index::hnsw_index::gpu::pipnn::test_util::{
        CandidateScores, IntegerData, PRUNE_POINTS, PRUNE_ROWS, candidate_lists, dot, unlimited,
        vectors_from_rows,
    };
    use crate::index::hnsw_index::gpu::pipnn::vectors::{VALUE_BYTES, VramLimits};
    use crate::index::hnsw_index::pipnn::prune_backend::heuristic_links;
    use crate::index::hnsw_index::pipnn::vectors::{F32Metric, F32ScoreForm};

    const DIM: usize = 37;
    const MAX_CANDIDATES: usize = 64;
    const LEVEL_M: usize = 32;
    const FORM: F32ScoreForm = F32ScoreForm {
        metric: F32Metric::Euclid,
        offset: 0.0,
    };

    /// The rows and candidate lists of the kernel's tests, Euclid on −3..=3.
    struct Data {
        rows: Vec<Vec<f32>>,
        values: Vec<f32>,
        lists: Vec<Vec<ScoredPointOffset>>,
    }

    impl Data {
        fn new() -> Self {
            let mut rng = StdRng::seed_from_u64(42);
            let rows = IntegerData::MinusThreeToThree.prune_rows(DIM, &mut rng);
            let values: Vec<f32> = rows.iter().map(|row| FORM.vector_value(row)).collect();
            let lists = candidate_lists(
                &rows,
                &values,
                FORM,
                MAX_CANDIDATES,
                CandidateScores::Real,
                &mut rng,
            );
            Self {
                rows,
                values,
                lists,
            }
        }

        fn backend(&self, limits: VramLimits, stats: &Arc<GpuStats>) -> GpuPrune {
            let vectors = Arc::new(vectors_from_rows(&self.rows, FORM, limits));
            GpuPrune::new(vectors, stats.clone())
        }

        fn score(&self, a: PointOffsetType, b: PointOffsetType) -> f32 {
            let (a, b) = (a as usize, b as usize);
            FORM.score(
                dot(&self.rows[a], &self.rows[b]),
                self.values[a],
                self.values[b],
            )
        }
    }

    /// Too many candidates, no links, and no room for one point go to the CPU, without failing.
    #[test]
    fn declines_what_it_cannot_take() {
        let data = Data::new();
        let stats = Arc::new(GpuStats::default());
        let prune = data.backend(unlimited(), &stats);
        assert!(prune.level(PRUNE_POINTS, MAX_PRUNE_SLOTS + 1, 16).is_none());
        assert!(prune.level(PRUNE_POINTS, MAX_CANDIDATES, 0).is_none());
        let no_room = VramLimits {
            share_bytes: (PRUNE_ROWS * (GpuBuildVectors::row_bytes_of_dim(DIM) + VALUE_BYTES))
                as u64,
            ..unlimited()
        };
        let no_room = data.backend(no_room, &stats);
        assert!(
            no_room
                .level(PRUNE_POINTS, MAX_CANDIDATES, LEVEL_M)
                .is_none()
        );
        assert_eq!(stats.cpu_prunes.load(Ordering::Relaxed), 3);
        assert!(!stats.failed.load(Ordering::Relaxed));

        let pruner = prune
            .level(PRUNE_POINTS, MAX_CANDIDATES, LEVEL_M)
            .expect("the GPU takes the level");
        assert!((1..=PRUNE_POINTS).contains(&pruner.batch_points()));
    }

    /// A GPU error keeps the batches pruned before it and sends every later level to the CPU.
    #[test]
    fn a_gpu_error_fails_the_whole_backend() {
        let data = Data::new();
        let stats = Arc::new(GpuStats::default());
        let prune = data.backend(unlimited(), &stats);
        prune.set_max_batch_points(100);
        prune.fail_after_batches(1);
        let mut pruner = prune
            .level(PRUNE_POINTS, MAX_CANDIDATES, LEVEL_M)
            .expect("the GPU takes the level");
        assert_eq!(pruner.batch_points(), 100);
        let mut batches = data
            .lists
            .chunks(100)
            .map(|chunk| PruneBatch::from_lists(chunk.to_vec(), LEVEL_M));

        let first = batches.next().unwrap();
        assert_eq!(
            pruner.prune(&first).unwrap(),
            heuristic_links(&first, |a, b| data.score(a, b)),
        );
        assert!(pruner.prune(&batches.next().unwrap()).is_err());
        drop(pruner);
        assert!(stats.failed.load(Ordering::Relaxed));
        assert_eq!(stats.prune_batches.load(Ordering::Relaxed), 1);
        assert_eq!(stats.prune_points.load(Ordering::Relaxed), 100);
        assert!(prune.level(PRUNE_POINTS, MAX_CANDIDATES, LEVEL_M).is_none());
    }
}
