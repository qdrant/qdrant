//! The GPU scorer of a build, as a [`DynMatrix`] for `MatrixScorer::from_dyn`.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::types::PointOffsetType;
use parking_lot::Mutex;

use super::kernels::{Kernels, MAX_GPU_K, Tile};
#[cfg(test)]
use super::launch::LaunchPicks;
use super::phase::GpuPhase;
use super::stats::GpuStats;
use super::vectors::GpuBuildVectors;
use crate::common::operation_error::{OperationError, OperationResult};
use crate::vector_storage::matrix_scorer::{
    DynMatrix, DynPhase, MatrixCols, MatrixScorer, MatrixTopK,
};

/// Scores the phases of a build on the GPU, and leaves the rest to the CPU scorer of the same
/// vectors: [`DynMatrix::top_k`], phases with a `k` the kernels don't keep (0 or above
/// [`MAX_GPU_K`]), and every call after a GPU error.
///
/// Not a `MatrixOperands`: their blanket `DynMatrix` would be this one's.
pub(crate) struct GpuMatrix<'a> {
    vectors: Arc<GpuBuildVectors>,
    tile: Tile,
    cpu: Box<dyn DynMatrix + 'a>,
    /// The kernels of each phase `k` so far, compiled by the first launch of a phase of that
    /// `k`.
    kernels: Mutex<HashMap<usize, Arc<Kernels>>>,
    /// With [`GpuStats::failed`], the flag that sends every call after a GPU error to the CPU.
    stats: Arc<GpuStats>,
    /// Most rows a launch packs: no limit but the launch capacity, or fewer in tests, see
    /// [`Self::set_max_launch_rows`].
    max_launch_rows: AtomicUsize,
    /// Tests only: see [`Self::fail_after_launches`].
    #[cfg(test)]
    fail_after_launches: AtomicUsize,
    /// Tests only: see [`Self::break_pick_of_launch`].
    #[cfg(test)]
    bad_pick_launch: AtomicUsize,
}

impl<'a> GpuMatrix<'a> {
    /// The GPU scorer of `vectors`, with `cpu` the CPU scorer of the same vectors.
    pub fn new(vectors: Arc<GpuBuildVectors>, tile: Tile, cpu: MatrixScorer<'a>) -> Self {
        Self {
            vectors,
            tile,
            cpu: cpu.into_dyn(),
            kernels: Mutex::new(HashMap::new()),
            stats: Arc::new(GpuStats::default()),
            max_launch_rows: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            fail_after_launches: AtomicUsize::new(usize::MAX),
            #[cfg(test)]
            bad_pick_launch: AtomicUsize::new(usize::MAX),
        }
    }

    pub fn stats(&self) -> Arc<GpuStats> {
        self.stats.clone()
    }

    /// Whether a GPU error has sent every call since to the CPU.
    pub fn failed(&self) -> bool {
        self.stats.failed.load(Ordering::Relaxed)
    }

    /// Tests only: caps the rows a launch packs and cuts `Other` jobs to it. `Rows` jobs above
    /// the cap still run on the GPU, alone in their launch.
    #[cfg(test)]
    pub fn set_max_launch_rows(&self, rows: usize) {
        self.max_launch_rows.store(rows, Ordering::Relaxed);
    }

    /// Tests only: every launch after the first `launches` fails as a GPU error would.
    #[cfg(test)]
    pub fn fail_after_launches(&self, launches: usize) {
        self.fail_after_launches.store(launches, Ordering::Relaxed);
    }

    /// Tests only: the `launch`th launch (from 1) picks a column no job has, as a misbehaving
    /// driver might.
    #[cfg(test)]
    pub fn break_pick_of_launch(&self, launch: usize) {
        self.bad_pick_launch.store(launch, Ordering::Relaxed);
    }

    pub(super) fn max_launch_rows(&self) -> usize {
        self.max_launch_rows.load(Ordering::Relaxed)
    }

    /// Tests only: the error a test injects in place of the next launch, see
    /// [`Self::fail_after_launches`].
    #[cfg(test)]
    pub(super) fn injected_failure(&self) -> OperationResult<()> {
        let launches = self.stats.launches.load(Ordering::Relaxed);
        if launches >= self.fail_after_launches.load(Ordering::Relaxed) {
            return Err(OperationError::service_error(format!(
                "GPU PiPNN: a test fails the launch after {launches}",
            )));
        }
        Ok(())
    }

    /// Tests only: `picks` of the launch just run, broken if a test asked for it, see
    /// [`Self::break_pick_of_launch`].
    #[cfg(test)]
    pub(super) fn injected_bad_pick(&self, mut picks: LaunchPicks) -> LaunchPicks {
        let launches = self.stats.launches.load(Ordering::Relaxed);
        if launches == self.bad_pick_launch.load(Ordering::Relaxed) {
            picks.break_first_pick();
        }
        picks
    }

    pub(super) fn vectors(&self) -> &Arc<GpuBuildVectors> {
        &self.vectors
    }

    pub(super) fn tile(&self) -> Tile {
        self.tile
    }

    pub(super) fn cpu(&self) -> &(dyn DynMatrix + 'a) {
        &*self.cpu
    }

    pub(super) fn stats_ref(&self) -> &GpuStats {
        &self.stats
    }

    /// Sends every call from now on to the CPU, the GPU prune's too, after `error`. See
    /// [`GpuStats::fail`].
    pub(super) fn fail(&self, error: &OperationError) {
        self.stats.fail(error);
    }

    /// The kernels of a phase `k`, compiled on first use. Called by a phase's first launch, so
    /// that a phase that never launches compiles nothing. A compile error is a GPU error for
    /// the caller to [`Self::fail`] on. Doesn't touch rayon: called under the launcher lock.
    pub(super) fn kernels(&self, k: usize) -> OperationResult<Arc<Kernels>> {
        match self.kernels.lock().entry(k) {
            Entry::Occupied(entry) => Ok(entry.get().clone()),
            Entry::Vacant(entry) => {
                let kernels = Kernels::new(&self.vectors, self.tile, k)?;
                Ok(entry.insert(Arc::new(kernels)).clone())
            }
        }
    }

    /// Tests only: how many phase `k`s have compiled their kernels.
    #[cfg(test)]
    pub(super) fn compiled_kernels(&self) -> usize {
        self.kernels.lock().len()
    }
}

impl DynMatrix for GpuMatrix<'_> {
    fn top_k(
        &self,
        rows: &[PointOffsetType],
        cols: MatrixCols<'_>,
        out: &mut MatrixTopK,
    ) -> OperationResult<()> {
        self.cpu.top_k(rows, cols, out)
    }

    /// A GPU phase, which compiles its kernels at its first launch, or the CPU phase for a `k`
    /// the kernels don't keep and after a GPU error.
    fn phase<'s>(&'s self, k: usize) -> Box<dyn DynPhase + 's> {
        if k == 0 || k > MAX_GPU_K || self.failed() {
            self.stats.cpu_phases.fetch_add(1, Ordering::Relaxed);
            return self.cpu.phase(k);
        }
        Box::new(GpuPhase::new(self, k))
    }
}
