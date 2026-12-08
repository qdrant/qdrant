//! Counters of the GPU scorer and the GPU prune of a build.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::common::operation_error::OperationError;

/// Shared by the GPU scorer and the GPU prune of a build, and with the builder for logs and
/// tests.
#[derive(Default, Debug)]
pub(crate) struct GpuStats {
    /// Set by the first GPU error of the scorer or the prune: every call after it goes to the
    /// CPU.
    pub failed: AtomicBool,
    /// Launches run on the GPU.
    pub launches: AtomicUsize,
    /// Jobs scored on the CPU because the GPU failed. Not the jobs that never went to the GPU:
    /// the ones over the capacity of a launch are scored on the CPU without a count.
    pub fallback_jobs: AtomicUsize,
    /// Phases handed to the CPU: `k = 0`, `k > MAX_GPU_K`, or after the GPU failed.
    pub cpu_phases: AtomicUsize,
    /// Time inside `Launcher::run` and the per-call reservation, in nanoseconds.
    pub launch_nanos: AtomicU64,
    /// Time waiting for the launcher lock, in nanoseconds, summed over the waiting threads.
    pub lock_wait_nanos: AtomicU64,
    /// Batches pruned on the GPU.
    pub prune_batches: AtomicUsize,
    /// Points pruned on the GPU.
    pub prune_points: AtomicUsize,
    /// Levels the GPU prune declined: past the kernel's or the device's limits, no room for one
    /// point, `level_m` 0, zero points, a compile or launcher error of the level's own, or after a
    /// GPU error.
    pub cpu_prunes: AtomicUsize,
    /// Time inside `GpuLevelPruner::prune` in nanoseconds: the level setup (launcher allocation,
    /// kernel lookup or compile), the batches, and the release at the level's end.
    pub prune_nanos: AtomicU64,
}

impl GpuStats {
    /// Sends every call from now on to the CPU, after `error`. Warns on the first.
    pub fn fail(&self, error: &OperationError) {
        if self.failed.swap(true, Ordering::Relaxed) {
            log::debug!("GPU PiPNN: another error after the first: {error}");
        } else {
            log::warn!("GPU PiPNN failed, the rest of the build runs on the CPU: {error}");
        }
    }

    /// Logs the counters, once the scorer and the prune are done.
    pub fn log(&self) {
        let Self {
            failed,
            launches,
            fallback_jobs,
            cpu_phases,
            launch_nanos,
            lock_wait_nanos,
            prune_batches,
            prune_points,
            cpu_prunes,
            prune_nanos,
        } = self;
        log::debug!(
            "GPU PiPNN: {} launches, {:?} on the GPU, {:?} waiting for it; {} phases left to the \
             CPU, {} jobs retried on it after a GPU error; prune: {} points in {} batches in \
             {:?}, {} levels left to the CPU{}",
            launches.load(Ordering::Relaxed),
            Duration::from_nanos(launch_nanos.load(Ordering::Relaxed)),
            Duration::from_nanos(lock_wait_nanos.load(Ordering::Relaxed)),
            cpu_phases.load(Ordering::Relaxed),
            fallback_jobs.load(Ordering::Relaxed),
            prune_points.load(Ordering::Relaxed),
            prune_batches.load(Ordering::Relaxed),
            Duration::from_nanos(prune_nanos.load(Ordering::Relaxed)),
            cpu_prunes.load(Ordering::Relaxed),
            if failed.load(Ordering::Relaxed) {
                ", after a GPU error"
            } else {
                ""
            },
        );
    }
}

/// Adds the nanoseconds since `start` to `counter`.
pub(super) fn add_nanos_since(counter: &AtomicU64, start: Instant) {
    let nanos = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    counter.fetch_add(nanos, Ordering::Relaxed);
}
