//! What one launch may hold.

use super::kernels::{Binding, Tile};
use super::launch::LaunchJob;
use super::layout::{JobKind, JobShape, LaunchCounts};
use super::vectors::GpuBuildVectors;

/// What one launch may hold, computed without the GPU from (vectors, tile, k): every launch
/// buffer ≤ max_buffer_bytes, their sum ≤ working_budget_bytes, result rows ≤ vectors.count().
///
/// A launch's buffers, per row of its slab, its result, and its partial lists (see
/// `LaunchCounts::bytes`): the slab (`row_bytes`), its ids (4 B each) and values (16 B each),
/// `k` picks per result row (8 B) and its job (4 B), `k` partial picks per (row, column tile)
/// (8 B), 16 B per tile, 32 B per job, and the parameters. The sum counts the host-visible
/// twins of the uploaded and downloaded buffers too (`with_host_mirror`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct LaunchCapacity {
    row_bytes: usize,
    tile: Tile,
    k: usize,
    max_buffer_bytes: u64,
    budget: u64,
    /// Most result rows of a launch: the number of vectors (`vectors.count()`), where the jobs'
    /// rows could add up to more. It bounds the raw picks a call holds: at most 2 launches of
    /// `count × k × 8 B`. Consuming a launch also copies each of its jobs into a result of its
    /// own, up to one more launch of `count × (k × 8 + 4) B`, and a job cut across launches keeps
    /// its whole result, `rows × (k × 8 + 4) B`, until its last part comes in.
    max_rows: usize,
}

impl LaunchCapacity {
    #[must_use]
    pub fn new(vectors: &GpuBuildVectors, tile: Tile, k: usize) -> Self {
        Self {
            row_bytes: vectors.row_bytes(),
            tile,
            k,
            max_buffer_bytes: vectors.max_buffer_bytes(),
            budget: vectors.working_budget_bytes(),
            max_rows: vectors.count(),
        }
    }

    #[must_use]
    pub fn fits(&self, jobs: &[LaunchJob<'_>]) -> bool {
        self.fits_counts(&LaunchCounts::of_jobs(jobs, self.tile, self.k))
    }

    /// Most rows of an `Other` job against `cols` columns that fit alone (0 if none).
    #[must_use]
    pub fn max_other_rows(&self, cols: usize) -> usize {
        let fits = |rows| {
            let shape = JobShape {
                rows,
                cols,
                kind: JobKind::Other,
            };
            self.fits_counts(&LaunchCounts::of_job(shape, self.tile, self.k))
        };
        if !fits(1) {
            return 0;
        }
        // Every buffer grows with the rows, so the rows that fit are a prefix: the largest is
        // in `fitting..=above`.
        let (mut fitting, mut above) = (1, self.max_rows);
        while fitting < above {
            let middle = fitting + (above - fitting).div_ceil(2);
            if fits(middle) {
                fitting = middle;
            } else {
                above = middle - 1;
            }
        }
        fitting
    }

    /// VRAM one launch of a single `Rows` job of `rows` points needs (for `reserve_bytes`).
    #[must_use]
    pub fn rows_job_bytes(row_bytes: usize, tile: Tile, k: usize, rows: usize) -> u64 {
        let shape = JobShape {
            rows,
            cols: rows,
            kind: JobKind::Rows,
        };
        LaunchCounts::of_job(shape, tile, k).total_bytes(row_bytes, k)
    }

    pub(super) fn fits_counts(&self, counts: &LaunchCounts) -> bool {
        counts.result_rows <= self.max_rows
            && Binding::ALL.into_iter().all(|binding| {
                counts
                    .bytes(binding, self.row_bytes, self.k)
                    .is_none_or(|bytes| bytes <= self.max_buffer_bytes)
            })
            && counts.total_bytes(self.row_bytes, self.k) <= self.budget
    }
}
