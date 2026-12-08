//! How a call of the GPU phase packs its jobs into launches.

use std::ops::Range;

use super::capacity::LaunchCapacity;
use super::launch::LaunchJob;
use crate::vector_storage::matrix_scorer::{MatrixCols, MatrixJob};

/// Rows of one job that one launch scores.
#[derive(Clone, Debug)]
pub(super) struct Part {
    /// Position of the job in the call.
    pub job: usize,
    /// Rows of the job.
    pub rows: Range<usize>,
    /// Where they start in the picks of the launch.
    pub first_row: usize,
}

/// The jobs of a call, packed into launches in order.
///
/// A launch takes jobs while they fit its capacity. An `Other` job larger than a launch is cut
/// by rows into parts of the most rows that fit alone, packed as whole jobs are: its last,
/// smaller part can share a launch with the jobs after it. A `Rows` job is never cut: each of
/// its rows scores against all of them.
#[derive(Debug)]
pub(super) struct Plan<'j> {
    /// Jobs without rows: nothing to score.
    empty: Vec<usize>,
    /// Jobs too large for a launch: a `Rows` job that doesn't fit alone, or an `Other` job of
    /// which not even one row does.
    cpu: Vec<usize>,
    /// Jobs cut into parts.
    cut: Vec<usize>,
    /// What the launches score, launch after launch.
    units: Vec<LaunchJob<'j>>,
    /// The part of a job each of `units` is.
    parts: Vec<Part>,
    /// The range of `units` and `parts` of each launch.
    launches: Vec<Range<usize>>,
}

impl<'j> Plan<'j> {
    /// Packs `jobs` into launches of `capacity`, of at most `max_launch_rows` rows, except that
    /// a `Rows` job above it gets a launch of its own.
    #[must_use]
    pub fn new(jobs: &[MatrixJob<'j>], capacity: &LaunchCapacity, max_launch_rows: usize) -> Self {
        let mut plan = Self {
            empty: Vec::new(),
            cpu: Vec::new(),
            cut: Vec::new(),
            units: Vec::with_capacity(jobs.len()),
            parts: Vec::with_capacity(jobs.len()),
            launches: Vec::new(),
        };
        for (job, &MatrixJob { rows, cols, k: _ }) in jobs.iter().enumerate() {
            if rows.is_empty() {
                plan.empty.push(job);
                continue;
            }
            let alone = capacity.fits(&[LaunchJob { rows, cols }]);
            let part_rows = match cols {
                MatrixCols::Rows if alone => rows.len(),
                MatrixCols::Rows => 0,
                MatrixCols::Other(_) if alone && rows.len() <= max_launch_rows => rows.len(),
                MatrixCols::Other(other) => {
                    capacity.max_other_rows(other.len()).min(max_launch_rows)
                }
            };
            if part_rows == 0 {
                plan.cpu.push(job);
                continue;
            }
            if part_rows < rows.len() {
                plan.cut.push(job);
            }
            for start in (0..rows.len()).step_by(part_rows) {
                let part = start..rows.len().min(start + part_rows);
                plan.units.push(LaunchJob {
                    rows: &rows[part.clone()],
                    cols,
                });
                plan.parts.push(Part {
                    job,
                    rows: part,
                    first_row: 0,
                });
            }
        }

        let fits = |units: &[LaunchJob<'_>]| {
            let rows: usize = units.iter().map(|unit| unit.rows.len()).sum();
            rows <= max_launch_rows && capacity.fits(units)
        };
        let mut start = 0;
        while start < plan.units.len() {
            let end = start + longest_fitting(&plan.units[start..], fits);
            let mut first_row = 0;
            for part in &mut plan.parts[start..end] {
                part.first_row = first_row;
                first_row += part.rows.len();
            }
            plan.launches.push(start..end);
            start = end;
        }
        plan
    }

    pub fn empty(&self) -> &[usize] {
        &self.empty
    }

    pub fn cpu(&self) -> &[usize] {
        &self.cpu
    }

    pub fn cut(&self) -> &[usize] {
        &self.cut
    }

    pub fn launches(&self) -> usize {
        self.launches.len()
    }

    /// What launch `launch` scores.
    pub fn launch_jobs(&self, launch: usize) -> &[LaunchJob<'j>] {
        &self.units[self.launches[launch].clone()]
    }

    /// The parts of jobs of launch `launch`, as in [`Self::launch_jobs`].
    pub fn launch_parts(&self, launch: usize) -> &[Part] {
        &self.parts[self.launches[launch].clone()]
    }

    /// The jobs with a part in launch `launch` or after, each once.
    #[must_use]
    pub fn jobs_from(&self, launch: usize) -> Vec<usize> {
        let Some(launch) = self.launches.get(launch) else {
            return Vec::new();
        };
        let mut jobs: Vec<usize> = self.parts[launch.start..]
            .iter()
            .map(|part| part.job)
            .collect();
        // The parts of a job are consecutive
        jobs.dedup();
        jobs
    }
}

/// The length of the longest prefix of `units` that `fits`, at least 1: by doubling, then by
/// bisection, so that a launch of `n` units takes `O(n log n)` to find where adding one unit at
/// a time would take `O(n²)`. `fits` must hold for every prefix of one that fits.
fn longest_fitting(units: &[LaunchJob<'_>], fits: impl Fn(&[LaunchJob<'_>]) -> bool) -> usize {
    let mut fitting = 1;
    // The longest is in `fitting..above`
    let mut above = loop {
        if fitting == units.len() {
            return fitting;
        }
        let longer = units.len().min(2 * fitting);
        if !fits(&units[..longer]) {
            break longer;
        }
        fitting = longer;
    };
    while above - fitting > 1 {
        let middle = fitting + (above - fitting) / 2;
        if fits(&units[..middle]) {
            fitting = middle;
        } else {
            above = middle;
        }
    }
    fitting
}
