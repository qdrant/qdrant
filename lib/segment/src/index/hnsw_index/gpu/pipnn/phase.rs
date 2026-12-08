//! A phase of a build on the GPU: the jobs of each call packed into launches, run one at a time
//! under a lock, each consumed while the next runs.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use common::ambient;
use common::reason::reason;
use parking_lot::Mutex;
use rayon::prelude::*;

use super::capacity::LaunchCapacity;
use super::launch::{LaunchJob, LaunchPicks, Launcher};
use super::layout::{BufferBytes, LaunchCounts};
use super::matrix::GpuMatrix;
use super::packing::Plan;
use super::stats::add_nanos_since;
use crate::common::operation_error::{OperationError, OperationResult, check_process_stopped};
use crate::vector_storage::matrix_scorer::{
    Consume, DynPhase, MatrixCols, MatrixJob, MatrixPicks, RawPicks, Scored,
};

/// The calls of one phase `k` on the GPU, see [`GpuMatrix`].
///
/// Calls come from several rayon threads at once, and a `consume` may make another call. They
/// share one launcher, which runs one launch at a time under its lock. The
/// holder waits for the GPU, compiles the kernels (first launch of a phase) and allocates the
/// call's reservation; none of that touches rayon and nothing waits for rayon under the lock, so
/// a rayon thread may block on it.
pub(crate) struct GpuPhase<'m> {
    matrix: &'m GpuMatrix<'m>,
    k: usize,
    capacity: LaunchCapacity,
    /// Created by the first launch, with the kernels of `k`, and dropped with the phase. So a
    /// phase that never launches compiles nothing, and the launch buffers of two phases don't
    /// coexist as long as the caller drops a phase before it creates the next, as PiPNN does:
    /// partitioning's phase before the leaf phase, and level after level. Stays in place after
    /// an error: dropping a context whose submission timed out can wait for it, as in GPU HNSW.
    launcher: Mutex<Option<Launcher>>,
    /// The CPU phase of the same `k`, for the jobs that don't fit a launch and after an error.
    /// Its buffers are allocated on first use.
    cpu: Box<dyn DynPhase + 'm>,
}

impl<'m> GpuPhase<'m> {
    /// `k` in `1..=MAX_GPU_K`.
    pub fn new(matrix: &'m GpuMatrix<'m>, k: usize) -> Self {
        Self {
            matrix,
            k,
            capacity: LaunchCapacity::new(matrix.vectors(), matrix.tile(), k),
            launcher: Mutex::new(None),
            cpu: matrix.cpu().phase(k),
        }
    }

    /// Runs launch `launch` of `call` and checks its picks. `Ok(None)` if the GPU has failed, in
    /// this launch or before: a pick outside its job's columns is such a failure. `Err` only
    /// when stopped.
    fn launch(
        &self,
        call: &Call<'_, '_>,
        launch: usize,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<LaunchPicks>> {
        // The call's first launch reserves the buffers of its largest, so that no launch of the
        // call reallocates them
        let reserve = match launch {
            0 => self.largest_launch(call.plan),
            _ => None,
        };
        let jobs = call.plan.launch_jobs(launch);
        let Some(picks) = self.run_locked(jobs, reserve.as_ref(), stopped)? else {
            return Ok(None);
        };
        // Outside the lock: a pick past its job's columns would panic PiPNN later
        match call.check_picks(launch, &picks) {
            Ok(()) => Ok(Some(picks)),
            Err(error) => {
                self.matrix.fail(&error);
                Ok(None)
            }
        }
    }

    /// The buffers of the largest launch of `plan`, binding by binding; `None` without launches.
    fn largest_launch(&self, plan: &Plan<'_>) -> Option<BufferBytes> {
        let (tile, row_bytes) = (self.matrix.tile(), self.matrix.vectors().row_bytes());
        (0..plan.launches())
            .map(|launch| {
                let counts = LaunchCounts::of_jobs(plan.launch_jobs(launch), tile, self.k);
                BufferBytes::of_counts(&counts, row_bytes, self.k)
            })
            .reduce(BufferBytes::max)
    }

    /// Runs one launch under the lock, after growing the launch buffers to `reserve`, if given.
    /// `Ok(None)` if the GPU has failed, in this launch or before. The first launch compiles the
    /// phase's kernels, if no phase of its `k` has: a compile error is a GPU error, and so is a
    /// failed reservation. Checks `stopped` once it holds the lock, so that a stopped build
    /// doesn't run a launch for each call that waited for it.
    fn run_locked(
        &self,
        jobs: &[LaunchJob<'_>],
        reserve: Option<&BufferBytes>,
        stopped: &AtomicBool,
    ) -> OperationResult<Option<LaunchPicks>> {
        let stats = self.matrix.stats_ref();
        let waiting = Instant::now();
        let mut launcher = self.launcher.lock();
        add_nanos_since(&stats.lock_wait_nanos, waiting);
        check_process_stopped(stopped)?;
        if self.matrix.failed() {
            return Ok(None);
        }
        if launcher.is_none() {
            let new = self
                .matrix
                .kernels(self.k)
                .and_then(|kernels| Launcher::new(self.matrix.vectors().clone(), kernels));
            match new {
                Ok(new) => *launcher = Some(new),
                Err(error) => {
                    self.matrix.fail(&error);
                    return Ok(None);
                }
            }
        }
        let Some(launcher) = launcher.as_mut() else {
            return Ok(None);
        };
        let running = Instant::now();
        let reserved = match reserve {
            Some(bytes) => launcher.reserve(bytes),
            None => Ok(()),
        };
        #[cfg(test)]
        let picks = reserved
            .and_then(|()| self.matrix.injected_failure())
            .and_then(|()| launcher.run(jobs));
        #[cfg(not(test))]
        let picks = reserved.and_then(|()| launcher.run(jobs));
        add_nanos_since(&stats.launch_nanos, running);
        match picks {
            Ok(picks) => {
                let launch = stats.launches.fetch_add(1, Ordering::Relaxed) + 1;
                // By this launch's own number, which a launch of another call can't change
                #[cfg(test)]
                let picks = self.matrix.injected_bad_pick(launch, picks);
                #[cfg(not(test))]
                let _ = launch;
                Ok(Some(picks))
            }
            Err(error) => {
                self.matrix.fail(&error);
                Ok(None)
            }
        }
    }

    /// Scores `cpu_jobs` of `jobs` on the CPU phase, with the positions in `jobs` as theirs.
    fn run_on_cpu(
        &self,
        jobs: &[MatrixJob<'_>],
        cpu_jobs: &[usize],
        stopped: &AtomicBool,
        scored: Scored<'_>,
        consume: Consume<'_>,
    ) -> OperationResult<()> {
        if cpu_jobs.is_empty() {
            return Ok(());
        }
        let subset: Vec<MatrixJob<'_>> = cpu_jobs.iter().map(|&job| jobs[job]).collect();
        self.cpu.for_each_top_k(
            &subset,
            stopped,
            &|position, rows| scored(cpu_jobs[position], rows),
            &|position, picks| consume(cpu_jobs[position], picks),
        )
    }
}

impl DynPhase for GpuPhase<'_> {
    /// Packs the jobs into launches ([`Plan`]) and runs them in order, consuming launch `i`
    /// on the pool while launch `i + 1` runs. A call holds the raw picks of at most 2 launches,
    /// see [`LaunchCapacity`] for the rest of its host memory. Its
    /// first launch grows the launch buffers to its largest, so that the others don't reallocate.
    ///
    /// After a GPU error, a pick outside its job's columns included, the jobs not consumed yet
    /// go to the CPU phase, and so do the jobs no launch fits. A job's rows are reported as
    /// `scored` once, right before it's consumed, so a job cut into launches and then scored
    /// again on the CPU is reported once.
    fn for_each_top_k(
        &self,
        jobs: &[MatrixJob<'_>],
        stopped: &AtomicBool,
        scored: Scored<'_>,
        consume: Consume<'_>,
    ) -> OperationResult<()> {
        let plan = Plan::new(jobs, &self.capacity, self.matrix.max_launch_rows());
        for &job in plan.empty() {
            check_process_stopped(stopped)?;
            let _scope = ambient::unmeasured_guard(reason("Internal operation"));
            consume(job, &MatrixPicks::new(jobs[job].k, 0))?;
        }

        let call = Call::new(jobs, &plan, scored, consume);
        let mut pending: Option<(usize, LaunchPicks)> = None;
        // The first launch that didn't run on the GPU
        let mut gpu_until = plan.launches();
        for launch in 0..plan.launches() {
            check_process_stopped(stopped)?;
            let previous = pending.take();
            // This thread runs the launch while the consumers of the previous one are offered
            // to the pool: `join` runs its first closure here and lets other threads steal the
            // second. It waits for the second by stealing work, so a `consume` that makes
            // another call and waits for its launches can't deadlock: the lock's holder only
            // works on the GPU side (compile, allocate, run, download), never on rayon
            let (picks, consumed) = rayon::join(
                || self.launch(&call, launch, stopped),
                || {
                    previous.map_or(Ok(()), |(previous, picks)| {
                        call.consume_launch(previous, &picks)
                    })
                },
            );
            consumed?;
            match picks? {
                Some(picks) => pending = Some((launch, picks)),
                None => {
                    gpu_until = launch;
                    break;
                }
            }
        }
        if let Some((launch, picks)) = pending.take() {
            call.consume_launch(launch, &picks)?;
        }
        // The parts of cut jobs that won't be completed
        drop(call);

        let failed = plan.jobs_from(gpu_until);
        if !failed.is_empty() {
            let stats = self.matrix.stats_ref();
            stats
                .fallback_jobs
                .fetch_add(failed.len(), Ordering::Relaxed);
        }
        let cpu_jobs: Vec<usize> = plan.cpu().iter().copied().chain(failed).collect();
        self.run_on_cpu(jobs, &cpu_jobs, stopped, scored, consume)
    }
}

/// The consumers of one call's launches.
struct Call<'c, 'j> {
    jobs: &'c [MatrixJob<'j>],
    plan: &'c Plan<'j>,
    /// The result of each job cut into parts while its parts come in, `None` for the others.
    /// Boxed: most jobs aren't cut.
    cut: Vec<Option<Box<CutJob>>>,
    scored: Scored<'c>,
    consume: Consume<'c>,
}

impl<'c, 'j> Call<'c, 'j> {
    fn new(
        jobs: &'c [MatrixJob<'j>],
        plan: &'c Plan<'j>,
        scored: Scored<'c>,
        consume: Consume<'c>,
    ) -> Self {
        let mut cut: Vec<Option<Box<CutJob>>> = jobs.iter().map(|_| None).collect();
        for &job in plan.cut() {
            cut[job] = Some(Box::new(CutJob::new(jobs[job].rows.len())));
        }
        Self {
            jobs,
            plan,
            cut,
            scored,
            consume,
        }
    }

    /// Checks that every pick of `launch` is a position among its job's columns, so that a
    /// driver that writes another column is a GPU error, not a panic later in PiPNN.
    fn check_picks(&self, launch: usize, picks: &LaunchPicks) -> OperationResult<()> {
        for part in self.plan.launch_parts(launch) {
            let MatrixJob { rows, cols, k } = self.jobs[part.job];
            let cols = match cols {
                MatrixCols::Rows => rows.len(),
                MatrixCols::Other(cols) => cols.len(),
            };
            if !picks.cols_below(part.first_row, part.rows.len(), k, cols)? {
                return Err(OperationError::service_error(format!(
                    "GPU PiPNN: a pick of a job of {cols} columns is outside them",
                )));
            }
        }
        Ok(())
    }

    /// Consumes the jobs `launch` completes, in parallel on the pool, from its `picks`: a whole
    /// job right away, a cut job's part into the job's result, which the part completing it
    /// consumes.
    fn consume_launch(&self, launch: usize, picks: &LaunchPicks) -> OperationResult<()> {
        self.plan
            .launch_parts(launch)
            .par_iter()
            // Every job on its own, stealable until the end: consuming one can take long, see
            // `cpu_jobs::for_each_top_k`
            .with_max_len(1)
            .try_for_each(|part| {
                let _scope = ambient::unmeasured_guard(reason("Internal operation"));
                let MatrixJob { rows, cols: _, k } = self.jobs[part.job];
                // Copied out of the launch's buffers, which stay locked only for the copy
                let complete =
                    picks.with_raw(part.first_row, part.rows.len(), |raw| {
                        match self.cut[part.job].as_deref() {
                            None => {
                                let mut job_picks = MatrixPicks::new(k, rows.len());
                                job_picks.fill_raw(0, &raw);
                                Some(job_picks)
                            }
                            Some(cut) => {
                                cut.fill(k, part.rows.start, &raw);
                                cut.done(part.rows.len())
                            }
                        }
                    })?;
                match complete {
                    Some(job_picks) => {
                        (self.scored)(part.job, rows.len());
                        (self.consume)(part.job, &job_picks)
                    }
                    None => Ok(()),
                }
            })
    }
}

/// The result of a job cut into parts, while they come in.
struct CutJob {
    rows: usize,
    /// Rows no part has filled yet.
    missing: AtomicUsize,
    /// Allocated by the first part and taken by the last, so that only jobs in progress hold
    /// one.
    picks: Mutex<Option<MatrixPicks>>,
}

impl CutJob {
    fn new(rows: usize) -> Self {
        Self {
            rows,
            missing: AtomicUsize::new(rows),
            picks: Mutex::new(None),
        }
    }

    /// Fills the first `k` picks per row of `part` into the job's result, as its rows from `at`
    /// on.
    fn fill(&self, k: usize, at: usize, part: &RawPicks<'_>) {
        self.picks
            .lock()
            .get_or_insert_with(|| MatrixPicks::new(k, self.rows))
            .fill_raw(at, part);
    }

    /// Counts `rows` filled rows as done. Returns the job's result with its last ones.
    #[must_use]
    fn done(&self, rows: usize) -> Option<MatrixPicks> {
        let missing = self.missing.fetch_sub(rows, Ordering::AcqRel);
        (missing == rows).then(|| {
            let picks = self.picks.lock().take();
            picks.expect("a part has filled the result")
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use common::types::PointOffsetType;
    use parking_lot::Mutex;
    use rand::rngs::StdRng;
    use rand::{RngExt as _, SeedableRng as _};
    use rand_distr::StandardNormal;

    use super::GpuPhase;
    use crate::common::operation_error::{OperationError, OperationResult};
    use crate::data_types::vectors::VectorRef;
    use crate::index::hnsw_index::gpu::pipnn::capacity::LaunchCapacity;
    use crate::index::hnsw_index::gpu::pipnn::kernels::Tile;
    use crate::index::hnsw_index::gpu::pipnn::launch::LaunchJob;
    use crate::index::hnsw_index::gpu::pipnn::matrix::GpuMatrix;
    use crate::index::hnsw_index::gpu::pipnn::stats::GpuStats;
    use crate::index::hnsw_index::gpu::pipnn::test_util::{
        assert_rows_match, stored, test_device, tolerance, unlimited,
    };
    use crate::index::hnsw_index::gpu::pipnn::vectors::{GpuBuildVectors, VALUE_BYTES, VramLimits};
    use crate::index::hnsw_index::pipnn::vectors::{F32ScoreForm, IndexBuildVectors};
    use crate::types::Distance;
    use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;
    use crate::vector_storage::matrix_scorer::{
        DynMatrix, DynPhase, MatrixCols, MatrixJob, MatrixPhase, MatrixScorer, MatrixTopK,
    };
    use crate::vector_storage::{VectorStorage as _, VectorStorageEnum};

    const POINTS: usize = 3000;
    const DIM: usize = 37;
    /// The `k` of the phases; each job keeps 1 to it.
    const PHASE_K: usize = 10;
    /// How long a test that could deadlock may take.
    const TIMEOUT: Duration = Duration::from_secs(120);
    /// Where [`random_jobs`] puts the largest `Rows` job, of 1,024 points.
    const LARGEST_ROWS_JOB: usize = 8;
    /// Where [`random_jobs`] puts the largest `Other` job, 3,000 rows by 1,000 columns.
    const LARGEST_OTHER_JOB: usize = 9;

    /// A row's picks: column positions and scores, best first.
    type Row = Vec<(u32, f32)>;

    /// Each consumed job of a call: its index in the test's jobs and its rows.
    type Consumed = Vec<(usize, Vec<Row>)>;

    /// A job of a test, `cols` `None` for `MatrixCols::Rows`.
    #[derive(Clone, Debug)]
    struct TestJob {
        rows: Vec<PointOffsetType>,
        cols: Option<Vec<PointOffsetType>>,
        k: usize,
    }

    impl TestJob {
        fn matrix_job(&self) -> MatrixJob<'_> {
            let cols = match &self.cols {
                Some(cols) => MatrixCols::Other(cols),
                None => MatrixCols::Rows,
            };
            MatrixJob {
                rows: &self.rows,
                cols,
                k: self.k,
            }
        }

        fn col_ids(&self) -> &[PointOffsetType] {
            self.cols.as_deref().unwrap_or(&self.rows)
        }
    }

    /// `count` distinct points in random order: ids with gaps.
    fn ids(rng: &mut StdRng, count: usize) -> Vec<PointOffsetType> {
        rand::seq::index::sample(rng, POINTS, count)
            .into_iter()
            .map(|id| id as PointOffsetType)
            .collect()
    }

    /// Log-uniform in `low..=high`: mostly small, some large.
    fn size(rng: &mut StdRng, low: usize, high: usize) -> usize {
        let log = rng.random_range((low as f64).ln()..=(high as f64).ln());
        (log.exp().round() as usize).clamp(low, high)
    }

    /// `count` jobs, starting with 8 `Other` jobs of 1,000 or more rows, so that each call
    /// that starts at one of them cuts its first job, then the largest of each kind, then
    /// random ones of both kinds, plus one empty job among the latter. `k` from 1 to
    /// [`PHASE_K`].
    fn random_jobs(rng: &mut StdRng, count: usize) -> Vec<TestJob> {
        let mut jobs: Vec<TestJob> = (0..count)
            .map(|i| {
                let k = rng.random_range(1..=PHASE_K);
                let (rows, cols) = match i {
                    0..8 => (rng.random_range(1000..=POINTS), Some(size(rng, 2, 1000))),
                    LARGEST_ROWS_JOB => (1024, None),
                    LARGEST_OTHER_JOB => (POINTS, Some(1000)),
                    _ if i % 2 == 0 => (size(rng, 2, 1024), None),
                    _ => (size(rng, 1, POINTS), Some(size(rng, 2, 1000))),
                };
                TestJob {
                    rows: ids(rng, rows),
                    cols: cols.map(|cols| ids(rng, cols)),
                    k,
                }
            })
            .collect();
        let empty = TestJob {
            rows: Vec::new(),
            cols: Some(ids(rng, 10)),
            k: 3,
        };
        let at = rng.random_range(10..=jobs.len());
        jobs.insert(at, empty);
        jobs
    }

    /// Euclid vectors in a volatile storage.
    struct Fixture {
        storage: VectorStorageEnum,
        vectors: Vec<Vec<f32>>,
        form: F32ScoreForm,
        values: Vec<f32>,
    }

    impl Fixture {
        fn new() -> Self {
            let mut rng = StdRng::seed_from_u64(37);
            let mut storage = new_volatile_dense_vector_storage(DIM, Distance::Euclid);
            let vectors: Vec<Vec<f32>> = (0..POINTS)
                .map(|_| {
                    (0..DIM)
                        .map(|_| stored(rng.sample(StandardNormal)))
                        .collect()
                })
                .collect();
            for (id, vector) in vectors.iter().enumerate() {
                storage
                    .insert_vector(id as PointOffsetType, VectorRef::from(vector))
                    .unwrap();
            }
            let form = IndexBuildVectors::Original(&storage)
                .f32_score_form()
                .unwrap();
            let values = vectors.iter().map(|row| form.vector_value(row)).collect();
            Self {
                storage,
                vectors,
                form,
                values,
            }
        }

        fn source(&self) -> IndexBuildVectors<'_> {
            IndexBuildVectors::Original(&self.storage)
        }

        fn cpu_scorer(&self) -> MatrixScorer<'_> {
            self.source().matrix_scorer().unwrap()
        }

        fn gpu_matrix(&self) -> GpuMatrix<'_> {
            self.gpu_matrix_with(unlimited())
        }

        fn gpu_matrix_with(&self, limits: VramLimits) -> GpuMatrix<'_> {
            let vectors = GpuBuildVectors::new(
                self.source(),
                test_device(),
                limits,
                0,
                &AtomicBool::new(false),
            )
            .unwrap()
            .expect("the vectors fit");
            let tile = Tile::for_device(vectors.device(), vectors.format())
                .expect("the test device has a tile");
            GpuMatrix::new(Arc::new(vectors), tile, self.cpu_scorer())
        }

        fn score(&self, a: PointOffsetType, b: PointOffsetType) -> f32 {
            let (a, b) = (a as usize, b as usize);
            let dot: f32 = std::iter::zip(&self.vectors[a], &self.vectors[b])
                .map(|(x, y)| x * y)
                .sum();
            self.form.score(dot, self.values[a], self.values[b])
        }
    }

    /// A [`GpuMatrix`] by reference, so that a test still reads it after
    /// `MatrixScorer::from_dyn`.
    struct Shared<'m, 'a>(&'m GpuMatrix<'a>);

    impl DynMatrix for Shared<'_, '_> {
        fn top_k(
            &self,
            rows: &[PointOffsetType],
            cols: MatrixCols<'_>,
            out: &mut MatrixTopK,
        ) -> OperationResult<()> {
            self.0.top_k(rows, cols, out)
        }

        fn phase<'s>(&'s self, k: usize) -> Box<dyn DynPhase + 's> {
            self.0.phase(k)
        }
    }

    /// One call of `phase` on the jobs `calls` of `jobs`, payload the position in `calls`,
    /// with `then(job)` after each job is consumed. Checks that every job is consumed once,
    /// and that its `scored` reports add up to its rows by the time it is.
    fn run_call(
        phase: &MatrixPhase<'_>,
        jobs: &[TestJob],
        calls: &[usize],
        stopped: &AtomicBool,
        then: impl Fn(usize) -> OperationResult<()> + Sync,
    ) -> OperationResult<Consumed> {
        let scored: Vec<AtomicUsize> = calls.iter().map(|_| AtomicUsize::new(0)).collect();
        let consumed: Vec<AtomicUsize> = calls.iter().map(|_| AtomicUsize::new(0)).collect();
        let picks = Mutex::new(Vec::new());
        phase.for_each_top_k(
            calls
                .iter()
                .enumerate()
                .map(|(position, &job)| (jobs[job].matrix_job(), position)),
            stopped,
            |&position, rows| {
                scored[position].fetch_add(rows, Ordering::Relaxed);
            },
            |position, job_picks| {
                let job = calls[position];
                assert_eq!(
                    scored[position].load(Ordering::Relaxed),
                    jobs[job].rows.len(),
                    "rows of job {job} scored when it's consumed",
                );
                consumed[position].fetch_add(1, Ordering::Relaxed);
                let rows = (0..job_picks.rows())
                    .map(|r| {
                        let (cols, scores) = job_picks.row(r);
                        std::iter::zip(cols.iter().copied(), scores.iter().copied()).collect()
                    })
                    .collect();
                picks.lock().push((job, rows));
                then(job)
            },
        )?;
        for (position, &job) in calls.iter().enumerate() {
            assert_eq!(consumed[position].load(Ordering::Relaxed), 1, "job {job}");
            assert_eq!(
                scored[position].load(Ordering::Relaxed),
                jobs[job].rows.len(),
                "rows of job {job} scored",
            );
        }
        Ok(picks.into_inner())
    }

    /// The picks of every job on the CPU, by job.
    fn cpu_picks(fixture: &Fixture, jobs: &[TestJob]) -> Vec<Vec<Row>> {
        let scorer = fixture.cpu_scorer();
        let all: Vec<usize> = (0..jobs.len()).collect();
        let mut consumed = run_call(
            &scorer.phase(PHASE_K),
            jobs,
            &all,
            &AtomicBool::new(false),
            |_| Ok(()),
        )
        .unwrap();
        consumed.sort_by_key(|&(job, _)| job);
        consumed.into_iter().map(|(_, rows)| rows).collect()
    }

    /// Every row of `got` matches the CPU's, up to the rounding of the scores.
    fn assert_matches_cpu(fixture: &Fixture, jobs: &[TestJob], cpu: &[Vec<Row>], got: &Consumed) {
        for (job, rows) in got {
            let test_job = &jobs[*job];
            let cols = test_job.col_ids();
            let max_col_value = cols
                .iter()
                .map(|&col| fixture.values[col as usize])
                .fold(0.0, f32::max);
            assert_eq!(rows.len(), cpu[*job].len(), "rows of job {job}");
            for (r, (got_row, want_row)) in std::iter::zip(rows, &cpu[*job]).enumerate() {
                let row = test_job.rows[r];
                assert_rows_match(
                    got_row,
                    want_row,
                    |c| fixture.score(row, cols[c as usize]),
                    |score| {
                        tolerance(
                            fixture.form,
                            fixture.values[row as usize],
                            max_col_value,
                            score,
                        )
                    },
                );
            }
        }
    }

    /// Every launch ran on the GPU.
    fn assert_gpu_ran(matrix: &GpuMatrix<'_>, stats: &GpuStats) {
        assert!(stats.launches.load(Ordering::Relaxed) > 0);
        assert_eq!(stats.fallback_jobs.load(Ordering::Relaxed), 0);
        assert!(!matrix.failed());
    }

    /// Runs `body` on a thread of its own, and fails if it panics or takes more than
    /// [`TIMEOUT`], so that a deadlock fails the test.
    fn on_thread(body: impl FnOnce() + Send + 'static) {
        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            body();
            done.send(()).unwrap();
        });
        finished
            .recv_timeout(TIMEOUT)
            .expect("the test finishes in time and doesn't panic");
    }

    fn check_against_cpu(max_launch_rows: Option<usize>) {
        let fixture = Fixture::new();
        let jobs = random_jobs(&mut StdRng::seed_from_u64(1), 200);
        let cpu = cpu_picks(&fixture, &jobs);
        let matrix = fixture.gpu_matrix();
        if let Some(rows) = max_launch_rows {
            matrix.set_max_launch_rows(rows);
        }
        let stats = matrix.stats();
        let scorer = MatrixScorer::from_dyn(Shared(&matrix));
        let phase = scorer.phase(PHASE_K);
        let stopped = AtomicBool::new(false);

        let all: Vec<usize> = (0..jobs.len()).collect();
        let got = run_call(&phase, &jobs, &all, &stopped, |_| Ok(())).unwrap();
        assert_eq!(got.len(), jobs.len());
        assert_matches_cpu(&fixture, &jobs, &cpu, &got);
        let none = run_call(&phase, &jobs, &[], &stopped, |_| Ok(())).unwrap();
        assert!(none.is_empty());
        assert_gpu_ran(&matrix, &stats);
    }

    #[test]
    fn phase_matches_the_cpu() {
        check_against_cpu(None);
    }

    #[test]
    fn cut_jobs_and_many_launches_match_the_cpu() {
        check_against_cpu(Some(100));
    }

    #[test]
    fn concurrent_and_nested_calls() {
        on_thread(|| {
            const THREADS: usize = 8;
            let fixture = Fixture::new();
            let jobs = random_jobs(&mut StdRng::seed_from_u64(2), 100);
            let cpu = cpu_picks(&fixture, &jobs);
            let matrix = fixture.gpu_matrix();
            let stats = matrix.stats();
            let scorer = MatrixScorer::from_dyn(Shared(&matrix));
            let phase = scorer.phase(PHASE_K);
            let stopped = AtomicBool::new(false);
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(THREADS)
                .build()
                .unwrap();

            // Every thread of the pool calls at once; each consume of its call makes another
            // call, of 3 other jobs, on the same phase
            let calls = pool.broadcast(|context| {
                let first: Vec<usize> = (context.index()..jobs.len()).step_by(THREADS).collect();
                run_call(&phase, &jobs, &first, &stopped, |job| {
                    let nested: Vec<usize> = (1..=3).map(|i| (job + 7 * i) % jobs.len()).collect();
                    let got = run_call(&phase, &jobs, &nested, &stopped, |_| Ok(()))?;
                    assert_matches_cpu(&fixture, &jobs, &cpu, &got);
                    Ok(())
                })
            });
            let mut consumed = 0;
            for call in calls {
                let got = call.unwrap();
                assert_matches_cpu(&fixture, &jobs, &cpu, &got);
                consumed += got.len();
            }
            assert_eq!(consumed, jobs.len());
            assert_gpu_ran(&matrix, &stats);
        });
    }

    #[test]
    fn large_k_runs_on_the_cpu() {
        let fixture = Fixture::new();
        let jobs = random_jobs(&mut StdRng::seed_from_u64(3), 30);
        let matrix = fixture.gpu_matrix();
        let stats = matrix.stats();
        let gpu = MatrixScorer::from_dyn(Shared(&matrix));
        let cpu = fixture.cpu_scorer();
        let stopped = AtomicBool::new(false);
        let all: Vec<usize> = (0..jobs.len()).collect();

        for k in [64, 0] {
            let jobs: Vec<TestJob> = jobs
                .iter()
                .map(|job| TestJob { k, ..job.clone() })
                .collect();
            let call = |scorer: &MatrixScorer<'_>| {
                let mut consumed =
                    run_call(&scorer.phase(k), &jobs, &all, &stopped, |_| Ok(())).unwrap();
                consumed.sort_by_key(|&(job, _)| job);
                consumed
            };
            assert_eq!(call(&gpu), call(&cpu), "k = {k}");
        }
        assert_eq!(stats.cpu_phases.load(Ordering::Relaxed), 2);
        assert_eq!(stats.launches.load(Ordering::Relaxed), 0);
        assert_eq!(matrix.compiled_kernels(), 0);
    }

    #[test]
    fn falls_back_after_a_gpu_error() {
        on_thread(|| {
            const CALLS: usize = 4;
            let fixture = Fixture::new();
            let jobs = random_jobs(&mut StdRng::seed_from_u64(4), 100);
            let cpu = cpu_picks(&fixture, &jobs);
            let matrix = fixture.gpu_matrix();
            matrix.fail_after_launches(1);
            matrix.set_max_launch_rows(100);
            let stats = matrix.stats();
            let scorer = MatrixScorer::from_dyn(Shared(&matrix));
            let phase = scorer.phase(PHASE_K);
            let stopped = AtomicBool::new(false);
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(CALLS)
                .build()
                .unwrap();

            // Each call starts with a job cut into parts: the one launch that runs is a part
            let calls = pool.broadcast(|context| {
                let calls: Vec<usize> = (context.index()..jobs.len()).step_by(CALLS).collect();
                run_call(&phase, &jobs, &calls, &stopped, |_| Ok(()))
            });
            let mut consumed = 0;
            for call in calls {
                let got = call.unwrap();
                assert_matches_cpu(&fixture, &jobs, &cpu, &got);
                consumed += got.len();
            }
            assert_eq!(consumed, jobs.len());
            assert!(matrix.failed());
            assert_eq!(stats.launches.load(Ordering::Relaxed), 1);
            let fallback_jobs = stats.fallback_jobs.load(Ordering::Relaxed);
            assert!(fallback_jobs > 0);

            // A call on the phase after the error, of whole jobs: its first launch fails too
            let small: Vec<usize> = (0..jobs.len())
                .filter(|&job| (1..=100).contains(&jobs[job].rows.len()))
                .collect();
            let got = run_call(&phase, &jobs, &small, &stopped, |_| Ok(())).unwrap();
            assert_matches_cpu(&fixture, &jobs, &cpu, &got);
            assert_eq!(
                stats.fallback_jobs.load(Ordering::Relaxed),
                fallback_jobs + small.len(),
            );

            drop(phase);
            let cpu_phases = stats.cpu_phases.load(Ordering::Relaxed);
            let _phase = scorer.phase(PHASE_K);
            assert_eq!(stats.cpu_phases.load(Ordering::Relaxed), cpu_phases + 1);

            // A fresh scorer, and a call of whole jobs whose first launch runs and whose second
            // fails: the jobs of the first are consumed once, all others on the CPU
            let matrix = fixture.gpu_matrix();
            matrix.fail_after_launches(1);
            matrix.set_max_launch_rows(100);
            let stats = matrix.stats();
            let scorer = MatrixScorer::from_dyn(Shared(&matrix));
            let got =
                run_call(&scorer.phase(PHASE_K), &jobs, &small, &stopped, |_| Ok(())).unwrap();
            assert_matches_cpu(&fixture, &jobs, &cpu, &got);
            assert!(matrix.failed());
            assert_eq!(stats.launches.load(Ordering::Relaxed), 1);
            let fallback_jobs = stats.fallback_jobs.load(Ordering::Relaxed);
            assert!(
                (1..small.len()).contains(&fallback_jobs),
                "{fallback_jobs} fell back"
            );

            // The same call on a fresh scorer whose second launch picks a column no job has:
            // that launch's jobs and the rest go to the CPU as after an error
            let matrix = fixture.gpu_matrix();
            matrix.break_pick_of_launch(2);
            matrix.set_max_launch_rows(100);
            let stats = matrix.stats();
            let scorer = MatrixScorer::from_dyn(Shared(&matrix));
            let got =
                run_call(&scorer.phase(PHASE_K), &jobs, &small, &stopped, |_| Ok(())).unwrap();
            assert_matches_cpu(&fixture, &jobs, &cpu, &got);
            assert!(matrix.failed());
            assert_eq!(stats.launches.load(Ordering::Relaxed), 2);
            assert_eq!(stats.fallback_jobs.load(Ordering::Relaxed), fallback_jobs);
        });
    }

    #[test]
    fn small_budget_cuts_jobs_and_leaves_large_leaves_to_the_cpu() {
        let fixture = Fixture::new();
        let jobs = random_jobs(&mut StdRng::seed_from_u64(6), 60);
        let cpu = cpu_picks(&fixture, &jobs);
        // A working budget a byte short of a launch of the largest leaf
        let tile = Tile::for_device(
            &test_device(),
            super::super::rows::RowFormat::Halves { dim: DIM },
        )
        .expect("the test device has a tile");
        let row_bytes = GpuBuildVectors::row_bytes_of_dim(DIM);
        let largest_leaf = jobs[LARGEST_ROWS_JOB].rows.len();
        let budget = LaunchCapacity::rows_job_bytes(row_bytes, tile, PHASE_K, largest_leaf) - 1;
        let vectors_bytes = (POINTS * (row_bytes + VALUE_BYTES)) as u64;
        let limits = VramLimits {
            share_bytes: vectors_bytes + budget,
            ..unlimited()
        };
        let matrix = fixture.gpu_matrix_with(limits);
        assert_eq!(matrix.vectors().working_budget_bytes(), budget);

        // The largest leaf goes to the CPU, and the largest other job is cut
        let capacity = LaunchCapacity::new(matrix.vectors(), matrix.tile(), PHASE_K);
        let MatrixJob { rows, cols, k: _ } = jobs[LARGEST_ROWS_JOB].matrix_job();
        assert!(!capacity.fits(&[LaunchJob { rows, cols }]));
        let other = &jobs[LARGEST_OTHER_JOB];
        let part_rows = capacity.max_other_rows(other.col_ids().len());
        assert!(
            (1..other.rows.len()).contains(&part_rows),
            "parts of {part_rows} rows"
        );

        let stats = matrix.stats();
        let scorer = MatrixScorer::from_dyn(Shared(&matrix));
        let all: Vec<usize> = (0..jobs.len()).collect();
        let stopped = AtomicBool::new(false);
        let got = run_call(&scorer.phase(PHASE_K), &jobs, &all, &stopped, |_| Ok(())).unwrap();
        assert_eq!(got.len(), jobs.len());
        assert_matches_cpu(&fixture, &jobs, &cpu, &got);
        assert_gpu_ran(&matrix, &stats);
    }

    #[test]
    fn a_call_allocates_the_launch_buffers_once() {
        let fixture = Fixture::new();
        let mut rng = StdRng::seed_from_u64(7);
        // A launch per job, each above the cap, every launch larger than the one before
        let jobs: Vec<TestJob> = [10, 40, 160, 640]
            .into_iter()
            .map(|rows| TestJob {
                rows: ids(&mut rng, rows),
                cols: None,
                k: PHASE_K,
            })
            .collect();
        let matrix = fixture.gpu_matrix();
        matrix.set_max_launch_rows(1);
        let stats = matrix.stats();
        let phase = GpuPhase::new(&matrix, PHASE_K);

        let matrix_jobs: Vec<MatrixJob<'_>> = jobs.iter().map(TestJob::matrix_job).collect();
        let stopped = AtomicBool::new(false);
        phase
            .for_each_top_k(&matrix_jobs, &stopped, &|_, _| {}, &|_, _| Ok(()))
            .unwrap();
        assert_gpu_ran(&matrix, &stats);
        assert_eq!(stats.launches.load(Ordering::Relaxed), jobs.len());
        let launcher = phase.launcher.lock();
        assert_eq!(launcher.as_ref().unwrap().allocations(), 1);
    }

    #[test]
    fn stop_flag_cancels() {
        let fixture = Fixture::new();
        // Without the empty job, whose consumption checks the stop before the launches do
        let jobs: Vec<TestJob> = random_jobs(&mut StdRng::seed_from_u64(5), 20)
            .into_iter()
            .filter(|job| !job.rows.is_empty())
            .collect();
        let matrix = fixture.gpu_matrix();
        let stats = matrix.stats();
        let scorer = MatrixScorer::from_dyn(Shared(&matrix));
        let phase = scorer.phase(PHASE_K);
        let stopped = AtomicBool::new(true);

        let all: Vec<usize> = (0..jobs.len()).collect();
        let result = run_call(&phase, &jobs, &all, &stopped, |_| Ok(()));
        assert!(matches!(result, Err(OperationError::Cancelled { .. })));
        assert_eq!(stats.fallback_jobs.load(Ordering::Relaxed), 0);
        assert!(!matrix.failed());
        // A phase that never launched compiled nothing
        assert_eq!(matrix.compiled_kernels(), 0);
    }
}
