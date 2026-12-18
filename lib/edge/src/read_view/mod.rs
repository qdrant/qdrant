mod handle;
mod ops;
mod pinned_tasks;
mod shard_read;

use std::cmp;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient::{self, Handoff};
use rayon::prelude::*;
use rayon::{ThreadPool, ThreadPoolBuilder};
use segment::common::operation_error::check_process_stopped;

pub use self::handle::ReadSegmentHandle;
pub use self::ops::{Group, SearchMatrixResponse, ShardInfo};
use self::pinned_tasks::PinnedTasks;
pub use self::shard_read::EdgeShardRead;
pub(crate) use self::shard_read::ReadViewProvider;
use crate::{EdgeConfig, EdgeScope, OperationError, OperationResult};

/// A consistent read snapshot of an edge shard: owned segment handles (collected in retrieval order,
/// non-appendable first then appendable) plus an immutable config snapshot.
///
/// All edge read logic is implemented exactly once, here, generic over the segment handle `H`.
/// Callers do not use this type directly — they go through [`EdgeShardRead`], which builds a snapshot
/// and delegates. Because the holder lock is released once the handles are collected, a single
/// top-level read runs over one immutable snapshot; sub-reads (e.g. the searches inside a `query`)
/// share that snapshot instead of re-locking the holder.
pub struct EdgeReadView<H: ReadSegmentHandle> {
    pub(crate) segments: Vec<H>,
    pub(crate) config: Arc<EdgeConfig>,
    /// Shard search thread pool, used to run per-segment reads in parallel.
    pub(crate) pool: Arc<ThreadPool>,
    /// Shared by every stage and segment of this read. Never reset or set by the read itself.
    pub(crate) is_stopped: Arc<AtomicBool>,
    /// The scope this read is measured in.
    pub(crate) handoff: Handoff,
}

impl<H: ReadSegmentHandle> EdgeReadView<H> {
    pub(crate) fn new(
        segments: Vec<H>,
        config: Arc<EdgeConfig>,
        pool: Arc<ThreadPool>,
        scope: &EdgeScope,
    ) -> Self {
        Self {
            segments,
            config,
            pool,
            is_stopped: scope.is_stopped().clone(),
            handoff: scope.handoff(),
        }
    }

    pub(crate) fn check_stopped(&self) -> OperationResult<()> {
        check_process_stopped(&self.is_stopped)?;
        Ok(())
    }

    /// Owned read handles for the retrieval / version-dedup path.
    pub(crate) fn segment_arcs(&self) -> Vec<Arc<parking_lot::RwLock<H::Segment>>> {
        self.segments
            .iter()
            .map(ReadSegmentHandle::segment_arc)
            .collect()
    }

    /// Run `f` over every segment in parallel on the shard's search thread pool, returning the
    /// per-segment results in segment order. This is the single seam through which all per-segment
    /// reads (search, scroll, count, facet, ...) are parallelized: the caller supplies the
    /// per-segment work and merges the ordered results itself.
    ///
    /// The whole map runs inside [`ThreadPool::install`], so the configured pool — not the global
    /// rayon pool — bounds the per-segment concurrency. With a single segment this is effectively a
    /// direct call.
    pub(crate) fn par_map_segments<R, F>(&self, f: F) -> OperationResult<Vec<R>>
    where
        F: Fn(&H) -> OperationResult<R> + Send + Sync,
        R: Send,
    {
        self.check_stopped()?;
        let result = ambient::parallel(|handoff| {
            let checked = |segment: &H| {
                self.check_stopped()?;
                let _scope = handoff.enter_guard();
                let result = f(segment);
                self.check_stopped()?;
                result
            };
            if self.pool.current_num_threads() <= 1 {
                self.segments.iter().map(checked).collect()
            } else {
                self.pool
                    .install(|| self.segments.par_iter().map(checked).collect())
            }
        });
        self.check_stopped()?;
        result
    }
}

impl<H: ReadSegmentHandle> EdgeReadView<H> {
    /// Run `f` over `items` in parallel on the shard's search thread pool, returning the results
    /// in item order. For independent sub-tasks of one read (the vector groups of a segment, the
    /// leaves of a query), so that one waiting on cold storage does not hold back the others:
    /// even on a pool pinned to one core, a thread blocked on IO leaves the core to the rest.
    ///
    /// Zero or one item, or a single-threaded pool, runs inline on the calling thread.
    ///
    /// Not to be called while holding a segment's read guard: a thread that waits here runs
    /// other work of the pool in the meantime, see [`Self::par_map_segment_tasks`] for that.
    pub(crate) fn par_map<T, R, F>(&self, items: &[T], f: F) -> OperationResult<Vec<R>>
    where
        T: Sync,
        F: Fn(&T) -> OperationResult<R> + Send + Sync,
        R: Send,
    {
        self.check_stopped()?;
        if items.len() <= 1 || self.pool.current_num_threads() <= 1 {
            return items
                .iter()
                .map(|item| {
                    self.check_stopped()?;
                    f(item)
                })
                .collect();
        }
        let result = ambient::parallel(|handoff| {
            self.pool.install(|| {
                items
                    .par_iter()
                    .map(|item| {
                        self.check_stopped()?;
                        let _scope = handoff.enter_guard();
                        f(item)
                    })
                    .collect()
            })
        });
        self.check_stopped()?;
        result
    }

    /// Run `a` and `b` concurrently on the shard's search thread pool, see [`Self::par_map`].
    /// A single-threaded pool runs them one after the other on the calling thread.
    ///
    /// Like [`Self::par_map`], not to be called while holding a segment's read guard.
    pub(crate) fn par_join<A, B, RA, RB>(&self, a: A, b: B) -> (RA, RB)
    where
        A: FnOnce() -> RA + Send,
        B: FnOnce() -> RB + Send,
        RA: Send,
        RB: Send,
    {
        if self.pool.current_num_threads() <= 1 {
            return (a(), b());
        }
        ambient::parallel(|handoff| {
            self.pool.install(|| {
                rayon::join(
                    || {
                        let _scope = handoff.enter_guard();
                        a()
                    },
                    || {
                        let _scope = handoff.enter_guard();
                        b()
                    },
                )
            })
        })
    }
}

impl<H: ReadSegmentHandle> EdgeReadView<H> {
    /// Run `task_count` tasks against every segment, `task(segment, prepared, task index)`,
    /// where `prepared` is what `prepare` returned for that segment. Returns the results by
    /// segment, then by task. For the independent parts of one per-segment read (the vector
    /// groups of a batch search), so that one waiting on cold storage does not hold back the
    /// others.
    ///
    /// The segments run in parallel, as in [`Self::par_map_segments`], and so do the tasks of a
    /// segment. A segment stays read-locked by one guard from `prepare` until its last task is
    /// done: every task reads the segment state that `prepare` read.
    ///
    /// The thread that holds this guard never waits on rayon, which would make it run other
    /// work of the pool. Work that read-locks a segment queues behind a writer waiting for the
    /// segment, and that writer may be waiting for this very guard: a deadlock. The tasks go
    /// through a [`PinnedTasks`] queue instead: the guard's thread runs them itself, and so do
    /// the pool threads that are free and get a read guard of their own without waiting
    /// ([`ReadSegmentHandle::try_read_segment`]). The guard's thread only ever waits for tasks
    /// that are already running.
    ///
    /// One task per segment, or a single-threaded pool, runs the tasks inline.
    pub(crate) fn par_map_segment_tasks<S, R, P, F>(
        &self,
        task_count: usize,
        prepare: P,
        task: F,
    ) -> OperationResult<Vec<Vec<R>>>
    where
        S: Send + Sync,
        R: Send,
        P: Fn(&H::Segment) -> OperationResult<S> + Send + Sync,
        F: Fn(&H::Segment, &S, usize) -> OperationResult<R> + Send + Sync,
    {
        let helper_count = cmp::min(task_count, self.pool.current_num_threads()).saturating_sub(1);
        if helper_count == 0 {
            return self.par_map_segments(|segment| {
                let segment = segment.read_segment();
                let prepared = prepare(&segment)?;
                (0..task_count)
                    .map(|index| {
                        self.check_stopped()?;
                        task(&segment, &prepared, index)
                    })
                    .collect()
            });
        }

        // One task. The first failure closes the queue: the rest of the segment's tasks is
        // not worth running.
        let run_task = |segment: &H::Segment,
                        tasks: &PinnedTasks<S, OperationResult<R>>,
                        prepared: &S,
                        index: usize| {
            let result = self
                .check_stopped()
                .and_then(|()| task(segment, prepared, index));
            if result.is_err() {
                tasks.close();
            }
            result
        };

        self.check_stopped()?;
        let result = ambient::parallel(|handoff| {
            // The helpers are spawned into this scope, which is left once all have returned,
            // by a thread that holds no guard.
            self.pool.scope(|scope| {
                self.segments
                    .par_iter()
                    .map(|segment| {
                        self.check_stopped()?;
                        let _scope = handoff.enter_guard();

                        let guard = segment.read_segment();
                        let tasks = Arc::new(PinnedTasks::new(task_count, prepare(&guard)?));
                        for _ in 0..helper_count {
                            let tasks = tasks.clone();
                            let run_task = &run_task;
                            scope.spawn(move |_| {
                                let _scope = handoff.enter_guard();
                                // Without waiting: if a writer is waiting for `guard`, the
                                // tasks are left to the thread that holds it.
                                let Some(segment) = segment.try_read_segment() else {
                                    return;
                                };
                                // A task still to claim means `guard` has been held since this
                                // helper was spawned: `segment` reads the same state.
                                tasks.work(|prepared, index| {
                                    run_task(&segment, &tasks, prepared, index)
                                });
                            });
                        }
                        tasks.work(|prepared, index| run_task(&guard, &tasks, prepared, index));
                        let results = tasks.finish();
                        drop(guard);

                        results
                            .into_iter()
                            .map(|result| {
                                result.unwrap_or_else(|| {
                                    Err(OperationError::service_error(
                                        "a task of a segment read did not run to its end",
                                    ))
                                })
                            })
                            .collect()
                    })
                    .collect()
            })
        });
        self.check_stopped()?;
        result
    }
}

/// Build a shard's per-segment thread pool with `num_threads` worker threads, its threads named
/// `{thread_name_prefix}-{idx}`. Shards build their pools at open and keep them for their lifetime, so
/// per-segment work doesn't spawn fresh threads per operation.
///
/// `num_threads` is the already-resolved thread count (see [`EdgeConfig::search_thread_count`]);
/// a configured `0` must be expanded by the caller.
///
/// `pin_core` pins every pool thread to the given CPU core ([`EdgeConfig::search_pool_core`]):
/// the pool keeps its IO overlap but its compute is bounded to one core. Best-effort — an
/// unavailable core id or a failed pin only warns (macOS honours affinity as a hint).
///
/// Returns an error (rather than panicking) when the underlying thread spawn fails — this runs
/// during shard open/load and follower open, so a transient resource failure must not abort the
/// process.
pub(crate) fn build_segment_pool(
    thread_name_prefix: &'static str,
    num_threads: usize,
    pin_core: Option<usize>,
) -> OperationResult<Arc<ThreadPool>> {
    // Out-of-range ids must never reach the platform affinity calls: libc's
    // `CPU_SET` has no bounds check.
    let pin_core = pin_core.filter(|core| {
        let available =
            core_affinity::get_core_ids().is_some_and(|ids| ids.iter().any(|c| c.id == *core));
        if !available {
            log::warn!(
                "{thread_name_prefix} pool core {core} is not available; leaving threads unpinned"
            );
        }
        available
    });

    let mut builder = ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .thread_name(move |idx| format!("{thread_name_prefix}-{idx}"));
    if let Some(core) = pin_core {
        builder = builder.start_handler(move |idx| {
            if !core_affinity::set_for_current(core_affinity::CoreId { id: core }) {
                log::warn!("failed to pin edge {thread_name_prefix} thread {idx} to core {core}");
            }
        });
    }
    let pool = builder.build().map_err(|err| {
        OperationError::service_error(format!(
            "failed to build edge {thread_name_prefix} thread pool: {err}"
        ))
    })?;
    Ok(Arc::new(pool))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Best-effort pinning: valid and out-of-range core ids must both yield a working pool.
    #[test]
    fn pinned_pool_builds_and_runs() {
        let pool = build_segment_pool("edge-search", 2, Some(0)).unwrap();
        let sum: i32 = pool.install(|| (0..4).sum());
        assert_eq!(sum, 6);

        let pool = build_segment_pool("edge-search", 1, Some(usize::MAX)).unwrap();
        assert_eq!(pool.install(|| 1 + 1), 2);
    }
}
