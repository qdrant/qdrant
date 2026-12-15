use std::sync::atomic::AtomicBool;

#[cfg(feature = "remote-indexing")]
use common::budget::ResourceBudget;
use common::budget::ResourcePermit;
use once_cell::sync::OnceCell;
use parking_lot::Mutex;
use rayon::ThreadPool;

use super::build_thread_pool;
use crate::common::operation_error::{OperationError, OperationResult};

/// The CPUs of a graph build, and its thread pool, created when the first method asks for it.
///
/// A method that waits for the graph to be built elsewhere lends the CPUs meanwhile, see
/// [`BuildPool::lend_cpus`]. Nothing takes them back explicitly: whatever links on this
/// machine afterwards (the fallback of a failed remote build, the blocks the remote build
/// left) asks for the pool, and that takes them back. So every way a remote build can end
/// meets in one place.
pub(in crate::index::hnsw_index::hnsw) struct BuildPool<'a> {
    cpus: BuildCpus<'a>,
    pool: OnceCell<ThreadPool>,
}

/// Whether a build may lend its CPUs while it waits, see [`BuildPool::lend_cpus`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::index::hnsw_index::hnsw) enum CpuLending {
    Allowed,
    /// The segment holds a GPU, which other builds wait for with their CPUs held. If this
    /// build lent its CPUs, one of them could take them and then wait for the GPU. Taking
    /// the CPUs back would wait for that build, which waits for this one: neither would
    /// ever finish.
    Never,
}

enum BuildCpus<'a> {
    /// As many threads as given, with no budget behind them: the indexer's own.
    #[cfg(feature = "remote-indexing")]
    Fixed(usize),
    /// The permit of the optimization. The threads follow the CPUs it holds.
    Permit {
        state: Mutex<PermitState<'a>>,
        stopped: &'a AtomicBool,
        #[cfg_attr(not(feature = "remote-indexing"), expect(dead_code))]
        lending: CpuLending,
    },
}

/// The permit with what happened to the request for the pool. Both are behind one lock, so
/// that lending and taking the CPUs back cannot interleave.
struct PermitState<'a> {
    permit: &'a mut ResourcePermit,
    pool_request: PoolRequest,
}

/// Whether the thread pool was asked for, see [`BuildPool::get`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolRequest {
    NotYet,
    /// The permit holds the CPUs of the pool's threads. They are not lent again.
    Granted,
    /// The build was stopped while taking the CPUs back. The permit holds none, and the
    /// pool is never created.
    Cancelled,
}

impl<'a> BuildPool<'a> {
    #[cfg(feature = "remote-indexing")]
    pub fn fixed(num_threads: usize) -> Self {
        Self {
            cpus: BuildCpus::Fixed(num_threads),
            pool: OnceCell::new(),
        }
    }

    pub fn for_permit(
        permit: &'a mut ResourcePermit,
        stopped: &'a AtomicBool,
        lending: CpuLending,
    ) -> Self {
        Self {
            cpus: BuildCpus::Permit {
                state: Mutex::new(PermitState {
                    permit,
                    pool_request: PoolRequest::NotYet,
                }),
                stopped,
                lending,
            },
            pool: OnceCell::new(),
        }
    }

    /// The CPUs the build works with: those it holds, and those it lent.
    #[cfg(feature = "remote-indexing")]
    pub fn full_cpus(&self) -> usize {
        match &self.cpus {
            BuildCpus::Fixed(num_threads) => *num_threads,
            BuildCpus::Permit {
                state,
                stopped: _,
                lending: _,
            } => state.lock().permit.full_cpus() as usize,
        }
    }

    /// The budget the build lends its CPUs to while it waits, see [`Self::lend_cpus`], to take
    /// CPUs back from for work done for the build meanwhile. `None` if the build never lends
    /// (it keeps its CPUs for that work), or has no budget: the indexer's own threads, or a
    /// permit without one.
    #[cfg(feature = "remote-indexing")]
    pub fn lending_budget(&self) -> Option<ResourceBudget> {
        match &self.cpus {
            BuildCpus::Fixed(_) => None,
            BuildCpus::Permit {
                state,
                stopped: _,
                lending,
            } => match lending {
                CpuLending::Allowed => state.lock().permit.budget().cloned(),
                CpuLending::Never => None,
            },
        }
    }

    /// The thread pool. The first call takes back the CPUs that were lent, which may wait
    /// for other tasks to release theirs, and fails if the build is stopped meanwhile. Every
    /// later call fails then as well.
    pub fn get(&self) -> OperationResult<&ThreadPool> {
        self.pool.get_or_try_init(|| {
            let num_threads = match &self.cpus {
                #[cfg(feature = "remote-indexing")]
                BuildCpus::Fixed(num_threads) => *num_threads,
                BuildCpus::Permit {
                    state,
                    stopped,
                    lending: _,
                } => {
                    let mut state = state.lock();
                    let cancelled = || {
                        OperationError::cancelled(
                            "index build cancelled while waiting for CPU budget",
                        )
                    };
                    match state.pool_request {
                        PoolRequest::NotYet | PoolRequest::Granted => {}
                        PoolRequest::Cancelled => return Err(cancelled()),
                    }
                    if !state.permit.restore_cpu(stopped) {
                        state.pool_request = PoolRequest::Cancelled;
                        return Err(cancelled());
                    }
                    state.pool_request = PoolRequest::Granted;
                    state.permit.num_cpus as usize
                }
            };
            build_thread_pool(num_threads.max(1))
        })
    }

    /// The build waits for work done elsewhere: keep one CPU, for what is still done here
    /// meanwhile, and give the others back to the budget.
    ///
    /// Does nothing once the pool was asked for: its threads are counted by the CPUs held.
    /// Nor if the build must not lend, see [`CpuLending::Never`].
    #[cfg(feature = "remote-indexing")]
    pub fn lend_cpus(&self) {
        match &self.cpus {
            #[cfg(feature = "remote-indexing")]
            BuildCpus::Fixed(_) => {}
            BuildCpus::Permit {
                state,
                stopped: _,
                lending,
            } => {
                let mut state = state.lock();
                match (lending, state.pool_request) {
                    (CpuLending::Allowed, PoolRequest::NotYet) => state.permit.lend_cpu(1),
                    (CpuLending::Allowed, PoolRequest::Granted | PoolRequest::Cancelled)
                    | (CpuLending::Never, _) => {}
                }
            }
        }
    }
}

#[cfg(all(test, feature = "remote-indexing"))]
mod tests {
    use common::budget::ResourceBudget;

    use super::*;

    /// A build on a segment that holds a GPU keeps its CPUs: a build that took them and
    /// then waited for the GPU would never give them back.
    #[test]
    fn cpus_are_lent_only_where_allowed() {
        let budget = ResourceBudget::new(4, 4);
        let stopped = AtomicBool::new(false);

        let mut permit = budget.try_acquire(4, 0).unwrap();
        let pool = BuildPool::for_permit(&mut permit, &stopped, CpuLending::Never);
        pool.lend_cpus();
        assert!(!budget.has_budget_exact(1, 0));
        drop(pool);

        let pool = BuildPool::for_permit(&mut permit, &stopped, CpuLending::Allowed);
        pool.lend_cpus();
        assert!(budget.has_budget_exact(3, 0));
    }

    /// The CPUs behind the threads of the pool stay with the build.
    #[test]
    fn cpus_are_not_lent_once_the_pool_was_asked_for() {
        let budget = ResourceBudget::new(4, 4);
        let stopped = AtomicBool::new(false);
        let mut permit = budget.try_acquire(4, 0).unwrap();
        let pool = BuildPool::for_permit(&mut permit, &stopped, CpuLending::Allowed);

        pool.lend_cpus();
        assert_eq!(pool.get().unwrap().current_num_threads(), 4);
        pool.lend_cpus();
        assert!(!budget.has_budget_exact(1, 0));
    }

    /// A build stopped while it takes its CPUs back holds none. Asking again must not give
    /// it a pool.
    #[test]
    fn cancelled_pool_request_stays_cancelled() {
        let budget = ResourceBudget::new(2, 2);
        let stopped = AtomicBool::new(false);
        let mut permit = budget.try_acquire(2, 0).unwrap();
        let pool = BuildPool::for_permit(&mut permit, &stopped, CpuLending::Allowed);
        pool.lend_cpus();
        // Another task takes the lent CPU, so there is nothing to take back
        let other = budget.try_acquire(2, 0).unwrap();

        stopped.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(pool.get().is_err());
        assert!(pool.get().is_err());
        pool.lend_cpus();

        drop(pool);
        assert_eq!((permit.num_cpus, permit.full_cpus()), (0, 0));
        drop(other);
        drop(permit);
        assert!(budget.has_budget_exact(2, 0));
    }
}
