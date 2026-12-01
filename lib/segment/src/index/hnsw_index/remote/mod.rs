//! Remote indexing: the HNSW graph of one vector of a segment under construction is built by
//! an external indexing service, which may be shared between clusters and may have a GPU.
//!
//! Core side: `GraphBuilder::Remote` registers a task in [`registry::REMOTE_INDEXING_TASKS`],
//! submits it through the [`RemoteIndexer`] registered by the server, and waits for the graph.
//! The server exposes the registry to the indexer over internal gRPC.
//!
//! Indexer side: [`executor`] rebuilds a storage from what it reads and runs the same graph
//! builders as core. [`loopback`] wires both sides in-process, for tests and debugging.
//!
//! `lib/segment` has no gRPC: the server registers the transport as a [`RemoteIndexer`].

pub mod blocks;
pub mod executor;
pub mod layout;
pub mod loopback;
pub mod metrics;
pub mod registry;
pub mod submit_error;
pub mod wire;

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use parking_lot::RwLock;
use uuid::Uuid;

pub use self::registry::{TaskScope, TaskToken};
pub use self::submit_error::SubmitError;
use self::wire::RemoteIndexParams;
pub use crate::index::hnsw_index::entry_points::EntryPoint;

/// What to do when the remote build fails: the indexer is unreachable, reports a failure, the
/// lease expires, or the graph is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnFailure {
    /// Build locally right away.
    Local,
    /// Submit again with a new token, up to `max_retries` times, then build locally. A
    /// [`SubmitError::Permanent`] refusal is built locally right away, and so is a task the
    /// indexer uploaded an invalid graph for.
    Retry,
}

#[derive(Debug, Clone)]
pub struct RemoteIndexingConfig {
    /// Go remote only if the vector data of the vector name is at least this large (D11).
    pub min_index_size_bytes: usize,
    /// Heal an old graph locally only if it holds at least this share of the points of the
    /// new segment, from 0 to 1 (D12). Otherwise the segment is built remotely from scratch:
    /// healing a graph that covers few of the points costs about as much as a full build.
    pub min_healing_coverage: f64,
    /// Lease of a running task: it is given up if the indexer does not call within this
    /// time (D6).
    pub heartbeat_timeout: Duration,
    /// Lease of a submitted task until the indexer fetches it with `GetTask`. Separate from
    /// `heartbeat_timeout`, because nothing heartbeats a task waiting in a queue.
    pub queue_timeout: Duration,
    pub on_failure: OnFailure,
    /// Resubmissions with `OnFailure::Retry`.
    pub max_retries: u32,
    /// How long the indexer waits for the next payload block, while core prepares them,
    /// before it fails the task.
    pub max_block_wait: Duration,
}

/// A task as sent to the entry point (§4.8).
#[derive(Debug, Clone)]
pub struct TaskSubmission {
    pub task_id: Uuid,
    pub token: TaskToken,
    pub scope: TaskScope,
    /// Size of the vector data and number of points, for scheduling and billing.
    pub vector_bytes: u64,
    pub point_count: u64,
    /// The index to build: the entry point refuses what it does not build, or not that large,
    /// before any data moves.
    pub index: RemoteIndexParams,
    /// Graph formats core reads (D9).
    pub graph_format_versions: Vec<u32>,
    /// 0 for the first submission, then one more per retry.
    pub attempt: u32,
    /// Core gives the task up if no indexer fetches it by then (`queue_timeout`), so a queue
    /// in front of the indexers does not hand it out later.
    pub queue_deadline: SystemTime,
}

/// Hands tasks to the indexing service. Implemented by the server (gRPC `SubmitTask`, to an
/// indexer or a queue implementing it) and by [`loopback::LoopbackIndexer`].
pub trait RemoteIndexer: Send + Sync {
    fn config(&self) -> &RemoteIndexingConfig;

    /// Hand `task` to the entry point. Called from the optimizer thread, which may block, but
    /// never from an async context: implementations must not use the caller's runtime.
    /// Must return within bounded time.
    fn submit(&self, task: &TaskSubmission) -> Result<(), SubmitError>;

    /// Core no longer waits for task `task_id`, which no indexer may have fetched yet: tell
    /// the entry point, so that a queue drops it. Best effort and non-blocking: the token is
    /// revoked anyway. Called from the optimizer thread, like `submit`.
    fn cancel(&self, task_id: Uuid, token: &TaskToken) {
        let _ = (task_id, token);
    }
}

static REMOTE_INDEXER: RwLock<Option<Arc<dyn RemoteIndexer>>> = RwLock::new(None);

/// Whether new builds may go to the process-wide indexer. Switched at runtime, cluster-wide,
/// through the shared indexing API; the indexer and its config stay as configured.
static REMOTE_INDEXING_ENABLED: AtomicBool = AtomicBool::new(true);

/// The switch until it is set for the first time through the shared indexing API, from
/// `indexing_service.enabled_by_default` in the settings.
static REMOTE_INDEXING_ENABLED_BY_DEFAULT: AtomicBool = AtomicBool::new(true);

thread_local! {
    static THREAD_REMOTE_INDEXER: RefCell<Option<Arc<dyn RemoteIndexer>>> = const { RefCell::new(None) };
}

/// Register the process-wide indexer, at startup. `None` turns remote indexing off.
pub fn set_remote_indexer(indexer: Option<Arc<dyn RemoteIndexer>>) {
    *REMOTE_INDEXER.write() = indexer;
}

/// The indexer for builds on this thread: the one set by [`with_thread_remote_indexer`], or
/// the process-wide one.
pub fn remote_indexer() -> Option<Arc<dyn RemoteIndexer>> {
    THREAD_REMOTE_INDEXER
        .with_borrow(|indexer| indexer.clone())
        .or_else(|| REMOTE_INDEXER.read().clone())
}

/// Whether a process-wide indexer is configured, whether or not it is enabled.
pub fn remote_indexing_configured() -> bool {
    REMOTE_INDEXER.read().is_some()
}

/// Let new builds go to the process-wide indexer, or keep them local. Builds that already
/// went remote are not affected: they hold the indexer, and finish (or retry) with it.
pub fn set_remote_indexing_enabled(enabled: bool) {
    REMOTE_INDEXING_ENABLED.store(enabled, Ordering::Release);
}

/// Whether new builds may go to the process-wide indexer, see [`set_remote_indexing_enabled`].
pub fn remote_indexing_enabled() -> bool {
    REMOTE_INDEXING_ENABLED.load(Ordering::Acquire)
}

/// Whether new builds may go to the process-wide indexer until the switch is set for the
/// first time. Set at startup, before the switch is loaded.
pub fn set_remote_indexing_enabled_by_default(enabled: bool) {
    REMOTE_INDEXING_ENABLED_BY_DEFAULT.store(enabled, Ordering::Release);
}

/// See [`set_remote_indexing_enabled_by_default`].
pub fn remote_indexing_enabled_by_default() -> bool {
    REMOTE_INDEXING_ENABLED_BY_DEFAULT.load(Ordering::Acquire)
}

/// The indexer for a new build on this thread: like [`remote_indexer`], but `None` while
/// remote indexing is disabled. The switch applies to the process-wide indexer only: one set
/// by [`with_thread_remote_indexer`] is a test's own.
pub fn remote_indexer_for_new_build() -> Option<Arc<dyn RemoteIndexer>> {
    THREAD_REMOTE_INDEXER
        .with_borrow(|indexer| indexer.clone())
        .or_else(|| {
            if remote_indexing_enabled() {
                REMOTE_INDEXER.read().clone()
            } else {
                None
            }
        })
}

/// Run `f` with `indexer` used by builds on this thread only. For tests, which share the
/// process with other builds.
pub fn with_thread_remote_indexer<T>(indexer: Arc<dyn RemoteIndexer>, f: impl FnOnce() -> T) -> T {
    struct Reset(Option<Arc<dyn RemoteIndexer>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            THREAD_REMOTE_INDEXER.set(self.0.take());
        }
    }
    let _reset = Reset(THREAD_REMOTE_INDEXER.replace(Some(indexer)));
    f()
}
