//! Process-wide registry of remote indexing tasks (§4.4).
//!
//! The optimizer thread registers a task and waits on it; the `IndexingTask` gRPC service
//! serves the indexer through the same registry, by token. A token gives access to one vector
//! of one segment under construction only, and is revoked on any terminal state.

use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use atomic_refcell::AtomicRefCell;
use bitvec::vec::BitVec;
use common::generic_consts::Sequential;
use common::types::PointOffsetType;
use parking_lot::{Condvar, Mutex, RwLock};
use rand::RngExt as _;
use uuid::Uuid;

use super::blocks::{BlockStream, BlocksBatch};
use super::encoding::RangeEncoder;
use super::metrics::REMOTE_INDEXING_METRICS;
use super::upload_cpus::UploadCpus;
use super::wire::{GraphLimits, RemoteGraphParams, VectorSource, WireGraph};
use crate::common::operation_error::OperationError;
use crate::vector_storage::quantized::quantized_vectors::QuantizedVectors;
use crate::vector_storage::{VectorStorageEnum, VectorStorageRead};

/// One-time task token: 256 random bits. Sent as hex in a metadata header.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskToken([u8; 32]);

impl TaskToken {
    pub fn random() -> Self {
        let mut bytes = [0u8; 32];
        rand::rng().fill(&mut bytes);
        Self(bytes)
    }

    pub fn to_hex(&self) -> String {
        self.0.iter().map(|b| format!("{b:02x}")).collect()
    }

    pub fn from_hex(hex: &str) -> Option<Self> {
        let hex = hex.trim();
        if hex.len() != 64 || !hex.is_ascii() {
            return None;
        }
        let mut bytes = [0u8; 32];
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
        }
        Some(Self(bytes))
    }
}

/// Never print the token itself.
impl fmt::Debug for TaskToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TaskToken({}..)", &self.to_hex()[..6])
    }
}

/// Why a request on a token is refused.
#[derive(Debug, thiserror::Error)]
pub enum RemoteTaskError {
    /// Unknown, revoked or finished token. Says nothing more, so tokens cannot be probed.
    #[error("invalid or revoked indexing task token")]
    PermissionDenied,
    #[error("invalid request: {0}")]
    InvalidArgument(String),
    /// The request comes too early, e.g. a graph uploaded before the payload blocks finished.
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Internal(String),
}

impl From<OperationError> for RemoteTaskError {
    fn from(err: OperationError) -> Self {
        RemoteTaskError::Internal(err.to_string())
    }
}

/// What a task gives access to, for logs and billing.
#[derive(Debug, Clone)]
pub struct TaskScope {
    /// The vector index directory of the segment under construction.
    pub index_path: PathBuf,
    pub vector_name: String,
}

/// What the indexer reads with `GetTask`.
#[derive(Debug, Clone)]
pub struct TaskDescription {
    pub task_id: Uuid,
    pub params: RemoteGraphParams,
}

/// Progress reported with a heartbeat.
#[derive(Debug, Clone, Default)]
pub struct TaskProgress {
    pub phase: String,
    pub done: u64,
    pub total: u64,
}

/// Reply to a heartbeat (D6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatAction {
    Continue,
    Cancel,
}

/// How a task ended, as seen by the waiting builder.
#[derive(Debug)]
pub enum TaskOutcome {
    /// The indexer uploaded a graph that passed validation.
    Graph(WireGraph),
    /// The indexer reported a failure.
    Failed(String),
    /// The uploaded graph did not pass validation.
    Rejected(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TaskStatus {
    /// Submitted, the indexer has not called `GetTask` yet.
    Queued,
    /// The indexer is working on it.
    Running,
    /// Terminal: the outcome is in `TaskInner::outcome`.
    Finished,
}

struct TaskInner {
    status: TaskStatus,
    /// Renewed by every call from the indexer (D6).
    last_seen: Instant,
    progress: TaskProgress,
    outcome: Option<TaskOutcome>,
    queued_at: Instant,
    started_at: Option<Instant>,
}

/// State of one registered task. Owned by the registry and by the builder's [`TaskHandle`].
pub struct TaskState {
    task_id: Uuid,
    scope: TaskScope,
    description: TaskDescription,
    /// Payload blocks, appended by core while the indexer builds. Shared by all attempts.
    blocks: Arc<BlockStream>,
    /// Read-only: writes to the segment go to the proxies while it is built (§4.4).
    /// Taken on revoke, under the write lock, which waits for reads in flight: the segment
    /// builder must be the only owner again once the task ends (graph-inline finalization).
    vector_storage: RwLock<Option<Arc<AtomicRefCell<VectorStorageEnum>>>>,
    /// For [`VectorSource::Quantized`]: the quantized vectors whose codes are served instead
    /// of the vectors. Taken on revoke, like `vector_storage`.
    quantized_vectors: RwLock<Option<SharedQuantizedVectors>>,
    /// For [`VectorSource::Storage`]: encodes the vectors of `vector_storage` as served. Taken on
    /// revoke, like `vector_storage`.
    encoder: RwLock<Option<Arc<RangeEncoder>>>,
    /// For tasks with an encoder of a build that lent its CPUs: the CPUs taken for encoding
    /// while the indexer reads. Released once the last vector is served, and on revoke.
    upload_cpus: Option<UploadCpus>,
    /// One flag per point: set if the point is not linked (deleted, or without vector).
    deleted: Arc<BitVec>,
    inner: Mutex<TaskInner>,
    finished: Condvar,
    bytes_served: AtomicU64,
    /// Done counter of the progress phase shown in the optimizations view.
    progress_counter: Mutex<Option<Arc<AtomicU64>>>,
}

impl TaskState {
    pub fn task_id(&self) -> Uuid {
        self.task_id
    }

    pub fn scope(&self) -> &TaskScope {
        &self.scope
    }

    pub fn bytes_served(&self) -> u64 {
        self.bytes_served.load(Ordering::Relaxed)
    }

    fn touch(&self) {
        self.inner.lock().last_seen = Instant::now();
    }
}

/// Why a token was revoked, kept for a while so that a late heartbeat gets `CANCEL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tombstone {
    /// Core gave up on the task: stopped, timed out, or the builder is gone.
    Cancelled,
    /// The task finished: uploaded or failed.
    Finished,
}

/// How long revoked tokens answer heartbeats with `CANCEL` instead of `PERMISSION_DENIED`.
const TOMBSTONE_TTL: Duration = Duration::from_secs(600);

/// How long a `ReadPayloadBlocks` call waits for the next block before answering that it is
/// not ready: the indexer does not have to poll fast, and gets a block as soon as it is ready.
pub const BLOCKS_LONG_POLL: Duration = Duration::from_secs(5);

/// Max size of one `ReadVectors` chunk.
pub const READ_CHUNK_BYTES: usize = 1 << 20;

#[derive(Default)]
pub struct TaskRegistry {
    tasks: Mutex<HashMap<TaskToken, Arc<TaskState>>>,
    tombstones: Mutex<HashMap<TaskToken, (Instant, Tombstone)>>,
}

/// The registry of this process.
pub static REMOTE_INDEXING_TASKS: LazyLock<TaskRegistry> = LazyLock::new(TaskRegistry::default);

/// What the builder registers.
pub struct NewTask {
    pub scope: TaskScope,
    pub params: RemoteGraphParams,
    pub blocks: Arc<BlockStream>,
    pub vector_storage: Arc<AtomicRefCell<VectorStorageEnum>>,
    pub deleted: Arc<BitVec>,
    /// For [`VectorSource::Quantized`]: the quantized vectors whose codes `read_vectors`
    /// serves.
    pub quantized_vectors: Option<SharedQuantizedVectors>,
    /// For [`VectorSource::Storage`]: serve the vectors encoded by it, not as stored.
    pub(crate) encoder: Option<Arc<RangeEncoder>>,
    /// For tasks with an encoder of a build that lent its CPUs: the CPUs to encode on, taken
    /// while the indexer reads. Without it, the encoder uses the CPUs the build holds.
    pub(crate) upload_cpus: Option<UploadCpus>,
}

/// The quantized vectors of a segment under construction, as the vector index holds them.
pub type SharedQuantizedVectors = Arc<AtomicRefCell<Option<QuantizedVectors>>>;

impl TaskRegistry {
    /// Register a task under a new token. The task is revoked when the handle is dropped.
    #[must_use = "dropping the handle revokes the task"]
    pub fn register(&'static self, task: NewTask) -> TaskHandle {
        let NewTask {
            scope,
            params,
            blocks,
            vector_storage,
            deleted,
            quantized_vectors,
            encoder,
            upload_cpus,
        } = task;
        let task_id = Uuid::new_v4();
        let now = Instant::now();
        let state = Arc::new(TaskState {
            task_id,
            scope,
            description: TaskDescription { task_id, params },
            blocks,
            vector_storage: RwLock::new(Some(vector_storage)),
            quantized_vectors: RwLock::new(quantized_vectors),
            encoder: RwLock::new(encoder),
            upload_cpus,
            deleted,
            inner: Mutex::new(TaskInner {
                status: TaskStatus::Queued,
                last_seen: now,
                progress: TaskProgress::default(),
                outcome: None,
                queued_at: now,
                started_at: None,
            }),
            finished: Condvar::new(),
            bytes_served: AtomicU64::new(0),
            progress_counter: Mutex::new(None),
        });
        let token = TaskToken::random();
        self.tasks.lock().insert(token, state.clone());
        REMOTE_INDEXING_METRICS
            .tasks_registered
            .fetch_add(1, Ordering::Relaxed);
        TaskHandle {
            registry: self,
            token,
            state,
        }
    }

    fn get(&self, token: &TaskToken) -> Result<Arc<TaskState>, RemoteTaskError> {
        self.tasks
            .lock()
            .get(token)
            .cloned()
            .ok_or(RemoteTaskError::PermissionDenied)
    }

    fn revoke(&self, token: &TaskToken, reason: Tombstone) {
        let removed = self.tasks.lock().remove(token);
        if let Some(state) = removed {
            // Waits for reads in flight
            state.vector_storage.write().take();
            state.quantized_vectors.write().take();
            state.encoder.write().take();
            if let Some(upload_cpus) = &state.upload_cpus {
                upload_cpus.release();
            }
            let mut tombstones = self.tombstones.lock();
            let now = Instant::now();
            tombstones.retain(|_, (at, _)| now.duration_since(*at) < TOMBSTONE_TTL);
            tombstones.insert(*token, (now, reason));
        }
    }

    /// Number of live tasks.
    pub fn len(&self) -> usize {
        self.tasks.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // --- Indexer side, called by the gRPC service ---

    /// The tombstone of a token revoked less than [`TOMBSTONE_TTL`] ago. An expired one is
    /// removed here: cleanup in `revoke` only runs when another task is revoked.
    fn tombstone(&self, token: &TaskToken) -> Option<Tombstone> {
        let mut tombstones = self.tombstones.lock();
        let (at, reason) = *tombstones.get(token)?;
        if at.elapsed() < TOMBSTONE_TTL {
            Some(reason)
        } else {
            tombstones.remove(token);
            None
        }
    }

    /// Refuse a token that no handler would accept: neither a live task nor a recently
    /// cancelled one, whose heartbeat answers `CANCEL`. Checked before a request is decoded,
    /// so a caller without such a token cannot make core decode a message.
    pub fn check_token(&self, token: &TaskToken) -> Result<(), RemoteTaskError> {
        if self.tasks.lock().contains_key(token) {
            return Ok(());
        }
        match self.tombstone(token) {
            Some(Tombstone::Cancelled) => Ok(()),
            Some(Tombstone::Finished) | None => Err(RemoteTaskError::PermissionDenied),
        }
    }

    /// `GetTask`: the task parameters and the block plan. Marks the task as running.
    pub fn get_task(&self, token: &TaskToken) -> Result<TaskDescription, RemoteTaskError> {
        let state = self.get(token)?;
        let mut inner = state.inner.lock();
        let now = Instant::now();
        inner.last_seen = now;
        if inner.status == TaskStatus::Queued {
            inner.status = TaskStatus::Running;
            inner.started_at = Some(now);
            REMOTE_INDEXING_METRICS.queued_time_ms.fetch_add(
                now.duration_since(inner.queued_at).as_millis() as u64,
                Ordering::Relaxed,
            );
        }
        Ok(state.description.clone())
    }

    /// `ReadVectors`: the vectors from `start`, until `end` or about [`READ_CHUNK_BYTES`]:
    /// their storage-native bytes, their codes from the task's encoder, or their quantized codes
    /// for [`VectorSource::Quantized`].
    /// An empty entry means the point has no vector, or is not linked. Returns the vectors and
    /// the offset to continue from.
    ///
    /// Reads from storage, which may do IO: call from a blocking thread.
    pub fn read_vectors(
        &self,
        token: &TaskToken,
        start: PointOffsetType,
        end: PointOffsetType,
    ) -> Result<(Vec<Vec<u8>>, PointOffsetType), RemoteTaskError> {
        let state = self.get(token)?;
        state.touch();
        let point_count = state.description.params.point_count as PointOffsetType;
        let end = end.min(point_count);
        if start > end {
            return Err(RemoteTaskError::InvalidArgument(format!(
                "range {start}..{end} out of 0..{point_count}"
            )));
        }
        // Serving the indexer is not a request: nothing to measure
        let _scope = common::ambient::unmeasured_guard(common::reason::reason(
            "remote indexing reads, not a request",
        ));
        let (vectors, next) = match state.description.params.vector_source {
            VectorSource::Storage => {
                let guard = state.vector_storage.read();
                let Some(storage) = guard.as_ref() else {
                    return Err(RemoteTaskError::PermissionDenied);
                };
                let storage = storage.borrow();
                match state.encoder.read().as_ref() {
                    Some(encoder) => {
                        // The CPU the build keeps prepares the payload blocks until they are
                        // all streamed, then it encodes too
                        let build_cpu = usize::from(state.blocks.is_finished());
                        let threads = match &state.upload_cpus {
                            Some(upload_cpus) => upload_cpus.take() + build_cpu,
                            // The build lent nothing: it encodes on the CPUs it holds
                            None => encoder.max_threads() - 1 + build_cpu,
                        };
                        let chunk = read_encoded_chunk(
                            &state.deleted,
                            start,
                            end,
                            encoder.code_size(),
                            |points| encoder.encode(&storage, points, threads),
                        )?;
                        // The indexer read the last vector: the CPUs go back to the budget
                        if chunk.1 >= point_count
                            && let Some(upload_cpus) = &state.upload_cpus
                        {
                            upload_cpus.release();
                        }
                        chunk
                    }
                    None => read_chunk(&state.deleted, start, end, |point| {
                        Ok(storage
                            .vector_bytes_opt::<Sequential>(point)?
                            .unwrap_or_default())
                    })?,
                }
            }
            VectorSource::Quantized => {
                let guard = state.quantized_vectors.read();
                let Some(quantized) = guard.as_ref() else {
                    return Err(RemoteTaskError::PermissionDenied);
                };
                let quantized = quantized.borrow();
                let Some(quantized) = quantized.as_ref() else {
                    return Err(RemoteTaskError::Internal(
                        "quantized vectors are gone".to_string(),
                    ));
                };
                read_chunk(&state.deleted, start, end, |point| {
                    Ok(quantized.remote_code(point).into_owned())
                })?
            }
        };
        let size: usize = vectors.iter().map(|bytes| bytes.len().max(1)).sum();
        state.bytes_served.fetch_add(size as u64, Ordering::Relaxed);
        REMOTE_INDEXING_METRICS
            .bytes_served
            .fetch_add(size as u64, Ordering::Relaxed);
        Ok((vectors, next))
    }

    /// `ReadPayloadBlocks`: the payload blocks from sequence number `next`. Waits up to
    /// [`BLOCKS_LONG_POLL`] for core to prepare the next one before answering
    /// [`BlocksBatch::NotReady`].
    ///
    /// May block: call from a blocking thread.
    pub fn read_payload_blocks(
        &self,
        token: &TaskToken,
        next: u64,
    ) -> Result<BlocksBatch, RemoteTaskError> {
        let state = self.get(token)?;
        state.touch();
        let batch = state.blocks.read(next, BLOCKS_LONG_POLL);
        if let BlocksBatch::Blocks { first: _, blocks } = &batch {
            let size: usize = blocks
                .iter()
                .map(|block| block.points.len() * size_of::<PointOffsetType>())
                .sum();
            state.bytes_served.fetch_add(size as u64, Ordering::Relaxed);
            REMOTE_INDEXING_METRICS
                .bytes_served
                .fetch_add(size as u64, Ordering::Relaxed);
        }
        Ok(batch)
    }

    /// Start of `UploadGraph`: the number of points over all payload blocks, which bounds the
    /// size of the upload. An upload before core finished the blocks ends the task, as an
    /// invalid graph does.
    pub fn start_upload(&self, token: &TaskToken) -> Result<usize, RemoteTaskError> {
        let state = self.get(token)?;
        match state.blocks.finished_num_points() {
            Some(points) => Ok(points),
            None => Err(self.reject_early_upload(token, &state)),
        }
    }

    fn reject_early_upload(&self, token: &TaskToken, state: &TaskState) -> RemoteTaskError {
        let reason = "graph uploaded before the payload blocks finished".to_string();
        log::warn!("Remote indexing task {}: {reason}", state.task_id);
        REMOTE_INDEXING_METRICS
            .validation_failures
            .fetch_add(1, Ordering::Relaxed);
        self.finish(token, state, TaskOutcome::Rejected(reason.clone()));
        RemoteTaskError::FailedPrecondition(reason)
    }

    /// `Heartbeat`: renew the lease and report progress (D6). A revoked task answers `CANCEL`
    /// for a while, so the indexer stops promptly.
    pub fn heartbeat(
        &self,
        token: &TaskToken,
        progress: TaskProgress,
    ) -> Result<HeartbeatAction, RemoteTaskError> {
        let state = match self.get(token) {
            Ok(state) => state,
            Err(err) => {
                return match self.tombstone(token) {
                    Some(Tombstone::Cancelled) => Ok(HeartbeatAction::Cancel),
                    Some(Tombstone::Finished) | None => Err(err),
                };
            }
        };
        REMOTE_INDEXING_METRICS
            .heartbeats
            .fetch_add(1, Ordering::Relaxed);
        if let Some(counter) = state.progress_counter.lock().as_ref() {
            counter.store(progress.done, Ordering::Relaxed);
        }
        let mut inner = state.inner.lock();
        inner.last_seen = Instant::now();
        inner.progress = progress;
        Ok(HeartbeatAction::Continue)
    }

    /// `UploadGraph`: validate the graph and hand it to the waiting builder. Revokes the token
    /// whatever the outcome: a rejected graph is not retried on the same token.
    pub fn upload(&self, token: &TaskToken, graph: WireGraph) -> Result<(), RemoteTaskError> {
        let state = self.get(token)?;
        // The degree bounds depend on every block: the indexer reads them all before uploading
        let Some(plan) = state.blocks.finished_plan() else {
            return Err(self.reject_early_upload(token, &state));
        };
        let limits = GraphLimits::new(&state.description.params, &plan, &state.deleted);
        let _scope = common::ambient::unmeasured_guard(common::reason::reason(
            "remote indexing upload, not a request",
        ));
        if let Err(err) = graph.validate(&limits) {
            return Err(self.reject(token, &state, err.to_string()));
        }
        REMOTE_INDEXING_METRICS
            .graph_bytes_received
            .fetch_add(graph.size_bytes() as u64, Ordering::Relaxed);
        self.finish(token, &state, TaskOutcome::Graph(graph));
        Ok(())
    }

    /// `UploadGraph` with a graph that is refused while it streams in, before it is whole.
    /// Ends the task like a graph that fails validation: building it again gives the same.
    pub fn reject_upload(&self, token: &TaskToken, reason: String) -> RemoteTaskError {
        match self.get(token) {
            Ok(state) => self.reject(token, &state, reason),
            Err(err) => err,
        }
    }

    fn reject(&self, token: &TaskToken, state: &TaskState, reason: String) -> RemoteTaskError {
        REMOTE_INDEXING_METRICS
            .validation_failures
            .fetch_add(1, Ordering::Relaxed);
        log::warn!(
            "Remote indexing task {} uploaded an invalid graph: {reason}",
            state.task_id,
        );
        self.finish(token, state, TaskOutcome::Rejected(reason.clone()));
        RemoteTaskError::InvalidArgument(reason)
    }

    /// `Fail`: the indexer gives up on the task.
    pub fn fail(&self, token: &TaskToken, reason: String) -> Result<(), RemoteTaskError> {
        let state = self.get(token)?;
        log::warn!(
            "Remote indexing task {} failed on the indexer: {reason}",
            state.task_id,
        );
        self.finish(token, &state, TaskOutcome::Failed(reason));
        Ok(())
    }

    fn finish(&self, token: &TaskToken, state: &TaskState, outcome: TaskOutcome) {
        {
            let mut inner = state.inner.lock();
            if inner.status == TaskStatus::Finished {
                return;
            }
            inner.status = TaskStatus::Finished;
            inner.outcome = Some(outcome);
        }
        self.revoke(token, Tombstone::Finished);
        state.finished.notify_all();
    }
}

/// The bytes of the points from `start`, until `end` or about [`READ_CHUNK_BYTES`], read with
/// `read`; empty for points not linked. Returns them and the offset to continue from.
fn read_chunk(
    deleted: &BitVec,
    start: PointOffsetType,
    end: PointOffsetType,
    mut read: impl FnMut(PointOffsetType) -> Result<Vec<u8>, OperationError>,
) -> Result<(Vec<Vec<u8>>, PointOffsetType), RemoteTaskError> {
    let mut vectors = Vec::new();
    let mut size = 0;
    let mut next = start;
    while next < end && size < READ_CHUNK_BYTES {
        let bytes = if deleted[next as usize] {
            // Not linked: no need to send it
            Vec::new()
        } else {
            read(next)?
        };
        size += bytes.len().max(1);
        vectors.push(bytes);
        next += 1;
    }
    Ok((vectors, next))
}

/// Like [`read_chunk`], with codes of `code_size` bytes that `encode` makes for the points to
/// link, all in one call, in order. The chunk ends where `read_chunk`'s would.
fn read_encoded_chunk(
    deleted: &BitVec,
    start: PointOffsetType,
    end: PointOffsetType,
    code_size: usize,
    encode: impl FnOnce(&[PointOffsetType]) -> Result<Vec<Vec<u8>>, OperationError>,
) -> Result<(Vec<Vec<u8>>, PointOffsetType), RemoteTaskError> {
    let mut linked = Vec::new();
    let mut size = 0;
    let mut next = start;
    while next < end && size < READ_CHUNK_BYTES {
        if deleted[next as usize] {
            // Not linked: no need to send it
            size += 1;
        } else {
            size += code_size.max(1);
            linked.push(next);
        }
        next += 1;
    }
    let codes = encode(&linked)?;
    if codes.len() != linked.len() {
        return Err(RemoteTaskError::Internal(format!(
            "{} codes for {} points",
            codes.len(),
            linked.len(),
        )));
    }
    let mut codes = codes.into_iter();
    let vectors = (start..next)
        .map(|point| {
            if deleted[point as usize] {
                Vec::new()
            } else {
                codes.next().unwrap_or_default()
            }
        })
        .collect();
    Ok((vectors, next))
}

/// Why waiting on a task ended without an outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitInterrupt {
    /// The `stopped` flag was set.
    Stopped,
    /// No call from the indexer within the lease.
    LeaseExpired,
    /// The indexer did not fetch the task within the queue lease.
    QueueTimeout,
}

/// The builder's side of a task. Revokes the token when dropped.
#[must_use = "dropping the handle revokes the task"]
pub struct TaskHandle {
    registry: &'static TaskRegistry,
    token: TaskToken,
    state: Arc<TaskState>,
}

impl TaskHandle {
    pub fn token(&self) -> TaskToken {
        self.token
    }

    pub fn task_id(&self) -> Uuid {
        self.state.task_id
    }

    pub fn state(&self) -> &Arc<TaskState> {
        &self.state
    }

    /// Mirror heartbeat progress into this counter.
    pub fn set_progress_counter(&self, counter: Arc<AtomicU64>) {
        *self.state.progress_counter.lock() = Some(counter);
    }

    /// Block until the task finishes, `should_stop` returns true, or no call from the indexer
    /// arrives within the lease (D6: there is no hard deadline): `queue_lease` until the
    /// indexer fetches the task, `lease` after. Wakes up every `poll` to check.
    pub fn wait(
        &self,
        queue_lease: Duration,
        lease: Duration,
        poll: Duration,
        should_stop: impl Fn() -> bool,
    ) -> Result<TaskOutcome, WaitInterrupt> {
        let mut inner = self.state.inner.lock();
        loop {
            if let Some(outcome) = inner.outcome.take() {
                if let Some(started) = inner.started_at {
                    REMOTE_INDEXING_METRICS
                        .running_time_ms
                        .fetch_add(started.elapsed().as_millis() as u64, Ordering::Relaxed);
                }
                return Ok(outcome);
            }
            if should_stop() {
                return Err(WaitInterrupt::Stopped);
            }
            match inner.status {
                TaskStatus::Queued if inner.last_seen.elapsed() > queue_lease => {
                    return Err(WaitInterrupt::QueueTimeout);
                }
                TaskStatus::Running if inner.last_seen.elapsed() > lease => {
                    return Err(WaitInterrupt::LeaseExpired);
                }
                TaskStatus::Queued | TaskStatus::Running | TaskStatus::Finished => {}
            }
            self.state.finished.wait_for(&mut inner, poll);
        }
    }

    /// Last progress reported by the indexer.
    pub fn progress(&self) -> TaskProgress {
        self.state.inner.lock().progress.clone()
    }
}

impl Drop for TaskHandle {
    fn drop(&mut self) {
        // Only still registered if the builder gave up: stopped, lease expired, or error
        self.registry.revoke(&self.token, Tombstone::Cancelled);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_types::vectors::VectorRef;
    use crate::index::hnsw_index::graph_algorithm::MainGraphAlgorithm;
    use crate::index::hnsw_index::remote::wire::{
        HnswBuildParams, PlannedBlock, RemoteIndexParams, VECTOR_REPRESENTATION_STORAGE_NATIVE,
        VectorSource,
    };
    use crate::types::{Distance, VectorStorageDatatype};
    use crate::vector_storage::VectorStorage as _;
    use crate::vector_storage::dense::volatile_dense_vector_storage::new_volatile_dense_vector_storage;

    fn finished_blocks() -> BlockStream {
        let blocks = BlockStream::default();
        blocks.finish();
        blocks
    }

    fn new_task(point_count: usize) -> (NewTask, Arc<AtomicRefCell<VectorStorageEnum>>) {
        let mut storage = new_volatile_dense_vector_storage(2, Distance::Dot);
        for i in 0..point_count {
            let v = [i as f32, 1.0];
            storage
                .insert_vector(i as PointOffsetType, VectorRef::from(&v[..]))
                .unwrap();
        }
        let storage = Arc::new(AtomicRefCell::new(storage));
        let mut deleted = BitVec::repeat(false, point_count);
        deleted.set(1, true);
        let task = NewTask {
            scope: TaskScope {
                index_path: PathBuf::from("/tmp/x"),
                vector_name: String::new(),
            },
            params: RemoteGraphParams {
                vector_name: String::new(),
                dim: 2,
                datatype: VectorStorageDatatype::Float32,
                distance: Distance::Dot,
                multivector_config: None,
                index: RemoteIndexParams::Hnsw(HnswBuildParams {
                    m: 4,
                    m0: 8,
                    ef_construct: 8,
                    entry_points_num: 1,
                    payload_m: 4,
                    payload_m0: 8,
                    payload_indexes: 0,
                    main_graph: MainGraphAlgorithm::Hnsw,
                }),
                point_count,
                vector_representation: VECTOR_REPRESENTATION_STORAGE_NATIVE.to_string(),
                vector_source: VectorSource::Storage,
                quantization: None,
                has_payload_blocks: false,
                max_block_wait: Duration::from_secs(1),
            },
            blocks: Arc::new(finished_blocks()),
            vector_storage: storage.clone(),
            deleted: Arc::new(deleted),
            quantized_vectors: None,
            encoder: None,
            upload_cpus: None,
        };
        (task, storage)
    }

    /// Encoded reads end their chunks where storage reads do: a real build reads its vectors in
    /// many chunks.
    #[test]
    fn encoded_chunks_end_where_storage_chunks_end() {
        // About 3 codes per chunk, every third point not linked
        let code_size = READ_CHUNK_BYTES / 3 + 1;
        let deleted: BitVec = (0..10).map(|point| point % 3 == 1).collect();
        let code = |point: PointOffsetType| vec![point as u8; code_size];
        let (mut start, mut chunks) = (0, 0);
        while start < 10 {
            let plain = read_chunk(&deleted, start, 10, |point| Ok(code(point))).unwrap();
            let encoded = read_encoded_chunk(&deleted, start, 10, code_size, |points| {
                Ok(points.iter().map(|&point| code(point)).collect())
            })
            .unwrap();
            assert_eq!(encoded, plain);
            assert!(plain.1 > start);
            (start, chunks) = (plain.1, chunks + 1);
        }
        assert!(chunks >= 3, "{chunks} chunks");
    }
    /// An encoded upload holds the CPUs it took from one read to the next, and gives them back
    /// once the last vector is served, or when the task is revoked midway.
    #[test]
    fn upload_cpus_are_held_until_the_last_vector() {
        let budget = common::budget::ResourceBudget::new(4, 4);
        let free = |cpus| budget.has_budget_exact(cpus, 0) && !budget.has_budget_exact(cpus + 1, 0);
        let encoded_task = || {
            let (mut task, _storage) = new_task(5);
            task.encoder = Some(Arc::new(RangeEncoder::turbo8(2, Distance::Dot, 4)));
            task.upload_cpus = Some(UploadCpus::new(budget.clone(), 3));
            REMOTE_INDEXING_TASKS.register(task)
        };

        let handle = encoded_task();
        let token = handle.token();
        REMOTE_INDEXING_TASKS.read_vectors(&token, 0, 2).unwrap();
        assert!(free(1), "CPUs not held between reads");
        let (_, next) = REMOTE_INDEXING_TASKS.read_vectors(&token, 2, 5).unwrap();
        assert_eq!(next, 5);
        assert!(free(4), "CPUs not given back after the last vector");

        let handle = encoded_task();
        REMOTE_INDEXING_TASKS
            .read_vectors(&handle.token(), 0, 2)
            .unwrap();
        assert!(free(1));
        // Revokes the token
        drop(handle);
        assert!(free(4), "CPUs not given back on revoke");
    }

    #[test]
    fn token_lifecycle() {
        let (task, storage) = new_task(5);
        let handle = REMOTE_INDEXING_TASKS.register(task);
        let token = handle.token();
        assert_eq!(Arc::strong_count(&storage), 2);

        REMOTE_INDEXING_TASKS.check_token(&token).unwrap();
        let description = REMOTE_INDEXING_TASKS.get_task(&token).unwrap();
        assert_eq!(description.task_id, handle.task_id());
        let (vectors, next) = REMOTE_INDEXING_TASKS.read_vectors(&token, 0, 100).unwrap();
        assert_eq!(next, 5);
        assert_eq!(vectors.len(), 5);
        assert_eq!(vectors[0].len(), 8);
        assert!(vectors[1].is_empty(), "deleted points are not served");
        assert_eq!(
            REMOTE_INDEXING_TASKS
                .heartbeat(&token, TaskProgress::default())
                .unwrap(),
            HeartbeatAction::Continue
        );

        // Unknown tokens learn nothing
        let other = TaskToken::random();
        assert!(matches!(
            REMOTE_INDEXING_TASKS.check_token(&other),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.get_task(&other),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.heartbeat(&other, TaskProgress::default()),
            Err(RemoteTaskError::PermissionDenied)
        ));

        // Core gives up: heartbeat says CANCEL, everything else is denied, storage released
        drop(handle);
        assert_eq!(Arc::strong_count(&storage), 1);
        REMOTE_INDEXING_TASKS.check_token(&token).unwrap();
        assert_eq!(
            REMOTE_INDEXING_TASKS
                .heartbeat(&token, TaskProgress::default())
                .unwrap(),
            HeartbeatAction::Cancel
        );
        assert!(matches!(
            REMOTE_INDEXING_TASKS.read_vectors(&token, 0, 1),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.upload(&token, WireGraph::default()),
            Err(RemoteTaskError::PermissionDenied)
        ));
    }

    #[test]
    fn expired_tombstone_is_denied() {
        let registry = TaskRegistry::default();
        let fresh = TaskToken::random();
        // One expired token per call: denying it also removes it, which would hide the other
        let expired_check = TaskToken::random();
        let expired_heartbeat = TaskToken::random();
        let now = Instant::now();
        let Some(expired_at) = now.checked_sub(TOMBSTONE_TTL + Duration::from_secs(1)) else {
            return; // Monotonic clock too close to its origin to backdate
        };
        {
            let mut tombstones = registry.tombstones.lock();
            tombstones.insert(fresh, (now, Tombstone::Cancelled));
            tombstones.insert(expired_check, (expired_at, Tombstone::Cancelled));
            tombstones.insert(expired_heartbeat, (expired_at, Tombstone::Cancelled));
        }

        // A recently cancelled task still passes and gets CANCEL
        registry.check_token(&fresh).unwrap();
        assert_eq!(
            registry.heartbeat(&fresh, TaskProgress::default()).unwrap(),
            HeartbeatAction::Cancel
        );

        // Past the TTL it is denied, even though no other task was revoked since
        assert!(matches!(
            registry.check_token(&expired_check),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            registry.heartbeat(&expired_heartbeat, TaskProgress::default()),
            Err(RemoteTaskError::PermissionDenied)
        ));
        let tombstones = registry.tombstones.lock();
        assert!(!tombstones.contains_key(&expired_check));
        assert!(!tombstones.contains_key(&expired_heartbeat));
    }

    #[test]
    fn finished_token_is_denied() {
        let (task, _storage) = new_task(3);
        let handle = REMOTE_INDEXING_TASKS.register(task);
        let token = handle.token();
        REMOTE_INDEXING_TASKS
            .fail(&token, "test".to_string())
            .unwrap();
        let outcome = handle.wait(
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(10),
            || false,
        );
        assert!(matches!(outcome, Ok(TaskOutcome::Failed(_))));
        // No handler accepts a finished token, so neither does the check before decoding
        assert!(matches!(
            REMOTE_INDEXING_TASKS.check_token(&token),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.heartbeat(&token, TaskProgress::default()),
            Err(RemoteTaskError::PermissionDenied)
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.fail(&token, "again".to_string()),
            Err(RemoteTaskError::PermissionDenied)
        ));
    }

    #[test]
    fn upload_before_blocks_finished_is_rejected() {
        let (mut task, _storage) = new_task(3);
        let blocks = Arc::new(BlockStream::default());
        blocks.push(
            "f",
            false,
            PlannedBlock {
                cardinality: 2,
                points: vec![0, 2],
            },
        );
        task.blocks = blocks.clone();
        let handle = REMOTE_INDEXING_TASKS.register(task);
        let token = handle.token();

        let batch = REMOTE_INDEXING_TASKS
            .read_payload_blocks(&token, 0)
            .unwrap();
        assert!(matches!(batch, BlocksBatch::Blocks { first: 0, ref blocks } if blocks.len() == 1));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.start_upload(&token),
            Err(RemoteTaskError::FailedPrecondition(_))
        ));
        assert!(matches!(
            REMOTE_INDEXING_TASKS.read_payload_blocks(&token, 1),
            Err(RemoteTaskError::PermissionDenied)
        ));
        let outcome = handle.wait(
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(10),
            || false,
        );
        assert!(matches!(outcome, Ok(TaskOutcome::Rejected(_))));
    }

    #[test]
    fn graph_refused_in_the_stream_ends_the_task() {
        let (task, _storage) = new_task(3);
        let handle = REMOTE_INDEXING_TASKS.register(task);
        let token = handle.token();

        assert!(matches!(
            REMOTE_INDEXING_TASKS.reject_upload(&token, "too many links".to_string()),
            RemoteTaskError::InvalidArgument(_)
        ));
        // The indexer reports the refused upload, which must not turn it into a retry
        assert!(matches!(
            REMOTE_INDEXING_TASKS.fail(&token, "upload refused".to_string()),
            Err(RemoteTaskError::PermissionDenied)
        ));
        let outcome = handle.wait(
            Duration::from_secs(1),
            Duration::from_secs(1),
            Duration::from_millis(10),
            || false,
        );
        assert!(matches!(outcome, Ok(TaskOutcome::Rejected(_))));
    }

    #[test]
    fn lease_expires_without_calls() {
        let (task, _storage) = new_task(3);
        let handle = REMOTE_INDEXING_TASKS.register(task);
        let poll = Duration::from_millis(10);
        let short = Duration::from_millis(50);
        let long = Duration::from_secs(5);
        // Queued: the queue lease applies
        let outcome = handle.wait(short, long, poll, || false);
        assert!(matches!(outcome, Err(WaitInterrupt::QueueTimeout)));
        let outcome = handle.wait(long, long, poll, || true);
        assert!(matches!(outcome, Err(WaitInterrupt::Stopped)));
        // Fetched: the heartbeat lease applies
        REMOTE_INDEXING_TASKS.get_task(&handle.token()).unwrap();
        let outcome = handle.wait(long, short, poll, || false);
        assert!(matches!(outcome, Err(WaitInterrupt::LeaseExpired)));
    }
}
