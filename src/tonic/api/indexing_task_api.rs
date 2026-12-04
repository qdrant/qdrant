//! `qdrant.IndexingTask`: serves remote indexing tasks to an indexing service (§4.5).
//!
//! Authorization is the one-time task token in the `x-qdrant-indexing-token` header, checked
//! here, so it holds whether or not the internal port has an auth layer. The auth layer lets
//! these paths through without an API key, which the indexer does not have.
//! [`token_interceptor`] checks the token before a request is decoded.

use std::pin::Pin;
use std::time::Duration;

use api::grpc::qdrant::indexing_task_server::IndexingTask;
use api::grpc::qdrant::{
    FailIndexingTaskRequest, FailIndexingTaskResponse, GetIndexingTaskRequest,
    IndexingHeartbeatRequest, IndexingHeartbeatResponse, IndexingPayloadBlocksBatch,
    IndexingTaskDescription, IndexingVectorsChunk, ReadIndexingPayloadBlocksRequest,
    ReadIndexingVectorsRequest, UploadIndexingGraphRequest, UploadIndexingGraphResponse,
};
use api::grpc::remote_indexing::{
    GraphAssembler, INDEXING_TOKEN_HEADER, blocks_batch_to_grpc, heartbeat_action_to_grpc,
    heartbeat_from_grpc, task_description_to_grpc,
};
use futures::Stream;
use segment::index::hnsw_index::remote::registry::{
    REMOTE_INDEXING_TASKS, RemoteTaskError, TaskDescription, TaskToken,
};
use segment::index::hnsw_index::remote::remote_indexer;
use segment::index::hnsw_index::remote::wire::{
    RemoteIndexParams, SUPPORTED_GRAPH_FORMAT_VERSIONS, max_entry_points,
};
use tonic::{Request, Response, Status, Streaming, async_trait};

/// How long an upload may go without a message, if no remote indexer is configured to say.
const DEFAULT_UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Upper bound on the links of an uploaded graph, before validation applies the exact
/// per-point limits: on every point `m0` on level 0 and `m` above, which upper levels stay
/// within since they hold a fraction of the points, plus `payload_m0` per planned block a
/// point is in.
fn max_upload_links(description: &TaskDescription, block_points: usize) -> usize {
    let params = &description.params;
    let RemoteIndexParams::Hnsw(hnsw) = &params.index;
    params
        .point_count
        .saturating_mul(hnsw.m0 + hnsw.m)
        .saturating_add(hnsw.payload_m0.saturating_mul(block_points))
}

#[derive(Default)]
pub struct IndexingTaskService;

fn token<T>(request: &Request<T>) -> Result<TaskToken, Status> {
    request
        .metadata()
        .get(INDEXING_TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(TaskToken::from_hex)
        .ok_or_else(|| Status::permission_denied("invalid or revoked indexing task token"))
}

/// Refuse a request without a valid task token before its message is decoded. The service
/// has no message size limit, so otherwise any caller could make core decompress and decode
/// a message of any size.
pub fn token_interceptor(request: Request<()>) -> Result<Request<()>, Status> {
    REMOTE_INDEXING_TASKS
        .check_token(&token(&request)?)
        .map_err(status)?;
    Ok(request)
}

fn status(err: RemoteTaskError) -> Status {
    match err {
        RemoteTaskError::PermissionDenied => Status::permission_denied(err.to_string()),
        RemoteTaskError::InvalidArgument(msg) => Status::invalid_argument(msg),
        RemoteTaskError::FailedPrecondition(msg) => Status::failed_precondition(msg),
        RemoteTaskError::Internal(msg) => Status::internal(msg),
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, RemoteTaskError> + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|err| Status::internal(format!("task panicked: {err}")))?
        .map_err(status)
}

/// End the task of a graph the assembler refuses, as an invalid graph. Off the async runtime:
/// ending a task waits for the reads in flight.
async fn reject_upload(token: TaskToken, reason: String) -> Status {
    match tokio::task::spawn_blocking(move || REMOTE_INDEXING_TASKS.reject_upload(&token, reason))
        .await
    {
        Ok(err) => status(err),
        Err(err) => Status::internal(format!("task panicked: {err}")),
    }
}

type VectorsStream = Pin<Box<dyn Stream<Item = Result<IndexingVectorsChunk, Status>> + Send>>;

fn receiver_stream<T: Send + 'static>(
    receiver: tokio::sync::mpsc::Receiver<Result<T, Status>>,
) -> Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>> {
    Box::pin(futures::stream::unfold(
        receiver,
        |mut receiver| async move { receiver.recv().await.map(|item| (item, receiver)) },
    ))
}

#[async_trait]
impl IndexingTask for IndexingTaskService {
    async fn get_task(
        &self,
        request: Request<GetIndexingTaskRequest>,
    ) -> Result<Response<IndexingTaskDescription>, Status> {
        let token = token(&request)?;
        let description = REMOTE_INDEXING_TASKS.get_task(&token).map_err(status)?;
        let response = task_description_to_grpc(&description, SUPPORTED_GRAPH_FORMAT_VERSIONS)
            .map_err(Status::internal)?;
        Ok(Response::new(response))
    }

    type ReadVectorsStream = VectorsStream;

    async fn read_vectors(
        &self,
        request: Request<ReadIndexingVectorsRequest>,
    ) -> Result<Response<Self::ReadVectorsStream>, Status> {
        let token = token(&request)?;
        let ReadIndexingVectorsRequest { start, end } = request.into_inner();
        // Fail fast on a bad token, before streaming
        let (first, next) =
            blocking(move || REMOTE_INDEXING_TASKS.read_vectors(&token, start, end)).await?;

        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        tokio::task::spawn_blocking(move || {
            let mut chunk = Some((start, first, next));
            while let Some((chunk_start, vectors, next)) = chunk.take() {
                let done = vectors.is_empty() || next >= end;
                let message = IndexingVectorsChunk {
                    start: chunk_start,
                    vectors,
                };
                if sender.blocking_send(Ok(message)).is_err() {
                    // The indexer went away
                    return;
                }
                if done {
                    return;
                }
                match REMOTE_INDEXING_TASKS.read_vectors(&token, next, end) {
                    Ok((vectors, after)) => chunk = Some((next, vectors, after)),
                    Err(err) => {
                        let _ = sender.blocking_send(Err(status(err)));
                        return;
                    }
                }
            }
        });
        Ok(Response::new(receiver_stream(receiver)))
    }

    async fn read_payload_blocks(
        &self,
        request: Request<ReadIndexingPayloadBlocksRequest>,
    ) -> Result<Response<IndexingPayloadBlocksBatch>, Status> {
        let token = token(&request)?;
        let ReadIndexingPayloadBlocksRequest { next } = request.into_inner();
        // Waits for the next block: off the async runtime
        let batch =
            blocking(move || REMOTE_INDEXING_TASKS.read_payload_blocks(&token, next)).await?;
        Ok(Response::new(blocks_batch_to_grpc(batch)))
    }

    async fn heartbeat(
        &self,
        request: Request<IndexingHeartbeatRequest>,
    ) -> Result<Response<IndexingHeartbeatResponse>, Status> {
        let token = token(&request)?;
        let progress = heartbeat_from_grpc(request.into_inner());
        let action = REMOTE_INDEXING_TASKS
            .heartbeat(&token, progress)
            .map_err(status)?;
        Ok(Response::new(heartbeat_action_to_grpc(action)))
    }

    async fn upload_graph(
        &self,
        request: Request<Streaming<UploadIndexingGraphRequest>>,
    ) -> Result<Response<UploadIndexingGraphResponse>, Status> {
        let token = token(&request)?;
        // Bound the upload by the task, so a token cannot be used to exhaust memory
        let description = REMOTE_INDEXING_TASKS.get_task(&token).map_err(status)?;
        // An early upload ends the task, which waits for the reads in flight: off the async
        // runtime
        let block_points = blocking(move || REMOTE_INDEXING_TASKS.start_upload(&token)).await?;
        let mut assembler = GraphAssembler::new(
            description.params.point_count,
            max_upload_links(&description, block_points),
            max_entry_points(&description.params, block_points),
        );
        // A stalled upload must not hold the token and the connection: no message within the
        // heartbeat lease ends it
        let idle_timeout = remote_indexer()
            .map(|indexer| indexer.config().heartbeat_timeout)
            .unwrap_or(DEFAULT_UPLOAD_IDLE_TIMEOUT);
        let mut stream = request.into_inner();
        loop {
            let message = tokio::time::timeout(idle_timeout, stream.message())
                .await
                .map_err(|_| {
                    Status::deadline_exceeded(format!("no upload message in {idle_timeout:?}"))
                })??;
            let Some(message) = message else {
                break;
            };
            if let Err(reason) = assembler.push(message) {
                return Err(reject_upload(token, reason).await);
            }
        }
        let graph = match assembler.finish() {
            Ok(graph) => graph,
            Err(reason) => return Err(reject_upload(token, reason).await),
        };
        // Validation walks the whole graph
        blocking(move || REMOTE_INDEXING_TASKS.upload(&token, graph)).await?;
        Ok(Response::new(UploadIndexingGraphResponse {}))
    }

    async fn fail(
        &self,
        request: Request<FailIndexingTaskRequest>,
    ) -> Result<Response<FailIndexingTaskResponse>, Status> {
        let token = token(&request)?;
        let FailIndexingTaskRequest { reason } = request.into_inner();
        // Ends the task, which waits for the reads in flight: off the async runtime
        blocking(move || REMOTE_INDEXING_TASKS.fail(&token, reason)).await?;
        Ok(Response::new(FailIndexingTaskResponse {}))
    }
}
