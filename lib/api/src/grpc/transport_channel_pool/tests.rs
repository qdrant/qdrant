use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::SocketAddr;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Response, async_trait};

use super::*;
use crate::grpc::qdrant::HealthCheckReply;
use crate::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};

/// Metadata key that marks a health check as an application request, and holds its name.
/// The probes sent by the pool don't have it.
const REQUEST_NAME: &str = "test-request-name";

/// Metadata key with the size of the response to an application request, in bytes.
const RESPONSE_SIZE: &str = "test-response-size";

/// Upper bound for anything that must happen "in seconds". It is below both the request and the
/// keepalive timeouts, so that neither of them can be the reason a request fails over.
const DEADLINE: Duration = Duration::from_secs(20);

/// An application request, as seen by the server.
#[derive(Clone, Debug)]
struct Arrival {
    name: String,
    /// Connection the request came through.
    connection: SocketAddr,
}

/// Answers probes right away. The first attempt of each application request is held until it is
/// released, further attempts are answered right away.
struct HoldingQdrant {
    arrivals: mpsc::UnboundedSender<Arrival>,
    held: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
}

#[async_trait]
impl Qdrant for HoldingQdrant {
    async fn health_check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckReply>, Status> {
        let response_size = match request.metadata().get(RESPONSE_SIZE) {
            Some(size) => size.to_str().unwrap().parse().unwrap(),
            None => 0,
        };

        if let Some(name) = request.metadata().get(REQUEST_NAME) {
            let name = name.to_str().unwrap().to_string();
            let connection = request.remote_addr().unwrap();

            let release = match self.held.lock().entry(name.clone()) {
                Entry::Occupied(_) => None,
                Entry::Vacant(entry) => Some(entry.insert(Arc::new(Semaphore::new(0))).clone()),
            };
            let _ = self.arrivals.send(Arrival { name, connection });

            if let Some(release) = release {
                let _permit = release.acquire().await.unwrap();
            }
        }

        Ok(Response::new(HealthCheckReply {
            title: "x".repeat(response_size),
            version: String::new(),
            commit: None,
        }))
    }
}

/// Forward bytes until the connection is stalled. A stalled connection stays open, but silently
/// swallows all traffic. If `bytes_per_second` is set, the connection is slowed down to that speed.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut stalled: watch::Receiver<Option<SocketAddr>>,
    connection: SocketAddr,
    bytes_per_second: Option<u32>,
) {
    let mut buffer = vec![0; 16 * 1024];
    loop {
        select! {
            biased;
            _ = async { drop(stalled.wait_for(|stalled| *stalled == Some(connection)).await) } => {
                // Keep both halves open
                std::future::pending::<()>().await;
            }
            read = from.read(&mut buffer) => match read {
                Ok(0) | Err(_) => return,
                Ok(len) => {
                    if let Some(bytes_per_second) = bytes_per_second {
                        let seconds = len as f64 / f64::from(bytes_per_second);
                        tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
                    }
                    if to.write_all(&buffer[..len]).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

/// A server behind a TCP proxy that can stall a single connection.
struct TestPeer {
    uri: Uri,
    pool: Arc<TransportChannelPool>,
    arrivals: mpsc::UnboundedReceiver<Arrival>,
    held: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    stalled: watch::Sender<Option<SocketAddr>>,
}

impl TestPeer {
    async fn start() -> Self {
        Self::start_with_download_speed(None).await
    }

    /// Limit the speed of responses on each connection, in bytes per second.
    async fn start_with_download_speed(bytes_per_second: Option<u32>) -> Self {
        let (arrivals_sender, arrivals) = mpsc::unbounded_channel();
        let held = Arc::new(Mutex::new(HashMap::new()));

        let server_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server_address = server_listener.local_addr().unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(QdrantServer::new(HoldingQdrant {
                    arrivals: arrivals_sender,
                    held: held.clone(),
                }))
                .serve_with_incoming(TcpIncoming::from(server_listener)),
        );

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let (stalled, stalled_receiver) = watch::channel(None);
        tokio::spawn(async move {
            loop {
                let (client, _) = proxy_listener.accept().await.unwrap();
                // Small receive buffer, so that a slow response queues up on the server side
                let server = TcpSocket::new_v4().unwrap();
                server.set_recv_buffer_size(32 * 1024).unwrap();
                let server = server.connect(server_address).await.unwrap();
                // This is the address the server sees as the remote one
                let connection = server.local_addr().unwrap();
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                let stalled = &stalled_receiver;
                tokio::spawn(forward(
                    client_read,
                    server_write,
                    stalled.clone(),
                    connection,
                    None,
                ));
                tokio::spawn(forward(
                    server_read,
                    client_write,
                    stalled.clone(),
                    connection,
                    bytes_per_second,
                ));
            }
        });

        Self {
            uri: format!("http://{proxy_address}").parse().unwrap(),
            pool: Arc::new(TransportChannelPool::default()),
            arrivals,
            held,
            stalled,
        }
    }

    /// Send a request through the pool, and wait until the server holds it.
    async fn send(&mut self, name: &str) -> (Arrival, JoinHandle<Result<(), Status>>) {
        self.send_with_response_size(name, 0).await
    }

    /// Same as [`Self::send`], but the server answers with a response of the given size.
    async fn send_with_response_size(
        &mut self,
        name: &str,
        response_size: usize,
    ) -> (Arrival, JoinHandle<Result<(), Status>>) {
        let pool = self.pool.clone();
        let uri = self.uri.clone();
        let request_name = name.to_string();
        let handle = tokio::spawn(async move {
            let result = pool
                .with_channel(&uri, |channel| {
                    let mut request = Request::new(HealthCheckRequest {});
                    request
                        .metadata_mut()
                        .insert(REQUEST_NAME, request_name.parse().unwrap());
                    request
                        .metadata_mut()
                        .insert(RESPONSE_SIZE, response_size.into());
                    async move { QdrantClient::new(channel).health_check(request).await }
                })
                .await;
            match result {
                Ok(_) => Ok(()),
                Err(RequestError::FromClosure(status)) => Err(status),
                Err(RequestError::Tonic(error)) => panic!("unexpected error: {error}"),
            }
        });

        let arrival = timeout(DEADLINE, self.arrivals.recv())
            .await
            .expect("request must reach the server")
            .unwrap();
        assert_eq!(arrival.name, name);
        (arrival, handle)
    }

    /// Let the server answer a held request.
    fn release(&self, name: &str) {
        self.held.lock()[name].add_permits(1);
    }
}

async fn finish(handle: JoinHandle<Result<(), Status>>) -> Result<(), Status> {
    timeout(DEADLINE, handle)
        .await
        .expect("request must finish in seconds")
        .unwrap()
}

/// Requests on a stalled connection must fail over, even if another connection to the same peer is
/// healthy. The request on the healthy connection must not be affected.
#[tokio::test]
async fn test_stalled_connection_fails_over() {
    let mut peer = TestPeer::start().await;

    // The pool picks the least used channel, so 4 requests put 2 on each of the 2 connections
    let mut requests = Vec::new();
    for name in ["a", "b", "c", "d"] {
        requests.push(peer.send(name).await);
        // Spread the requests, so that their probes don't overlap
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let stalled_connection = requests[0].0.connection;
    let (stalled, mut healthy): (Vec<_>, Vec<_>) = requests
        .into_iter()
        .partition(|(arrival, _)| arrival.connection == stalled_connection);
    assert_eq!(stalled.len(), 2);
    assert_eq!(healthy.len(), 2);
    assert_eq!(healthy[0].0.connection, healthy[1].0.connection);

    // Finish one of the healthy requests. Now the healthy connection is the least used one,
    // so it's the one the pool would pick for any new request.
    let (arrival, handle) = healthy.pop().unwrap();
    peer.release(&arrival.name);
    finish(handle).await.unwrap();

    peer.stalled.send_replace(Some(stalled_connection));

    // Never released, so these can only succeed by being sent again over another connection
    let (first, second) = {
        let mut handles = stalled.into_iter().map(|(_, handle)| finish(handle));
        tokio::join!(handles.next().unwrap(), handles.next().unwrap())
    };
    first.unwrap();
    second.unwrap();

    // The healthy request is still in progress, and finishes on its first attempt
    let (healthy_arrival, healthy_handle) = healthy.pop().unwrap();
    assert!(!healthy_handle.is_finished());
    peer.release(&healthy_arrival.name);
    finish(healthy_handle).await.unwrap();

    while let Ok(arrival) = peer.arrivals.try_recv() {
        assert_ne!(arrival.name, healthy_arrival.name, "must not be retried");
        assert_ne!(arrival.connection, stalled_connection);
    }
}

/// Dropping the pool of a peer must stop its requests, even if their connection is still healthy.
#[tokio::test]
async fn test_dropped_pool_stops_request() {
    let mut peer = TestPeer::start().await;
    let (_, handle) = peer.send("a").await;

    peer.pool.drop_pool(&peer.uri).await;

    let status = finish(handle).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        status.message(),
        format!("Peer {} is not available", peer.uri),
    );
    assert!(peer.arrivals.try_recv().is_err(), "must not be retried");
}

/// A large response over a slow connection delays the probes, because they share the connection.
/// The request must not be given up while its response is still being received.
#[tokio::test]
async fn test_slow_response_is_not_retried() {
    const BYTES_PER_SECOND: u32 = 500_000;
    const RESPONSE_BYTES: usize = 3_500_000;

    let mut peer = TestPeer::start_with_download_speed(Some(BYTES_PER_SECOND)).await;
    let (_, handle) = peer.send_with_response_size("a", RESPONSE_BYTES).await;
    peer.release("a");

    finish(handle).await.unwrap();
    assert!(peer.arrivals.try_recv().is_err(), "must not be retried");
}
