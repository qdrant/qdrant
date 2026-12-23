use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};

use super::*;
use crate::grpc::qdrant::HealthCheckReply;
use crate::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};

struct HealthyServer;

#[tonic::async_trait]
impl Qdrant for HealthyServer {
    async fn health_check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckReply>, Status> {
        Ok(Response::new(HealthCheckReply {
            title: String::new(),
            version: String::new(),
            commit: None,
        }))
    }
}

async fn start_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        Server::builder()
            .add_service(QdrantServer::new(HealthyServer))
            .serve_with_incoming(TcpIncoming::from(listener)),
    );
    addr
}

/// TCP proxy in front of `upstream`. Once `freeze_first` is set, client bytes on the first
/// accepted connection stop being forwarded, so requests on that connection hang silently,
/// while all other connections keep working.
async fn start_proxy(upstream: SocketAddr, freeze_first: Arc<AtomicBool>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    tokio::spawn(async move {
        loop {
            let (client, _) = listener.accept().await.unwrap();
            let index = accepted.fetch_add(1, Ordering::SeqCst);
            let freeze = freeze_first.clone();
            tokio::spawn(async move {
                let server = TcpStream::connect(upstream).await.unwrap();
                let (mut client_read, mut client_write) = client.into_split();
                let (mut server_read, mut server_write) = server.into_split();
                tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut server_read, &mut client_write).await;
                });
                let mut buf = vec![0u8; 16 * 1024];
                loop {
                    let n = match client_read.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    if index == 0 && freeze.load(Ordering::SeqCst) {
                        // Black-hole: keep the socket open but never deliver anything.
                        std::future::pending::<()>().await;
                    }
                    if server_write.write_all(&buf[..n]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

/// A request stuck on a broken connection must be detected by the health check, even when
/// the other pooled connection to the same peer is healthy.
/// See <https://github.com/qdrant/qdrant/issues/12350>
#[tokio::test]
async fn test_health_check_detects_stalled_channel() {
    let server_addr = start_server().await;
    let freeze_first = Arc::new(AtomicBool::new(false));
    let proxy_addr = start_proxy(server_addr, freeze_first.clone()).await;
    let uri: Uri = format!("http://{proxy_addr}").parse().unwrap();

    let pool = Arc::new(TransportChannelPool::new(
        Duration::from_secs(60),
        Duration::from_secs(2),
        2,
        None,
        None,
        Duration::from_secs(60),
        Duration::from_secs(60),
    ));

    // Establish both pooled connections, then break the first one
    pool.with_channel(&uri, |channel| async move {
        QdrantClient::new(channel)
            .health_check(HealthCheckRequest {})
            .await
    })
    .await
    .unwrap();
    freeze_first.store(true, Ordering::SeqCst);

    // Hold the channel briefly before sending, so two concurrent requests are spread over
    // both connections and one of them lands on the broken one.
    let request = |pool: Arc<TransportChannelPool>, uri: Uri| async move {
        pool.with_channel_timeout(
            &uri,
            |channel| async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                QdrantClient::new(channel)
                    .health_check(HealthCheckRequest {})
                    .await
            },
            Some(Duration::from_secs(60)),
            5,
        )
        .await
    };

    let started = std::time::Instant::now();
    let results = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(
            request(pool.clone(), uri.clone()),
            request(pool.clone(), uri.clone()),
        )
    })
    .await
    .expect("request on the broken connection was never detected by the health check");

    assert!(results.0.is_ok(), "{:?}", results.0.err());
    assert!(results.1.is_ok(), "{:?}", results.1.err());
    // Guards against a vacuous pass where neither request landed on the broken connection.
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "no request was stuck on the broken connection"
    );
}
