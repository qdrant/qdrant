use tonic::{Code, Status};

/// Message of the status tonic returns when a request runs past its timeout.
///
/// Tonic enforces timeouts on both sides of the connection: on the server (`grpc-timeout`
/// header or `Server::timeout`) and in the client's channel (`Endpoint::timeout`). Both report
/// an expired timeout as `Cancelled` with this message, not as `DeadlineExceeded`
/// (see `tonic::TimeoutExpired`). The message is the only thing that tells such a status apart
/// from other cancellations.
///
/// This is a literal, not `TimeoutExpired(()).to_string()`, because the server side of a
/// request may be a peer running a different Qdrant (and tonic) version.
/// The `test_*_timeout_message` tests fail if tonic changes it.
const TONIC_TIMEOUT_MESSAGE: &str = "Timeout expired";

/// Turn tonic's timeout status (`Cancelled` with [`TONIC_TIMEOUT_MESSAGE`]) into
/// `DeadlineExceeded`.
///
/// Without this, a timeout is treated as any other cancellation: the channel pool retries it with
/// backoff, and it is eventually reported as an internal error instead of a timeout.
#[must_use]
pub(crate) fn classify_timeout(status: Status) -> Status {
    if status.code() == Code::Cancelled && status.message() == TONIC_TIMEOUT_MESSAGE {
        Status::deadline_exceeded(status.message())
    } else {
        status
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::net::TcpListener;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Endpoint, Server};
    use tonic::{Request, Response, TimeoutExpired, async_trait};

    use super::*;
    use crate::grpc::qdrant::qdrant_client::QdrantClient;
    use crate::grpc::qdrant::qdrant_server::{Qdrant, QdrantServer};
    use crate::grpc::qdrant::{HealthCheckReply, HealthCheckRequest};

    const SHORT_TIMEOUT: Duration = Duration::from_millis(100);

    #[test]
    fn test_classify_timeout() {
        let status = classify_timeout(Status::cancelled(TONIC_TIMEOUT_MESSAGE));
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert_eq!(status.message(), TONIC_TIMEOUT_MESSAGE);

        // A different cancellation
        let status = classify_timeout(Status::cancelled("operation was canceled"));
        assert_eq!(status.code(), Code::Cancelled);

        // Same message, but not a cancellation
        let status = classify_timeout(Status::unavailable(TONIC_TIMEOUT_MESSAGE));
        assert_eq!(status.code(), Code::Unavailable);
    }

    #[test]
    fn test_tonic_timeout_message() {
        assert_eq!(TimeoutExpired(()).to_string(), TONIC_TIMEOUT_MESSAGE);
    }

    /// Answers health checks only after a long delay.
    struct SlowQdrant;

    #[async_trait]
    impl Qdrant for SlowQdrant {
        async fn health_check(
            &self,
            _request: Request<HealthCheckRequest>,
        ) -> Result<Response<HealthCheckReply>, Status> {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(Response::new(HealthCheckReply {
                title: String::new(),
                version: String::new(),
                commit: None,
            }))
        }
    }

    /// Start a slow server, and return a health check status from it through `endpoint`.
    async fn slow_health_check(
        mut server: Server,
        endpoint: impl FnOnce(String) -> Endpoint,
    ) -> Status {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(
            server
                .add_service(QdrantServer::new(SlowQdrant))
                .serve_with_incoming(TcpIncoming::from(listener)),
        );

        let channel = endpoint(address).connect().await.unwrap();
        let result = QdrantClient::new(channel)
            .health_check(HealthCheckRequest {})
            .await;
        server.abort();

        result.expect_err("request must time out")
    }

    /// The status a server sends when it times out a request, as a peer would receive it.
    #[tokio::test]
    async fn test_server_timeout_message() {
        let status = slow_health_check(Server::builder().timeout(SHORT_TIMEOUT), |address| {
            Endpoint::from_shared(address).unwrap()
        })
        .await;

        assert_eq!(status.code(), Code::Cancelled, "{status:?}");
        assert_eq!(status.message(), TONIC_TIMEOUT_MESSAGE, "{status:?}");
    }

    /// The status a client's channel returns when it times out a request.
    #[tokio::test]
    async fn test_client_timeout_message() {
        let status = slow_health_check(Server::builder(), |address| {
            Endpoint::from_shared(address)
                .unwrap()
                .timeout(SHORT_TIMEOUT)
        })
        .await;

        assert_eq!(status.code(), Code::Cancelled, "{status:?}");
        assert_eq!(status.message(), TONIC_TIMEOUT_MESSAGE, "{status:?}");
    }
}
