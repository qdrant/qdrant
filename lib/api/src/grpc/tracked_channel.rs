use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use tonic::body::Body;
use tonic::codegen::{Body as HttpBody, Bytes, Service, http};
use tonic::transport::{Channel, Error as TonicError};

use crate::grpc::dynamic_pool::ActivityReporter;

/// Channel that reports any received response data as activity of its connection.
///
/// Large responses can take long, and delay health checks that share the connection with them. As
/// long as data keeps coming, the connection is alive, even if neither of them has completed yet.
#[derive(Clone)]
pub struct TrackedChannel {
    channel: Channel,
    reporter: ActivityReporter<Channel>,
}

impl TrackedChannel {
    pub fn new(channel: Channel, reporter: ActivityReporter<Channel>) -> Self {
        Self { channel, reporter }
    }
}

impl Service<http::Request<Body>> for TrackedChannel {
    type Response = http::Response<Body>;
    type Error = TonicError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let response = self.channel.call(request);
        let reporter = self.reporter.clone();
        Box::pin(async move {
            let response = response.await?;
            reporter.report_activity();
            Ok(response.map(|body| Body::new(TrackedBody { body, reporter })))
        })
    }
}

/// Response body that reports each received frame.
struct TrackedBody {
    body: Body,
    reporter: ActivityReporter<Channel>,
}

impl HttpBody for TrackedBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if let Poll::Ready(Some(Ok(_))) = &frame {
            self.reporter.report_activity();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.body.size_hint()
    }
}
