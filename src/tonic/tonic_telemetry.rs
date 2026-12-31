use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::future::BoxFuture;
use tower::Service;
use tower_layer::Layer;
use tracing::Instrument as _;
#[cfg(feature = "otel")]
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::common::telemetry_ops::requests_telemetry::{
    CollectionName, TonicTelemetryCollector, TonicWorkerTelemetryCollector,
};

/// Based on https://grpc.io/docs/guides/status-codes/
/// Default gRPC status code for all responses (0 = OK)
const DEFAULT_SUCCESS_GRPC_STATUS_CODE: i32 = 0;

/// Based on https://grpc.io/docs/guides/status-codes/
/// Default gRPC status code for errors (2 = UNKNOWN)
const DEFAULT_FAILURE_GRPC_STATUS_CODE: i32 = 2;

const GRPC_STATUS_HEADER: &str = "grpc-status";

#[derive(Clone)]
pub struct TonicTelemetryService<T> {
    service: T,
    telemetry_data: Arc<parking_lot::Mutex<TonicWorkerTelemetryCollector>>,
}

#[derive(Clone)]
pub struct TonicTelemetryLayer {
    telemetry_collector: Arc<parking_lot::Mutex<TonicTelemetryCollector>>,
}

impl<S, ReqBody, RespBody> Service<http::Request<ReqBody>> for TonicTelemetryService<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<RespBody>>,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.service.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future {
        let method_name = request.uri().path().to_string();

        // The span exists only with the `tracing` feature. Without it, the request logs keep
        // their format, since the fmt layers print the spans around each event.
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "grpc.request",
            otel.name = %method_name,
            otel.kind = "server",
            rpc.system = "grpc",
            rpc.method = %method_name,
            rpc.grpc.status_code = tracing::field::Empty,
            qdrant.hw.cpu = tracing::field::Empty,
            qdrant.hw.payload_io_read = tracing::field::Empty,
            qdrant.hw.payload_index_io_read = tracing::field::Empty,
            qdrant.hw.vector_io_read = tracing::field::Empty,
            qdrant.hw.remote_io_cached_read = tracing::field::Empty,
            qdrant.hw.remote_io_non_cached_read = tracing::field::Empty,
            qdrant.hw.remote_io_rounds = tracing::field::Empty,
        );
        #[cfg(not(feature = "tracing"))]
        let span = tracing::Span::none();
        // `set_parent` fails when the span is disabled, when no OpenTelemetry layer is
        // installed, or when the span already started. None of those can be fixed here.
        #[cfg(feature = "otel")]
        let _ = span.set_parent(crate::tracing::otel::parent_from_http(request.headers()));

        let future = self.service.call(request);
        let telemetry_data = self.telemetry_data.clone();
        let response_span = span.clone();
        Box::pin(
            async move {
                let instant = std::time::Instant::now();
                let response = future.await?;

                // For gRPC, HTTP status is usually 200, check grpc-status header instead
                // grpc-status: 0 = OK, non-zero = error
                let status_code = response
                    .headers()
                    .get(GRPC_STATUS_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<i32>().ok())
                    .unwrap_or_else(|| {
                        if response.status().is_success() {
                            DEFAULT_SUCCESS_GRPC_STATUS_CODE
                        } else {
                            DEFAULT_FAILURE_GRPC_STATUS_CODE
                        }
                    });
                response_span.record("rpc.grpc.status_code", status_code);

                // Collection name is attached to response extensions by
                // telemetry wrappers (see telemetry_wrapper.rs).
                let collection_name = response
                    .extensions()
                    .get::<CollectionName>()
                    .map(|cn| cn.0.clone());

                telemetry_data.lock().add_response(
                    method_name,
                    instant,
                    status_code,
                    collection_name,
                );
                Ok(response)
            }
            .instrument(span),
        )
    }
}

impl TonicTelemetryLayer {
    pub fn new(
        telemetry_collector: Arc<parking_lot::Mutex<TonicTelemetryCollector>>,
    ) -> TonicTelemetryLayer {
        Self {
            telemetry_collector,
        }
    }
}

impl<S> Layer<S> for TonicTelemetryLayer {
    type Service = TonicTelemetryService<S>;

    fn layer(&self, service: S) -> Self::Service {
        TonicTelemetryService {
            service,
            telemetry_data: self
                .telemetry_collector
                .lock()
                .create_grpc_telemetry_collector(),
        }
    }
}

#[cfg(all(test, feature = "otel"))]
mod span_tests {
    use std::convert::Infallible;
    use std::sync::Arc;

    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use tower::{Service as _, service_fn};
    use tower_layer::Layer as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::TonicTelemetryLayer;
    use crate::common::telemetry_ops::requests_telemetry::TonicTelemetryCollector;
    use common::ambient::AmbientContext;
    use common::ambient::hw::{HardwareData, HwMetric};
    use storage::content_manager::toc::request_hw_counter::RequestHwCounter;

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const METHOD: &str = "/qdrant.Points/Query";

    #[tokio::test]
    async fn grpc_request_span_joins_the_inbound_traceparent() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        // The tokio test runtime is current-thread, so the thread-local default applies.
        let _guard = tracing::subscriber::set_default(subscriber);

        let collector = Arc::new(parking_lot::Mutex::new(TonicTelemetryCollector {
            workers: vec![],
        }));
        let mut service = TonicTelemetryLayer::new(collector).layer(service_fn(
            |_request: http::Request<()>| async { Ok::<_, Infallible>(http::Response::new(())) },
        ));
        let request = http::Request::builder()
            .uri(METHOD)
            .header("traceparent", format!("00-{TRACE_ID}-00f067aa0ba902b7-01"))
            .body(())
            .unwrap();
        let response = service.call(request).await.unwrap();
        assert!(response.status().is_success());

        let spans = exporter.get_finished_spans().unwrap();
        let span = spans
            .iter()
            .find(|span| span.name == METHOD)
            .expect("the gRPC request span is exported");
        assert_eq!(span.span_context.trace_id().to_string(), TRACE_ID);
        assert!(span.parent_span_is_remote);
    }

    #[tokio::test]
    async fn grpc_request_span_records_hw_counters_on_error() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        let _guard = tracing::subscriber::set_default(subscriber);

        let collector = Arc::new(parking_lot::Mutex::new(TonicTelemetryCollector {
            workers: vec![],
        }));
        // The handler does work and then fails, so it never turns the counter into a response.
        let mut service = TonicTelemetryLayer::new(collector).layer(service_fn(
            |_request: http::Request<()>| async {
                let hw = AmbientContext::new();
                hw.accumulate(HardwareData::from_fn(|metric| match metric {
                    HwMetric::Cpu => 7,
                    HwMetric::PayloadIoRead
                    | HwMetric::PayloadIoWrite
                    | HwMetric::PayloadIndexIoRead
                    | HwMetric::PayloadIndexIoWrite
                    | HwMetric::VectorIoRead
                    | HwMetric::VectorIoWrite
                    | HwMetric::RemoteIoCachedRead
                    | HwMetric::RemoteIoNonCachedRead
                    | HwMetric::RemoteIoRounds => 0,
                }));
                let _counter = RequestHwCounter::new(hw, false);
                Err::<http::Response<()>, _>(std::io::Error::other("query failed"))
            },
        ));
        let request = http::Request::builder().uri(METHOD).body(()).unwrap();
        assert!(service.call(request).await.is_err());

        let spans = exporter.get_finished_spans().unwrap();
        let span = spans
            .iter()
            .find(|span| span.name == METHOD)
            .expect("the gRPC request span is exported");
        let cpu = span
            .attributes
            .iter()
            .find(|kv| kv.key.as_str() == "qdrant.hw.cpu")
            .expect("the hardware counters are recorded on the failed request span")
            .value
            .clone();
        assert_eq!(cpu, opentelemetry::Value::I64(7));
    }
}
