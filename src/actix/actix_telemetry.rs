use std::future::{Ready, ready};
use std::sync::Arc;

use actix_web::Error;
use actix_web::dev::{Service, ServiceRequest, ServiceResponse, Transform};
use futures_util::future::LocalBoxFuture;
use parking_lot::Mutex;
use tracing::Instrument as _;
#[cfg(feature = "otel")]
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::common::telemetry_ops::requests_telemetry::{
    ActixTelemetryCollector, ActixWorkerTelemetryCollector,
};

pub struct ActixTelemetryService<S> {
    service: S,
    telemetry_data: Arc<Mutex<ActixWorkerTelemetryCollector>>,
}

pub struct ActixTelemetryTransform {
    telemetry_collector: Arc<Mutex<ActixTelemetryCollector>>,
}

/// Actix telemetry service. It hooks every request and looks into response status code.
///
/// More about actix service with similar example
/// <https://actix.rs/docs/middleware/>
impl<S, B> Service<ServiceRequest> for ActixTelemetryService<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error>,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    actix_web::dev::forward_ready!(service);

    fn call(&self, request: ServiceRequest) -> Self::Future {
        let match_pattern = request
            .match_pattern()
            .unwrap_or_else(|| "unknown".to_owned());

        let request_key = format!("{} {}", request.method(), match_pattern);

        // The span exists only with the `tracing` feature. Without it, the request logs keep
        // their format, since the fmt layers print the spans around each event.
        #[cfg(feature = "tracing")]
        let span = tracing::info_span!(
            "http.request",
            otel.name = %request_key,
            otel.kind = "server",
            http.request.method = %request.method(),
            http.route = %match_pattern,
            http.response.status_code = tracing::field::Empty,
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
        let _ = span.set_parent(crate::tracing::otel::parent_from_actix(request.headers()));

        let future = self.service.call(request);
        let telemetry_data = self.telemetry_data.clone();
        let response_span = span.clone();
        Box::pin(
            async move {
                let instant = std::time::Instant::now();
                let response = future.await?;
                let status = response.response().status().as_u16();
                response_span.record("http.response.status_code", status);

                let collection_name = response
                    .request()
                    .match_info()
                    .get("collection_name")
                    .map(|s| s.to_string());

                telemetry_data
                    .lock()
                    .add_response(request_key, status, instant, collection_name);
                Ok(response)
            }
            .instrument(span),
        )
    }
}

impl ActixTelemetryTransform {
    pub fn new(telemetry_collector: Arc<Mutex<ActixTelemetryCollector>>) -> Self {
        Self {
            telemetry_collector,
        }
    }
}

/// Actix telemetry transform. It's a builder for an actix service
///
/// More about actix transform with similar example
/// <https://actix.rs/docs/middleware/>
impl<S, B> Transform<S, ServiceRequest> for ActixTelemetryTransform
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Transform = ActixTelemetryService<S>;
    type InitError = ();
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(ActixTelemetryService {
            service,
            telemetry_data: self
                .telemetry_collector
                .lock()
                .create_web_worker_telemetry(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::actix::api::query_api::THIS_FILE;

    /// Recursively collect all `.rs` files under `dir`.
    fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in fs_err::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                collect_rs_files(&path, out);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                out.push(path);
            }
        }
    }

    #[test]
    fn test_collection_routes_use_collection_name_param() {
        let manifest_path = Path::new(env!("CARGO_MANIFEST_DIR"));
        let file_path = manifest_path.join(THIS_FILE);
        let actix_dir = file_path.parent().unwrap();

        let mut rs_files = Vec::new();
        collect_rs_files(actix_dir, &mut rs_files);

        let mut bad_lines = Vec::new();
        for path in &rs_files {
            let contents = fs_err::read_to_string(path).unwrap();
            for (line_no, line) in contents.lines().enumerate() {
                let trimmed = line.trim();
                // Only check route attribute macros like #[get("/collections/{...")]
                if trimmed.starts_with("#[")
                    && trimmed.contains("/collections/{")
                    && !trimmed.contains("{collection_name}")
                {
                    bad_lines.push(format!("{}:{}: {}", path.display(), line_no + 1, trimmed));
                }
            }
        }

        assert!(
            bad_lines.is_empty(),
            "All collection routes must use {{collection_name}} as path parameter:\n{}",
            bad_lines.join("\n"),
        );
    }
}

#[cfg(all(test, feature = "otel"))]
mod span_tests {
    use std::sync::Arc;

    use actix_web::{App, HttpResponse, test, web};
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use parking_lot::Mutex;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::ActixTelemetryTransform;
    use crate::common::telemetry_ops::requests_telemetry::ActixTelemetryCollector;

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    #[actix_web::test]
    async fn request_span_joins_the_inbound_traceparent() {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(exporter.clone())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        // A thread-local default is enough: the actix test runtime is single-threaded,
        // so the middleware future runs on this thread.
        let _guard = tracing::subscriber::set_default(subscriber);

        let collector = Arc::new(Mutex::new(ActixTelemetryCollector { workers: vec![] }));
        let app = test::init_service(
            App::new()
                .wrap(ActixTelemetryTransform::new(collector))
                .route(
                    "/ping",
                    web::get().to(|| async { HttpResponse::Ok().finish() }),
                ),
        )
        .await;
        let request = test::TestRequest::get()
            .uri("/ping")
            .insert_header(("traceparent", format!("00-{TRACE_ID}-00f067aa0ba902b7-01")))
            .to_request();
        let response = test::call_service(&app, request).await;
        assert!(response.status().is_success());

        let spans = exporter.get_finished_spans().unwrap();
        let span = spans
            .iter()
            .find(|span| span.name == "GET /ping")
            .expect("the request span is exported");
        assert_eq!(span.span_context.trace_id().to_string(), TRACE_ID);
        assert!(span.parent_span_is_remote);
    }
}
