//! OpenTelemetry export for the server's `tracing` spans.
//!
//! Built only with the `otel` feature. Export starts only when
//! `OTEL_EXPORTER_OTLP_ENDPOINT` is set; without it, `layer()` returns `None`.

use std::sync::OnceLock;

use anyhow::Context as _;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Subscriber;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{EnvFilter, Layer};

const ENDPOINT_ENV: &str = "OTEL_EXPORTER_OTLP_ENDPOINT";
const SERVICE_NAME_ENV: &str = "OTEL_SERVICE_NAME";
const FILTER_ENV: &str = "QDRANT_OTEL_FILTER";
const DEFAULT_SERVICE_NAME: &str = "qdrant";

static PROVIDER: OnceLock<SdkTracerProvider> = OnceLock::new();

/// The OTel layer, or `None` when no OTLP endpoint is configured.
pub fn layer<S>() -> anyhow::Result<Option<impl Layer<S> + Send + Sync>>
where
    S: Subscriber + for<'span> LookupSpan<'span> + Send + Sync,
{
    if std::env::var_os(ENDPOINT_ENV).is_none() {
        return Ok(None);
    }

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .build()
        .context("failed to build the OTLP span exporter")?;

    let service_name =
        std::env::var(SERVICE_NAME_ENV).unwrap_or_else(|_| DEFAULT_SERVICE_NAME.to_owned());
    let resource = Resource::builder()
        .with_service_name(service_name.clone())
        .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
        .build();

    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_resource(resource)
        .build();
    let tracer = provider.tracer(service_name);
    let _ = api::grpc::transport_channel_pool::OUTGOING_METADATA_HOOK.set(inject_metadata);
    let _ = PROVIDER.set(provider);

    let filter = EnvFilter::try_from_env(FILTER_ENV).unwrap_or_else(|_| EnvFilter::new("info"));
    Ok(Some(
        tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(filter),
    ))
}

/// Flush queued spans and stop the exporter. Call once, after the server has stopped.
pub fn shutdown() {
    if let Some(provider) = PROVIDER.get()
        && let Err(err) = provider.shutdown()
    {
        eprintln!("failed to shut down the OpenTelemetry exporter: {err}");
    }
}

/// Extracts the remote parent named by a W3C `traceparent` header, or an empty context.
pub fn parent_from_http(headers: &http::HeaderMap) -> Context {
    TraceContextPropagator::new().extract(&HttpHeaders(headers))
}

/// Extracts the remote parent named by a W3C `traceparent` header, or an empty context.
pub fn parent_from_actix(headers: &actix_web::http::header::HeaderMap) -> Context {
    TraceContextPropagator::new().extract(&ActixHeaders(headers))
}

struct HttpHeaders<'a>(&'a http::HeaderMap);

impl Extractor for HttpHeaders<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|key| key.as_str()).collect()
    }
}

struct ActixHeaders<'a>(&'a actix_web::http::header::HeaderMap);

impl Extractor for ActixHeaders<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(|key| key.as_str()).collect()
    }
}

struct MetadataInjector<'a>(&'a mut tonic::metadata::MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let Ok(key) =
            tonic::metadata::MetadataKey::<tonic::metadata::Ascii>::from_bytes(key.as_bytes())
        else {
            return;
        };
        let Ok(value) = tonic::metadata::MetadataValue::try_from(value.as_str()) else {
            return;
        };
        self.0.insert(key, value);
    }
}

/// Copies the current span's context into outgoing gRPC metadata as a `traceparent` header.
pub fn inject_metadata(metadata: &mut tonic::metadata::MetadataMap) {
    let cx = tracing::Span::current().context();
    TraceContextPropagator::new().inject_context(&cx, &mut MetadataInjector(metadata));
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::TraceContextExt as _;

    use super::*;

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn layer_is_absent_without_an_endpoint() {
        if !common::testing::is_process_isolated() {
            return; // Env vars are process-global.
        }
        unsafe { std::env::remove_var(ENDPOINT_ENV) };
        let layer = layer::<tracing_subscriber::Registry>().unwrap();
        assert!(layer.is_none());
    }

    #[test]
    fn layer_is_present_with_an_endpoint() {
        if !common::testing::is_process_isolated() {
            return; // Env vars are process-global.
        }
        unsafe { std::env::set_var(ENDPOINT_ENV, "http://localhost:4317") };
        let layer = layer::<tracing_subscriber::Registry>().unwrap();
        assert!(layer.is_some());
    }

    #[test]
    fn extracts_remote_parent_from_traceparent() {
        let mut headers = http::HeaderMap::new();
        headers.insert("traceparent", TRACEPARENT.parse().unwrap());
        let cx = parent_from_http(&headers);
        let sc = cx.span().span_context().clone();
        assert_eq!(sc.trace_id().to_string(), TRACE_ID);
        assert!(sc.is_remote());
    }

    #[test]
    fn actix_headers_give_the_same_parent_as_http_headers() {
        let mut headers = actix_web::http::header::HeaderMap::new();
        headers.insert(
            actix_web::http::header::HeaderName::from_static("traceparent"),
            actix_web::http::header::HeaderValue::from_static(TRACEPARENT),
        );
        let cx = parent_from_actix(&headers);
        assert_eq!(cx.span().span_context().trace_id().to_string(), TRACE_ID);
    }

    #[test]
    fn injects_the_current_span_context_into_outgoing_metadata() {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        use tracing_subscriber::layer::SubscriberExt as _;

        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(InMemorySpanExporter::default())
            .build();
        let subscriber = tracing_subscriber::registry()
            .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
        tracing::subscriber::with_default(subscriber, || {
            let mut headers = http::HeaderMap::new();
            headers.insert("traceparent", TRACEPARENT.parse().unwrap());
            let span = tracing::info_span!("outbound");
            span.set_parent(parent_from_http(&headers)).unwrap();
            let _entered = span.enter();

            let mut metadata = tonic::metadata::MetadataMap::new();
            inject_metadata(&mut metadata);

            let traceparent = metadata
                .get("traceparent")
                .expect("the current span context is injected")
                .to_str()
                .unwrap();
            assert!(
                traceparent.starts_with(&format!("00-{TRACE_ID}-")),
                "{traceparent}"
            );
        });
    }

    #[test]
    fn missing_traceparent_gives_no_parent() {
        let headers = http::HeaderMap::new();
        let cx = parent_from_http(&headers);
        assert!(!cx.span().span_context().is_valid());
    }
}
