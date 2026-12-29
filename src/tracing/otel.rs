//! OpenTelemetry export for the server's `tracing` spans.
//!
//! Built only with the `otel` feature. Export starts only when
//! `OTEL_EXPORTER_OTLP_ENDPOINT` is set; without it, `layer()` returns `None`.

use std::sync::OnceLock;

use anyhow::Context as _;
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Subscriber;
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
