use std::sync::Arc;

use common::ambient::AmbientContext;
use common::ambient::hw::{HwMetric, HwSharedDrain};

use super::TableOfContent;

impl TableOfContent {
    pub fn get_collection_hw_metrics(&self, collection_id: String) -> Arc<HwSharedDrain> {
        self.collection_hw_metrics
            .entry(collection_id)
            .or_default()
            .clone()
    }
}

#[derive(Clone)]
pub struct RequestHwCounter {
    counter: AmbientContext,
    /// If this flag is set, RequestHwCounter will be converted into non-None API representation.
    /// Otherwise, it will be ignored.
    report_to_api: bool,
}

impl RequestHwCounter {
    pub fn new(counter: AmbientContext, report_to_api: bool) -> Self {
        Self {
            counter,
            report_to_api,
        }
    }

    pub fn get_counter(&self) -> AmbientContext {
        AmbientContext::clone(&self.counter)
    }

    /// Puts the hardware counters on the current span, whether or not they are reported to the
    /// API. The span field names are declared in `src/actix/actix_telemetry.rs` and
    /// `src/tonic/tonic_telemetry.rs`.
    #[cfg(feature = "tracing")]
    fn record_on_current_span(&self) {
        let span = tracing::Span::current();
        for (field, value) in hw_span_fields(&self.counter.hw_data()) {
            span.record(field, value);
        }
    }

    pub fn to_rest_api(self) -> Option<api::rest::models::HardwareUsage> {
        if self.report_to_api {
            let data = self.counter.hw_data();
            let m = |metric: HwMetric| Some(data[metric]);
            Some(api::rest::models::HardwareUsage {
                cpu: m(HwMetric::Cpu),
                payload_io_read: m(HwMetric::PayloadIoRead),
                payload_io_write: m(HwMetric::PayloadIoWrite),
                payload_index_io_read: m(HwMetric::PayloadIndexIoRead),
                payload_index_io_write: m(HwMetric::PayloadIndexIoWrite),
                vector_io_read: m(HwMetric::VectorIoRead),
                vector_io_write: m(HwMetric::VectorIoWrite),
                remote_io_cached_read: m(HwMetric::RemoteIoCachedRead),
                remote_io_non_cached_read: m(HwMetric::RemoteIoNonCachedRead),
                updated_bytes: None,
                updated_indexed_bytes: None,
            })
        } else {
            None
        }
    }

    pub fn to_grpc_api(self) -> Option<api::grpc::qdrant::HardwareUsage> {
        self.report_to_api
            .then(|| api::grpc::qdrant::HardwareUsage::from(self.counter.hw_data()))
    }
}

/// Records the counters when the request ends. Handlers that fail after doing work never reach
/// `to_rest_api` or `to_grpc_api`, so recording on drop is what keeps the span's totals on the
/// error paths. Every clone records on drop; the counters only grow, so the last write is the
/// largest.
#[cfg(feature = "tracing")]
impl Drop for RequestHwCounter {
    fn drop(&mut self) {
        self.record_on_current_span();
    }
}

/// The hardware counters of a request as `(span field, value)` pairs. The names must match the
/// `qdrant.hw.*` fields declared on the request spans.
#[cfg(feature = "tracing")]
fn hw_span_fields(hw: &common::ambient::hw::HardwareData) -> [(&'static str, i64); 7] {
    use common::ambient::hw::HwMetric;
    [
        ("qdrant.hw.cpu", hw[HwMetric::Cpu] as i64),
        (
            "qdrant.hw.payload_io_read",
            hw[HwMetric::PayloadIoRead] as i64,
        ),
        (
            "qdrant.hw.payload_index_io_read",
            hw[HwMetric::PayloadIndexIoRead] as i64,
        ),
        (
            "qdrant.hw.vector_io_read",
            hw[HwMetric::VectorIoRead] as i64,
        ),
        (
            "qdrant.hw.remote_io_cached_read",
            hw[HwMetric::RemoteIoCachedRead] as i64,
        ),
        (
            "qdrant.hw.remote_io_non_cached_read",
            hw[HwMetric::RemoteIoNonCachedRead] as i64,
        ),
        (
            "qdrant.hw.remote_io_rounds",
            hw[HwMetric::RemoteIoRounds] as i64,
        ),
    ]
}

#[cfg(all(test, feature = "tracing"))]
mod tests {
    use common::ambient::hw::HardwareData;

    use super::*;

    #[test]
    fn span_fields_carry_each_counter_under_its_name() {
        let mut hw = HardwareData::default();
        hw[HwMetric::Cpu] = 1;
        hw[HwMetric::PayloadIoRead] = 2;
        hw[HwMetric::PayloadIndexIoRead] = 3;
        hw[HwMetric::VectorIoRead] = 4;
        hw[HwMetric::RemoteIoCachedRead] = 5;
        hw[HwMetric::RemoteIoNonCachedRead] = 6;
        hw[HwMetric::RemoteIoRounds] = 7;

        assert_eq!(
            hw_span_fields(&hw),
            [
                ("qdrant.hw.cpu", 1),
                ("qdrant.hw.payload_io_read", 2),
                ("qdrant.hw.payload_index_io_read", 3),
                ("qdrant.hw.vector_io_read", 4),
                ("qdrant.hw.remote_io_cached_read", 5),
                ("qdrant.hw.remote_io_non_cached_read", 6),
                ("qdrant.hw.remote_io_rounds", 7),
            ]
        );
    }
}
