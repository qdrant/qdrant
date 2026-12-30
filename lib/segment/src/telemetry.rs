use schemars::JsonSchema;
use serde::Serialize;

use crate::common::anonymize::Anonymize;
use crate::common::operation_time_statistics::OperationDurationStatistics;
use crate::types::{SegmentConfig, SegmentInfo, VectorNameBuf};

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct SegmentTelemetry {
    pub info: SegmentInfo,
    pub config: SegmentConfig,
    pub vector_index_searches: Vec<VectorIndexSearchesTelemetry>,
    pub payload_field_indices: Vec<PayloadIndexTelemetry>,
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize)]
pub struct PayloadIndexTelemetry {
    #[anonymize(value = None)]
    pub field_name: Option<String>,

    #[anonymize(false)]
    pub index_type: &'static str,

    /// The amount of values indexed for all points.
    pub points_values_count: usize,

    /// The amount of points that have at least one value indexed.
    pub points_count: usize,

    #[serde(skip_serializing_if = "Option::is_none")]
    #[anonymize(false)]
    pub histogram_bucket_size: Option<usize>,
}

impl PayloadIndexTelemetry {
    pub fn set_name(mut self, name: String) -> Self {
        self.field_name = Some(name);
        self
    }
}

#[derive(Serialize, Clone, Debug, JsonSchema, Anonymize, Default)]
pub struct VectorIndexSearchesTelemetry {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[anonymize(value = None)]
    pub index_name: Option<VectorNameBuf>,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub unfiltered_plain: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub unfiltered_hnsw: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub unfiltered_sparse: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_plain: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_small_cardinality: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_large_cardinality: OperationDurationStatistics,

    /// Filtered graph searches ACORN ran. `filtered_large_cardinality` does not count them.
    // `default` keeps it out of the schema's `required` list; absent when ACORN never ran.
    #[serde(default, skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_acorn: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_exact: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub filtered_sparse: OperationDurationStatistics,

    #[serde(skip_serializing_if = "OperationDurationStatistics::is_empty")]
    pub unfiltered_exact: OperationDurationStatistics,

    /// Estimated and actual cost of the filtered searches whose strategy the cost model chose.
    // `default` keeps it out of the schema's `required` list; absent when the model never ran.
    #[serde(default, skip_serializing_if = "ScanEstimatesTelemetry::is_empty")]
    pub scan_estimates: ScanEstimatesTelemetry,
}

/// How well the cost model that chooses between a full scan and a filtered graph search fits this
/// machine. The model assumes that all cores are busy: on an idle machine, scans take less of their
/// estimated time than graph searches do.
///
/// Counts searches of a single query vector that the model estimated, by the strategy they ran.
#[derive(Serialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema, Anonymize)]
pub struct ScanEstimatesTelemetry {
    /// Full scans of filters that may match more than `full_scan_threshold` vectors.
    #[serde(default, skip_serializing_if = "SearchCostTelemetry::is_empty")]
    pub scan: SearchCostTelemetry,

    /// Filtered HNSW searches.
    #[serde(default, skip_serializing_if = "SearchCostTelemetry::is_empty")]
    pub hnsw: SearchCostTelemetry,

    /// Filtered ACORN searches.
    #[serde(default, skip_serializing_if = "SearchCostTelemetry::is_empty")]
    pub acorn: SearchCostTelemetry,
}

impl ScanEstimatesTelemetry {
    pub fn is_empty(&self) -> bool {
        let Self { scan, hnsw, acorn } = self;
        scan.is_empty() && hnsw.is_empty() && acorn.is_empty()
    }
}

#[derive(Serialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema, Anonymize)]
pub struct SearchCostTelemetry {
    pub count: usize,

    /// Total time the cost model estimated for these searches.
    #[anonymize(false)]
    pub estimated_micros: u64,

    /// Total time these searches took.
    #[anonymize(false)]
    pub actual_micros: u64,
}

impl SearchCostTelemetry {
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
}
