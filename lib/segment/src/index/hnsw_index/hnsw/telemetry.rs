use std::sync::Arc;

use parking_lot::Mutex;

use super::scan_estimates::ScanEstimates;
use crate::common::operation_time_statistics::OperationDurationsAggregator;

#[derive(Debug)]
pub(crate) struct HNSWSearchesTelemetry {
    pub(super) unfiltered_plain: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) filtered_plain: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) unfiltered_hnsw: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) small_cardinality: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) large_cardinality: Arc<Mutex<OperationDurationsAggregator>>,
    /// Filtered graph searches ACORN ran; `large_cardinality` holds the HNSW ones.
    pub(super) acorn: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) exact_filtered: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) exact_unfiltered: Arc<Mutex<OperationDurationsAggregator>>,
    pub(super) scan_estimates: ScanEstimates,
}

impl HNSWSearchesTelemetry {
    pub(super) fn new() -> Self {
        Self {
            unfiltered_plain: OperationDurationsAggregator::new(),
            filtered_plain: OperationDurationsAggregator::new(),
            unfiltered_hnsw: OperationDurationsAggregator::new(),
            small_cardinality: OperationDurationsAggregator::new(),
            large_cardinality: OperationDurationsAggregator::new(),
            acorn: OperationDurationsAggregator::new(),
            exact_filtered: OperationDurationsAggregator::new(),
            exact_unfiltered: OperationDurationsAggregator::new(),
            scan_estimates: ScanEstimates::default(),
        }
    }
}
