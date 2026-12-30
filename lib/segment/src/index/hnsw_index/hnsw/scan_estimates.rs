use std::time::Duration;

use common::types::{DetailsLevel, TelemetryDetail};
use parking_lot::Mutex;

use crate::index::hnsw_index::graph_layers::SearchAlgorithm;
use crate::telemetry::{ScanEstimatesTelemetry, SearchCostTelemetry};

/// Costs the model in `read_view/scan_threshold.rs` estimated for one filtered search.
#[derive(Debug, Clone, Copy)]
pub(super) struct SearchCosts {
    /// Of a full scan, in nanoseconds.
    pub scan: f64,
    /// Of a graph search with `algorithm`, in nanoseconds.
    pub graph: f64,
    pub algorithm: SearchAlgorithm,
}

/// How a filtered search ran.
#[derive(Debug, Clone, Copy)]
pub(super) enum SearchStrategy {
    Scan,
    Graph,
}

/// Estimated and actual cost of the searches the model estimated, in total by strategy.
#[derive(Debug, Default)]
pub(super) struct ScanEstimates(Mutex<Totals>);

#[derive(Debug, Default)]
struct Totals {
    scan: CostTotal,
    hnsw: CostTotal,
    acorn: CostTotal,
}

/// Kept in nanoseconds, so that rounding short searches does not add up.
#[derive(Debug, Default)]
struct CostTotal {
    count: usize,
    estimated_nanos: u64,
    actual_nanos: u64,
}

impl ScanEstimates {
    pub(super) fn record(&self, costs: SearchCosts, strategy: SearchStrategy, actual: Duration) {
        let SearchCosts {
            scan,
            graph,
            algorithm,
        } = costs;
        let mut totals = self.0.lock();
        let (total, estimated) = match (strategy, algorithm) {
            (SearchStrategy::Scan, _) => (&mut totals.scan, scan),
            (SearchStrategy::Graph, SearchAlgorithm::Hnsw) => (&mut totals.hnsw, graph),
            (SearchStrategy::Graph, SearchAlgorithm::Acorn) => (&mut totals.acorn, graph),
        };
        total.count += 1;
        total.estimated_nanos = total.estimated_nanos.saturating_add(estimated as u64);
        total.actual_nanos = total
            .actual_nanos
            .saturating_add(u64::try_from(actual.as_nanos()).unwrap_or(u64::MAX));
    }

    /// Empty below the level of segment telemetry.
    pub(super) fn get_telemetry_data(&self, detail: TelemetryDetail) -> ScanEstimatesTelemetry {
        if detail.level < DetailsLevel::Level4 {
            return ScanEstimatesTelemetry::default();
        }
        let Totals { scan, hnsw, acorn } = &*self.0.lock();
        ScanEstimatesTelemetry {
            scan: scan.get_telemetry_data(),
            hnsw: hnsw.get_telemetry_data(),
            acorn: acorn.get_telemetry_data(),
        }
    }
}

impl CostTotal {
    fn get_telemetry_data(&self) -> SearchCostTelemetry {
        let Self {
            count,
            estimated_nanos,
            actual_nanos,
        } = *self;
        SearchCostTelemetry {
            count,
            estimated_micros: estimated_nanos / 1_000,
            actual_micros: actual_nanos / 1_000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_records_strategy_that_ran() {
        let estimates = ScanEstimates::default();
        let costs = |algorithm| SearchCosts {
            scan: 1_600.0,
            graph: 5_000.0,
            algorithm,
        };
        let actual = Duration::from_nanos(2_500);
        for algorithm in [SearchAlgorithm::Hnsw, SearchAlgorithm::Acorn] {
            estimates.record(costs(algorithm), SearchStrategy::Scan, actual);
        }
        estimates.record(costs(SearchAlgorithm::Acorn), SearchStrategy::Graph, actual);

        let level = |level| TelemetryDetail::new(level, false);
        let telemetry = estimates.get_telemetry_data(level(DetailsLevel::Level4));
        assert_eq!(
            serde_json::to_value(telemetry).unwrap(),
            serde_json::json!({
                "scan": {"count": 2, "estimated_micros": 3, "actual_micros": 5},
                "acorn": {"count": 1, "estimated_micros": 5, "actual_micros": 2},
            }),
        );
        let telemetry = estimates.get_telemetry_data(level(DetailsLevel::Level3));
        assert!(telemetry.is_empty());
    }
}
