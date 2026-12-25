use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ahash::HashSet;
use collection::collection::Collection;
use collection::operations::types::CollectionResult;
use collection::telemetry::{
    CollectionSnapshotTelemetry, CollectionTelemetry, CollectionsAggregatedTelemetry,
};
use collection::workload_telemetry::CollectionWorkloadTelemetry;
use common::scope_tracker::{ScopeTracker, ScopeTrackerGuard};
use common::types::{DetailsLevel, TelemetryDetail};
use dashmap::DashMap;

use crate::content_manager::toc::TableOfContent;
use crate::rbac::{Access, AccessRequirements};

/// Collects various telemetry handled by ToC.
#[derive(Default)]
pub(super) struct TocTelemetryCollector {
    snapshots: DashMap<String, SnapshotTelemetryCollector>,
}

impl TocTelemetryCollector {
    /// Initialize snapshot telemetry entry for a collection.
    pub fn init_snapshot_telemetry(&self, collection_name: &str) {
        self.snapshots
            .entry(collection_name.to_string())
            .or_default();
    }
}

/// Collected telemetry data provided by ToC.
pub struct TocTelemetryData {
    pub collection_telemetry: Vec<CollectionTelemetry>,
    pub snapshot_telemetry: Vec<CollectionSnapshotTelemetry>,
}

/// Collects telemetry data for snapshots.
#[derive(Default, Clone)]
pub struct SnapshotTelemetryCollector {
    // Counter for currently running snapshot tasks.
    pub running_snapshots: ScopeTracker,

    // Counter for currently running snapshot tasks.
    pub running_snapshot_recovery: ScopeTracker,

    // Counter for snapshot creations since startup, until now.
    pub snapshots_total: Arc<AtomicUsize>,
}

/// How long collecting the workload summary of all collections may take.
const WORKLOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// How long collecting the workload summary of a single collection may take, so that a busy one
/// doesn't use up the time of the others.
const COLLECTION_WORKLOAD_TIMEOUT: Duration = Duration::from_secs(1);

/// Best effort: a busy collection goes without a summary, it must not fail the whole report.
async fn collect_workload(
    collection: &Collection,
    deadline: Instant,
) -> Option<CollectionWorkloadTelemetry> {
    let now = Instant::now();
    if now >= deadline {
        return None;
    }
    let deadline = deadline.min(now + COLLECTION_WORKLOAD_TIMEOUT);

    let collect = collection.get_workload_telemetry(deadline);
    match tokio::time::timeout_at(deadline.into(), collect).await {
        Ok(Ok(workload)) => workload,
        Ok(Err(err)) => {
            log::debug!("Skipping workload summary of {}: {err}", collection.name());
            None
        }
        Err(_elapsed) => {
            log::debug!(
                "Skipping workload summary of {}: timeout",
                collection.name()
            );
            None
        }
    }
}

impl TableOfContent {
    pub async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        access: &Access,
        only_collections: Option<HashSet<String>>,
        timeout: Duration,
        is_stopped: &AtomicBool,
    ) -> CollectionResult<TocTelemetryData> {
        let all_collections = self.all_collections_access(access).await;
        let mut collection_telemetry = Vec::new();
        let workload_deadline = Instant::now() + WORKLOAD_TIMEOUT.min(timeout / 2);
        for collection_pass in &all_collections {
            if is_stopped.load(Ordering::Relaxed) {
                break;
            }
            if let Some(only_collections) = &only_collections
                && !only_collections.contains(collection_pass.name())
            {
                continue;
            }
            if let Ok(collection) = self.get_collection(collection_pass).await {
                let mut telemetry = collection.get_telemetry_data(detail, timeout).await?;
                if detail.workload && detail.level >= DetailsLevel::Level2 {
                    telemetry.workload = collect_workload(&collection, workload_deadline).await;
                }
                collection_telemetry.push(telemetry);
            }
        }

        let snapshot_telemetry: Vec<_> = self
            .telemetry
            .snapshots
            .iter()
            // Apply the same collection filtering as above
            .filter(|item| {
                let name = item.key();
                access
                    .check_collection_access(name, AccessRequirements::new())
                    .is_ok()
                    && only_collections
                        .as_ref()
                        .is_none_or(|only_collections| only_collections.contains(name))
            })
            .map(|item| {
                let snapshot = item.value();
                CollectionSnapshotTelemetry {
                    id: item.key().clone(),
                    running_snapshots: Some(snapshot.running_snapshots.get(Ordering::Relaxed)),
                    running_snapshot_recovery: Some(
                        snapshot.running_snapshot_recovery.get(Ordering::Relaxed),
                    ),
                    total_snapshot_creations: Some(
                        snapshot.snapshots_total.load(Ordering::Relaxed),
                    ),
                }
            })
            .collect();

        Ok(TocTelemetryData {
            collection_telemetry,
            snapshot_telemetry,
        })
    }

    pub async fn get_aggregated_telemetry_data(
        &self,
        access: &Access,
        timeout: Duration,
        is_stopped: &AtomicBool,
    ) -> CollectionResult<Vec<CollectionsAggregatedTelemetry>> {
        let mut result = Vec::new();
        let all_collections = self.all_collections_access(access).await;
        for collection_pass in &all_collections {
            if is_stopped.load(Ordering::Relaxed) {
                break;
            }
            if let Ok(collection) = self.get_collection(collection_pass).await {
                result.push(collection.get_aggregated_telemetry_data(timeout).await?);
            }
        }
        Ok(result)
    }

    pub fn max_collections(&self) -> Option<usize> {
        self.storage_config.max_collections
    }

    /// Returns atomic counters for snapshot telemetry and metadata for the given collection.
    /// If no entry with the given collection name was found, empty counters will be created and returned.
    pub fn snapshot_telemetry_collector(&self, collection: &str) -> SnapshotTelemetryCollector {
        self.telemetry
            .snapshots
            .entry(collection.to_string())
            .or_default()
            // We don't need a reference since all counters are atomic.
            // To prevent potential deadlocks and locking the dashmap longer than necessary, we clone here.
            .value()
            .clone()
    }

    /// Increase snapshot creation counter and 'currently-running` counter.
    ///
    /// Returns `ScopeCounterGuard` to measure the scope of snapshot creation.
    /// Therefore this must always be bound to a variable in order to correctly account for the whole scope.
    /// For more information see [`ScopeTracker`] and [`ScopeTrackerGuard`].
    pub fn count_snapshot_creation(&self, collection_name: &str) -> ScopeTrackerGuard {
        // Increment current running counter.
        let running_snapshots_guard = self
            .snapshot_telemetry_collector(collection_name)
            .running_snapshots
            .measure_scope();

        // Increment total counter.
        self.snapshot_telemetry_collector(collection_name)
            .snapshots_total
            .fetch_add(1, Ordering::Relaxed);

        running_snapshots_guard
    }
}
