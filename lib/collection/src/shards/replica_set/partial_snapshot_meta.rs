use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use common::scope_tracker::{ScopeTracker, ScopeTrackerGuard};

use crate::operations::types::{CollectionError, CollectionResult};

/// API Flow:
///
///  ┌─────────────────┐
///  │ recover_from API│
///  └───────┬─────────┘
///          │◄──────────────
///          │             recovery_lock.lock()
///  ┌───────▼─────────┐   (accept reads,
///  │ Download snap   │    but decline new recover requests)
///  └───────┬─────────┘
///          │◄───────────────
///          │              local_shard.write()
///  ┌───────▼─────────┐    (reject reads,
///  │ Recover snapshot│     if both local_shard and recovery_lock are locked)
///  └───────┬─────────┘
///          │
///          │
///  ┌───────▼─────────┐
///  │ Swap shard      │
///  └─────────────────┘
///
#[derive(Debug, Default)]
pub struct PartialSnapshotMeta {
    /// Tracks ongoing *create* partial snapshot requests. There might be multiple parallel
    /// create partial snapshot requests, so we track them with a counter.
    ongoing_create_snapshot_requests_tracker: ScopeTracker,

    /// Limits parallel *recover* partial snapshot requests. We are using `RwLock`, so that multiple
    /// read requests can check if recovery is in progress (by doing `try_read`) without blocking
    /// each other.
    recovery_lock: Arc<tokio::sync::RwLock<()>>,

    /// Rejects read requests when partial snapshot recovery is in proggress.
    search_lock: tokio::sync::RwLock<()>,

    /// Timestamp of the last successful snapshot recovery.
    recovery_timestamp: AtomicU64,

    /// Timestamp of when the last snapshot recovery started, whether it succeeded or not.
    last_recovery_attempt: AtomicU64,

    /// Snapshot recoveries that failed since the last successful one.
    consecutive_failed_recoveries: Arc<AtomicU64>,

    /// Partial snapshots received and applied to this replica since the node started.
    recoveries_count: AtomicU64,

    /// Bytes of the partial snapshots counted in `recoveries_count`: the size of each snapshot
    /// archive as uploaded or downloaded from the source peer.
    recoveries_received_bytes: AtomicU64,
}

impl PartialSnapshotMeta {
    pub fn ongoing_create_snapshot_requests(&self) -> usize {
        self.ongoing_create_snapshot_requests_tracker
            .get(Ordering::Relaxed)
    }

    pub fn track_create_snapshot_request(&self) -> ScopeTrackerGuard {
        self.ongoing_create_snapshot_requests_tracker
            .measure_scope()
    }

    /// Start a recovery, or return an error if another one is in progress.
    pub fn try_take_recovery_lock(&self) -> CollectionResult<PartialSnapshotRecoveryGuard> {
        let lock = self
            .recovery_lock
            .clone()
            .try_write_owned()
            .map_err(|_| recovery_in_progress())?;

        self.last_recovery_attempt
            .store(unix_timestamp(), Ordering::Relaxed);

        Ok(PartialSnapshotRecoveryGuard {
            consecutive_failed_recoveries: self.consecutive_failed_recoveries.clone(),
            is_successful: false,
            _lock: lock,
        })
    }

    pub fn is_recovery_lock_taken(&self) -> bool {
        self.recovery_lock.try_read().is_err()
    }

    pub async fn take_search_write_lock(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
        self.search_lock.write().await
    }

    pub fn try_take_search_read_lock(
        &self,
    ) -> CollectionResult<tokio::sync::RwLockReadGuard<'_, ()>> {
        self.search_lock
            .try_read()
            .map_err(|_| recovery_in_progress())
    }

    pub fn recovery_timestamp(&self) -> u64 {
        self.recovery_timestamp.load(Ordering::Relaxed)
    }

    pub fn snapshot_recovered(&self) {
        self.recovery_timestamp
            .store(unix_timestamp(), Ordering::Relaxed);
    }

    pub fn last_recovery_attempt(&self) -> u64 {
        self.last_recovery_attempt.load(Ordering::Relaxed)
    }

    pub fn consecutive_failed_recoveries(&self) -> u64 {
        self.consecutive_failed_recoveries.load(Ordering::Relaxed)
    }

    pub fn recoveries_count(&self) -> u64 {
        self.recoveries_count.load(Ordering::Relaxed)
    }

    pub fn recoveries_received_bytes(&self) -> u64 {
        self.recoveries_received_bytes.load(Ordering::Relaxed)
    }

    /// Count a partial snapshot of `received_bytes` that was received and applied.
    ///
    /// The two counters are separate atomics, so a reader may see a recovery in one of them
    /// before the other.
    pub fn count_recovery(&self, received_bytes: u64) {
        self.recoveries_received_bytes
            .fetch_add(received_bytes, Ordering::Relaxed);
        self.recoveries_count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Holds the recovery lock while a partial snapshot is downloaded and applied.
///
/// If the guard is dropped without calling [`Self::succeed`], the recovery counts as failed.
/// So a recovery that is cancelled or panics is counted too.
#[derive(Debug)]
#[must_use = "dropping this guard counts the recovery as failed"]
pub struct PartialSnapshotRecoveryGuard {
    consecutive_failed_recoveries: Arc<AtomicU64>,
    is_successful: bool,
    _lock: tokio::sync::OwnedRwLockWriteGuard<()>,
}

impl PartialSnapshotRecoveryGuard {
    /// Finish the recovery, after the snapshot was applied or the replica was up to date.
    pub fn succeed(mut self) {
        self.is_successful = true;
    }
}

impl Drop for PartialSnapshotRecoveryGuard {
    fn drop(&mut self) {
        // The lock is released after this, so once the recovery isn't in progress anymore,
        // its result is already counted
        if self.is_successful {
            self.consecutive_failed_recoveries
                .store(0, Ordering::Relaxed);
        } else {
            self.consecutive_failed_recoveries
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn unix_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
}

fn recovery_in_progress() -> CollectionError {
    CollectionError::shard_unavailable("partial snapshot recovery is in progress")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_consecutive_failed_recoveries() {
        let meta = PartialSnapshotMeta::default();
        assert_eq!(meta.last_recovery_attempt(), 0);

        // Dropped without success
        drop(meta.try_take_recovery_lock().unwrap());
        assert_eq!(meta.consecutive_failed_recoveries(), 1);
        assert_ne!(meta.last_recovery_attempt(), 0);

        // A request rejected during another recovery is not an attempt
        let recovery = meta.try_take_recovery_lock().unwrap();
        assert!(meta.try_take_recovery_lock().is_err());
        assert_eq!(meta.consecutive_failed_recoveries(), 1);

        drop(recovery);
        assert_eq!(meta.consecutive_failed_recoveries(), 2);

        meta.try_take_recovery_lock().unwrap().succeed();
        assert_eq!(meta.consecutive_failed_recoveries(), 0);
        assert!(!meta.is_recovery_lock_taken());
    }
}
