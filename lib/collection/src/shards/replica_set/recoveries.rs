use std::time::{Duration, SystemTime};

use parking_lot::Mutex;

use crate::shards::telemetry::RecoveriesTelemetry;

/// Snapshot recoveries of a replica since the node started, full and partial.
///
/// Timestamp, count and received bytes are updated together, under one lock, so a reader always
/// sees them describe the same recoveries.
#[derive(Debug, Default)]
pub struct Recoveries {
    inner: Mutex<RecoveriesTelemetry>,
}

impl Recoveries {
    /// Records a successful snapshot recovery that received `received_bytes`.
    ///
    /// Also called with 0 bytes when the source had nothing new for a partial snapshot: the
    /// replica is up to date as of now, as after a recovery.
    pub fn recovered(&self, received_bytes: u64) {
        let timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_secs();

        let mut inner = self.inner.lock();
        let RecoveriesTelemetry {
            timestamp: last_timestamp,
            count,
            received_bytes: total_received_bytes,
        } = &mut *inner;
        *last_timestamp = timestamp;
        *count += 1;
        *total_received_bytes += received_bytes;
    }

    pub fn telemetry(&self) -> RecoveriesTelemetry {
        *self.inner.lock()
    }
}
