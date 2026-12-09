use std::time::{Duration, Instant};

use shard::generations::ShardGenerationsInfo;
use tokio_util::task::AbortOnDropHandle;

use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::local_shard::LocalShard;

impl LocalShard {
    /// Visible generations of this shard, judged against its current highest segment version.
    ///
    /// Fails if the segment holder or any segment can't be read-locked within `timeout`.
    pub async fn generations_info(
        &self,
        timeout: Duration,
    ) -> CollectionResult<ShardGenerationsInfo> {
        let segments = self.segments.clone();

        let version = tokio::task::spawn_blocking(move || {
            let deadline = Instant::now() + timeout;
            let timeout_error = || CollectionError::timeout(timeout, "shard generations");

            // blocking sync locks
            let Some(holder) = segments.try_read_for(timeout) else {
                return Err(timeout_error());
            };

            let mut version = 0;
            for (_, segment) in holder.iter() {
                let remaining = deadline.saturating_duration_since(Instant::now());
                let Some(segment) = segment.get().try_read_for(remaining) else {
                    return Err(timeout_error());
                };
                version = version.max(segment.version());
            }

            Ok(version)
        });
        let version = AbortOnDropHandle::new(version).await??;

        Ok(ShardGenerationsInfo::new(&self.generations, version))
    }
}
