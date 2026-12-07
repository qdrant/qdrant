use std::time::Duration;

use shard::generations::ShardGenerationsInfo;
use tokio_util::task::AbortOnDropHandle;

use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::local_shard::LocalShard;

impl LocalShard {
    /// Visible generations of this shard, judged against its current highest segment version.
    pub async fn generations_info(
        &self,
        timeout: Duration,
    ) -> CollectionResult<ShardGenerationsInfo> {
        let segments = self.segments.clone();

        let version = tokio::task::spawn_blocking(move || {
            // blocking sync lock
            let Some(segments) = segments.try_read_for(timeout) else {
                return Err(CollectionError::timeout(timeout, "shard generations"));
            };
            Ok(segments.max_segment_version())
        });
        let version = AbortOnDropHandle::new(version).await??;

        Ok(ShardGenerationsInfo::new(&self.generations, version))
    }
}
