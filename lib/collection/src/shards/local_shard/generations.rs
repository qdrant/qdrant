use std::time::{Duration, Instant};

use shard::generations::{ShardGenerations, ShardGenerationsInfo};
use shard::segment_holder::locked::LockedSegmentHolder;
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
        self.generations_info_reader().read(timeout).await
    }

    /// What reading [`Self::generations_info`] needs, without borrowing the shard.
    ///
    /// Lets a caller release the lock it holds the shard with before waiting on segment locks.
    pub fn generations_info_reader(&self) -> GenerationsInfoReader {
        GenerationsInfoReader {
            segments: self.segments.clone(),
            generations: self.generations.clone(),
        }
    }
}

/// Reads the generations info of a local shard, see [`LocalShard::generations_info_reader`].
pub struct GenerationsInfoReader {
    segments: LockedSegmentHolder,
    generations: ShardGenerations,
}

impl GenerationsInfoReader {
    /// See [`LocalShard::generations_info`].
    pub async fn read(self, timeout: Duration) -> CollectionResult<ShardGenerationsInfo> {
        let Self {
            segments,
            generations,
        } = self;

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

        Ok(ShardGenerationsInfo::new(&generations, version))
    }
}
