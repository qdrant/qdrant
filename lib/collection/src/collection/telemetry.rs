use std::time::{Duration, Instant};

use common::types::{DetailsLevel, TelemetryDetail};
use tokio_util::task::AbortOnDropHandle;

use crate::collection::Collection;
use crate::operations::types::CollectionResult;
use crate::telemetry::{CollectionConfigTelemetry, CollectionTelemetry};
use crate::workload_telemetry::CollectionWorkloadTelemetry;

impl Collection {
    pub async fn get_telemetry_data(
        &self,
        detail: TelemetryDetail,
        timeout: Duration,
    ) -> CollectionResult<CollectionTelemetry> {
        let (shards_telemetry, transfers, resharding) = {
            if detail.level >= DetailsLevel::Level3 {
                let shards_holder = self.shards_holder.read().await;
                let mut shards_telemetry = Vec::new();
                for shard in shards_holder.all_shards() {
                    shards_telemetry.push(shard.get_telemetry_data(detail, timeout).await?)
                }
                (
                    Some(shards_telemetry),
                    Some(shards_holder.get_shard_transfer_info(&*self.transfer_tasks.lock().await)),
                    Some(
                        shards_holder
                            .get_resharding_operations_info()
                            .unwrap_or_default(),
                    ),
                )
            } else {
                (None, None, None)
            }
        };

        let shard_clean_tasks = self.clean_local_shards_statuses().await;

        Ok(CollectionTelemetry {
            id: self.name().to_string(),
            init_time_ms: Some(self.init_time.as_millis() as u64),
            config: Some(CollectionConfigTelemetry::from(
                self.collection_config.read().await.clone(),
            )),
            shards: shards_telemetry,
            transfers,
            resharding,
            shard_clean_tasks: (!shard_clean_tasks.is_empty()).then_some(shard_clean_tasks),
            workload: None,
        })
    }

    /// Summarize the data this node holds for the collection, and the searches it ran.
    ///
    /// Returns `None` if the collection has no shards on this node. Fails rather than return a
    /// partial summary if a shard is unavailable, or if a lock can't be taken before `deadline`.
    pub async fn get_workload_telemetry(
        &self,
        deadline: Instant,
    ) -> CollectionResult<Option<CollectionWorkloadTelemetry>> {
        // Only keep the shard holder locked to clone the handles. Waiting for segments with it
        // locked could stall requests behind a pending writer.
        let shards = self
            .shards_holder
            .read()
            .await
            .all_shards()
            .filter_map(|shard| shard.try_local_segments().transpose())
            .collect::<CollectionResult<Vec<_>>>()?;

        if shards.is_empty() {
            return Ok(None);
        }

        // Blocking because it takes sync locks
        let handle = tokio::task::spawn_blocking(move || {
            CollectionWorkloadTelemetry::collect(&shards, deadline)
        });
        Ok(Some(AbortOnDropHandle::new(handle).await??))
    }
}
