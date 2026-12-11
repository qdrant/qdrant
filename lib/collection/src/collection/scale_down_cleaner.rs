//! Background cleaner for local shards marked by an aborted scale-down.
//!
//! The abort only writes a marker per local receiver shard. This cleaner deletes the points that
//! don't belong in the shard anymore, then removes the marker. Markers are on disk, so a restart
//! cleans again.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cancel::CancellationToken;
use tokio::sync::Notify;

use super::Collection;
use super::clean::ShardCleanTasks;
use crate::shards::shard::ShardId;
use crate::shards::shard_holder::WeakShardHolder;

/// How often the cleaner looks for marked shards without being notified
///
/// Transfers and reshardings that block a cleanup end without a notification.
const POLL_INTERVAL: Duration = Duration::from_secs(10);

const MIN_RETRY_DELAY: Duration = Duration::from_secs(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(600);

impl Collection {
    /// Start cleaning marked shards in the background, does nothing if already started
    ///
    /// Call only once this peer has caught up with consensus. A stale hash ring would make the
    /// cleaner delete points that a later resharding moved into the shard.
    pub fn start_scale_down_cleaner(&self) {
        let mut cleaner = self.scale_down_cleaner.lock();
        if cleaner.is_some() {
            return;
        }

        let cancel = CancellationToken::new();
        let task = run(
            self.id.clone(),
            self.shards_holder.downgrade(),
            self.shard_clean_tasks.clone(),
            self.cleanup_notify.clone(),
        );
        self.update_runtime
            .spawn(cancel.clone().run_until_cancelled_owned(task));
        *cleaner = Some(cancel.drop_guard());
    }
}

async fn run(
    collection_id: String,
    weak_shard_holder: WeakShardHolder,
    clean_tasks: ShardCleanTasks,
    notify: Arc<Notify>,
) {
    // When a failed shard may be retried, and the delay after the next failure
    let mut retries: HashMap<ShardId, (Instant, Duration)> = HashMap::new();

    loop {
        // Register before looking, so a marker written meanwhile still wakes us
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let Some(shard_holder) = weak_shard_holder.upgrade() else {
            return;
        };

        let marked = shard_holder.read().await.marked_shards();
        retries.retain(|shard_id, _| marked.iter().any(|(id, _, _)| id == shard_id));

        for (shard_id, shard_path, marker) in marked {
            if retries
                .get(&shard_id)
                .is_some_and(|(retry_at, _)| Instant::now() < *retry_at)
            {
                continue;
            }

            {
                let shard_holder = shard_holder.read().await;
                // The replica was removed from this peer, its marker is meaningless now
                let has_replica = match shard_holder.get_shard(shard_id) {
                    Some(shard) => shard.holds_local_data().await || shard.is_dummy().await,
                    None => false,
                };
                if !has_replica {
                    if let Err(err) = shard_holder.cleanup_markers.unmark(&shard_path, marker) {
                        log::warn!("Failed to remove cleanup marker of shard {shard_id}: {err}");
                    }
                    continue;
                }
                if shard_holder.marker_clean_blocked(shard_id).await {
                    continue;
                }
            }

            log::info!(
                "Cleaning shard {shard_id} of collection {collection_id} after an aborted scale-down"
            );
            match clean_tasks.clean_marked(&shard_holder, shard_id).await {
                Ok(true) => {
                    retries.remove(&shard_id);
                    let shard_holder = shard_holder.read().await;
                    match shard_holder.cleanup_markers.unmark(&shard_path, marker) {
                        Ok(true) => log::info!(
                            "Cleaned shard {shard_id} of collection {collection_id} after an aborted scale-down",
                        ),
                        // Marked again while cleaning, clean again on the next round
                        Ok(false) => {}
                        Err(err) => {
                            log::warn!("Failed to remove cleanup marker of shard {shard_id}: {err}",)
                        }
                    }
                }
                // A requested clean runs, or stopped for a transfer or resharding. Retry later
                Ok(false) => {}
                Err(err) => {
                    let delay = retries
                        .get(&shard_id)
                        .map_or(MIN_RETRY_DELAY, |(_, delay)| *delay);
                    log::warn!(
                        "Failed to clean shard {shard_id} of collection {collection_id}, retrying in {delay:?}: {err}",
                    );
                    retries.insert(
                        shard_id,
                        (Instant::now() + delay, (delay * 2).min(MAX_RETRY_DELAY)),
                    );
                }
            }
        }

        drop(shard_holder);

        tokio::select! {
            () = &mut notified => {}
            () = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }
}
