use std::cmp;
use std::num::NonZeroU32;
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};

use common::ambient::AmbientFutureExt;
use common::reason::reason;
use common::types::DeferredBehavior;
use futures::{TryStreamExt as _, future};
use segment::types::{Payload, QuantizationConfig, StrictModeConfig};
use semver::Version;
use shard::count::CountRequestInternal;
use shard::operations::optimization::{OptimizationsRequestOptions, OptimizationsResponse};

use super::shard_transfer::AbortShardTransferScope;
use super::{Collection, RecreateOptimizersState};
use crate::config::{CollectionParams, RescoringStrategy};
use crate::operations::config_diff::*;
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::types::*;
use crate::shards::replica_set::Change;
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard::PeerId;
use crate::shards::shard_holder::SharedShardHolder;

/// Old logic for aborting shard transfers on shard drop, had a bug: it dropped all transfers
/// regardless of the shard id. In order to keep consensus consistent, we can only
/// enable new fixed logic once cluster fully switched to this version.
/// Otherwise, some node might follow old logic and some - new logic.
///
/// See: <https://github.com/qdrant/qdrant/pull/7792>
pub static ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION: LazyLock<Version> =
    LazyLock::new(|| Version::parse("1.16.3-dev").expect("valid version string"));

impl Collection {
    /// Persist the shard count used to load auto shards after restart
    pub async fn set_shard_number(&self, shard_number: NonZeroU32) -> CollectionResult<()> {
        let mut config = self.collection_config.write().await;
        if config.params.shard_number != shard_number {
            let mut new_config = config.clone();
            new_config.params.shard_number = shard_number;
            new_config.save(&self.path)?;
            *config = new_config;
        }

        Ok(())
    }

    /// Persist `uuid` as the collection's identity, if the collection has none yet.
    ///
    /// Collections created outside of consensus (in a standalone deployment) have no UUID.
    /// They receive one when consensus first registers them.
    ///
    /// Returns `false` and changes nothing if the collection already has a UUID.
    #[must_use = "the UUID is not assigned if the collection already has one"]
    pub async fn assign_missing_uuid(&self, uuid: uuid::Uuid) -> CollectionResult<bool> {
        let mut config = self.collection_config.write().await;
        if config.uuid.is_some() {
            return Ok(false);
        }

        let mut new_config = config.clone();
        new_config.uuid = Some(uuid);
        new_config.save(&self.path)?;
        *config = new_config;

        Ok(true)
    }

    /// Updates collection params:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_params_from_diff(
        &self,
        params_diff: CollectionParamsDiff,
    ) -> CollectionResult<()> {
        {
            let mut config = self.collection_config.write().await;
            config.params = config.params.update(&params_diff);
        }
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    /// Updates HNSW config:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_hnsw_config_from_diff(
        &self,
        hnsw_config_diff: HnswConfigDiff,
    ) -> CollectionResult<()> {
        {
            let mut config = self.collection_config.write().await;
            config.hnsw_config = config.hnsw_config.update(&hnsw_config_diff);
        }
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    /// Updates vectors config:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_vectors_from_diff(
        &self,
        update_vectors_diff: &VectorsConfigDiff,
    ) -> CollectionResult<()> {
        let mut config = self.collection_config.write().await;
        update_vectors_diff.check_vector_names(&config.params)?;
        config
            .params
            .update_vectors_from_diff(update_vectors_diff)?;
        config.save(&self.path)?;
        Ok(())
    }

    /// Updates sparse vectors config:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_sparse_vectors_from_other(
        &self,
        update_vectors_diff: &SparseVectorsConfig,
    ) -> CollectionResult<()> {
        let mut config = self.collection_config.write().await;
        update_vectors_diff.check_vector_names(&config.params)?;
        config
            .params
            .update_sparse_vectors_from_other(update_vectors_diff)?;
        config.save(&self.path)?;
        Ok(())
    }

    /// Updates shard optimization params:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_optimizer_params_from_diff(
        &self,
        optimizer_config_diff: OptimizersConfigDiff,
    ) -> CollectionResult<()> {
        {
            let mut config = self.collection_config.write().await;
            config.optimizer_config = config.optimizer_config.update(&optimizer_config_diff);
        }
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    /// Updates quantization config:
    /// Saves new params on disk
    ///
    /// After this, `recreate_optimizers_background` must be called to create new optimizers using
    /// the updated configuration.
    pub async fn update_quantization_config_from_diff(
        &self,
        quantization_config_diff: QuantizationConfigDiff,
    ) -> CollectionResult<()> {
        {
            let mut config = self.collection_config.write().await;
            match quantization_config_diff {
                QuantizationConfigDiff::Scalar(scalar) => {
                    config
                        .quantization_config
                        .replace(QuantizationConfig::Scalar(scalar));
                }
                QuantizationConfigDiff::Product(product) => {
                    config
                        .quantization_config
                        .replace(QuantizationConfig::Product(product));
                }
                QuantizationConfigDiff::Binary(binary) => {
                    config
                        .quantization_config
                        .replace(QuantizationConfig::Binary(binary));
                }
                QuantizationConfigDiff::Turbo(turbo) => {
                    config
                        .quantization_config
                        .replace(QuantizationConfig::Turbo(turbo));
                }
                QuantizationConfigDiff::Disabled(_) => {
                    config.quantization_config = None;
                }
            }
        }
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    pub async fn update_metadata(&self, metadata: Payload) -> CollectionResult<()> {
        let mut collection_config_guard: tokio::sync::RwLockWriteGuard<
            '_,
            crate::config::CollectionConfigInternal,
        > = self.collection_config.write().await;

        // Metadata update is merged into existing metadata, and a `null` value removes its key.
        //
        // If collection has no metadata yet, saving the update as is would store `null` values:
        // `{"a": 1, "b": null}` would be saved with `"b": null`.
        // Merging into empty metadata removes `null` values on the first update too.
        collection_config_guard
            .metadata
            .get_or_insert_default()
            .merge(&metadata);
        drop(collection_config_guard);
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    /// Sets how searches split rescoring across segments, and saves it to disk.
    ///
    /// Read on every search: nothing has to be rebuilt or restarted.
    pub async fn update_rescoring_strategy(
        &self,
        strategy: RescoringStrategy,
    ) -> CollectionResult<()> {
        let mut config = self.collection_config.write().await;
        if config.rescoring_strategy == strategy {
            return Ok(());
        }
        // Save before updating config in memory, so a failed save changes nothing
        let mut new_config = config.clone();
        new_config.rescoring_strategy = strategy;
        new_config.save(&self.path)?;
        *config = new_config;
        Ok(())
    }

    /// Updates the strict mode configuration and saves it to disk.
    ///
    /// Order matters: rate limiters on each shard are updated *before* the new
    /// `strict_mode_config` is published to `self.collection_config`. Otherwise
    /// readers of `info()` could observe `enabled=false` while a search arriving
    /// on the same peer is still rejected by a not-yet-cleared rate limiter
    /// (or vice versa for an enable).
    pub async fn update_strict_mode_config(
        &self,
        strict_mode_diff: StrictModeConfig,
    ) -> CollectionResult<()> {
        // Compute the new strict-mode config without yet exposing it.
        let new_strict_mode_config = {
            let config = self.collection_config.read().await;
            if let Some(current) = config.strict_mode_config.as_ref() {
                current.update(&strict_mode_diff)
            } else {
                strict_mode_diff
            }
        };

        // Apply rate-limiter changes to every shard first, so the visible config
        // never lies about the active rate limit.
        {
            let shard_holder = self.shards_holder.write().await;
            let updates = shard_holder.all_shards().map(|replica_set| {
                replica_set.on_strict_mode_config_update(&new_strict_mode_config)
            });
            // Drive every shard update to completion even if a sibling fails, so a single
            // shard error does not skip rate-limiter updates on the remaining shards.
            let results = future::join_all(updates).await;

            let mut first_err = None;
            for result in results {
                if let Err(err) = result {
                    if first_err.is_none() {
                        first_err = Some(err);
                    } else {
                        log::error!("Additional shard strict mode update failure: {err}");
                    }
                }
            }

            if let Some(err) = first_err {
                return Err(err);
            }
        }

        // Publish the new config and persist it.
        {
            let mut config = self.collection_config.write().await;
            config.strict_mode_config = Some(new_strict_mode_config);
        }
        self.collection_config.read().await.save(&self.path)?;
        Ok(())
    }

    /// Handle replica changes
    ///
    /// Remove replicas from replica set
    pub async fn handle_replica_changes(
        &self,
        replica_changes: Vec<Change>,
    ) -> CollectionResult<()> {
        if replica_changes.is_empty() {
            return Ok(());
        }

        let shard_holder = self.shards_holder.read().await;
        let mut to_remove = Vec::with_capacity(replica_changes.len());

        for change in replica_changes {
            let (shard_id, peer_id) = match change {
                Change::Remove(shard_id, peer_id) => (shard_id, peer_id),
            };

            let Some(replica_set) = shard_holder.get_shard(shard_id).cloned() else {
                return Err(CollectionError::bad_request(format!(
                    "Shard {shard_id} of {} not found",
                    self.name(),
                )));
            };

            let peers = replica_set.peers();

            if !peers.contains_key(&peer_id) {
                return Err(CollectionError::bad_request(format!(
                    "Peer {peer_id} has no replica of shard {shard_id}"
                )));
            }

            // Check that we are not removing the *last* replica or the last *active* replica
            //
            // `is_last_active_replica` counts both `Active` and `ReshardingScaleDown` replicas!
            if peers.len() == 1 || replica_set.is_last_source_of_truth_replica(peer_id) {
                return Err(CollectionError::bad_request(format!(
                    "Shard {shard_id} must have at least one active replica after removing {peer_id}",
                )));
            }

            let all_nodes_fixed_cancellation = self
                .channel_service
                .all_peers_at_version(&ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION);

            // Collect shard transfers related to removed shard...
            let transfers = if all_nodes_fixed_cancellation {
                shard_holder.get_related_transfers(peer_id, shard_id)
            } else {
                // This is the old buggy logic, but we have to keep it
                // for maintaining consistency in a cluster with mixed versions.
                shard_holder
                    .get_transfers(|transfer| transfer.from == peer_id || transfer.to == peer_id)
            };

            to_remove.push((replica_set, peer_id, transfers));
        }

        // Must release shard holder lock for abort_shard_transfer_and_resharding
        drop(shard_holder);

        for (replica_set, peer_id, transfers) in to_remove {
            for transfer in transfers {
                self.abort_shard_transfer_and_resharding_scoped(
                    transfer.key(),
                    AbortShardTransferScope {
                        skip_replica: Some((replica_set.shard_id, peer_id)),
                    },
                )
                .await?;
            }

            replica_set.remove_peer(peer_id).await?;

            // We can't remove the last repilca of a shard, so this should prevent removing
            // resharding shard, because it's always the *only* replica.
            //
            // And if we remove some other shard, that is currently doing resharding transfer,
            // the transfer should be cancelled (see the block right above this comment),
            // so no special handling is needed.
        }

        Ok(())
    }

    /// Recreate the optimizers on all shards for this collection, in the background.
    ///
    /// Returns immediately and performs all the work - stopping the existing workers and starting
    /// new ones - in a detached task. Stopping the existing workers waits for in-flight
    /// optimizations to finish, which can take a long time. This is why it runs in the background:
    /// it is reached from paths that go through consensus, where blocking the caller stalls the
    /// whole consensus loop and can take down a cluster.
    ///
    /// At most one recreation runs at a time. If one is already running, this records that another
    /// run is needed and returns; the running task then runs once more when it finishes, picking up
    /// the latest config. Any number of requests that arrive while a task is running collapse into a
    /// single additional run (recreation always rebuilds from the current config, so coalescing is
    /// safe - the last run reflects the latest state).
    ///
    /// Errors are logged rather than returned: the configuration change that triggers the
    /// recreation has already been applied and persisted by the time we get here, so there is no
    /// caller left to propagate them to. Failures are also surfaced as optimizer errors per shard
    /// (see `LocalShard::on_optimizer_config_update`).
    /// Whether any local shard of this collection has an optimizer error recorded.
    pub async fn has_optimizer_errors(&self) -> bool {
        let shard_holder = self.shards_holder.read().await;
        for replica_set in shard_holder.all_shards() {
            if replica_set.has_local_optimizer_errors().await {
                return true;
            }
        }
        false
    }

    pub fn recreate_optimizers_background(&self) {
        self.recreate_optimizers_state
            .recreate_all
            .store(true, Ordering::Release);
        self.recreate_failed_or_trigger_optimizers_background();
    }

    /// Like [`Self::recreate_optimizers_background`], but only recreate failed optimizers, and
    /// trigger all others.
    ///
    /// Both wait for the local shard, which can be busy for a long time, so it must not block
    /// consensus either.
    pub fn recreate_failed_or_trigger_optimizers_background(&self) {
        // Single-flight: only spawn a task if none is running. Otherwise the request is coalesced
        // into a queued re-run handled by the task that is already running.
        if !self.recreate_optimizers_state.request() {
            return;
        }

        let shards_holder = self.shards_holder.clone();
        let collection_id = self.id.clone();
        let recreate_state = self.recreate_optimizers_state.clone();
        tokio::task::spawn(async move {
            loop {
                // Run the recreation as a child task, so a panic is contained (surfaced as a
                // `JoinError`) and never unwinds the coordinator loop below - which would otherwise
                // leave `running` stuck and wedge all future recreations.
                match tokio::task::spawn(Self::recreate_optimizers(
                    shards_holder.clone(),
                    recreate_state.clone(),
                ))
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => log::error!(
                        "Failed to recreate optimizers for collection {collection_id} in background: {err}",
                    ),
                    Err(err) => log::error!(
                        "Optimizer recreation task for collection {collection_id} failed: {err}",
                    ),
                }

                // Run again if a request arrived while we were running, otherwise stop. The
                // decision is a single atomic compare-and-swap (in `finish_run`), so a request
                // arriving exactly now is never lost: it either still sees us running (and queues a
                // re-run, handled by the next iteration) or sees us idle (and spawns a fresh task).
                if !recreate_state.finish_run() {
                    break;
                }
            }
        });
    }

    /// Stop the existing optimizers on all shards and start new ones using the current config.
    ///
    /// Implementation behind [`Collection::recreate_optimizers_background`]. Takes an owned
    /// [`SharedShardHolder`] so the returned future is `'static` and can be spawned as a task.
    ///
    /// # Cancel safety
    ///
    /// This method is not cancel safe and must be run to completion. Early cancellation may result in dead workers.
    async fn recreate_optimizers(
        shards_holder: SharedShardHolder,
        recreate_state: Arc<RecreateOptimizersState>,
    ) -> CollectionResult<()> {
        let recreate_all = recreate_state.recreate_all.swap(false, Ordering::AcqRel);

        // Don't hold the shards holder lock while shards stop their optimizations. That can take a
        // while, and blocks changes that need the write lock, such as creating a shard key.
        //
        // Shards added after this point don't need a restart, because they're built with the
        // config that is already updated. Shards removed after this point are stopped first,
        // which takes their local shard, so the restart doesn't start their workers again.
        let replica_sets: Vec<_> = shards_holder.read().await.all_shards().cloned().collect();
        let updates = replica_sets.iter().map(|replica_set| async move {
            if recreate_all {
                replica_set.on_optimizer_config_update().await
            } else {
                replica_set.recreate_failed_or_trigger_optimizers().await
            }
        });

        // `on_optimizer_config_update` is *not* cancel safe: once a shard has stopped its update
        // workers it must reach `run_workers` before the future is dropped. `try_join_all` cancels
        // sibling futures on the first error, so use `join_all` and aggregate errors instead.
        let results = future::join_all(updates).await;

        let mut first_err = None;
        for result in results {
            if let Err(err) = result {
                if first_err.is_none() {
                    first_err = Some(err);
                } else {
                    log::error!("Additional shard optimizer recreation failure: {err}");
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }

        Ok(())
    }

    pub async fn strict_mode_config(&self) -> Option<StrictModeConfig> {
        self.collection_config
            .read()
            .await
            .strict_mode_config
            .clone()
    }

    pub async fn vectors_config(&self) -> VectorsConfig {
        self.collection_config.read().await.params.vectors.clone()
    }

    pub async fn info(
        &self,
        shard_selection: &ShardSelectorInternal,
    ) -> CollectionResult<CollectionInfo> {
        let shards = self
            .select_shards(shard_selection, |shard, _| Arc::clone(shard))
            .await?;
        let mut requests: futures::stream::FuturesUnordered<_> = shards
            .iter()
            // `info` requests received through internal gRPC *always* have `shard_selection`
            .map(|shard| shard.info(shard_selection.is_shard_id()))
            .collect();

        let mut info = match requests.try_next().await? {
            Some(info) => info,
            None => CollectionInfo::empty(
                self.collection_config.read().await.clone(),
                self.payload_index_schema.read().clone(),
            ),
        };

        while let Some(response) = requests.try_next().await? {
            let CollectionInfo {
                status,
                optimizer_status,
                warnings,
                indexed_vectors_count,
                points_count,
                segments_count,
                config: _,
                payload_schema,
                update_queue,
                created_at: _,
            } = response;
            info.status = cmp::max(info.status, status);
            info.optimizer_status = cmp::max(info.optimizer_status, optimizer_status);
            info.indexed_vectors_count = info
                .indexed_vectors_count
                .zip(indexed_vectors_count)
                .map(|(a, b)| a + b);
            info.points_count = info.points_count.zip(points_count).map(|(a, b)| a + b);
            info.segments_count += segments_count;

            // Every shard reports the same config warnings, keep a single copy of each
            for warning in warnings {
                if !info.warnings.contains(&warning) {
                    info.warnings.push(warning);
                }
            }

            if let Some(UpdateQueueInfo {
                length,
                deferred_points,
            }) = &mut info.update_queue
            {
                *length += update_queue.as_ref().map(|q| q.length).unwrap_or(0);

                if let Some(response_deferred_count) = update_queue.and_then(|i| i.deferred_points)
                    && response_deferred_count > 0
                {
                    *deferred_points.get_or_insert_default() += response_deferred_count;
                }
            } else {
                info.update_queue = update_queue;
            }

            for (key, response_schema) in payload_schema {
                info.payload_schema
                    .entry(key)
                    .and_modify(|info_schema| info_schema.points += response_schema.points)
                    .or_insert(response_schema);
            }
        }

        let config = self.collection_config.read().await;

        // Shard responses from remote peers don't carry it, take it from the local config
        info.created_at = config.created_at;

        // Single shard requests come from other peers, which check replication on their side
        if !shard_selection.is_shard_id() {
            info.warnings
                .extend(replication_warning(&config.params, self.peer_count()));
        }

        Ok(info)
    }

    pub async fn cluster_info(&self, peer_id: PeerId) -> CollectionResult<CollectionClusterInfo> {
        let shards_holder = self.shards_holder.read().await;
        let shard_count = shards_holder.len();
        let mut local_shards = Vec::new();
        let mut remote_shards = Vec::new();
        let count_request = Arc::new(CountRequestInternal {
            filter: None,
            exact: false, // Don't need exact count of unique ids here, only size estimation
        });
        let shard_to_key = shards_holder.get_shard_id_to_key_mapping();

        // extract shards info
        for (shard_id, replica_set) in shards_holder.get_shards() {
            let peers = replica_set.peers();

            if replica_set.has_local_shard().await {
                let state = peers
                    .get(&replica_set.this_peer_id())
                    .copied()
                    .unwrap_or(ReplicaState::Dead);

                // Cluster info is explicitly excluded from hardware measurements
                // So that we can monitor hardware usage without interference
                let count_result = replica_set
                    .count_local(count_request.clone(), None, DeferredBehavior::VisibleOnly)
                    .unmeasured(reason(
                        "Cluster info is excluded from hardware measurements",
                    ))
                    .await
                    .unwrap_or_default();

                let points_count = count_result.map(|x| x.count).unwrap_or(0);
                local_shards.push(LocalShardInfo {
                    shard_id,
                    points_count,
                    state,
                    shard_key: shard_to_key.get(&shard_id).cloned(),
                })
            }
            for (peer_id, state) in replica_set.peers() {
                if peer_id == replica_set.this_peer_id() {
                    continue;
                }
                remote_shards.push(RemoteShardInfo {
                    shard_id,
                    peer_id,
                    state,
                    shard_key: shard_to_key.get(&shard_id).cloned(),
                });
            }
        }
        let shard_transfers =
            shards_holder.get_shard_transfer_info(&*self.transfer_tasks.lock().await);
        let resharding_operations = shards_holder.get_resharding_operations_info();

        // sort by shard_id
        local_shards.sort_by_key(|k| k.shard_id);
        remote_shards.sort_by_key(|k| k.shard_id);

        let info = CollectionClusterInfo {
            peer_id,
            shard_count,
            local_shards,
            remote_shards,
            shard_transfers,
            resharding_operations,
        };
        Ok(info)
    }

    pub async fn optimizations(
        &self,
        options: OptimizationsRequestOptions,
    ) -> CollectionResult<OptimizationsResponse> {
        let shards_holder = self.shards_holder.read().await;

        let futures: Vec<_> = shards_holder
            .all_shards()
            .map(|shard| shard.optimizations(options))
            .collect();

        let shard_responses = future::try_join_all(futures).await?;

        let mut merged = OptimizationsResponse::default();
        for shard_response in shard_responses {
            merged.merge(shard_response);
        }

        // Sort from newest to oldest
        merged
            .running
            .sort_by_key(|v| cmp::Reverse(v.progress.started_at));

        if let Some(completed) = &mut merged.completed {
            completed.sort_by_key(|v| cmp::Reverse(v.progress.started_at));
            if let Some(limit) = options.completed_limit {
                completed.truncate(limit);
            }
        }

        Ok(merged)
    }

    pub async fn print_warnings(&self) {
        let warnings = self.collection_config.read().await.get_warnings();
        for warning in warnings {
            log::warn!("Collection {}: {}", self.name(), warning.message);
        }
    }

    /// Number of peers in the cluster, including this one
    fn peer_count(&self) -> usize {
        let peers = self.channel_service.id_to_address.read();
        // This peer is not registered there if distributed mode is disabled
        let this_peer = usize::from(!peers.contains_key(&self.this_peer_id));
        peers.len() + this_peer
    }
}

/// Warn if the cluster has fewer peers than `replication_factor`
///
/// A peer holds at most one replica of a shard, so shards can't reach the configured replication
/// factor until more peers join the cluster.
fn replication_warning(params: &CollectionParams, peer_count: usize) -> Option<CollectionWarning> {
    let replication_factor = params.replication_factor.get() as usize;

    if peer_count >= replication_factor {
        return None;
    }

    let (peers, replicas) = if peer_count == 1 {
        ("peer", "replica")
    } else {
        ("peers", "replicas")
    };

    Some(CollectionWarning {
        message: format!(
            "`replication_factor` is {replication_factor}, but the cluster has only {peer_count} \
             {peers}, so a shard can't have more than {peer_count} {replicas}.",
        ),
    })
}
