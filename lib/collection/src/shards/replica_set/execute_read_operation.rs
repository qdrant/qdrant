use std::cmp;
use std::ops::Deref as _;

use futures::future::{self, BoxFuture};
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use rand::seq::SliceRandom as _;

use super::ShardReplicaSet;
use super::read_errors::read_operations_error;
use crate::operations::consistency_params::{ReadConsistency, ReadConsistencyType};
use crate::operations::routing::RoutingToken;
use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::remote_shard::RemoteShard;
use crate::shards::resolve::{Resolve, ResolveCondition};
use crate::shards::shard::PeerId;
use crate::shards::shard_trait::ShardOperation;

impl ShardReplicaSet {
    /// Execute read op. on replica set:
    /// 1 - Prefer local replica
    /// 2 - Otherwise uses `read_fan_out_ratio` to compute list of active remote shards.
    /// 3 - Falls back to all remaining shards if the optimization fails.
    /// It does not report failing peer_ids to the consensus.
    ///
    /// If `routing_token` is set, replicas are instead ordered deterministically and
    /// local-replica preference is disabled, so the same token consistently lands on
    /// the same replica. See [`RoutingToken`] and [`Self::execute_cluster_read_operation`].
    pub async fn execute_read_operation<Res, F>(
        &self,
        read_operation: F,
        routing_token: Option<RoutingToken>,
        local_only: bool,
    ) -> CollectionResult<Res>
    where
        F: Fn(&(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
    {
        if local_only {
            return self.execute_local_read_operation(read_operation).await;
        }

        let mut responses = self
            .execute_cluster_read_operation(read_operation, 1, routing_token, None)
            .await?;

        Ok(responses.pop().unwrap())
    }

    pub async fn execute_and_resolve_read_operation<Res, F>(
        &self,
        read_operation: F,
        read_consistency: Option<ReadConsistency>,
        routing_token: Option<RoutingToken>,
        local_only: bool,
    ) -> CollectionResult<Res>
    where
        F: Fn(&(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
        Res: Resolve,
    {
        if local_only {
            return self.execute_local_read_operation(read_operation).await;
        }

        let remotes = self.remotes.read().await;
        let (required_successful_results, condition) =
            self.resolve_read_consistency_plan(read_consistency, &remotes)?;

        self.execute_and_resolve_with_plan(
            |_peer_id, shard| read_operation(shard),
            required_successful_results,
            condition,
            routing_token,
            &remotes,
            None,
        )
        .await
    }

    pub(super) async fn execute_and_resolve_with_plan<Res, F>(
        &self,
        read_operation: F,
        required_successful_results: usize,
        condition: ResolveCondition,
        routing_token: Option<RoutingToken>,
        remotes: &[RemoteShard],
        preferred_peers: Option<&[PeerId]>,
    ) -> CollectionResult<Res>
    where
        F: Fn(PeerId, &(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
        Res: Resolve,
    {
        let mut responses: Vec<Res> = self
            .execute_cluster_read_operation_with_peers(
                read_operation,
                required_successful_results,
                routing_token,
                Some(remotes),
                preferred_peers,
            )
            .await?
            .into_iter()
            .map(|(_peer_id, response)| response)
            .collect();

        if responses.is_empty() {
            Ok(Res::default())
        } else if responses.len() == 1 {
            Ok(responses.pop().unwrap())
        } else {
            Ok(Res::resolve(responses, condition))
        }
    }

    pub(super) fn resolve_read_consistency_plan(
        &self,
        read_consistency: Option<ReadConsistency>,
        remotes: &[RemoteShard],
    ) -> CollectionResult<(usize, ResolveCondition)> {
        let read_consistency = read_consistency.unwrap_or_default();

        let local_count = usize::from(self.peer_state(self.this_peer_id()).is_some());
        let active_local_count = usize::from(self.peer_is_readable(self.this_peer_id()));
        let initializing_local_count = usize::from(self.peer_is_initializing(self.this_peer_id()));

        let remotes_count = remotes.len();

        // TODO(resharding): Handle resharded shard?
        let active_remotes_count = remotes
            .iter()
            .filter(|remote| self.peer_is_readable(remote.peer_id))
            .count();
        let initializing_remotes_count = remotes
            .iter()
            .filter(|remote| self.peer_is_initializing(remote.peer_id))
            .count();

        let total_count = local_count + remotes_count;
        let active_count = active_local_count + active_remotes_count;
        let initializing_count = initializing_local_count + initializing_remotes_count;

        let (mut required_successful_results, condition) = match read_consistency {
            ReadConsistency::Type(ReadConsistencyType::All) => (total_count, ResolveCondition::All),

            ReadConsistency::Type(ReadConsistencyType::Majority) => {
                (total_count, ResolveCondition::Majority)
            }

            ReadConsistency::Type(ReadConsistencyType::Quorum) => {
                (total_count / 2 + 1, ResolveCondition::All)
            }

            ReadConsistency::Factor(factor) => {
                (factor.clamp(1, total_count), ResolveCondition::All)
            }
        };

        if active_count + initializing_count < required_successful_results {
            return Err(CollectionError::service_error(format!(
                "The replica set for shard {} on peer {} does not have enough active replicas",
                self.shard_id,
                self.this_peer_id(),
            )));
        }

        if active_count < required_successful_results {
            required_successful_results = cmp::max(
                required_successful_results.saturating_sub(initializing_count),
                active_count,
            );
        }

        Ok((required_successful_results, condition))
    }

    pub(super) async fn execute_local_read_operation<Res, F>(
        &self,
        read_operation: F,
    ) -> CollectionResult<Res>
    where
        F: Fn(&(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
    {
        let _partial_snapshot_search_lock =
            self.partial_snapshot_meta.try_take_search_read_lock()?;

        let local = self.local.read().await;

        let Some(local) = local.deref() else {
            return Err(CollectionError::service_error(format!(
                "Local shard {} not found",
                self.shard_id
            )));
        };

        read_operation(local.get()).await
    }

    /// Fan a read out across the replica set and collect `required_successful_results`
    /// responses.
    ///
    /// Replica ordering depends on `routing_token`:
    /// - `None` (default): the local replica is preferred (tried first), remaining
    ///   readable remotes are shuffled randomly to balance load.
    /// - `Some(token)`: all readable candidates (local + remotes) are ordered by a
    ///   stable hash of `(token, peer_id)`, identical on every node. Local-replica
    ///   preference and the local-update fan-out are disabled, and the default
    ///   fan-out is forced to 0, so the read sticks to the token's primary replica
    ///   and only falls back (in hash order) on failure. See [`RoutingToken`].
    pub(super) async fn execute_cluster_read_operation<Res, F>(
        &self,
        read_operation: F,
        required_successful_results: usize,
        routing_token: Option<RoutingToken>,
        remotes: Option<&[RemoteShard]>,
    ) -> CollectionResult<Vec<Res>>
    where
        F: Fn(&(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
    {
        self.execute_cluster_read_operation_with_peers(
            |_peer_id, shard| read_operation(shard),
            required_successful_results,
            routing_token,
            remotes,
            None,
        )
        .await
        .map(|results| results.into_iter().map(|(_peer_id, res)| res).collect())
    }

    pub(super) async fn execute_cluster_read_operation_with_peers<Res, F>(
        &self,
        read_operation: F,
        required_successful_results: usize,
        routing_token: Option<RoutingToken>,
        remotes: Option<&[RemoteShard]>,
        preferred_peers: Option<&[PeerId]>,
    ) -> CollectionResult<Vec<(PeerId, Res)>>
    where
        F: Fn(PeerId, &(dyn ShardOperation + Send + Sync)) -> BoxFuture<'_, CollectionResult<Res>>,
    {
        let remotes_guard;
        let remotes: &[RemoteShard] = match remotes {
            Some(remotes) => remotes,
            None => {
                remotes_guard = self.remotes.read().await;
                &remotes_guard
            }
        };

        // We don't need to explicitly check partial snapshot recovery lock, because
        // - partial snapshot recovery *write-locks* `local` shard when applying partial snapshot
        // - this method *tries* to read-lock `local` shard, and if it's unavailable, fan-out
        //   request to other replicas

        let local_read = self.local.try_read().ok();
        let local_read = local_read.as_ref().and_then(|local| local.as_ref());

        let (local, is_local_ready, update_watcher) = match local_read {
            Some(local) => {
                let update_watcher = local.watch_for_update();
                let is_local_ready = !local.is_update_in_progress();

                (Some(local), is_local_ready, Some(update_watcher))
            }

            None => (None, false, None),
        };

        let local_is_readable = self.peer_is_readable(self.this_peer_id());

        // With a routing token we route deterministically (see `RoutingToken`):
        // candidates are ordered by a stable hash of `(token, peer_id)` and the local
        // replica gets no special preference, so the same token lands on the same
        // replica regardless of which node received the request.
        let deterministic_routing = routing_token.is_some();

        let local_peer_id = self.this_peer_id();
        let local_operation = if local_is_readable {
            let local_operation = async {
                let Some(local) = local else {
                    return Err(CollectionError::service_error(format!(
                        "Local shard {} not found",
                        self.shard_id,
                    )));
                };

                read_operation(local_peer_id, local.get()).await
            };

            Some((
                local_peer_id,
                local_operation
                    .map(move |result| (local_peer_id, result, true))
                    .left_future(),
            ))
        } else {
            None
        };

        let local_count = usize::from(local_operation.is_some());

        // TODO(resharding): Handle resharded shard?
        let readable_remotes = remotes
            .iter()
            .filter(|remote| self.peer_is_readable(remote.peer_id))
            .map(|remote| {
                let peer_id = remote.peer_id;
                (
                    peer_id,
                    read_operation(peer_id, remote)
                        .map(move |result| (peer_id, result, false))
                        .right_future(),
                )
            });

        // Candidate operations tagged with their peer id, local first (if present).
        let mut ordered_operations: Vec<_> = local_operation
            .into_iter()
            .chain(readable_remotes)
            .collect();

        match routing_token {
            // Deterministic routing: order every candidate (local included) by the
            // stable per-peer key. No local-replica preference.
            Some(token) => {
                ordered_operations
                    .sort_by_cached_key(|(peer_id, _)| (token.peer_key(*peer_id), *peer_id));
            }
            // Default routing: keep the local replica first, shuffle the remotes to
            // spread load across them.
            None => {
                ordered_operations[local_count..].shuffle(&mut rand::rng());
            }
        }

        // Prioritize peers that already participated in a prior phase (e.g. IDF alignment)
        // while keeping spare readable replicas behind them for hedging and failover.
        if let Some(preferred) = preferred_peers {
            ordered_operations.sort_by_key(|(peer_id, _)| !preferred.contains(peer_id));
        }

        let mut operations = ordered_operations
            .into_iter()
            .map(|(_peer_id, operation)| operation);

        // Possible scenarios:
        //
        // - Deterministic routing: default fan-out is 0, only the primary replica is
        //   queried (ordered fallback on failure) to keep the read sticky.
        // - Local is available: default fan-out is 0 (no fan-out, unless explicitly requested)
        // - Local is not available: default fan-out is 1
        // - There is no local: default fan-out is 1

        let default_fan_out = if deterministic_routing || (is_local_ready && local_is_readable) {
            0
        } else {
            1
        };

        let (read_fan_out_factor, fan_out_delay) = {
            let guard = self.collection_config.read().await;
            let params = &guard.params;

            let read_fan_out_factor =
                params.read_fan_out_factor.unwrap_or(default_fan_out) as usize;
            let read_fan_out_delay = params.read_fan_out_delay_ms.and_then(|delay| {
                if delay == 0 {
                    None
                } else {
                    Some(tokio::time::Duration::from_millis(delay))
                }
            });
            (read_fan_out_factor, read_fan_out_delay)
        };

        let initial_concurrent_operations = required_successful_results + read_fan_out_factor;

        let mut pending_operations: FuturesUnordered<_> = operations
            .by_ref()
            .take(initial_concurrent_operations)
            .collect();

        let mut responses = Vec::new();
        let mut errors = Vec::new();

        let mut is_local_operation_resolved = false;

        let update_watcher = async move {
            match update_watcher {
                Some(update_watcher) => update_watcher.await,
                None => future::pending().await,
            }
        };

        let update_watcher = update_watcher.fuse();

        tokio::pin!(update_watcher);

        let fan_out_delay_sleep = async move {
            match fan_out_delay {
                Some(delay) => tokio::time::sleep(delay).await,
                None => future::pending().await,
            }
        };

        let fan_out_delay_sleep = fan_out_delay_sleep.fuse();

        tokio::pin!(fan_out_delay_sleep);

        let mut is_fan_out_delay_resolved = false;

        loop {
            let peer_id;
            let result;

            tokio::select! {
                operation_result = pending_operations.next() => {
                    let Some(operation_result) = operation_result else {
                        break;
                    };

                    let (op_peer_id, operation_result, is_local_operation) = operation_result;

                    peer_id = op_peer_id;
                    result = operation_result;

                    if is_local_operation {
                        is_local_operation_resolved = true;
                    }
                }

                _ = &mut update_watcher, if local_is_readable && !is_local_operation_resolved && !deterministic_routing => {
                    pending_operations.extend(operations.next());
                    continue;
                }

                _ = &mut fan_out_delay_sleep, if !is_fan_out_delay_resolved => {
                    is_fan_out_delay_resolved = true;
                    pending_operations.extend(operations.next());
                    continue;
                }
            }

            match result {
                Ok(response) => {
                    responses.push((peer_id, response));

                    if responses.len() >= required_successful_results {
                        break;
                    }
                }

                Err(error) => {
                    if error.is_transient() {
                        log::debug!("Read operation failed: {error}");
                        errors.push(error);
                    } else {
                        return Err(error);
                    }

                    pending_operations.extend(operations.next());

                    if responses.len() + pending_operations.len() < required_successful_results {
                        break;
                    }
                }
            }
        }

        if responses.len() >= required_successful_results {
            Ok(responses)
        } else {
            Err(read_operations_error(responses.len(), errors))
        }
    }
}
