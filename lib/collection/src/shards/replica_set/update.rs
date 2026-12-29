use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Deref as _;
use std::time::Duration;

use common::ambient::{self, AmbientFutureExt as _, Handoff};
use common::reason::reason;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use itertools::Itertools as _;
#[cfg(feature = "testing")]
use shard::locked_segment::LockedSegment;
use tokio::sync::oneshot;
use tokio::task::yield_now;
use tokio_util::task::AbortOnDropHandle;

use super::{ShardReplicaSet, clock_set};
use crate::operations::point_ops::WriteOrdering;
use crate::operations::types::{CollectionError, CollectionResult, UpdateResult, UpdateStatus};
use crate::operations::{ClockTag, CollectionUpdateOperations, OperationWithClockTag};
use crate::shards::local_shard::filter_update_limit::{FilterUpdateLimit, FilterUpdateLimitCheck};
use crate::shards::local_shard::shard_ops::{SubmitOutcome, await_update_result};
use crate::shards::replica_set::clock_set::ClockGuard;
use crate::shards::replica_set::replica_set_state::{ReplicaSetState, ReplicaState};
use crate::shards::shard::{PeerId, Shard};
use crate::shards::shard_trait::{ShardOperation as _, WaitUntil};

/// Maximum number of attempts for applying an update with a new clock.
///
/// If an update is rejected because of an old clock, we will try again with a new clock. This
/// describes the maximum number of times we try the update.
const UPDATE_MAX_CLOCK_REJECTED_RETRIES: usize = 3;

const DEFAULT_SHARD_DEACTIVATION_TIMEOUT: Duration = Duration::from_secs(30);

impl ShardReplicaSet {
    /// Update local shard if any without forwarding to remote shards
    ///
    /// If `force` is true, the operation will be applied unconditionally no matter the replica
    /// state. Must only be used internally.
    ///
    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    pub async fn update_local(
        &self,
        operation: OperationWithClockTag,
        wait: WaitUntil,
        timeout: Option<Duration>,
        force: bool,
    ) -> CollectionResult<Option<UpdateResult>> {
        // `ShardOperations::update` is not guaranteed to be cancel safe, so this method is not
        // cancel safe.

        let local = self.local.read().await;

        let Some(shard) = local.deref() else {
            return Ok(None);
        };

        let Some(state) = self.peer_state(self.this_peer_id()) else {
            return Ok(None);
        };

        let handoff = if state.is_resharding() {
            Handoff::unmeasured(reason("Don't measure hw when resharding"))
        } else {
            ambient::current()
        };

        // Decide whether to apply the operation in the current replica state.
        // `force` and a force-tagged clock both bypass the recovery-state guard.
        let accepts_operation = match state {
            ReplicaState::Active
            | ReplicaState::Partial
            | ReplicaState::Initializing
            | ReplicaState::Listener
            | ReplicaState::Resharding
            | ReplicaState::ReshardingScaleDown
            | ReplicaState::ActiveRead => true,
            // Recovery states only accept updates with an explicit force flag.
            ReplicaState::PartialSnapshot | ReplicaState::Recovery => {
                force || operation.clock_tag.is_some_and(|tag| tag.force)
            }
            // Dead/ManualRecovery only accept updates when the caller forces.
            ReplicaState::Dead | ReplicaState::ManualRecovery => force,
        };

        if !accepts_operation {
            if matches!(
                state,
                ReplicaState::PartialSnapshot | ReplicaState::Recovery
            ) && log::log_enabled!(log::Level::Debug)
            {
                if let Some(ids) = operation.operation.point_ids() {
                    log::debug!(
                        "Operation affecting point IDs {ids:?} rejected on this peer, force flag required in recovery state",
                    );
                } else {
                    log::debug!(
                        "Operation {} rejected on this peer, force flag required in recovery state",
                        operation.operation.log_summary(),
                    );
                }
            }
            return Ok(None);
        }

        // Listener replicas only durably ack to WAL; everything else honours
        // the caller-supplied wait/timeout.
        let (effective_wait, effective_timeout) = if state.is_listener() {
            (WaitUntil::Wal, None)
        } else {
            (wait, timeout)
        };

        // Rate limit update operations on Active replica.
        if state.is_write_rate_limitable() {
            self.check_operation_write_rate_limiter(shard, &operation)
                .await?;
        }

        let limit_check = FilterUpdateLimitCheck::for_replica_state(state);

        // For a plain `Shard::Local` or `Shard::QueueProxy`, submit the operation while the read
        // guard is held (brief), then drop the guard before awaiting completion. Holding the guard
        // across a deferred-points wait would deadlock concurrent shard transfers that need
        // `local.write()`. Other proxy variants are transient and keep the inline-await path.
        let result = match shard {
            Shard::Local(local_shard) => {
                let outcome = local_shard
                    .submit_update(operation, effective_wait, limit_check)
                    .in_ambient(handoff)
                    .await?;
                drop(local);
                await_update_result(outcome, effective_timeout).await?
            }
            Shard::QueueProxy(queue_proxy) => {
                let outcome = queue_proxy
                    .submit_update(operation, effective_wait, limit_check)
                    .in_ambient(handoff)
                    .await?;
                drop(local);
                await_update_result(outcome, effective_timeout).await?
            }
            Shard::ForwardProxy(_) | Shard::Dummy(_) => {
                shard
                    .get()
                    .update(operation, effective_wait, effective_timeout)
                    .in_ambient(handoff)
                    .await?
            }
        };

        Ok(Some(result))
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    pub async fn update_with_consistency(
        &self,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
        update_only_existing: bool,
    ) -> CollectionResult<UpdateResult> {
        // `ShardReplicaSet::update` is not cancel safe, so this method is not cancel safe.

        let Some(leader_peer) = self.leader_peer_for_update(ordering) else {
            return Err(CollectionError::service_error(format!(
                "Cannot update shard {}:{} with {ordering:?} ordering because no leader could be selected",
                self.collection_id, self.shard_id
            )));
        };

        let peer_state = self.peer_state(leader_peer);
        let handoff = if peer_state.is_some_and(|state| state.is_resharding()) {
            Handoff::unmeasured(reason("Don't measure hw when resharding"))
        } else {
            ambient::current()
        };

        // If we are the leader, run the update from this replica set
        if leader_peer == self.this_peer_id() {
            // Lock updates if ordering is strong or medium
            let _write_ordering_lock = match ordering {
                WriteOrdering::Strong | WriteOrdering::Medium => {
                    Some(self.write_ordering_lock.lock().await)
                }
                WriteOrdering::Weak => None,
            };

            self.update(operation, wait, timeout, update_only_existing)
                .in_ambient(handoff)
                .await
        } else {
            // Forward the update to the designated leader
            self.forward_update(leader_peer, operation, wait, timeout, ordering).in_ambient(handoff)
            .await
                .map_err(|err| {
                    if err.is_transient() {
                        // Deactivate the peer if forwarding failed with transient error
                        let replica_state = self.replica_state.read();

                        // Note, we explicitly *don't* want to use `from_state` for `ReshardingScaleDown`,
                        // because it interacts poorly with how abort resharding currently works. 😔
                        //
                        // See https://github.com/qdrant/qdrant/pull/7849#issuecomment-4720894619
                        let from_state = replica_state
                            .get_peer_state(leader_peer)
                            .filter(|state| !state.is_partial_or_recovery());

                        self.add_locally_disabled(Some(&replica_state), leader_peer, from_state);

                        // Return service error
                        CollectionError::service_error(format!(
                            "Failed to apply update with {ordering:?} ordering via leader peer {leader_peer}: {err}"
                        ))
                    } else {
                        err
                    }
                })
        }
    }

    /// Designated a leader replica for the update based on the WriteOrdering
    fn leader_peer_for_update(&self, ordering: WriteOrdering) -> Option<PeerId> {
        match ordering {
            WriteOrdering::Weak => Some(self.this_peer_id()), // no requirement for consistency
            WriteOrdering::Medium => self.highest_alive_replica_peer_id(), // consistency with highest alive replica
            WriteOrdering::Strong => self.highest_replica_peer_id(), // consistency with highest replica
        }
    }

    fn highest_alive_replica_peer_id(&self) -> Option<PeerId> {
        let read_lock = self.replica_state.read();
        let peer_ids = read_lock.peers().keys().cloned().collect::<Vec<_>>();
        drop(read_lock);

        peer_ids
            .into_iter()
            .filter(|&peer_id| self.peer_can_be_source_of_truth(peer_id)) // re-acquire replica_state read lock
            .max()
    }

    fn highest_replica_peer_id(&self) -> Option<PeerId> {
        self.replica_state.read().peers().keys().max().cloned()
    }

    pub async fn get_clock(&self) -> ClockGuard {
        loop {
            match self.clock_set.lock().await.get_clock() {
                Some(clock) => return clock,
                // Prevent blocking async runtime with spinlock
                None => yield_now().await,
            }
        }
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    async fn update(
        &self,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        update_only_existing: bool,
    ) -> CollectionResult<UpdateResult> {
        // `ShardRepilcaSet::update_impl` is not cancel safe, so this method is not cancel safe.

        // TODO: Optimize `remotes`/`local`/`clock` locking for the "happy path"?
        //
        // E.g., refactor `update`/`update_impl`, so that it would be possible to:
        // - lock `remotes`, `local`, `clock` (in specified order!) on the *first* iteration of the loop
        // - then release and lock `remotes` and `local` *only* for all next iterations
        // - but keep initial `clock` for the whole duration of `update`
        let clock_timeout = timeout.unwrap_or(Duration::MAX);
        let mut clock = tokio::time::timeout(clock_timeout, self.get_clock())
            .await
            .map_err(|_| {
                CollectionError::timeout(
                    clock_timeout,
                    format!("Failed to acquire clock for update operation within {timeout:?}"),
                )
            })?;

        for attempt in 1..=UPDATE_MAX_CLOCK_REJECTED_RETRIES {
            let is_non_zero_tick = clock.current_tick().is_some();

            let res = self
                .update_impl(
                    operation.clone(),
                    wait,
                    timeout,
                    &mut clock,
                    update_only_existing,
                )
                .await?;

            if let Some(res) = res {
                return Ok(res);
            }

            // Log a warning, if operation was rejected... but only if operation had a non-0 tick,
            // because operations with tick 0 should *always* be rejected and rejection is *expected*.
            if is_non_zero_tick && log::log_enabled!(log::Level::Warn) {
                if let Some(ids) = operation.point_ids() {
                    log::warn!(
                        "Operation affecting point IDs {ids:?} was rejected by some node(s), retrying... \
                         (attempt {attempt}/{UPDATE_MAX_CLOCK_REJECTED_RETRIES})"
                    );
                } else {
                    log::warn!(
                        "Operation {} was rejected by some node(s), retrying... \
                         (attempt {attempt}/{UPDATE_MAX_CLOCK_REJECTED_RETRIES})",
                        operation.log_summary(),
                    );
                }
            }
        }

        Err(CollectionError::service_error(format!(
            "Failed to apply operation {} \
             after {UPDATE_MAX_CLOCK_REJECTED_RETRIES} attempts, \
             all attempts were rejected",
            operation.log_summary(),
        )))
    }

    /// # Cancel safety
    ///
    /// This method is *not* cancel safe.
    async fn update_impl(
        &self,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        clock: &mut clock_set::ClockGuard,
        update_only_existing: bool,
    ) -> CollectionResult<Option<UpdateResult>> {
        // `LocalShard::update` is not guaranteed to be cancel safe and it's impossible to cancel
        // multiple parallel updates in a way that is *guaranteed* not to introduce inconsistencies
        // between nodes, so this method is not cancel safe.

        let write_consistency_factor = self
            .collection_config
            .read()
            .await
            .params
            .write_consistency_factor
            .get() as usize;

        // Snapshot the remote shards into owned values, then drop the read guard so
        // we don't hold `remotes.read()` across the long update await. Holding it
        // would deadlock with `add_remote`'s `remotes.write()` on the consensus
        // apply path (e.g. when starting a shard transfer concurrently with a
        // wait=true update that's parked on a deferred-points wait).
        let remotes_snapshot = self.remotes.read().await.clone();

        let local = self.local.read().await;
        let this_peer_id = self.this_peer_id();

        // Read all consensus states under a single `replica_state` guard so
        // `consensus_updatable_count` reflects one consistent snapshot, then drop it
        // before acquiring `locally_disabled_peers` to preserve lock ordering.
        let (consensus_updatable_remotes, local_consensus_updatable) = {
            let replica_state = self.replica_state.read();
            let remotes_updatable: Vec<_> = remotes_snapshot
                .into_iter()
                .filter(|rs| {
                    replica_state
                        .get_peer_state(rs.peer_id)
                        .is_some_and(ReplicaState::is_updatable)
                })
                .collect();
            let local_updatable = local.is_some()
                && replica_state
                    .get_peer_state(this_peer_id)
                    .is_some_and(ReplicaState::is_updatable);
            (remotes_updatable, local_updatable)
        };

        let consensus_updatable_count =
            usize::from(local_consensus_updatable) + consensus_updatable_remotes.len();

        // Filter out locally disabled peers under a single guard. Locally disabling
        // an unreachable peer avoids hammering it while consensus deactivates it,
        // but must not silently lower the effective write_consistency_factor.
        let (updatable_remote_shards, local_is_updatable) = {
            let locally_disabled = self.locally_disabled_peers.read();
            let remotes_attemptable: Vec<_> = consensus_updatable_remotes
                .into_iter()
                .filter(|rs| !locally_disabled.is_disabled(rs.peer_id))
                .collect();
            let local_attemptable =
                local_consensus_updatable && !locally_disabled.is_disabled(this_peer_id);
            (remotes_attemptable, local_attemptable)
        };

        // A resource quota describes this node, not the operation, so it only
        // disqualifies the local replica from taking the write. The other
        // replicas are on other machines and answer for themselves.
        let local_quota_failure = (local_is_updatable && operation.consumes_quota())
            .then(|| shard::quota::global().check_update().err())
            .flatten();
        let local_is_updatable = local_is_updatable && local_quota_failure.is_none();

        if updatable_remote_shards.is_empty() && !local_is_updatable {
            // With nowhere else for the write to land, the quota is the answer
            // the client gets, rather than a note about a deactivated replica.
            if let Some(err) = local_quota_failure {
                return Err(err.into());
            }

            return Err(CollectionError::service_error(format!(
                "The replica set for shard {} on peer {this_peer_id} has no active replica",
                self.shard_id,
            )));
        }

        let minimal_success_count = write_consistency_factor.min(consensus_updatable_count);
        let attemptable_count = updatable_remote_shards.len() + usize::from(local_is_updatable);

        if attemptable_count < minimal_success_count {
            if let Some(err) = local_quota_failure {
                return Err(err.into());
            }

            return Err(CollectionError::service_error(format!(
                "Cannot apply operation to shard {}: only {attemptable_count} updatable replica(s) available, \
                 but write_consistency_factor requires {minimal_success_count} \
                 (out of {consensus_updatable_count} updatable replicas in consensus)",
                self.shard_id,
            )));
        }

        let current_clock_tick = clock.tick_once();
        let clock_tag = ClockTag::new(this_peer_id, clock.id() as _, current_clock_tick);
        let operation = OperationWithClockTag::new(operation, Some(clock_tag));
        let is_listener = self
            .peer_state(this_peer_id)
            .is_some_and(ReplicaState::is_listener);

        let local_wait = if is_listener { WaitUntil::Wal } else { wait };

        // Rate-limit local writes on Active replica, while we still hold the read guard.
        if local_is_updatable
            && self.peer_is_write_rate_limitable(this_peer_id)
            && let Some(shard) = local.deref()
        {
            self.check_operation_write_rate_limiter(shard, &operation)
                .await?;
        }

        let update_concurrency = self.shared_storage_config.update_concurrency;

        // An update by filter may be refused by active replicas, see `max_filter_update_points`.
        // Other replicas don't check the limit, so they must not get the update before an active
        // replica accepted it. Otherwise a refused update would stay on a replica that is being
        // recovered, and the transfer doesn't fix points it has already sent.
        let checks_limit = |peer_id| match self.peer_state(peer_id) {
            Some(state) => match FilterUpdateLimitCheck::for_replica_state(state) {
                FilterUpdateLimitCheck::Enforce => true,
                FilterUpdateLimitCheck::Skip => false,
            },
            None => false,
        };
        let local_checks_limit = local_is_updatable && checks_limit(this_peer_id);
        let (checking_remotes, other_remotes): (Vec<_>, Vec<_>) = updatable_remote_shards
            .into_iter()
            .partition(|remote| checks_limit(remote.peer_id));

        let has_checking_replicas = local_checks_limit || !checking_remotes.is_empty();
        let has_other_replicas =
            (local_is_updatable && !local_checks_limit) || !other_remotes.is_empty();
        let hold_other_replicas = has_checking_replicas
            && has_other_replicas
            && FilterUpdateLimit::new(
                self.collection_config
                    .read()
                    .await
                    .strict_mode_config
                    .as_ref(),
                &operation.operation,
            )
            .is_some();

        // Build remote update futures up front; they're identical between all
        // local-dispatch paths and don't borrow from the local read guard.
        let remote_future = |remote: RemoteShard| {
            let operation = operation.clone();
            async move {
                let peer_id = remote.peer_id;
                remote
                    .update(operation, wait, timeout)
                    .await
                    .map(|ok| (peer_id, ok))
                    .map_err(|err| (peer_id, err))
            }
        };
        let mut remote_futures: Vec<_> = checking_remotes.into_iter().map(remote_future).collect();
        let mut held_remote_futures: Vec<_> =
            other_remotes.into_iter().map(remote_future).collect();
        if !hold_other_replicas {
            remote_futures.append(&mut held_remote_futures);
        }

        // For a plain `Shard::Local`, submit the operation while the read
        // guard is held (brief), then drop the guard before awaiting
        // completion. Holding the guard across a deferred-points wait would
        // deadlock concurrent shard transfers that need `local.write()`.
        // Proxy variants are transient and keep the inline-await path.
        let mut all_res: Vec<Result<(PeerId, UpdateResult), (PeerId, CollectionError)>> =
            match local.deref() {
                // The local replica has to wait for a remote one, don't hold the guard meanwhile
                Some(_) if local_is_updatable && hold_other_replicas && !local_checks_limit => {
                    drop(local);

                    let local_update = async move {
                        self.update_local(operation, local_wait, timeout, false)
                            .await
                            .and_then(|result| {
                                // The state has changed while we waited, same error as from a remote
                                result.ok_or_else(|| {
                                    CollectionError::pre_condition_failed(format!(
                                        "Shard {} on peer {this_peer_id} does not accept updates",
                                        self.shard_id,
                                    ))
                                })
                            })
                            .map(|ok| (this_peer_id, ok))
                            .map_err(|err| (this_peer_id, err))
                    };

                    let update_futures = remote_futures.into_iter().map(|f| f.right_future());
                    let held_futures = std::iter::once(local_update.left_future())
                        .chain(held_remote_futures.into_iter().map(|f| f.right_future()));

                    run_update_futures(
                        update_futures.collect(),
                        held_futures.collect(),
                        update_concurrency,
                    )
                    .await
                }
                Some(Shard::Local(local_shard)) if local_is_updatable => {
                    #[cfg(feature = "staging")]
                    let abort_after_local_update =
                        super::staging::abort_after_local_update(&operation.operation);

                    // If the local replica refuses the update, it isn't sent to the other replicas
                    let limit_check = self.peer_state(this_peer_id).map_or(
                        FilterUpdateLimitCheck::Skip,
                        FilterUpdateLimitCheck::for_replica_state,
                    );
                    let outcome = local_shard
                        .submit_update(operation, local_wait, limit_check)
                        .await?;

                    // A rejected clock tick is not written to the local WAL,
                    // so we don't abort and let the update retry with a newer tick
                    let is_written_to_wal = match &outcome {
                        SubmitOutcome::Submitted { .. } => true,
                        SubmitOutcome::ClockRejected { .. } => false,
                    };

                    #[cfg(feature = "staging")]
                    if abort_after_local_update && is_written_to_wal {
                        log::warn!(
                            "Aborting after local update of shard {}:{}, \
                             before sending it to remote replicas",
                            self.collection_id,
                            self.shard_id,
                        );
                        std::process::abort();
                    }

                    drop(local);

                    // Accepted already, no need to hold other replicas until it is applied
                    if is_written_to_wal {
                        remote_futures.append(&mut held_remote_futures);
                    }

                    let mut update_futures = Vec::with_capacity(remote_futures.len() + 1);
                    let local_update = async move {
                        await_update_result(outcome, timeout)
                            .await
                            .map(|ok| (this_peer_id, ok))
                            .map_err(|err| (this_peer_id, err))
                    };
                    update_futures.push(local_update.left_future());
                    update_futures.extend(remote_futures.into_iter().map(|f| f.right_future()));
                    let held_futures = held_remote_futures.into_iter().map(|f| f.right_future());

                    run_update_futures(update_futures, held_futures.collect(), update_concurrency)
                        .await
                }
                None
                | Some(Shard::Local(_))
                | Some(Shard::ForwardProxy(_))
                | Some(Shard::QueueProxy(_))
                | Some(Shard::Dummy(_)) => {
                    let mut update_futures = Vec::with_capacity(remote_futures.len() + 1);

                    if let Some(shard) = local.deref()
                        && local_is_updatable
                    {
                        let local_update = async move {
                            shard
                                .get()
                                .update(operation, local_wait, timeout)
                                .await
                                .map(|ok| (this_peer_id, ok))
                                .map_err(|err| (this_peer_id, err))
                        };
                        update_futures.push(local_update.left_future());
                    }
                    update_futures.extend(remote_futures.into_iter().map(|f| f.right_future()));

                    let held_futures = held_remote_futures.into_iter().map(|f| f.right_future());

                    let res = run_update_futures(
                        update_futures,
                        held_futures.collect(),
                        update_concurrency,
                    )
                    .await;
                    drop(local);
                    res
                }
            };

        // Recorded as a failure of this peer, so the replica set treats a node
        // over its quota exactly like one that went offline: deactivate it, and
        // let the operation stand if enough replicas took the write.
        if let Some(err) = local_quota_failure {
            all_res.push(Err((this_peer_id, err.into())));
        }

        let (successes, failures): (Vec<_>, Vec<_>) = all_res.into_iter().partition_result();

        // Advance clock if some replica echoed *newer* tick

        let new_clock_tick = successes
            .iter()
            .filter_map(|(_, result)| {
                let echo_tag = result.clock_tag?;

                if echo_tag.peer_id != clock_tag.peer_id {
                    debug_assert!(
                        false,
                        "Echoed clock tag peer_id does not match the original",
                    );
                    return None;
                }

                if echo_tag.clock_id != clock_tag.clock_id {
                    debug_assert!(
                        false,
                        "Echoed clock tag clock_id does not match the original",
                    );
                    return None;
                }

                Some(echo_tag.clock_tick)
            })
            .max();

        if let Some(new_clock_tick) = new_clock_tick {
            clock.advance_to(new_clock_tick);
        }

        // Notify consensus about replica failures if:
        // 1. there are some failures, but enough successes for the operation to be accepted
        // 2. a resharding replica failed, and there are not enough successes for the operation to be accepted
        //
        // Notify user about potential consistency problems if:
        // 1. there are some failures and enough successes, but we fail to deactivate the failed replicas
        // 2. successes were not applied to any Active or Resharding replica
        //
        // Notify user with operation error if:
        // 1. there are not enough successes for the operation to be accepted
        // 2. any replica refused an update by filter because it affects too many points. The
        //    replica is healthy, so it is not deactivated. The user has to split the update and
        //    retry, which also applies it to the replica that refused it. If no active replica
        //    accepted it, replicas in other states did not receive it.

        let failure_error = if let Some((peer_id, collection_error)) = failures.first() {
            format!("Failed peer: {peer_id}, error: {collection_error}")
        } else {
            String::new()
        };

        if !failures.is_empty() {
            for (peer_id, err) in &failures {
                log::warn!(
                    "Failed to update shard {}:{} on peer {peer_id}, error: {err}",
                    self.collection_id,
                    self.shard_id,
                );
            }

            // If there is at least one full-complete operation, we can't ignore non-transient errors (4xx)
            // And we must deactivate failed replicas to ensure consistency
            let has_full_completed_updates = successes.iter().any(|(_, res)| match res.status {
                UpdateStatus::Completed => true,
                UpdateStatus::Acknowledged => false,
                UpdateStatus::ClockRejected => false,
                UpdateStatus::WaitTimeout => false,
            });

            let (refusals, failures): (Vec<_>, Vec<_>) = failures
                .into_iter()
                .partition(|(_, err)| err.is_filter_update_limit_exceeded());

            if successes.len() >= minimal_success_count {
                // If there are enough successes, deactivate failed replicas
                // Failed replicas will automatically recover from another replica ensuring consistency

                let failures_to_handle: Vec<_> = if !has_full_completed_updates {
                    // We can only deactivate transient errors
                    failures
                        .into_iter()
                        .filter(|(_, err)| err.is_transient())
                        .collect()
                } else {
                    failures
                };

                let wait_for_deactivation = self.handle_failed_replicas(
                    &failures_to_handle,
                    &self.replica_state.read(),
                    update_only_existing,
                );

                // Wait for replica failures to be accepted, otherwise return consistency error
                if wait.needs_callback() && wait_for_deactivation {
                    // ToDo: allow timeout configuration in API
                    let timeout = DEFAULT_SHARD_DEACTIVATION_TIMEOUT;

                    let replica_state = self.replica_state.clone();
                    let peer_ids: Vec<_> = failures_to_handle
                        .iter()
                        .map(|(peer_id, _)| *peer_id)
                        .collect();

                    let shards_disabled =
                        AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
                            replica_state.wait_for(
                                |state| {
                                    peer_ids.iter().all(|peer_id| {
                                        // Not found means that peer is dead

                                        // Wait for replica deactivation.
                                        let is_active = state
                                            .peers()
                                            .get(peer_id)
                                            .map(|state| state.can_be_source_of_truth())
                                            .unwrap_or(false);

                                        !is_active
                                    })
                                },
                                timeout,
                            )
                        }))
                        .await?;

                    if !shards_disabled {
                        return Err(CollectionError::service_error(format!(
                            "Some replica of shard {} failed to apply operation and deactivation \
                            timed out after {timeout:?}. Consistency of this update is not guaranteed. Please retry. {failure_error}",
                            self.shard_id,
                        )));
                    }
                }

                if let Some((_peer_id, err)) = refusals.into_iter().next() {
                    return Err(err);
                }
            } else {
                // If there aren't enough successes, report error to user

                // TODO(resharding): reconsider how we count/deactivate resharding replicas.
                self.handle_failed_replicas(
                    failures
                        .iter()
                        .filter(|(peer_id, _)| self.peer_is_resharding(*peer_id)),
                    &self.replica_state.read(),
                    update_only_existing,
                );

                let (_peer_id, err) = refusals.into_iter().chain(failures).next().unwrap();
                return Err(err);
            }
        }

        // Successes must have applied to at least one active replica
        if !successes
            .iter()
            .any(|&(peer_id, _)| self.peer_can_be_source_of_truth(peer_id))
        {
            return Err(CollectionError::service_error(format!(
                "Failed to apply operation to at least one `Active` replica. \
                 Consistency of this update is not guaranteed. Please retry. {failure_error}",
            )));
        }

        let is_any_operation_rejected = successes
            .iter()
            .any(|(_, res)| matches!(res.status, UpdateStatus::ClockRejected));

        if is_any_operation_rejected {
            return Ok(None);
        }

        let res = Self::merge_successful_update_results(&successes);

        Ok(Some(res))
    }

    /// Check write rate limiter for the operation
    ///
    /// Lazily compute the cost of the operation and check against the write
    /// rate limiter. The limiter lives on `LocalShard`; proxy wrappers forward
    /// writes to that same local shard, so we resolve the wrapped local shard
    /// uniformly via [`Shard::local_shard`]. `Dummy` shards have no limiter.
    async fn check_operation_write_rate_limiter(
        &self,
        local: &Shard,
        operation: &OperationWithClockTag,
    ) -> CollectionResult<()> {
        // Payload-index updates arrive after consensus commits them. Refusing one here
        // can leave the schema saved without a local index and block consensus replay
        // behind point writes that keep consuming the replenished tokens.
        if let CollectionUpdateOperations::FieldIndexOperation(_) = &operation.operation {
            return Ok(());
        }

        let Some(local_shard) = local.local_shard() else {
            return Ok(());
        };
        local_shard
            .check_write_rate_limiter(async || {
                let mut ratelimiter_cost = 1;

                // Estimate the cost based on affected points if filter is available.
                match local
                    .estimate_request_cardinality(&operation.operation)
                    .await
                {
                    Ok(est) => ratelimiter_cost = 1.max(est.exp),
                    Err(err) => log::error!("Estimating cardinality: {err}"),
                }

                ratelimiter_cost
            })
            .await?;
        Ok(())
    }

    fn peer_is_resharding(&self, peer_id: PeerId) -> bool {
        let is_resharding = matches!(
            self.peer_state(peer_id),
            Some(ReplicaState::Resharding | ReplicaState::ReshardingScaleDown)
        );

        is_resharding && !self.is_locally_disabled(peer_id)
    }

    fn handle_failed_replicas<'a>(
        &self,
        failures: impl IntoIterator<Item = &'a (PeerId, CollectionError)>,
        state: &ReplicaSetState,
        update_only_existing: bool,
    ) -> bool {
        let mut wait_for_deactivation = false;

        for (peer_id, err) in failures {
            let Some(peer_state) = state.get_peer_state(*peer_id) else {
                continue;
            };

            // Ignore errors entirely for dead and listener replicas
            match peer_state {
                ReplicaState::Dead | ReplicaState::Listener | ReplicaState::ManualRecovery => {
                    continue;
                }
                ReplicaState::Active
                | ReplicaState::Initializing
                | ReplicaState::Partial
                | ReplicaState::Recovery
                | ReplicaState::PartialSnapshot
                | ReplicaState::Resharding
                | ReplicaState::ReshardingScaleDown
                | ReplicaState::ActiveRead => (),
            }

            // Handle a special case where transfer receiver is not in the expected replica state yet.
            // Data consistency will be handled by the shard transfer and the associated proxies.
            if peer_state.is_partial_or_recovery() && err.is_pre_condition_failed() {
                continue;
            }

            // Ignore missing point errors if replica is in partial or recovery state
            // Partial or recovery state indicates that the replica is receiving a shard transfer,
            // it might not have received all the points yet
            // See: <https://github.com/qdrant/qdrant/pull/5991>
            if peer_state.is_partial_or_recovery() && err.is_missing_point() {
                continue;
            }

            if update_only_existing && err.is_missing_point() {
                continue;
            }

            if err.is_transient() || peer_state == ReplicaState::Initializing {
                // If the error is transient, we should not deactivate the peer
                // before allowing other operations to continue.
                // Otherwise, the failed node can become responsive again, before
                // the other nodes deactivate it, so the storage might be inconsistent.
                wait_for_deactivation = true;
            }

            log::debug!(
                "Deactivating peer {peer_id} because of failed update of shard {}:{}",
                self.collection_id,
                self.shard_id,
            );

            // Deactivate replica in consensus if it matches the state we expect.
            // We filter out transient transfer states (Partial, Recovery, etc.)
            // because those can change rapidly between proposal and apply.
            //
            // Note, we explicitly *don't* want to use `from_state` for `ReshardingScaleDown`,
            // because it interacts poorly with how abort resharding currently works. 😔
            //
            // See https://github.com/qdrant/qdrant/pull/7849#issuecomment-4720894619
            let from_state = Some(peer_state).filter(|state| !state.is_partial_or_recovery());

            self.add_locally_disabled(Some(state), *peer_id, from_state);
        }

        wait_for_deactivation
    }

    /// Forward update to the leader replica
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    async fn forward_update(
        &self,
        leader_peer: PeerId,
        operation: CollectionUpdateOperations,
        wait: WaitUntil,
        timeout: Option<Duration>,
        ordering: WriteOrdering,
    ) -> CollectionResult<UpdateResult> {
        // `RemoteShard::forward_update` is cancel safe, so this method is cancel safe.

        let remotes_guard = self.remotes.read().await;

        let Some(remote_leader) = remotes_guard.iter().find(|r| r.peer_id == leader_peer) else {
            return Err(CollectionError::service_error(format!(
                "Cannot forward update to shard {} because was removed from the replica set",
                self.shard_id
            )));
        };

        remote_leader
            .forward_update(
                OperationWithClockTag::from(operation),
                wait,
                timeout,
                ordering,
            ) // `clock_tag` *has to* be `None`!
            .await
    }

    /// Pick a successful update result to return from a replica set.
    ///
    /// We pick the reply from the highest peer ID. This makes the returned response deterministic.
    fn merge_successful_update_results(successes: &[(PeerId, UpdateResult)]) -> UpdateResult {
        debug_assert!(!successes.is_empty());
        debug_assert!(
            !successes
                .iter()
                .any(|(_, r)| r.status == UpdateStatus::ClockRejected),
            "ClockRejected must be handled before merging successful results",
        );

        // Aggregate status: WaitTimeout > .. > ClockRejected
        let status = successes
            .iter()
            .map(|(_, res)| res.status)
            .max_by_key(|s| s.priority())
            .unwrap_or(UpdateStatus::Acknowledged);

        let mut result = successes
            .iter()
            .max_by_key(|(peer_id, _)| *peer_id)
            .map(|(_, res)| *res)
            .expect("successes is not empty");

        result.status = status;
        result
    }

    /// Send plunger operation
    ///
    /// Returns oneshot channel receiver that will be notified once the plunger operation is
    /// processed. Returns `None` if local shard is not present.
    ///
    /// # Cancel safety
    ///
    /// This method is cancel safe.
    pub async fn plunge_local_async(&self) -> CollectionResult<Option<oneshot::Receiver<()>>> {
        match self.local.read().await.deref() {
            Some(local) => local.plunge_async().await.map(Some),
            None => Ok(None),
        }
    }

    /// Synchronously force-flush the local shard's segments (WAL-applied state → disk).
    ///
    /// Model-testing helper: an Edge read-only follower only sees flushed state, so the
    /// soak flushes before comparing follower reads against its model. Panics on a
    /// missing or proxied local shard: the soak never transfers shards, so anything but
    /// a plain local shard is a harness bug.
    #[cfg(feature = "testing")]
    pub async fn full_flush_local(&self) {
        let local = self.local.read().await;
        match local.as_ref() {
            Some(Shard::Local(shard)) => shard.full_flush(),
            Some(shard @ (Shard::ForwardProxy(_) | Shard::QueueProxy(_) | Shard::Dummy(_))) => {
                panic!(
                    "full_flush_local: expected a plain local shard, got {}",
                    shard.variant_name(),
                )
            }
            None => panic!("full_flush_local: replica set has no local shard"),
        }
    }

    /// Whether the local shard currently holds any proxy segments, i.e. an optimization is
    /// in flight.
    ///
    /// Model-testing helper, like [`Self::full_flush_local`]: deletes against a proxied
    /// segment are buffered in the proxy's in-memory `deleted_points` map and reach segment
    /// files only when the optimization finishes, so no flush can make an Edge follower see
    /// them; edge checkpoints wait for this to clear before comparing. Same local-shard
    /// contract as `full_flush_local`: panics on a missing or proxied (shard-level) local
    /// shard.
    #[cfg(feature = "testing")]
    pub async fn local_has_proxy_segments(&self) -> bool {
        let local = self.local.read().await;
        match local.as_ref() {
            Some(Shard::Local(shard)) => shard
                .segments
                .read()
                .iter()
                .any(|(_id, segment)| matches!(segment, LockedSegment::Proxy(_))),
            Some(shard @ (Shard::ForwardProxy(_) | Shard::QueueProxy(_) | Shard::Dummy(_))) => {
                panic!(
                    "local_has_proxy_segments: expected a plain local shard, got {}",
                    shard.variant_name(),
                )
            }
            None => panic!("local_has_proxy_segments: replica set has no local shard"),
        }
    }
}

type ReplicaUpdateResult = Result<(PeerId, UpdateResult), (PeerId, CollectionError)>;

/// Drive a batch of update futures, optionally limiting concurrency.
///
/// `held_futures` start once any of `update_futures` accepts the update. If none of them does, they
/// are dropped without being started when the update was refused, or when it has to be retried with
/// a newer clock tick, because the retry may be refused. After other errors they still run: the
/// update may have been applied even though we didn't get the confirmation.
async fn run_update_futures<F>(
    update_futures: Vec<F>,
    mut held_futures: Vec<F>,
    update_concurrency: Option<NonZeroUsize>,
) -> Vec<ReplicaUpdateResult>
where
    F: Future<Output = ReplicaUpdateResult>,
{
    let concurrency = update_concurrency.map_or(usize::MAX, NonZeroUsize::get);

    let mut results = Vec::with_capacity(update_futures.len() + held_futures.len());
    let mut queued = VecDeque::from(update_futures);
    let mut running = FuturesUnordered::new();
    let mut is_blocked = false;

    loop {
        if queued.is_empty() && running.is_empty() && !is_blocked {
            queued.extend(held_futures.drain(..));
        }

        while running.len() < concurrency
            && let Some(future) = queued.pop_front()
        {
            running.push(future);
        }

        let Some(result) = running.next().await else {
            return results;
        };

        match HeldUpdates::after(&result) {
            HeldUpdates::Start => queued.extend(held_futures.drain(..)),
            HeldUpdates::Block => is_blocked = true,
            HeldUpdates::Undecided => (),
        }

        results.push(result);
    }
}

/// What the result of one replica means for updates held in [`run_update_futures`]
enum HeldUpdates {
    Start,
    Block,
    Undecided,
}

impl HeldUpdates {
    fn after(result: &ReplicaUpdateResult) -> Self {
        match result {
            Ok((_, result)) => match result.status {
                UpdateStatus::Acknowledged
                | UpdateStatus::Completed
                | UpdateStatus::WaitTimeout => Self::Start,
                UpdateStatus::ClockRejected => Self::Block,
            },
            Err((_, err)) if err.is_filter_update_limit_exceeded() => Self::Block,
            Err(_) => Self::Undecided,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::num::NonZeroU32;
    use std::sync::Arc;

    use common::ambient::AmbientContext;
    use common::budget::ResourceBudget;
    use common::save_on_disk::SaveOnDisk;
    use segment::types::Distance;
    use tempfile::{Builder, TempDir};
    use tokio::runtime::Handle;
    use tokio::sync::RwLock;

    use super::*;
    use crate::common::adaptive_handle::AdaptiveSearchHandle;
    use crate::config::*;
    use crate::operations::point_ops::{
        PointInsertOperationsInternal, PointOperations, PointStructPersisted, VectorStructPersisted,
    };
    use crate::operations::types::VectorsConfig;
    use crate::operations::vector_params_builder::VectorParamsBuilder;
    use crate::optimizers_builder::OptimizersConfig;
    use crate::shards::replica_set::{AbortShardTransfer, ChangePeerFromState};

    #[test]
    fn test_merge_successful_update_results_wait_timeout_dominates() {
        let this_peer_id: PeerId = 1;

        let local_tag = ClockTag::new_with_token(this_peer_id, 7, 10, 0);
        let remote_tag = ClockTag::new_with_token(this_peer_id, 7, 12, 0);

        let successes = vec![
            (
                this_peer_id,
                UpdateResult {
                    operation_id: Some(10),
                    status: UpdateStatus::Completed,
                    clock_tag: Some(local_tag),
                },
            ),
            (
                2,
                UpdateResult {
                    operation_id: Some(20),
                    status: UpdateStatus::WaitTimeout,
                    clock_tag: Some(remote_tag),
                },
            ),
        ];

        let merged = ShardReplicaSet::merge_successful_update_results(&successes);

        assert_eq!(merged.status, UpdateStatus::WaitTimeout);
        assert_eq!(merged.operation_id, Some(20));
        assert_eq!(merged.clock_tag.unwrap().clock_tick, 12);
    }

    #[test]
    fn test_merge_successful_update_results_prefers_highest_peer_id() {
        let this_peer_id: PeerId = 1;

        let local_tag = ClockTag::new_with_token(this_peer_id, 7, 10, 0);
        let remote_tag = ClockTag::new_with_token(this_peer_id, 7, 11, 0);

        let successes = vec![
            (
                this_peer_id,
                UpdateResult {
                    operation_id: Some(10),
                    status: UpdateStatus::Acknowledged,
                    clock_tag: Some(local_tag),
                },
            ),
            (
                2,
                UpdateResult {
                    operation_id: Some(20),
                    status: UpdateStatus::Completed,
                    clock_tag: Some(remote_tag),
                },
            ),
        ];

        let merged = ShardReplicaSet::merge_successful_update_results(&successes);

        assert_eq!(merged.status, UpdateStatus::Completed);
        assert_eq!(merged.operation_id, Some(20));
        assert_eq!(merged.clock_tag.unwrap().clock_tick, 11);
    }

    /// Peers 1 and 2 get the update first, held peer 3 depends on their results.
    #[tokio::test]
    async fn test_held_updates() {
        let ok = |status| {
            Ok(UpdateResult {
                operation_id: None,
                status,
                clock_tag: None,
            })
        };
        let accepted = || ok(UpdateStatus::Completed);
        let timed_out = || ok(UpdateStatus::WaitTimeout);
        let clock_rejected = || ok(UpdateStatus::ClockRejected);
        let refused = || {
            Err(CollectionError::FilterUpdateLimitExceeded {
                description: String::new(),
            })
        };
        let failed = || Err(CollectionError::service_error("failed"));

        let cases = [
            (accepted(), accepted(), true),
            (accepted(), refused(), true),
            (refused(), accepted(), true),
            (timed_out(), refused(), true),
            (failed(), failed(), true),
            (refused(), refused(), false),
            (refused(), failed(), false),
            (failed(), refused(), false),
            (clock_rejected(), clock_rejected(), false),
            (clock_rejected(), failed(), false),
            (clock_rejected(), accepted(), true),
        ];

        for (first, second, is_started) in cases {
            for concurrency in [None, NonZeroUsize::new(1), NonZeroUsize::new(2)] {
                let case = format!("{first:?}, {second:?}, concurrency {concurrency:?}");
                let update = |peer_id: PeerId, result: CollectionResult<UpdateResult>| async move {
                    yield_now().await;
                    match result {
                        Ok(ok) => Ok((peer_id, ok)),
                        Err(err) => Err((peer_id, err)),
                    }
                };

                let results = run_update_futures(
                    vec![update(1, first.clone()), update(2, second.clone())],
                    vec![update(3, accepted())],
                    concurrency,
                )
                .await;

                let mut peers: Vec<_> = results
                    .iter()
                    .map(|result| match result {
                        Ok((peer_id, _)) | Err((peer_id, _)) => *peer_id,
                    })
                    .collect();
                peers.sort_unstable();
                let expected: &[PeerId] = if is_started { &[1, 2, 3] } else { &[1, 2] };
                assert_eq!(peers, expected, "{case}");
            }
        }
    }

    /// Held updates don't wait for the slowest replica
    #[tokio::test]
    async fn test_held_updates_start_after_first_accepted() {
        let (sender, receiver) = oneshot::channel::<()>();
        let ok = |peer_id| {
            let result = UpdateResult {
                operation_id: None,
                status: UpdateStatus::Completed,
                clock_tag: None,
            };
            Ok((peer_id, result))
        };

        let slow = async move {
            receiver.await.expect("started by the held update");
            ok(1)
        };
        let fast = async move { ok(2) };
        let held = async move {
            sender.send(()).unwrap();
            ok(3)
        };

        let update_futures = vec![slow.boxed(), fast.boxed()];
        let results = run_update_futures(update_futures, vec![held.boxed()], None).await;
        assert_eq!(results.len(), 3);
    }

    #[tokio::test]
    async fn test_highest_replica_peer_id() {
        let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let rs = new_shard_replica_set(&collection_dir).await;

        assert_eq!(rs.highest_replica_peer_id(), Some(5));
        // at build time the replicas are all dead, they need to be activated
        assert_eq!(rs.highest_alive_replica_peer_id(), None);

        rs.set_replica_state(1, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(3, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(4, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(5, ReplicaState::Partial)
            .await
            .unwrap();

        assert_eq!(rs.highest_replica_peer_id(), Some(5));
        assert_eq!(rs.highest_alive_replica_peer_id(), Some(4));
    }

    fn upsert_point_op(id: u64) -> CollectionUpdateOperations {
        CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
            PointInsertOperationsInternal::PointsList(vec![PointStructPersisted {
                id: id.into(),
                vector: VectorStructPersisted::Single(vec![1.0, 2.0, 3.0, 4.0]),
                payload: None,
            }]),
        ))
    }

    /// Regression test for qdrant/qdrant#12413:
    /// With 3 Active replicas and write_consistency_factor=2, when the lowest-id peer
    /// restarts alone and medium-ordered writes locally disable both unreachable higher-id peers,
    /// subsequent writes must still be rejected rather than confirmed by the lone local replica.
    #[tokio::test]
    async fn test_medium_ordering_rejects_write_below_consistency_factor_when_peers_locally_disabled()
     {
        let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let rs =
            new_shard_replica_set_with_config(&collection_dir, true, HashSet::from([2, 3]), 3, 2)
                .await;

        // Simulate stale restarted state: all 3 replicas are Active in consensus.
        rs.set_replica_state(1, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(2, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(3, ReplicaState::Active).await.unwrap();

        // Write 1 forwards to highest peer (3), fails, and locally disables peer 3.
        let res1 = rs
            .update_with_consistency(
                upsert_point_op(1),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(matches!(res1, Err(CollectionError::ServiceError { .. })));

        // Write 2 forwards to next highest peer (2), fails, and locally disables peer 2.
        let res2 = rs
            .update_with_consistency(
                upsert_point_op(2),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(matches!(res2, Err(CollectionError::ServiceError { .. })));

        // Write 3: peer 1 is now the leader, but only 1 of 3 consensus-active replicas is updatable,
        // which is below write_consistency_factor=2. Must fail without writing to local shard.
        let res3 = rs
            .update_with_consistency(
                upsert_point_op(3),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(
            matches!(res3, Err(CollectionError::ServiceError { .. })),
            "expected ServiceError when fewer than write_consistency_factor replicas are updatable, got {res3:?}",
        );

        // wait=false (WaitUntil::Wal) and Weak ordering must also respect write_consistency_factor.
        let res4 = rs
            .update_with_consistency(
                upsert_point_op(4),
                WaitUntil::Wal,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(
            matches!(res4, Err(CollectionError::ServiceError { .. })),
            "expected ServiceError for wait=false, got {res4:?}",
        );

        let res5 = rs
            .update_with_consistency(
                upsert_point_op(5),
                WaitUntil::Visible,
                None,
                WriteOrdering::Weak,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(
            matches!(res5, Err(CollectionError::ServiceError { .. })),
            "expected ServiceError for Weak ordering, got {res5:?}",
        );

        // None of the rejected writes should have been applied to the local shard.
        let local_info = rs.info(true).await.unwrap();
        assert_eq!(local_info.points_count, Some(0));
    }

    /// Replicas already marked Dead in consensus are not counted against write_consistency_factor.
    #[tokio::test]
    async fn test_write_succeeds_when_other_replicas_dead_in_consensus() {
        let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let rs =
            new_shard_replica_set_with_config(&collection_dir, true, HashSet::from([2, 3]), 3, 2)
                .await;

        rs.set_replica_state(1, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(2, ReplicaState::Dead).await.unwrap();
        rs.set_replica_state(3, ReplicaState::Dead).await.unwrap();

        let res = rs
            .update_with_consistency(
                upsert_point_op(1),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(
            res.is_ok(),
            "expected write to succeed when other replicas are Dead in consensus, got {res:?}"
        );

        let local_info = rs.info(true).await.unwrap();
        assert_eq!(local_info.points_count, Some(1));
    }

    /// In a 2-node cluster with write_consistency_factor=2, a medium-ordered forward failure
    /// locally disables the remote peer, but subsequent writes must still be rejected.
    #[tokio::test]
    async fn test_two_node_write_consistency_factor_2_rejects_after_medium_forward_failure() {
        let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
        let rs = new_shard_replica_set_with_config(&collection_dir, true, HashSet::from([2]), 2, 2)
            .await;

        rs.set_replica_state(1, ReplicaState::Active).await.unwrap();
        rs.set_replica_state(2, ReplicaState::Active).await.unwrap();

        // Write 1 forwards to peer 2, fails, and locally disables peer 2.
        let res1 = rs
            .update_with_consistency(
                upsert_point_op(1),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(matches!(res1, Err(CollectionError::ServiceError { .. })));

        // Write 2: peer 1 is now leader, but write_consistency_factor=2 cannot be met.
        let res2 = rs
            .update_with_consistency(
                upsert_point_op(2),
                WaitUntil::Visible,
                None,
                WriteOrdering::Medium,
                false,
            )
            .measured(AmbientContext::new())
            .await;
        assert!(
            matches!(res2, Err(CollectionError::ServiceError { .. })),
            "expected ServiceError in 2-node WCF=2 cluster, got {res2:?}",
        );

        let local_info = rs.info(true).await.unwrap();
        assert_eq!(local_info.points_count, Some(0));
    }

    const TEST_OPTIMIZERS_CONFIG: OptimizersConfig = OptimizersConfig {
        deleted_threshold: 0.9,
        vacuum_min_vector_number: 1000,
        default_segment_number: 2,
        max_segment_size: None,
        #[expect(deprecated)]
        memmap_threshold: None,
        indexing_threshold: Some(50_000),
        flush_interval_sec: 30,
        max_optimization_threads: Some(2),
        prevent_unoptimized: None,
    };

    async fn new_shard_replica_set(collection_dir: &TempDir) -> ShardReplicaSet {
        new_shard_replica_set_with_config(collection_dir, false, HashSet::from([2, 3, 4, 5]), 3, 2)
            .await
    }

    async fn new_shard_replica_set_with_config(
        collection_dir: &TempDir,
        init_local_shard: bool,
        remotes: HashSet<PeerId>,
        replication_factor: u32,
        write_consistency_factor: u32,
    ) -> ShardReplicaSet {
        let update_runtime = Handle::current();
        let search_runtime = AdaptiveSearchHandle::current_for_tests();

        let wal_config = WalConfig {
            wal_capacity_mb: 1,
            wal_segments_ahead: 0,
            wal_retain_closed: 1,
        };

        let collection_params = CollectionParams {
            vectors: VectorsConfig::Single(VectorParamsBuilder::new(4, Distance::Dot).build()),
            shard_number: NonZeroU32::new(4).unwrap(),
            replication_factor: NonZeroU32::new(replication_factor).unwrap(),
            write_consistency_factor: NonZeroU32::new(write_consistency_factor).unwrap(),
            ..CollectionParams::empty()
        };

        let config = CollectionConfigInternal {
            params: collection_params,
            optimizer_config: TEST_OPTIMIZERS_CONFIG.clone(),
            wal_config,
            hnsw_config: Default::default(),
            quantization_config: None,
            strict_mode_config: None,
            uuid: None,
            metadata: None,
            created_at: None,
            rescoring_strategy: crate::config::RescoringStrategy::Auto,
        };

        let payload_index_schema_dir = Builder::new().prefix("qdrant-test").tempdir().unwrap();
        let payload_index_schema_file = payload_index_schema_dir.path().join("payload-schema.json");
        let payload_index_schema =
            Arc::new(SaveOnDisk::load_or_init_default(payload_index_schema_file).unwrap());

        let shared_config = Arc::new(RwLock::new(config.clone()));
        ShardReplicaSet::build(
            1,
            None,
            "test_collection".to_string(),
            1,
            init_local_shard,
            remotes,
            dummy_on_replica_failure(),
            dummy_abort_shard_transfer(),
            collection_dir.path(),
            shared_config,
            config.optimizer_config.clone(),
            Default::default(),
            payload_index_schema,
            Default::default(),
            update_runtime,
            search_runtime,
            ResourceBudget::default(),
            None,
        )
        .await
        .unwrap()
    }

    fn dummy_on_replica_failure() -> ChangePeerFromState {
        Arc::new(move |_peer_id, _shard_id, _from_state| {})
    }

    fn dummy_abort_shard_transfer() -> AbortShardTransfer {
        Arc::new(|_shard_transfer, _reason| {})
    }
}
