use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Deref as _;

use common::ambient::AmbientFutureExt;
use common::reason::reason;
use common::types::DeferredBehavior;
use segment::types::{CustomIdCheckerCondition as _, Filter, ShardKey};
use shard::operations::point_ops::UpdateMode;

use super::ShardHolder;
use crate::config::ShardingMethod;
use crate::hash_ring::{self, HashRingRouter};
use crate::operations::CollectionUpdateOperations;
use crate::operations::cluster_ops::ReshardingDirection;
use crate::operations::point_ops::{ConditionalInsertOperationInternal, PointOperations};
use crate::operations::types::{CollectionError, CollectionResult, ReshardingInfo};
use crate::shards::replica_set::ShardReplicaSet;
use crate::shards::resharding::{ReshardKey, ReshardState, ReshardingStage};
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_trait::WaitUntil;
use crate::shards::transfer::{ShardTransfer, ShardTransferKey};

/// Outcome of a resharding pre-check: whether caller should run the operation,
/// or treat it as already-applied no-op.
///
/// On `NoOp` caller must return early, *without* modifying resharding state.
/// Only pre-check compares resharding key, update steps act unconditionally.
/// So running them for a stale operation targeting an earlier, already
/// finished/aborted resharding would modify the current, unrelated one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReshardingCheck {
    Proceed,
    NoOp,
}

impl ShardHolder {
    pub fn resharding_state(&self) -> Option<ReshardState> {
        self.resharding_state.read().clone()
    }

    pub fn get_resharding_operations_info(&self) -> Option<Vec<ReshardingInfo>> {
        let mut resharding_operations = vec![];

        // We eventually expect to extend this to multiple concurrent operations, which is why
        // we're using a list here
        let Some(resharding_state) = &*self.resharding_state.read() else {
            return None;
        };

        resharding_operations.push(ReshardingInfo {
            uuid: resharding_state.uuid,
            shard_id: resharding_state.shard_id,
            peer_id: resharding_state.peer_id,
            direction: resharding_state.direction,
            shard_key: resharding_state.shard_key.clone(),
            stage: resharding_state.stage,
        });

        resharding_operations.sort_by_key(|k| k.shard_id);
        Some(resharding_operations)
    }

    /// Apply resolved resharding state without operation validation
    pub fn set_resharding_state(&mut self, state: Option<ReshardState>) -> CollectionResult<()> {
        let ring = if let Some(state) = &state {
            // Build from registered shards so replay does not start scale-down on an
            // already reduced ring. Keep the current ring until persistence succeeds.
            get_ring(&mut self.rings, &state.shard_key)?;

            let mut ring = HashRingRouter::single();
            for &shard_id in self.shards.keys() {
                if self.shard_id_to_key_mapping.get(&shard_id) == state.shard_key.as_ref() {
                    ring.add(shard_id);
                }
            }
            ring.start_resharding(state.shard_id, state.direction);
            if state.stage >= ReshardingStage::WriteHashRingCommitted {
                ring.commit_resharding();
            }

            Some((state.shard_key.clone(), ring))
        } else {
            // Finish and abort update the ring before clearing the state
            None
        };

        self.resharding_state
            .write_optional(|current| (current != &state).then(|| state.clone()))?;

        if let Some((key, ring)) = ring {
            self.rings.insert(key, ring);
        }

        Ok(())
    }

    /// Apply a resolved stage together with its hash ring
    pub fn set_resharding_stage(&mut self, stage: ReshardingStage) -> CollectionResult<()> {
        let mut state = self.resharding_state().ok_or_else(|| {
            CollectionError::service_error("Cannot set resharding stage without resharding state")
        })?;
        state.stage = stage;

        self.set_resharding_state(Some(state))
    }

    pub fn check_start_resharding(&mut self, resharding_key: &ReshardKey) -> CollectionResult<()> {
        let ReshardKey {
            uuid: _,
            direction,
            peer_id: _,
            shard_id,
            shard_key,
        } = resharding_key;

        // Additional shard key check
        // For auto sharding no shard key must be provided, with custom sharding it must be provided
        match self.sharding_method {
            ShardingMethod::Auto => {
                if shard_key.is_some() {
                    return Err(CollectionError::bad_request(format!(
                        "cannot specify shard key {} on collection with auto sharding",
                        shard_key_fmt(shard_key),
                    )));
                }
            }
            ShardingMethod::Custom => {
                if shard_key.is_none() {
                    return Err(CollectionError::bad_request(
                        "must specify shard key on collection with custom sharding",
                    ));
                }
            }
        }

        let ring = get_ring(&mut self.rings, shard_key)?;

        {
            let state = self.resharding_state.read();
            assert_resharding_state_consistency(&state, ring, shard_key);

            if let Some(state) = state.deref() {
                // Idempotent: a matching state means start_resharding was
                // already applied on this peer. Caller falls through each
                // step to reconcile any partially-applied state, so we must
                // not short-circuit with an error that would be silently
                // swallowed by apply_entries and cause divergence.
                return if state.matches(resharding_key) {
                    Ok(())
                } else {
                    Err(CollectionError::bad_request(format!(
                        "another resharding is in progress:\n{state:#?}"
                    )))
                };
            }
        }

        // Don't remove the last shard if resharding down
        if matches!(direction, ReshardingDirection::Down) {
            let shard_count = match shard_key {
                Some(shard_key) => self
                    .key_mapping
                    .read()
                    .get(shard_key)
                    .map_or(0, |shards| shards.len()),
                None => self.shards.len(),
            };
            if shard_count <= 1 {
                return Err(CollectionError::bad_request(format!(
                    "cannot remove shard {shard_id} by resharding down, it is the last shard",
                )));
            }
        }

        let has_shard = self.shards.contains_key(shard_id);
        match resharding_key.direction {
            ReshardingDirection::Up => {
                if has_shard {
                    // Idempotent: the replica set may already exist as a
                    // leftover from a previous partial apply or as the result
                    // of an earlier successful apply we are replaying. The
                    // caller skips create_replica_set in that case and falls
                    // through; we must not block on this condition.
                    log::warn!(
                        "Shard {shard_id} already exists during resharding start, \
                         treating as idempotent re-apply and reusing existing replica set",
                    );
                }
            }
            ReshardingDirection::Down => {
                if !has_shard {
                    return Err(CollectionError::bad_request(format!(
                        "shard holder does not contain shard {shard_id} replica set",
                    )));
                }
            }
        }

        // TODO(resharding): Check that peer exists!?

        Ok(())
    }

    // TODO: do not leave broken intermediate state if this fails midway?
    /// ## Cancel safety
    ///
    /// This function is **not** cancel safe.
    pub async fn start_resharding_unchecked(
        &mut self,
        resharding_key: ReshardKey,
        new_shard: Option<ShardReplicaSet>,
    ) -> CollectionResult<()> {
        let ReshardKey {
            uuid,
            direction,
            peer_id,
            shard_id,
            shard_key,
        } = resharding_key;

        // TODO(resharding): Delete shard on error!?

        let ring_res = get_ring(&mut self.rings, &shard_key);
        let previous_ring = match ring_res {
            Ok(ring) => ring.clone(),
            Err(err) => {
                if let Some(new_shard) = new_shard {
                    new_shard.stop_gracefully().await;
                }
                return Err(err);
            }
        };

        // Add new shard if resharding up
        if let Some(new_shard) = new_shard {
            debug_assert_eq!(direction, ReshardingDirection::Up);
            self.add_shard(shard_id, new_shard, shard_key.clone())
                .await?;
        }

        let state = ReshardState::new(uuid, direction, peer_id, shard_id, shard_key.clone());
        if let Err(err) = self.set_resharding_state(Some(state)) {
            // Registration adds the new shard to routing. Until state is saved,
            // updates must keep reaching the shards that already hold their points.
            self.rings.insert(shard_key, previous_ring);
            return Err(err);
        }

        Ok(())
    }

    pub fn commit_read_hashring(&mut self, resharding_key: &ReshardKey) -> CollectionResult<()> {
        // Idempotent: if no resharding is active, or the stage is already at/past
        // ReadHashRingCommitted, this entry was already applied. Return Ok to
        // prevent silent state divergence via apply_entries error swallowing.
        match self.resharding_state.read().deref() {
            None => {
                log::warn!(
                    "commit_read_hashring: no resharding in progress for {resharding_key}, treating as already committed",
                );
                return Ok(());
            }
            Some(state)
                if state.matches(resharding_key)
                    && state.stage >= ReshardingStage::ReadHashRingCommitted =>
            {
                log::warn!(
                    "commit_read_hashring: read hashring already committed for {resharding_key}, skipping",
                );
                return Ok(());
            }
            _ => {}
        }

        self.check_resharding(
            resharding_key,
            check_stage(ReshardingStage::MigratingPoints),
        )?;

        self.set_resharding_stage(ReshardingStage::ReadHashRingCommitted)
    }

    pub fn commit_write_hashring(&mut self, resharding_key: &ReshardKey) -> CollectionResult<()> {
        // Idempotent: if no resharding is active, or the stage is already at/past
        // WriteHashRingCommitted, this entry was already applied.
        match self.resharding_state.read().deref() {
            None => {
                log::warn!(
                    "commit_write_hashring: no resharding in progress for {resharding_key}, treating as already committed",
                );
                return Ok(());
            }
            Some(state)
                if state.matches(resharding_key)
                    && state.stage >= ReshardingStage::WriteHashRingCommitted =>
            {
                log::warn!(
                    "commit_write_hashring: write hashring already committed for {resharding_key}, skipping",
                );
                return Ok(());
            }
            _ => {}
        }

        self.check_resharding(
            resharding_key,
            check_stage(ReshardingStage::ReadHashRingCommitted),
        )?;

        self.set_resharding_stage(ReshardingStage::WriteHashRingCommitted)
    }

    pub fn check_finish_resharding(
        &mut self,
        resharding_key: &ReshardKey,
    ) -> CollectionResult<ReshardingCheck> {
        if self.resharding_state.read().is_none() {
            // Resharding is not in progress.
            //
            // Either it was never started, or it is already finished,
            // or it was already aborted. Treat as a no-op.
            //
            // A *mismatched* state, is rejected with an error by `check_resharding` below.

            log::warn!(
                "check_finish_resharding: \
                 resharding is not in progress, \
                 treating resharding {resharding_key} as already finished",
            );

            return Ok(ReshardingCheck::NoOp);
        }

        self.check_resharding(
            resharding_key,
            check_stage(ReshardingStage::WriteHashRingCommitted),
        )?;

        Ok(ReshardingCheck::Proceed)
    }

    fn check_resharding(
        &mut self,
        resharding_key: &ReshardKey,
        check_state: impl Fn(&ReshardState) -> CollectionResult<()>,
    ) -> CollectionResult<()> {
        let ReshardKey {
            shard_id,
            shard_key,
            ..
        } = resharding_key;

        let ring = get_ring(&mut self.rings, shard_key)?;

        let state = self.resharding_state.read();
        assert_resharding_state_consistency(&state, ring, &resharding_key.shard_key);

        match state.deref() {
            Some(state) if state.matches(resharding_key) => {
                check_state(state)?;
            }

            Some(state) => {
                return Err(CollectionError::bad_request(format!(
                    "another resharding is in progress:\n{state:#?}"
                )));
            }

            None => {
                return Err(CollectionError::bad_request(
                    "resharding is not in progress",
                ));
            }
        }

        debug_assert!(
            self.shards.contains_key(shard_id),
            "shard holder does not contain shard {shard_id} replica set"
        );

        // TODO(resharding): Assert that peer exists!?

        Ok(())
    }

    pub fn check_abort_resharding(
        &self,
        resharding_key: &ReshardKey,
    ) -> CollectionResult<ReshardingCheck> {
        let state = self.resharding_state.read();

        let Some(state) = state.deref() else {
            // Resharding is not in progress.
            //
            // Either resharding was never started, or it is already finished,
            // or it was already aborted. Treat as a no-op.

            log::warn!(
                "check_abort_resharding: \
                 resharding is not in progress, \
                 treating resharding {resharding_key} as already aborted",
            );

            return Ok(ReshardingCheck::NoOp);
        };

        if !state.matches(resharding_key) {
            // A different resharding is in progress.
            //
            // Either requested resharding was never started, or it is already finished,
            // or it was already aborted. Treat as a no-op.

            log::warn!(
                "check_abort_resharding: \
                 resharding {} is in progress, \
                 treating resharding {resharding_key} as already aborted",
                state.key(),
            );

            return Ok(ReshardingCheck::NoOp);
        }

        if state.stage < ReshardingStage::ReadHashRingCommitted {
            return Ok(ReshardingCheck::Proceed);
        }

        Err(CollectionError::bad_request(format!(
            "can't abort resharding {resharding_key}, \
             because read hash ring has been committed already, \
             resharding must be completed",
        )))
    }

    /// Scale-down resharding only. Returns replicas in `ReshardingScaleDown` state,
    /// that require cleanup on abort.
    pub fn scale_down_replicas(&self, resharding_key: &ReshardKey) -> Vec<(ShardId, PeerId)> {
        if resharding_key.direction != ReshardingDirection::Down {
            return Vec::new();
        }

        let mut replicas = Vec::new();

        for (&id, shard) in self.shards.iter() {
            // Skip shards that do not belong to the resharding shard key
            if self.shard_id_to_key_mapping.get(&id) != resharding_key.shard_key.as_ref() {
                continue;
            }

            // Skip target shard
            if id == resharding_key.shard_id {
                continue;
            }

            for (peer, state) in shard.peers() {
                if state.is_resharding() {
                    replicas.push((id, peer));
                }
            }
        }

        replicas
    }

    /// Scale-down resharding only. Delete points that were transferred from target
    /// shard during scale-down resharding.
    ///
    /// Logs failures and marks the shard for a retry, so an abort never stops halfway.
    pub async fn scale_down_cleanup_points(
        &self,
        resharding_key: &ReshardKey,
    ) -> CollectionResult<()> {
        if resharding_key.direction != ReshardingDirection::Down {
            return Ok(());
        }

        for (&id, shard) in self.shards.iter() {
            // Skip shards that do not belong to the resharding shard key
            if self.shard_id_to_key_mapping.get(&id) != resharding_key.shard_key.as_ref() {
                continue;
            }

            // Skip target shard
            if id == resharding_key.shard_id {
                continue;
            }

            // Remove any points that might have been transferred from target shard
            let cleaned = match self
                .delete_points_outside_ring(id, shard, WaitUntil::Wal)
                .await
            {
                Ok(ScaleDownCleanup::Done) => true,
                Ok(ScaleDownCleanup::Postponed) => false,
                Err(err) => {
                    log::error!("Failed scale-down cleanup of shard {id}, retrying later: {err}");
                    false
                }
            };

            // An incoming transfer may bring copies back
            let this_peer_id = shard.this_peer_id();
            let incoming = self.get_transfers(|transfer| {
                transfer.to == this_peer_id && is_plain_transfer_into(transfer, id)
            });
            if (!cleaned || !incoming.is_empty())
                && let Err(err) = self.pending_scale_down_cleanup.write(|ids| ids.insert(id))
            {
                log::error!("Failed to mark shard {id} for scale-down cleanup retry: {err}");
            }
        }

        Ok(())
    }

    /// Clean marked replicas that no transfer or resharding of their key can bring copies into.
    /// Keeps the mark while the local shard is a dummy.
    ///
    /// `ending` is a transfer that is ending but still registered. Call before promoting its target.
    ///
    /// Logs failures and keeps their marks for the next retry.
    pub async fn retry_scale_down_cleanup(&self, ending: Option<&ShardTransfer>) {
        let pending: Vec<ShardId> = self
            .pending_scale_down_cleanup
            .read()
            .iter()
            .copied()
            .collect();
        let ending = ending.map(ShardTransfer::key);

        for id in pending {
            if let Err(err) = self.retry_scale_down_cleanup_of(id, ending.as_ref()).await {
                log::error!("Failed scale-down cleanup of shard {id}: {err}");
            }
        }
    }

    async fn retry_scale_down_cleanup_of(
        &self,
        id: ShardId,
        ending: Option<&ShardTransferKey>,
    ) -> CollectionResult<()> {
        let Some(shard) = self.get_shard(id) else {
            self.pending_scale_down_cleanup
                .write(|ids| ids.remove(&id))?;
            return Ok(());
        };

        let this_peer_id = shard.this_peer_id();
        let incoming = self.get_transfers(|transfer| {
            transfer.to == this_peer_id
                && is_plain_transfer_into(transfer, id)
                && Some(&transfer.key()) != ending
        });
        let key = self.shard_id_to_key_mapping.get(&id);
        let resharding = self
            .resharding_state
            .read()
            .as_ref()
            .is_some_and(|state| state.shard_key.as_ref() == key);
        if !incoming.is_empty() || resharding {
            return Ok(());
        }

        match self
            .delete_points_outside_ring(id, shard, WaitUntil::Segment)
            .await?
        {
            ScaleDownCleanup::Done => {
                self.pending_scale_down_cleanup
                    .write(|ids| ids.remove(&id))?;
            }
            ScaleDownCleanup::Postponed => {}
        }

        Ok(())
    }

    async fn delete_points_outside_ring(
        &self,
        id: ShardId,
        shard: &ShardReplicaSet,
        wait: WaitUntil,
    ) -> CollectionResult<ScaleDownCleanup> {
        // A dummy may stand in for shard files that load again later
        if shard.is_dummy().await {
            log::debug!("Postponing scale-down cleanup of shard {id}, its local shard is a dummy");
            return Ok(ScaleDownCleanup::Postponed);
        }
        let Some(ring) = self.hash_ring_filter(id) else {
            log::warn!("Skipping scale-down cleanup of shard {id}, it has no hash ring");
            return Ok(ScaleDownCleanup::Done);
        };
        shard
            .delete_local_points_outside_ring(&ring, DeferredBehavior::WithDeferred, wait)
            .unmeasured(reason("Internal operation"))
            .await?;
        Ok(ScaleDownCleanup::Done)
    }

    /// Revert resharding hash-ring into regular mode.
    pub fn revert_resharding_hashring(&mut self, resharding_key: &ReshardKey) {
        let Some(ring) = self.rings.get_mut(&resharding_key.shard_key) else {
            log::warn!(
                "aborting resharding {resharding_key}, \
                 but {:?} hashring does not exist",
                resharding_key.shard_key,
            );

            return;
        };

        log::debug!(
            "reverting resharding hashring for shard {}",
            resharding_key.shard_id,
        );

        ring.abort_resharding(resharding_key.shard_id, resharding_key.direction);
    }

    /// Scale-up resharding only. Drop the target shard that scale-up resharding created.
    pub async fn scale_up_drop_target_shard(
        &mut self,
        resharding_key: &ReshardKey,
    ) -> CollectionResult<()> {
        let &ReshardKey {
            uuid: _,
            direction,
            peer_id: _,
            shard_id,
            ref shard_key,
        } = resharding_key;

        if direction != ReshardingDirection::Up {
            return Ok(());
        }

        if !self.shards.contains_key(&shard_id) {
            log::warn!(
                "aborting resharding {resharding_key}, \
                 but shard holder does not contain {shard_id} replica set",
            );

            return Ok(());
        }

        log::debug!("removing replica set {shard_id}");

        if let Some(shard_key) = shard_key {
            self.key_mapping.write_optional(|key_mapping| {
                if !key_mapping.get(shard_key)?.contains(&shard_id) {
                    return None;
                }

                let mut key_mapping = key_mapping.clone();
                key_mapping.get_mut(shard_key)?.remove(&shard_id);
                Some(key_mapping)
            })?;
        }

        // No need to remove individual replicas from replica set one-by-one,
        // because replica set directory (and `replica_set.json` that it contains)
        // would be removed at once

        self.drop_and_remove_shard(shard_id).await?;
        self.shard_id_to_key_mapping.remove(&shard_id);

        Ok(())
    }

    /// Clear `resharding_state.json` file, if persisted state matches `resharding_key`.
    pub fn clear_resharding_state(&self, resharding_key: &ReshardKey) -> CollectionResult<()> {
        self.resharding_state.write_optional(|state| match state {
            Some(state) if state.matches(resharding_key) => Some(None),
            _ => None,
        })?;

        Ok(())
    }

    /// Split collection update operation by "update mode":
    /// - update all:
    ///   - "regular" operation
    ///   - `upsert` inserts new points and updates existing ones
    ///   - other update operations return error, if a point does not exist in collection
    /// - update existing:
    ///   - `upsert` does *not* insert new points, only updates existing ones
    ///   - other update operations ignore points that do not exist in collection
    ///
    /// Depends on the current resharding state. If resharding is not active operations are not split.
    pub fn split_by_mode(
        &self,
        shard_id: ShardId,
        operation: CollectionUpdateOperations,
    ) -> OperationsByMode {
        let Some(state) = self.resharding_state() else {
            return OperationsByMode::from(operation);
        };

        // Resharding *UP*
        // ┌────────────┐   ┌──────────┐
        // │            │   │          │
        // │ Shard 1    │   │ Shard 2  │
        // │ Non-Target ├──►│ Target   │
        // │ Sender     │   │ Receiver │
        // │            │   │          │
        // └────────────┘   └──────────┘
        //
        // Resharding *DOWN*
        // ┌────────────┐   ┌──────────┐
        // │            │   │          │
        // │ Shard 1    │   │ Shard 2  │
        // │ Non-Target │◄──┤ Target   │
        // │ Receiver   │   │ Sender   │
        // │            │   │          │
        // └────────────┘   └──────────┘

        // Target shard of the resharding operation. This is the shard that:
        //
        // - *created* during resharding *up*
        // - *deleted* during resharding *down*
        let is_target_shard = shard_id == state.shard_id;

        // Shard that will be *receiving* migrated points during resharding:
        //
        // - *target* shard during resharding *up*
        // - *non* target shards during resharding *down*
        let is_receiver_shard = match state.direction {
            ReshardingDirection::Up => is_target_shard,
            ReshardingDirection::Down => !is_target_shard,
        };

        // Shard that will be *sending* migrated points during resharding:
        //
        // - *non* target shards during resharding *up*
        // - *target* shard during resharding *down*
        let is_sender_shard = !is_receiver_shard;

        // We split update operations:
        //
        // - on *receiver* shards during `MigratingPoints` stage (for all operations except `upsert`)
        // - and on *sender* shards during `ReadHashRingCommitted` stage when resharding *up*

        let should_split_receiver = is_receiver_shard
            && state.stage == ReshardingStage::MigratingPoints
            && !operation.is_upsert_points();

        let should_split_sender = is_sender_shard
            && state.stage >= ReshardingStage::ReadHashRingCommitted
            && state.direction == ReshardingDirection::Up;

        if !should_split_receiver && !should_split_sender {
            return OperationsByMode::from(operation);
        }

        // There's no point splitting delete operations
        if operation.is_delete_points() {
            return OperationsByMode::from(operation);
        }

        let Some(filter) = self.resharding_filter() else {
            return OperationsByMode::from(operation);
        };

        let point_ids = match operation.point_ids() {
            Some(ids) if !ids.is_empty() => ids,
            Some(_) | None => return OperationsByMode::from(operation),
        };

        let target_point_ids: HashSet<_> = point_ids
            .iter()
            .copied()
            .filter(|&point_id| filter.check(point_id))
            .collect();

        if target_point_ids.is_empty() {
            OperationsByMode::from(operation)
        } else if target_point_ids.len() == point_ids.len() {
            OperationsByMode::default().with_update_only_existing(operation)
        } else {
            let mut update_all = operation.clone();
            update_all.retain_point_ids(|point_id| !target_point_ids.contains(point_id));

            let mut update_only_existing = operation;
            update_only_existing.retain_point_ids(|point_id| target_point_ids.contains(point_id));

            OperationsByMode::from(update_all).with_update_only_existing(update_only_existing)
        }
    }

    pub fn resharding_filter(&self) -> Option<hash_ring::HashRingFilter> {
        let shard_id = self.resharding_state.read().as_ref()?.shard_id;
        self.hash_ring_filter(shard_id)
    }

    pub fn hash_ring_router(&self, shard_id: ShardId) -> Option<&HashRingRouter> {
        if !self.contains_shard(shard_id) {
            return None;
        }

        let shard_key = self.shard_id_to_key_mapping.get(&shard_id).cloned();
        // Shard-key removal deletes routing before separate actions drop the shards.
        // A new cleanup request can still find one of those shards in between.
        self.rings.get(&shard_key)
    }

    pub fn hash_ring_filter(&self, shard_id: ShardId) -> Option<hash_ring::HashRingFilter> {
        let router = self.hash_ring_router(shard_id)?;
        let ring = match router {
            HashRingRouter::Single(ring) => ring,
            HashRingRouter::Resharding { old, new } => {
                if new.len() > old.len() {
                    new
                } else {
                    old
                }
            }
        };

        Some(hash_ring::HashRingFilter::new(ring.clone(), shard_id))
    }
}

#[derive(Clone, Debug, Default)]
pub struct OperationsByMode {
    pub update_all: Vec<CollectionUpdateOperations>,
    pub update_only_existing: Vec<CollectionUpdateOperations>,
}

impl OperationsByMode {
    pub fn with_update_only_existing(mut self, operation: CollectionUpdateOperations) -> Self {
        self.update_only_existing = match operation {
            CollectionUpdateOperations::PointOperation(point_operation) => match point_operation {
                PointOperations::UpsertPoints(operation) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::UpsertPointsConditional(
                            ConditionalInsertOperationInternal {
                                points_op: operation,
                                condition: Filter::new(), // Always true condition
                                update_mode: Some(UpdateMode::UpdateOnly),
                            },
                        ),
                    )]
                }
                PointOperations::UpsertPointsConditional(operation) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::UpsertPointsConditional(
                            ConditionalInsertOperationInternal {
                                points_op: operation.points_op,
                                condition: operation.condition,
                                update_mode: Some(UpdateMode::UpdateOnly),
                            },
                        ),
                    )]
                }

                PointOperations::DeletePoints { ids } => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::DeletePoints { ids },
                    )]
                }
                PointOperations::DeletePointsByFilter(op) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::DeletePointsByFilter(op),
                    )]
                }
                PointOperations::SyncPoints(op) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::SyncPoints(op),
                    )]
                }
                PointOperations::UpsertPointsRaw(points) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::UpsertPointsRaw(points),
                    )]
                }
                PointOperations::SyncPointsRaw(op) => {
                    vec![CollectionUpdateOperations::PointOperation(
                        PointOperations::SyncPointsRaw(op),
                    )]
                }
            },
            CollectionUpdateOperations::VectorOperation(_)
            | CollectionUpdateOperations::PayloadOperation(_)
            | CollectionUpdateOperations::FieldIndexOperation(_)
            | CollectionUpdateOperations::VectorNameOperation(_) => {
                vec![operation]
            }
            #[cfg(feature = "staging")]
            CollectionUpdateOperations::StagingOperation(_) => {
                vec![operation]
            }
        };

        self
    }
}

impl From<CollectionUpdateOperations> for OperationsByMode {
    fn from(operation: CollectionUpdateOperations) -> Self {
        Self {
            update_all: vec![operation],
            update_only_existing: Vec::new(),
        }
    }
}

fn get_ring<'a>(
    rings: &'a mut HashMap<Option<ShardKey>, HashRingRouter>,
    shard_key: &'_ Option<ShardKey>,
) -> CollectionResult<&'a mut HashRingRouter> {
    rings.get_mut(shard_key).ok_or_else(|| {
        CollectionError::bad_request(format!(
            "{} hashring does not exist",
            shard_key_fmt(shard_key)
        ))
    })
}

fn assert_resharding_state_consistency(
    state: &Option<ReshardState>,
    ring: &HashRingRouter,
    shard_key: &Option<ShardKey>,
) {
    match state.as_ref().map(|state| state.stage) {
        Some(ReshardingStage::MigratingPoints | ReshardingStage::ReadHashRingCommitted) => {
            debug_assert!(
                ring.is_resharding(),
                "resharding is in progress, \
                 but {shard_key:?} hashring is not a resharding hashring:\n\
                 {state:#?}"
            );
        }

        Some(ReshardingStage::WriteHashRingCommitted) => {
            debug_assert!(
                !ring.is_resharding(),
                "resharding is in progress, \
                 and write hashring has already been committed, \
                 but {shard_key:?} hashring is a resharding hashring:\n\
                 {state:#?}"
            );
        }

        None => {
            debug_assert!(
                !ring.is_resharding(),
                "resharding is not in progress, \
                 but {shard_key:?} hashring is a resharding hashring"
            );
        }
    }
}

fn check_stage(stage: ReshardingStage) -> impl Fn(&ReshardState) -> CollectionResult<()> {
    move |state| {
        if state.stage == stage {
            Ok(())
        } else {
            Err(CollectionError::bad_request(format!(
                "expected resharding stage {stage:?}, but resharding is at stage {:?}",
                state.stage,
            )))
        }
    }
}

fn shard_key_fmt(key: &Option<ShardKey>) -> &dyn fmt::Display {
    match key {
        Some(key) => key,
        None => &"default",
    }
}

#[must_use]
enum ScaleDownCleanup {
    Done,
    /// The local shard is a dummy, keep the mark
    Postponed,
}

fn is_plain_transfer_into(transfer: &ShardTransfer, shard_id: ShardId) -> bool {
    transfer.shard_id == shard_id && transfer.to_shard_id.is_none() && !transfer.is_resharding()
}

/// Resharding consensus operations must be idempotent.
///
/// The consensus apply loop (`apply_entries` in `consensus_manager.rs`) silently
/// swallows all non-`ServiceError` results and marks the entry as applied. Since
/// resharding check functions return `bad_request` (`StorageError::BadRequest`,
/// not `ServiceError`), any validation failure is silently swallowed.
///
/// If local state on a peer diverges for any reason (crash during partial apply,
/// prior swallowed error), the same committed Raft entry produces different
/// outcomes on different peers — succeeding on some, silently swallowed on
/// others — causing permanent resharding state divergence despite identical
/// consensus term and commit.
///
/// These tests verify that resharding operations return `Ok` when the desired
/// post-condition is already met or the operation is inapplicable, rather than
/// returning `bad_request` errors that get silently swallowed.
#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    #[test]
    fn set_resharding_state_save_failure_retry() {
        let (dir, mut holder) = make_holder();
        holder.resharding_state.save().unwrap();
        let key = make_reshard_key(1);
        let state = ReshardState::new(key.uuid, key.direction, key.peer_id, key.shard_id, None);
        let path = dir.path().join(super::super::RESHARDING_STATE_FILE);
        let backup = dir.path().join("resharding-backup");

        for next in [Some(state.clone()), None] {
            let before = holder.resharding_state();
            let ring = holder.rings[&None].clone();
            fs_err::rename(&path, &backup).unwrap();
            fs_err::create_dir(&path).unwrap();

            assert!(holder.set_resharding_state(next.clone()).is_err());
            assert_eq!(holder.resharding_state(), before);
            assert_eq!(holder.rings[&None], ring);

            fs_err::remove_dir(&path).unwrap();
            fs_err::rename(&backup, &path).unwrap();
            holder.set_resharding_state(next.clone()).unwrap();

            assert_eq!(holder.resharding_state(), next);
            let persisted = ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap();
            assert_eq!(persisted.resharding_state(), next);
        }
    }

    fn make_reshard_key(shard_id: ShardId) -> ReshardKey {
        ReshardKey {
            uuid: Uuid::new_v4(),
            direction: ReshardingDirection::Up,
            peer_id: 1,
            shard_id,
            shard_key: None,
        }
    }

    #[test]
    fn set_resharding_stage_save_failure_retry() {
        let (dir, mut holder) = make_holder();
        let key = make_reshard_key(1);
        let state = ReshardState::new(key.uuid, key.direction, key.peer_id, key.shard_id, None);
        holder.set_resharding_state(Some(state)).unwrap();
        let path = dir.path().join(super::super::RESHARDING_STATE_FILE);
        let backup = dir.path().join("resharding-backup");

        for stage in [
            ReshardingStage::ReadHashRingCommitted,
            ReshardingStage::WriteHashRingCommitted,
        ] {
            let before = holder.resharding_state();
            let ring = holder.rings[&None].clone();
            fs_err::rename(&path, &backup).unwrap();
            fs_err::create_dir(&path).unwrap();

            assert!(holder.set_resharding_stage(stage).is_err());
            assert_eq!(holder.resharding_state(), before);
            assert_eq!(holder.rings[&None], ring);

            fs_err::remove_dir(&path).unwrap();
            fs_err::rename(&backup, &path).unwrap();
            holder.set_resharding_stage(stage).unwrap();

            assert_eq!(holder.resharding_state().unwrap().stage, stage);
            let persisted = ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap();
            assert_eq!(persisted.resharding_state(), holder.resharding_state());
            assert_eq!(
                holder.rings[&None].is_resharding(),
                stage != ReshardingStage::WriteHashRingCommitted
            );
        }
    }

    fn make_holder() -> (tempfile::TempDir, ShardHolder) {
        let dir = tempfile::tempdir().unwrap();
        let holder = ShardHolder::new(dir.path(), ShardingMethod::Auto).unwrap();
        (dir, holder)
    }

    // ------------------------------------------------------------------
    // check_abort_resharding idempotency
    // ------------------------------------------------------------------

    #[test]
    fn test_abort_check_idempotent_when_no_resharding_active() {
        let (_dir, holder) = make_holder();
        let key = make_reshard_key(1);

        // No resharding is in progress. This happens when:
        // - The abort was already applied on this node (crash recovery replay)
        // - The start was never applied on this node (prior swallowed error)
        //
        // Returning bad_request here causes silent state divergence: the error
        // is swallowed by apply_entries, the entry is marked as applied, but
        // resharding state is not cleared on this peer while it IS cleared on
        // peers where the operation succeeded.
        let result = holder.check_abort_resharding(&key);
        assert_eq!(
            result.ok(),
            Some(ReshardingCheck::NoOp),
            "check_abort_resharding must signal NoOp when no resharding is active \
             (idempotent: already aborted or never started) so the caller does not \
             fall through to the destructive teardown",
        );
    }

    #[test]
    fn test_abort_check_idempotent_when_different_resharding_active() {
        let (_dir, holder) = make_holder();

        // Set up resharding state for shard 1
        let active_key = make_reshard_key(1);
        holder
            .resharding_state
            .write(|state| {
                *state = Some(ReshardState::new(
                    active_key.uuid,
                    active_key.direction,
                    active_key.peer_id,
                    active_key.shard_id,
                    active_key.shard_key.clone(),
                ));
            })
            .unwrap();

        // Try to abort a DIFFERENT resharding (shard 2). This can happen when
        // the original resharding was already aborted and a new one was started.
        let other_key = make_reshard_key(2);
        let result = holder.check_abort_resharding(&other_key);
        assert_eq!(
            result.ok(),
            Some(ReshardingCheck::NoOp),
            "check_abort_resharding must signal NoOp when a different resharding is active \
             (the one we're aborting was already handled, or this is a stale abort \
             targeting an earlier resharding that a newer one has since replaced)",
        );
    }

    // ------------------------------------------------------------------
    // commit_read_hashring idempotency
    // ------------------------------------------------------------------

    #[test]
    fn test_commit_read_idempotent_when_no_resharding_active() {
        let (_dir, mut holder) = make_holder();
        let key = make_reshard_key(1);

        // No resharding is in progress. commit_read should be a no-op, not an
        // error that gets silently swallowed causing state divergence.
        let result = holder.commit_read_hashring(&key);
        assert!(
            result.is_ok(),
            "commit_read_hashring must return Ok when no resharding is active, got error: {result:?}",
        );
    }

    // ------------------------------------------------------------------
    // commit_write_hashring idempotency
    // ------------------------------------------------------------------

    #[test]
    fn test_commit_write_idempotent_when_no_resharding_active() {
        let (_dir, mut holder) = make_holder();
        let key = make_reshard_key(1);

        let result = holder.commit_write_hashring(&key);
        assert!(
            result.is_ok(),
            "commit_write_hashring must return Ok when no resharding is active, got error: {result:?}",
        );
    }

    // ------------------------------------------------------------------
    // check_finish_resharding idempotency
    // ------------------------------------------------------------------

    #[test]
    fn test_finish_check_idempotent_when_no_resharding_active() {
        let (_dir, mut holder) = make_holder();
        let key = make_reshard_key(1);

        let result = holder.check_finish_resharding(&key);
        assert_eq!(
            result.ok(),
            Some(ReshardingCheck::NoOp),
            "check_finish_resharding must signal NoOp when no resharding is active \
             (idempotent: already finished) so the caller does not fall through to the \
             destructive down-branch teardown",
        );
    }

    #[test]
    fn test_finish_check_dismisses_stale_duplicate() {
        let (_dir, mut holder) = make_holder();

        // A different resharding is active: a stale finish targeting an earlier
        // resharding that a newer one has since replaced. Finish rejects a
        // mismatched key with `bad_request`, so the destructive down-branch never
        // runs against the newer resharding's shard.
        let active_key = make_reshard_key(1);
        holder
            .rings
            .get_mut(&None)
            .unwrap()
            .start_resharding(active_key.shard_id, active_key.direction);
        holder
            .resharding_state
            .write(|state| {
                *state = Some(ReshardState::new(
                    active_key.uuid,
                    active_key.direction,
                    active_key.peer_id,
                    active_key.shard_id,
                    active_key.shard_key.clone(),
                ));
            })
            .unwrap();

        let stale_key = make_reshard_key(2);
        assert!(
            holder.check_finish_resharding(&stale_key).is_err(),
            "a stale-duplicate finish (mismatched key) must be dismissed, not proceed",
        );
    }

    // ------------------------------------------------------------------
    // check_start_resharding idempotency
    // ------------------------------------------------------------------

    #[test]
    fn test_start_check_idempotent_when_matching_resharding_active() {
        let (_dir, mut holder) = make_holder();
        let key = make_reshard_key(1);

        // Set up ring and resharding state as they would look after a
        // successful `start_resharding` had been applied on this peer.
        holder
            .rings
            .get_mut(&None)
            .unwrap()
            .start_resharding(key.shard_id, key.direction);
        holder
            .resharding_state
            .write(|state| {
                *state = Some(ReshardState::new(
                    key.uuid,
                    key.direction,
                    key.peer_id,
                    key.shard_id,
                    key.shard_key.clone(),
                ));
            })
            .unwrap();

        // Re-applying start for the same key must not fail. Otherwise the
        // replay would be silently swallowed and the subsequent idempotent
        // steps in `Collection::start_resharding` would be skipped — leaving
        // half-applied state unreconciled on this peer.
        let result = holder.check_start_resharding(&key);
        assert!(
            result.is_ok(),
            "check_start_resharding must return Ok when the same resharding is already active (idempotent re-apply), got error: {result:?}",
        );
    }

    // ------------------------------------------------------------------
    // clear_resharding_state idempotency (the finish/abort last write)
    // ------------------------------------------------------------------

    #[test]
    fn test_clear_resharding_state_idempotent_when_no_resharding_active() {
        let (_dir, holder) = make_holder();
        let key = make_reshard_key(1);

        // Replay `finish`/`abort` after the resharding state has already been
        // cleared (replay after a successful apply, or crash after the final
        // clear). The primitive must not panic or error in this case.
        let result = holder.clear_resharding_state(&key);
        assert!(
            result.is_ok(),
            "clear_resharding_state must return Ok when no resharding state is present, got error: {result:?}",
        );
        assert!(
            holder.resharding_state.read().is_none(),
            "state must remain cleared after idempotent clear",
        );
    }

    #[test]
    fn test_clear_resharding_state_leaves_mismatched_state_untouched() {
        let (_dir, holder) = make_holder();

        // If current resharding does *not* match `resharding_key`, this means
        // another/newer resharding is in progress, so `clear_resharding_state`
        // should be a no-op.

        let active_key = make_reshard_key(1);
        let active_state = ReshardState::new(
            active_key.uuid,
            active_key.direction,
            active_key.peer_id,
            active_key.shard_id,
            active_key.shard_key.clone(),
        );
        holder
            .resharding_state
            .write(|state| *state = Some(active_state.clone()))
            .unwrap();

        let stale_key = make_reshard_key(2);
        holder.clear_resharding_state(&stale_key).unwrap();

        assert_eq!(
            holder.resharding_state.read().clone(),
            Some(active_state),
            "a mismatched resharding state must be left untouched by clear_resharding_state",
        );
    }

    // ------------------------------------------------------------------
    // start_resharding_unchecked idempotency
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn test_start_unchecked_idempotent_when_matching_state_present() {
        let (_dir, mut holder) = make_holder();
        let key = make_reshard_key(1);

        let expected_state = ReshardState::new(
            key.uuid,
            key.direction,
            key.peer_id,
            key.shard_id,
            key.shard_key.clone(),
        );

        // Pre-seed matching state to simulate a replay after a successful
        // start had already persisted the resharding state.
        holder
            .resharding_state
            .write(|state| {
                *state = Some(expected_state.clone());
            })
            .unwrap();

        // Re-apply. `new_shard = None` matches the caller's behavior when it
        // has detected that the replica set already exists.
        holder
            .start_resharding_unchecked(key.clone(), None)
            .await
            .expect("start_resharding_unchecked must be idempotent on replay");

        assert_eq!(
            holder.resharding_state.read().clone(),
            Some(expected_state),
            "matching state must be preserved verbatim across a replay",
        );
    }

    // ------------------------------------------------------------------
    // Divergence scenario: proves the bug end-to-end
    // ------------------------------------------------------------------

    /// Simulates two peers processing the same sequence of committed Raft
    /// entries, where peer B missed the initial "start" due to a silently
    /// swallowed error. Every subsequent operation must succeed on BOTH peers
    /// to prevent permanent resharding state divergence.
    #[test]
    fn test_resharding_ops_do_not_cause_divergence_between_peers() {
        let (_dir_a, holder_a) = make_holder();
        let (_dir_b, holder_b) = make_holder();
        let key = make_reshard_key(1);

        // Simulate: "start resharding" was applied on peer A but silently
        // swallowed on peer B (e.g. due to shard already existing from a
        // crashed previous attempt).
        holder_a
            .resharding_state
            .write(|state| {
                *state = Some(ReshardState::new(
                    key.uuid,
                    key.direction,
                    key.peer_id,
                    key.shard_id,
                    key.shard_key.clone(),
                ));
            })
            .unwrap();
        // peer B has no resharding state (start was swallowed)

        // Now an "abort resharding" consensus entry is committed.
        // Both peers must return Ok. If peer B returns bad_request, the error
        // is silently swallowed, state is not modified, and peer A clears its
        // resharding state while peer B remains without it — but a future
        // resharding start would diverge because peer A is clean while peer B
        // might have leftover state from other operations.
        let result_a = holder_a.check_abort_resharding(&key);
        let result_b = holder_b.check_abort_resharding(&key);

        assert_eq!(
            result_a.ok(),
            Some(ReshardingCheck::Proceed),
            "Peer A (has matching resharding state) must proceed with the abort",
        );
        assert_eq!(
            result_b.ok(),
            Some(ReshardingCheck::NoOp),
            "Peer B (no resharding state) must signal NoOp (not error) to prevent divergence",
        );
    }

    // ------------------------------------------------------------------
    // A stale abort must not touch a newer resharding
    // ------------------------------------------------------------------

    /// [abort A][start B reusing shard id][stale abort of A]: the stale abort
    /// of A arrives after a new resharding B has reused the same shard id. It
    /// must be a complete no-op — the pre-check signals NoOp (so the caller
    /// never runs the destructive teardown that would drop B's shard) and, even
    /// if the teardown's last write were reached, `clear_resharding_state`
    /// refuses to clear B's state because it does not match A.
    #[test]
    fn test_stale_duplicate_abort_leaves_newer_resharding_untouched() {
        let (_dir, holder) = make_holder();

        // Resharding A completed its abort: state is cleared.
        let key_a = make_reshard_key(1);
        holder.clear_resharding_state(&key_a).unwrap();

        // Resharding B started, reusing shard id 1.
        let key_b = make_reshard_key(1);
        let state_b = ReshardState::new(
            key_b.uuid,
            key_b.direction,
            key_b.peer_id,
            key_b.shard_id,
            key_b.shard_key.clone(),
        );
        holder
            .resharding_state
            .write(|state| *state = Some(state_b.clone()))
            .unwrap();

        // A stale duplicate abort of A arrives.
        assert_eq!(
            holder.check_abort_resharding(&key_a).ok(),
            Some(ReshardingCheck::NoOp),
            "stale abort of A must signal NoOp while B is active",
        );
        holder.clear_resharding_state(&key_a).unwrap();

        assert_eq!(
            holder.resharding_state.read().clone(),
            Some(state_b),
            "B's resharding state must survive a stale abort of A",
        );
    }
}
