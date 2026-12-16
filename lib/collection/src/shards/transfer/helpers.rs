use std::collections::{HashMap, HashSet};

use super::{ShardTransfer, ShardTransferKey, ShardTransferMethod};
use crate::operations::cluster_ops::ReshardingDirection;
use crate::operations::types::{CollectionError, CollectionResult};
use crate::shards::replica_set::replica_set_state::ReplicaState;
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::shard_holder::shard_mapping::ShardKeyMapping;

fn get_transfer(
    transfer_key: &ShardTransferKey,
    current_transfers: &HashSet<ShardTransfer>,
) -> Option<ShardTransfer> {
    current_transfers
        .iter()
        .find(|t| &t.key() == transfer_key)
        .cloned()
}

/// Confirms that the transfer does not conflict with any other active transfers
///
/// returns `None` if there is no conflicts, otherwise returns conflicting transfer
pub fn check_transfer_conflicts<'a, I>(
    transfer: &ShardTransfer,
    mut current_transfers: I,
) -> Option<ShardTransfer>
where
    I: Iterator<Item = &'a ShardTransfer>,
{
    let destination_shard_id = transfer.to_shard_id.unwrap_or(transfer.shard_id);

    let res = current_transfers.find(|t| {
        let same_shard = t.shard_id == transfer.shard_id
            && (t.from == transfer.from
                || t.to == transfer.from
                || t.from == transfer.to
                || t.to == transfer.to);

        // Resharding up may run several resharding transfers into the new shard
        let same_destination_replica = t.to == transfer.to
            && t.to_shard_id.unwrap_or(t.shard_id) == destination_shard_id
            && !(t.is_resharding() && transfer.is_resharding());

        same_shard || same_destination_replica
    });
    res.cloned()
}

/// Same as `check_transfer_conflicts` but doesn't allow transfers to/from the same peer
/// more than once for the whole collection
pub fn check_transfer_conflicts_strict<'a, I>(
    transfer: &ShardTransfer,
    mut current_transfers: I,
) -> Option<ShardTransfer>
where
    I: Iterator<Item = &'a ShardTransfer>,
{
    let res = current_transfers.find(|t| {
        t.from == transfer.from
            || t.to == transfer.from
            || t.from == transfer.to
            || t.to == transfer.to
    });
    res.cloned()
}

/// Check that a resharding transfer may promote the destination replica
///
/// `ReshardingScaleDown` counts as active, so only promote replicas that already hold the full
/// shard. A missing replica is created empty, which is only fine when scaling up, because
/// `Resharding` replicas are not active.
///
/// Returns the reason the transfer must be rejected.
pub fn check_resharding_destination(
    peer_id: PeerId,
    shard_id: ShardId,
    state: Option<ReplicaState>,
    direction: Option<ReshardingDirection>,
) -> Result<(), String> {
    match state {
        Some(
            ReplicaState::Active | ReplicaState::ReshardingScaleDown | ReplicaState::Resharding,
        ) => Ok(()),
        Some(
            state @ (ReplicaState::Dead
            | ReplicaState::Partial
            | ReplicaState::Initializing
            | ReplicaState::Listener
            | ReplicaState::PartialSnapshot
            | ReplicaState::Recovery
            | ReplicaState::ActiveRead
            | ReplicaState::ManualRecovery),
        ) => Err(format!(
            "Resharding shard transfer can't be started, \
             because destination shard {peer_id}/{shard_id} is in {state:?} state",
        )),
        None => match direction {
            Some(ReshardingDirection::Up) => Ok(()),
            Some(ReshardingDirection::Down) | None => Err(format!(
                "Resharding shard transfer can't be started, \
                 because peer {peer_id} has no replica of destination shard {shard_id}",
            )),
        },
    }
}

/// Check that a resharding transfer targets the shard the resharding targets
///
/// Scale-up must transfer into the new shard resharding is creating.
/// Scale-down must transfer out of the shard resharding is removing.
pub fn check_resharding_transfer_target(
    direction: ReshardingDirection,
    resharding_shard_id: ShardId,
    transfer: &ShardTransfer,
    destination_shard_id: ShardId,
) -> Result<(), String> {
    match direction {
        ReshardingDirection::Up if destination_shard_id != resharding_shard_id => Err(format!(
            "Resharding shard transfer can't be started, \
             because destination shard {destination_shard_id} is not the resharding shard \
             {resharding_shard_id}",
        )),
        ReshardingDirection::Down if transfer.shard_id != resharding_shard_id => Err(format!(
            "Resharding shard transfer can't be started, \
             because source shard {} is not the resharding shard {resharding_shard_id}",
            transfer.shard_id,
        )),
        ReshardingDirection::Up | ReshardingDirection::Down => Ok(()),
    }
}

/// Confirms that the transfer makes sense with the current state cluster
///
/// Checks:
/// 1. If `from` and `to` exists
/// 2. If `from` have local shard and it is active
/// 3. If there is no active transfers which involve `from` or `to`
/// 4. If a target shard is only set for resharding transfers
///
/// For resharding transfers this also checks:
/// 1. If the source and target shards are different
/// 2. If the source and target shards share the same shard key
///
/// If validation fails, return `BadRequest` error.
pub fn validate_transfer(
    transfer: &ShardTransfer,
    all_peers: &HashSet<PeerId>,
    source_replicas: Option<&HashMap<PeerId, ReplicaState>>,
    destination_replicas: Option<&HashMap<PeerId, ReplicaState>>,
    current_transfers: &HashSet<ShardTransfer>,
    shards_key_mapping: &ShardKeyMapping,
    resharding_direction: Option<ReshardingDirection>,
) -> CollectionResult<()> {
    let Some(source_replicas) = source_replicas else {
        return Err(CollectionError::bad_request(format!(
            "Shard {} does not exist",
            transfer.shard_id,
        )));
    };

    if !all_peers.contains(&transfer.from) {
        return Err(CollectionError::bad_request(format!(
            "Peer {} does not exist",
            transfer.from,
        )));
    }

    if !all_peers.contains(&transfer.to) {
        return Err(CollectionError::bad_request(format!(
            "Peer {} does not exist",
            transfer.to,
        )));
    }

    // We allow transfers *from* `ReshardingScaleDown` replicas, because they contain a *superset*
    // of points in a regular replica
    let is_active = matches!(
        source_replicas.get(&transfer.from),
        Some(ReplicaState::Active | ReplicaState::ReshardingScaleDown),
    );

    if !is_active {
        return Err(CollectionError::bad_request(format!(
            "Shard {} is not active on peer {}",
            transfer.shard_id, transfer.from,
        )));
    }

    // If transfer with this key already exist, there are two possible cases:
    // - either we apply identical, but *conflicting* operation
    // - or we re-apply *the same* operation after a crash
    //
    // We can distinguish between the two, because *last step* of `start_resharding`
    // sets destination replica state to `Partial`.
    //
    // If destination replica *is* in `Partial` state, we should reject conflicting operation.
    // If destination replica is *not* in `Partial` state, we should re-apply existing operation.
    if get_transfer(&transfer.key(), current_transfers).is_some() {
        // Resharding/filtered transfers have separate destination shard
        let destination_replicas = destination_replicas.unwrap_or(source_replicas);

        let is_applied = destination_replicas
            .get(&transfer.to)
            .is_some_and(|state| state.is_partial_or_recovery());

        if is_applied {
            return Err(CollectionError::bad_request(format!(
                "Shard {} is already involved in transfer {} -> {}",
                transfer.shard_id, transfer.from, transfer.to,
            )));
        }
    }

    // Exclude this key from conflict check, because we already checked for identical transfer
    // conflict above
    let other_transfers = current_transfers
        .iter()
        .filter(|other| transfer.key() != other.key());

    if let Some(existing_transfer) = check_transfer_conflicts(transfer, other_transfers) {
        return Err(CollectionError::bad_request(format!(
            "Shard {} is already involved in transfer {} -> {}",
            transfer.shard_id, existing_transfer.from, existing_transfer.to,
        )));
    }

    if transfer.method == Some(ShardTransferMethod::ReshardingStreamRecords) {
        let Some(to_shard_id) = transfer.to_shard_id else {
            return Err(CollectionError::bad_request(
                "Target shard is not set for resharding transfer",
            ));
        };

        let Some(destination_replicas) = destination_replicas else {
            return Err(CollectionError::bad_request(format!(
                "Destination shard {to_shard_id} does not exist",
            )));
        };

        if transfer.shard_id == to_shard_id {
            return Err(CollectionError::bad_request(format!(
                "Source and target shard must be different for resharding transfer, both are {to_shard_id}",
            )));
        }

        if let Some(ReplicaState::Dead) = destination_replicas.get(&transfer.to) {
            return Err(CollectionError::bad_request(format!(
                "Resharding shard transfer can't be started, \
                 because destination shard {}/{to_shard_id} is dead",
                transfer.to,
            )));
        }

        check_resharding_destination(
            transfer.to,
            to_shard_id,
            destination_replicas.get(&transfer.to).copied(),
            resharding_direction,
        )
        .map_err(CollectionError::bad_request)?;

        // Both shard IDs must share the same shard key
        let source_shard_key = shards_key_mapping
            .iter()
            .find(|(_, shard_ids)| shard_ids.contains(&transfer.shard_id))
            .map(|(key, _)| key);
        let target_shard_key = shards_key_mapping
            .iter()
            .find(|(_, shard_ids)| shard_ids.contains(&to_shard_id))
            .map(|(key, _)| key);
        if source_shard_key != target_shard_key {
            return Err(CollectionError::bad_request(format!(
                "Source and target shard must have the same shard key, but they have {source_shard_key:?} and {target_shard_key:?}",
            )));
        }
    } else if transfer.filter.is_some() {
        let Some(to_shard_id) = transfer.to_shard_id else {
            return Err(CollectionError::bad_request(
                "Target shard is not set for filtered points transfer",
            ));
        };

        let Some(destination_replicas) = destination_replicas else {
            return Err(CollectionError::bad_request(format!(
                "Destination shard {to_shard_id} does not exist",
            )));
        };

        if transfer.shard_id == to_shard_id {
            return Err(CollectionError::bad_request(format!(
                "Source and target shard must be different for filtered points transfer, both are {to_shard_id}",
            )));
        }

        if let Some(ReplicaState::Dead) = destination_replicas.get(&transfer.to) {
            return Err(CollectionError::bad_request(format!(
                "Filtered shard transfer can't be started, \
                     because destination shard {}/{to_shard_id} is dead",
                transfer.to,
            )));
        }
    } else if let Some(to_shard_id) = transfer.to_shard_id {
        return Err(CollectionError::bad_request(format!(
            "Target shard {to_shard_id} can only be set for {:?} or filtered streaming records transfers",
            ShardTransferMethod::ReshardingStreamRecords,
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn transfer(
        shard_id: ShardId,
        to_shard_id: Option<ShardId>,
        from: PeerId,
        to: PeerId,
        method: ShardTransferMethod,
    ) -> ShardTransfer {
        ShardTransfer {
            shard_id,
            to_shard_id,
            from,
            to,
            sync: true,
            method: Some(method),
            filter: None,
        }
    }

    #[test]
    fn resharding_into_replica_being_copied_conflicts() {
        let copy = transfer(0, None, 1, 3, ShardTransferMethod::StreamRecords);
        let migrate = transfer(
            1,
            Some(0),
            2,
            3,
            ShardTransferMethod::ReshardingStreamRecords,
        );

        assert_eq!(
            check_transfer_conflicts(&migrate, [&copy].into_iter()),
            Some(copy.clone()),
        );
        assert_eq!(
            check_transfer_conflicts(&copy, [&migrate].into_iter()),
            Some(migrate),
        );
    }

    #[test]
    fn resharding_transfers_into_same_replica_do_not_conflict() {
        let from_0 = transfer(
            0,
            Some(2),
            1,
            3,
            ShardTransferMethod::ReshardingStreamRecords,
        );
        let from_1 = transfer(
            1,
            Some(2),
            2,
            3,
            ShardTransferMethod::ReshardingStreamRecords,
        );

        assert_eq!(
            check_transfer_conflicts(&from_1, [&from_0].into_iter()),
            None
        );
    }

    #[test]
    fn transfers_of_different_shards_into_same_peer_do_not_conflict() {
        let copy_0 = transfer(0, None, 1, 3, ShardTransferMethod::StreamRecords);
        let copy_1 = transfer(1, None, 2, 3, ShardTransferMethod::StreamRecords);

        assert_eq!(
            check_transfer_conflicts(&copy_1, [&copy_0].into_iter()),
            None
        );
    }

    #[test]
    fn reject_resharding_transfer_between_shard_keys() {
        let transfer = ShardTransfer {
            shard_id: 0,
            to_shard_id: Some(1),
            from: 1,
            to: 2,
            sync: true,
            method: Some(ShardTransferMethod::ReshardingStreamRecords),
            filter: None,
        };
        let all_peers = HashSet::from([transfer.from, transfer.to]);
        let source_replicas = HashMap::from([(transfer.from, ReplicaState::Active)]);
        let destination_replicas = HashMap::from([(transfer.to, ReplicaState::Active)]);
        let mut shards_key_mapping = ShardKeyMapping::default();
        shards_key_mapping.insert("source".into(), HashSet::from([transfer.shard_id]));
        shards_key_mapping.insert(
            "target".into(),
            HashSet::from([transfer.to_shard_id.unwrap()]),
        );

        let result = validate_transfer(
            &transfer,
            &all_peers,
            Some(&source_replicas),
            Some(&destination_replicas),
            &HashSet::new(),
            &shards_key_mapping,
            Some(ReshardingDirection::Up),
        );

        assert!(matches!(result, Err(CollectionError::BadRequest { .. })));
    }

    #[test]
    fn missing_resharding_destination_only_allowed_when_scaling_up() {
        assert_eq!(
            check_resharding_destination(3, 0, None, Some(ReshardingDirection::Up)),
            Ok(()),
        );
        assert!(check_resharding_destination(3, 0, None, Some(ReshardingDirection::Down)).is_err());
        assert!(check_resharding_destination(3, 0, None, None).is_err());
    }

    #[test]
    fn resharding_transfer_target_matches_resharding_shard() {
        let up = transfer(
            0,
            Some(2),
            1,
            2,
            ShardTransferMethod::ReshardingStreamRecords,
        );
        assert!(
            check_resharding_transfer_target(ReshardingDirection::Up, 2, &up, 2).is_ok(),
        );
        assert!(
            check_resharding_transfer_target(ReshardingDirection::Up, 2, &up, 0).is_err(),
        );

        let down = transfer(
            2,
            Some(0),
            1,
            2,
            ShardTransferMethod::ReshardingStreamRecords,
        );
        assert!(
            check_resharding_transfer_target(ReshardingDirection::Down, 2, &down, 0).is_ok(),
        );
        assert!(
            check_resharding_transfer_target(ReshardingDirection::Down, 2, &up, 2).is_err(),
        );
    }

    #[test]
    fn validate_resharding_transfer_into_missing_replica() {
        let transfer = transfer(
            1,
            Some(0),
            1,
            2,
            ShardTransferMethod::ReshardingStreamRecords,
        );
        let all_peers = HashSet::from([1, 2]);
        let source_replicas = HashMap::from([(1, ReplicaState::Active)]);
        // Peer 2 has no replica of destination shard 0
        let destination_replicas = HashMap::from([(1, ReplicaState::Active)]);

        let validate = |direction| {
            validate_transfer(
                &transfer,
                &all_peers,
                Some(&source_replicas),
                Some(&destination_replicas),
                &HashSet::new(),
                &ShardKeyMapping::default(),
                Some(direction),
            )
        };

        assert!(validate(ReshardingDirection::Up).is_ok());
        assert!(matches!(
            validate(ReshardingDirection::Down),
            Err(CollectionError::BadRequest { .. }),
        ));
    }
}
