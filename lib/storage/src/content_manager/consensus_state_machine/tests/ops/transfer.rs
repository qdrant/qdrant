//! Shard transfer operations

use std::collections::HashMap;
use std::num::NonZeroU32;

use collection::collection_state::ShardInfo;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::config_diff::OptimizersConfigDiff;
use collection::shards::replica_set;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::ReshardState;
use collection::shards::transfer::{ShardTransfer, ShardTransferMethod, ShardTransferRestart};

use super::*;
use crate::content_manager::collection_meta_ops::*;
use crate::content_manager::consensus_ops::ConsensusOperations;
use crate::content_manager::consensus_state_machine::*;
use crate::content_manager::errors::StorageError;

#[test]
fn transfer_start() {
    let state = transfer_state();
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        false,
        ShardTransferMethod::StreamRecords,
    );

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
        transfer.clone(),
    )));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("starting a transfer should be accepted, got {outcome:?}");
    };
    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [Action::TestPauseShardTransferStart, actions @ ..] = actions else {
        panic!("sender pause must precede registration, got {actions:?}");
    };

    assert!(matches!(
        actions,
        [
            Action::SetReplicaState {
                state: ReplicaState::Partial,
                ..
            },
            Action::RegisterTransfer { .. },
            Action::SpawnTransferDriver { .. },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&0].replicas.get(&OTHER_PEER_ID),
        Some(&ReplicaState::Partial),
    );
    assert!(collection.transfers.contains(&transfer));
}

#[test]
fn transfer_start_rejects_resharding_between_shard_keys() {
    let mut state = custom_sharding_state();
    add_peer(&mut state, PEER_ID, Some("1.18.0"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.18.0"));
    add_shard_key(&mut state, "source".into(), &[0]);
    add_shard_key(&mut state, "target".into(), &[1]);
    let transfer = ShardTransfer {
        shard_id: 0,
        to_shard_id: Some(1),
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    };

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(transfer)));

    assert!(matches!(outcome, Err(StorageError::BadRequest { .. })));
    assert_eq!(machine.state(), &state);
}

#[test]
fn transfer_start_receiver_initializes_local_shard() {
    let mut state = transfer_state();
    state
        .collections
        .get_mut(COLLECTION)
        .expect("collection")
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::Active);
    let transfer = shard_transfer(OTHER_PEER_ID, PEER_ID, false, ShardTransferMethod::Snapshot);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(transfer)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("starting a received transfer should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [
            Action::InitLocalShard {
                mode: LocalShardInitMode::EnsureExists,
                ..
            },
            Action::SetReplicaState {
                state: ReplicaState::Recovery,
                ..
            },
            Action::RegisterTransfer { .. },
        ]
    ));
}

#[test]
fn transfer_start_replay_rejects_completed() {
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        false,
        ShardTransferMethod::StreamRecords,
    );
    let mut machine = state_machine(transfer_state());
    machine
        .apply(&transfer_op(ShardTransferOperations::Start(
            transfer.clone(),
        )))
        .unwrap();
    let state = machine.state().clone();

    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(transfer)));

    assert!(matches!(outcome, Err(StorageError::BadRequest { .. })));
    assert_eq!(machine.state(), &state);
}

/// Replay of a start into a destination already in a transfer state, such as `ManualRecovery`
/// after a failed collection snapshot recovery, must complete the start
///
/// Holds both before and after every peer reaches `REGISTER_TRANSFER_LAST_FROM_VERSION`.
#[test]
fn start_to_destination_in_transfer_state_is_replay_safe() {
    let cases = [
        (
            ReplicaState::ManualRecovery,
            ShardTransferMethod::StreamRecords,
        ),
        (ReplicaState::Partial, ShardTransferMethod::Snapshot),
    ];

    for version in ["1.20.4", "1.20.5"] {
        for (before, method) in cases {
            start_to_destination_in_transfer_state_is_replay_safe_impl(version, before, method);
        }
    }
}

fn start_to_destination_in_transfer_state_is_replay_safe_impl(
    version: &str,
    before: ReplicaState,
    method: ShardTransferMethod,
) {
    let mut setup = state_machine(transfer_state_at(version));
    setup
        .apply(&set_replica_state_op(0, OTHER_PEER_ID, before, None))
        .expect("destination state");
    let state = setup.state().clone();

    let transfer = shard_transfer(PEER_ID, OTHER_PEER_ID, true, method);
    let operation = transfer_op(ShardTransferOperations::Start(transfer));

    let mut uncrashed = state_machine(state.clone());
    let Plan { actions, .. } = uncrashed.apply(&operation).expect("start");
    let goal = uncrashed.state();

    for crash_after in 0..=actions.len() {
        let mut crashed = state.clone();
        for action in &actions[..crash_after] {
            crashed.apply_action(action);
        }

        let reached_goal = &crashed == goal;
        let mut replay = state_machine(crashed);
        let outcome = replay.apply(&operation);

        assert!(
            (outcome.is_ok() && replay.state() == goal) || (outcome.is_err() && reached_goal),
            "{version}/{before:?}/{method:?}: replay after {crash_after} of {} actions: \
             {outcome:?}",
            actions.len(),
        );
    }
}

/// A peer before `REGISTER_TRANSFER_LAST_FROM_VERSION` registers the transfer first. Replay
/// after it crashed before setting the destination state must complete the start.
#[test]
fn transfer_start_replay_completes_registration_before_destination_state() {
    let state = transfer_state_at("1.20.4");
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    let operation = transfer_op(ShardTransferOperations::Start(transfer.clone()));

    let mut uncrashed = state_machine(state.clone());
    uncrashed.apply(&operation).expect("start");
    let goal = uncrashed.state();

    let mut crashed = state;
    crashed.apply_action(&Action::RegisterTransfer {
        collection: COLLECTION.into(),
        transfer,
    });

    let mut replay = state_machine(crashed);
    let outcome = replay.apply(&operation);

    assert!(
        outcome.is_ok(),
        "replay of a start registered before the destination state should be accepted, got \
         {outcome:?}",
    );
    assert_eq!(replay.state(), goal);
}

/// Once every peer reaches `REGISTER_TRANSFER_LAST_FROM_VERSION`, a start under a registered
/// transfer is rejected, even if the destination left its transfer state
#[test]
fn transfer_start_rejects_registered_transfer_once_peers_register_last() {
    for (version, rejected) in [("1.20.4", false), ("1.20.5", true)] {
        let transfer = shard_transfer(
            PEER_ID,
            OTHER_PEER_ID,
            true,
            ShardTransferMethod::StreamRecords,
        );
        let operation = transfer_op(ShardTransferOperations::Start(transfer));

        let mut setup = state_machine(transfer_state_at(version));
        setup.apply(&operation).expect("start");
        // A shard snapshot recovery activates the destination, the transfer stays registered
        setup
            .apply(&set_replica_state_op(
                0,
                OTHER_PEER_ID,
                ReplicaState::Active,
                None,
            ))
            .expect("activate destination");
        let state = setup.state().clone();

        let mut machine = state_machine(state.clone());
        let outcome = machine.apply(&operation);

        if rejected {
            assert!(
                matches!(outcome, Err(StorageError::BadRequest { .. })),
                "{version}: start under a registered transfer should be rejected, got \
                 {outcome:?}",
            );
            assert_eq!(machine.state(), &state);
        } else {
            assert!(
                outcome.is_ok(),
                "{version}: start under a registered transfer into an active destination should \
                 be accepted, got {outcome:?}",
            );
        }
    }
}

fn transfer_state_at(version: &str) -> ClusterState {
    let mut state = auto_resharding_state(1);
    add_peer(&mut state, PEER_ID, Some(version));
    add_peer(&mut state, OTHER_PEER_ID, Some(version));
    state
}

#[test]
fn transfer_start_applies_optimizer_override_to_default_method() {
    let mut state = auto_resharding_state(1);
    add_peer(&mut state, PEER_ID, Some("1.17.0"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.17.0"));

    let mut context = node_context();
    context.default_shard_transfer_method = Some(ShardTransferMethod::StreamRecords);
    context.optimizers_overwrite = Some(prevent_unoptimized_diff());

    let mut transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        false,
        ShardTransferMethod::StreamRecords,
    );
    transfer.method = None;

    let mut machine = ConsensusStateMachine::new(state, context);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(transfer)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("starting a transfer should be accepted, got {outcome:?}");
    };
    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [Action::TestPauseShardTransferStart, actions @ ..] = actions else {
        panic!("sender pause must precede registration, got {actions:?}");
    };

    assert!(matches!(
        actions,
        [
            Action::SetReplicaState {
                state: ReplicaState::Recovery,
                ..
            },
            Action::RegisterTransfer {
                transfer: ShardTransfer {
                    method: Some(ShardTransferMethod::Snapshot),
                    ..
                },
                ..
            },
            Action::SpawnTransferDriver { .. },
        ]
    ));
}

#[test]
fn transfer_restart() {
    let mut state = transfer_state();
    let transfer = shard_transfer(PEER_ID, OTHER_PEER_ID, false, ShardTransferMethod::WalDelta);
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.transfers.insert(transfer.clone());
    collection
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::Recovery);
    let restart = ShardTransferRestart {
        shard_id: 0,
        to_shard_id: None,
        from: PEER_ID,
        to: OTHER_PEER_ID,
        method: ShardTransferMethod::Snapshot,
    };

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Restart(restart)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("restarting a transfer should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [
            Action::StopTransferDriver { .. },
            Action::RevertProxyShard { .. },
            Action::SetReplicaState {
                state: ReplicaState::Recovery,
                ..
            },
            Action::SetTransferMethod {
                method: ShardTransferMethod::Snapshot,
                ..
            },
            Action::SpawnTransferDriver { .. },
        ]
    ));

    let transfer = machine
        .state()
        .collection(COLLECTION)
        .expect("collection")
        .transfers
        .iter()
        .next()
        .expect("transfer");
    assert_eq!(transfer.method, Some(ShardTransferMethod::Snapshot));
}

#[test]
fn transfer_restart_validates_initial_state_before_shard() {
    let mut state = transfer_state();
    let transfer = ShardTransfer {
        shard_id: 1,
        to_shard_id: None,
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: false,
        method: Some(ShardTransferMethod::StreamRecords),
        filter: None,
    };
    state
        .collections
        .get_mut(COLLECTION)
        .expect("collection")
        .transfers
        .insert(transfer.clone());

    let restart = ShardTransferRestart {
        shard_id: transfer.shard_id,
        to_shard_id: transfer.to_shard_id,
        from: transfer.from,
        to: transfer.to,
        method: ShardTransferMethod::ReshardingStreamRecords,
    };

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Restart(restart)));

    assert!(matches!(outcome, Err(StorageError::BadInput { .. })));
}

#[test]
fn transfer_finish_move() {
    let mut state = transfer_state();
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        false,
        ShardTransferMethod::StreamRecords,
    );
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.transfers.insert(transfer.clone());
    collection
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::Partial);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Finish(transfer)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("finishing a transfer should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [
            Action::StopTransferDriver { .. },
            Action::SetReplicaState {
                peer_id: OTHER_PEER_ID,
                state: ReplicaState::Active,
                ..
            },
            Action::InvalidateCleanLocalShards { .. },
            Action::RemoveReplica {
                peer_id: PEER_ID,
                ..
            },
            Action::UnregisterTransfer {
                outcome: TransferOutcome::Finish,
                ..
            },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&0].replicas,
        HashMap::from([(OTHER_PEER_ID, ReplicaState::Active)]),
    );
    assert!(collection.transfers.is_empty());
}

#[test]
fn transfer_abort_move() {
    let mut state = transfer_state();
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        false,
        ShardTransferMethod::StreamRecords,
    );
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.transfers.insert(transfer.clone());
    collection
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::Partial);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Abort {
        transfer: transfer.key(),
        reason: "test".into(),
    }));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting a transfer should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [
            Action::StopTransferDriver { .. },
            Action::InvalidateCleanLocalShards { .. },
            Action::RemoveReplica {
                peer_id: OTHER_PEER_ID,
                ..
            },
            Action::RevertProxyShard { .. },
            Action::UnregisterTransfer {
                outcome: TransferOutcome::Abort,
                ..
            },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(!collection.shards[&0].replicas.contains_key(&OTHER_PEER_ID));
    assert!(collection.transfers.is_empty());
}

#[test]
fn transfer_abort_resharding_clears_resharding_first() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut state = auto_resharding_state(1);
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.shards.insert(
        1,
        ShardInfo {
            replicas: HashMap::from([(OTHER_PEER_ID, ReplicaState::Resharding)]),
        },
    );
    collection.config.params.shard_number = NonZeroU32::new(2).unwrap();
    collection.resharding = Some(ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    ));
    let transfer = ShardTransfer {
        shard_id: 0,
        to_shard_id: Some(1),
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    };
    collection.transfers.insert(transfer.clone());

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Abort {
        transfer: transfer.key(),
        reason: "test".into(),
    }));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting a resharding transfer should be accepted, got {outcome:?}");
    };
    let clear = actions
        .iter()
        .position(|action| matches!(action, Action::SetReshardingState { state: None, .. }))
        .expect("resharding clear");
    let unregister = actions
        .iter()
        .position(|action| matches!(action, Action::UnregisterTransfer { .. }))
        .expect("transfer unregister");
    assert!(clear < unregister);

    #[cfg(feature = "staging")]
    assert!(matches!(
        &actions[clear + 1..],
        [
            Action::TestPauseReshardingAbort,
            Action::StopTransferDriver { .. },
            ..
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(collection.resharding.is_none());
    assert!(collection.transfers.is_empty());
}

fn resharding_down_into_state(
    destination_state: Option<ReplicaState>,
    copy_running: bool,
) -> ClusterState {
    let key = resharding_key(ReshardingDirection::Down, 1);
    let mut state = transfer_state();
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.config.params.shard_number = NonZeroU32::new(2).unwrap();
    let mut destination_replicas = HashMap::from([(PEER_ID, ReplicaState::Active)]);
    if let Some(destination_state) = destination_state {
        destination_replicas.insert(OTHER_PEER_ID, destination_state);
    }
    collection.shards.insert(
        0,
        ShardInfo {
            replicas: destination_replicas,
        },
    );
    collection.shards.insert(
        1,
        ShardInfo {
            replicas: HashMap::from([(PEER_ID, ReplicaState::Active)]),
        },
    );
    collection.resharding = Some(ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    ));
    if copy_running {
        collection.transfers.insert(shard_transfer(
            PEER_ID,
            OTHER_PEER_ID,
            true,
            ShardTransferMethod::StreamRecords,
        ));
    }
    state
}

fn resharding_down_transfer() -> ShardTransfer {
    ShardTransfer {
        shard_id: 1,
        to_shard_id: Some(0),
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    }
}

#[test]
fn transfer_start_rejects_resharding_into_replica_being_copied() {
    let state = resharding_down_into_state(Some(ReplicaState::Partial), true);

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
        resharding_down_transfer(),
    )));

    assert!(
        matches!(outcome, Err(StorageError::BadRequest { .. })),
        "got {outcome:?}",
    );
    assert_eq!(machine.state(), &state);
}

#[test]
fn transfer_start_rejects_resharding_into_non_active_replica() {
    for destination_state in [
        ReplicaState::Partial,
        ReplicaState::Recovery,
        ReplicaState::PartialSnapshot,
        ReplicaState::Initializing,
    ] {
        let state = resharding_down_into_state(Some(destination_state), false);

        let mut machine = state_machine(state.clone());
        let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
            resharding_down_transfer(),
        )));

        assert!(
            matches!(outcome, Err(StorageError::BadRequest { .. })),
            "{destination_state:?}: got {outcome:?}",
        );
        assert_eq!(machine.state(), &state);
    }
}

#[test]
fn transfer_start_accepts_resharding_into_active_replica() {
    let state = resharding_down_into_state(Some(ReplicaState::Active), false);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
        resharding_down_transfer(),
    )));

    assert!(outcome.is_ok(), "got {outcome:?}");
    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&0].replicas.get(&OTHER_PEER_ID),
        Some(&ReplicaState::ReshardingScaleDown),
    );
}

#[test]
fn transfer_start_rejects_resharding_down_into_missing_replica() {
    let state = resharding_down_into_state(None, false);

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
        resharding_down_transfer(),
    )));

    assert!(
        matches!(outcome, Err(StorageError::BadRequest { .. })),
        "got {outcome:?}",
    );
    assert_eq!(machine.state(), &state);
}

#[test]
fn transfer_start_accepts_resharding_up_into_missing_replica() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut state = transfer_state();
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.shards.insert(
        1,
        ShardInfo {
            replicas: HashMap::from([(PEER_ID, ReplicaState::Resharding)]),
        },
    );
    collection.config.params.shard_number = NonZeroU32::new(2).unwrap();
    collection.resharding = Some(ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    ));
    let transfer = ShardTransfer {
        shard_id: 0,
        to_shard_id: Some(1),
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    };

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(transfer)));

    assert!(outcome.is_ok(), "got {outcome:?}");
    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&1].replicas.get(&OTHER_PEER_ID),
        Some(&ReplicaState::Resharding),
    );
}

/// Resharding of shard 2 in the given direction
fn resharding_shard_two(direction: ReshardingDirection) -> ConsensusStateMachine {
    let shard_count = match direction {
        ReshardingDirection::Up => 2,
        ReshardingDirection::Down => 3,
    };
    let mut state = auto_resharding_state(shard_count);
    add_peer(&mut state, PEER_ID, None);

    let mut machine = state_machine(state);
    let start = ReshardingOperation::Start(resharding_key(direction, 2));
    machine
        .apply(&collection_meta_op(CollectionMetaOperations::Resharding(
            COLLECTION.into(),
            start,
        )))
        .expect("start resharding");
    machine
}

fn resharding_transfer(shard_id: ShardId, to_shard_id: ShardId) -> ShardTransfer {
    ShardTransfer {
        shard_id,
        to_shard_id: Some(to_shard_id),
        from: PEER_ID,
        to: PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    }
}

#[test]
fn transfer_start_rejects_resharding_of_other_shard() {
    // Scaling up moves points into shard 2, scaling down moves them out of shard 2
    for (direction, related) in [
        (ReshardingDirection::Up, resharding_transfer(0, 2)),
        (ReshardingDirection::Down, resharding_transfer(2, 1)),
    ] {
        let mut machine = resharding_shard_two(direction);
        let state = machine.state().clone();

        let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(
            resharding_transfer(0, 1),
        )));

        assert!(
            matches!(outcome, Err(StorageError::BadRequest { .. })),
            "{direction:?}: got {outcome:?}",
        );
        assert_eq!(machine.state(), &state);

        let outcome = machine.apply(&transfer_op(ShardTransferOperations::Start(related)));
        assert!(outcome.is_ok(), "{direction:?}: got {outcome:?}");
    }
}

#[test]
fn transfer_recovery_to_partial() {
    let mut state = transfer_state();
    let transfer = shard_transfer(PEER_ID, OTHER_PEER_ID, true, ShardTransferMethod::Snapshot);
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.transfers.insert(transfer.clone());
    collection
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::Recovery);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::RecoveryToPartial(
        transfer.key(),
    )));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("advancing recovery should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [Action::SetReplicaState {
            state: ReplicaState::Partial,
            ..
        }]
    ));
}

fn transfer_op(operation: ShardTransferOperations) -> ConsensusOperations {
    collection_meta_op(CollectionMetaOperations::TransferShard(
        COLLECTION.into(),
        operation,
    ))
}

fn prevent_unoptimized_diff() -> OptimizersConfigDiff {
    OptimizersConfigDiff {
        prevent_unoptimized: Some(true),
        ..optimizers_diff()
    }
}

/// Shard 0 is replicated or moved from `PEER_ID` to `OTHER_PEER_ID`, both at the given version,
/// then the destination is set `Active` while the transfer is registered.
///
/// `activate_shard` proposes this after a shard snapshot recovery on the destination.
fn activate_transfer_destination(
    version: &str,
    sync: bool,
) -> (ConsensusStateMachine, ShardTransfer, Vec<Action>) {
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        sync,
        ShardTransferMethod::StreamRecords,
    );

    let mut machine = state_machine(transfer_state_at(version));
    machine
        .apply(&transfer_op(ShardTransferOperations::Start(
            transfer.clone(),
        )))
        .expect("transfer start should be accepted");

    let outcome = machine.apply(&set_replica_state_op(
        0,
        OTHER_PEER_ID,
        ReplicaState::Active,
        None,
    ));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("activating a transfer destination should be accepted, got {outcome:?}");
    };

    (machine, transfer, actions)
}

fn shard_replicas(machine: &ConsensusStateMachine) -> &HashMap<PeerId, ReplicaState> {
    let collection = machine.state().collection(COLLECTION).expect("collection");
    &collection.shards[&0].replicas
}

fn activate_destination_action() -> Action {
    Action::SetReplicaState {
        collection: COLLECTION.into(),
        shard_id: 0,
        peer_id: OTHER_PEER_ID,
        state: ReplicaState::Active,
    }
}

#[test]
fn activating_transfer_destination_aborts_transfer() {
    for sync in [true, false] {
        let (machine, transfer, actions) = activate_transfer_destination("1.21.1", sync);

        // The abort neither marks the destination `Dead` nor removes it
        let mut expected = abort_dropped_transfer_actions(&transfer);
        expected.push(activate_destination_action());
        assert_eq!(actions, expected);

        let collection = machine.state().collection(COLLECTION).expect("collection");
        assert!(collection.transfers.is_empty());
        assert_eq!(
            shard_replicas(&machine),
            &HashMap::from([
                (PEER_ID, ReplicaState::Active),
                (OTHER_PEER_ID, ReplicaState::Active),
            ]),
        );
    }
}

#[test]
fn activating_transfer_destination_keeps_transfer_with_older_peer() {
    // Peers before 1.21.1 keep the transfer registered, so upgraded peers must keep it too
    let (machine, transfer, actions) = activate_transfer_destination("1.21.0", true);

    assert_eq!(actions, [activate_destination_action()]);

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(collection.transfers.iter().collect::<Vec<_>>(), [&transfer]);
}

/// A destination that moves between transfer states still belongs to its transfer
#[test]
fn transfer_destination_in_transfer_state_keeps_transfer() {
    for replica_state in [
        ReplicaState::Partial,
        ReplicaState::Recovery,
        ReplicaState::PartialSnapshot,
        ReplicaState::ManualRecovery,
    ] {
        let transfer = shard_transfer(
            PEER_ID,
            OTHER_PEER_ID,
            true,
            ShardTransferMethod::StreamRecords,
        );
        let mut machine = state_machine(transfer_state_at("1.21.1"));
        machine
            .apply(&transfer_op(ShardTransferOperations::Start(
                transfer.clone(),
            )))
            .expect("transfer start should be accepted");
        machine
            .apply(&set_replica_state_op(0, OTHER_PEER_ID, replica_state, None))
            .expect("changing the transfer state should be accepted");

        let collection = machine.state().collection(COLLECTION).expect("collection");
        assert!(
            collection.transfers.contains(&transfer),
            "{replica_state:?} should keep the transfer registered",
        );
    }
}

/// Setting the source of a transfer `Active` again says nothing about the destination
#[test]
fn activating_transfer_source_keeps_transfer() {
    let transfer = shard_transfer(
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    let mut machine = state_machine(transfer_state_at("1.21.1"));
    machine
        .apply(&transfer_op(ShardTransferOperations::Start(
            transfer.clone(),
        )))
        .expect("transfer start should be accepted");
    machine
        .apply(&set_replica_state_op(
            0,
            PEER_ID,
            ReplicaState::Active,
            None,
        ))
        .expect("activating the source should be accepted");

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(collection.transfers.contains(&transfer));
}

/// An activated destination counts as a source of truth, so the old source may go away.
/// That must not discard the destination through an abort of the transfer between them.
#[test]
fn activated_transfer_destination_outlives_source() {
    let mut remove_source = UpdateCollectionOperation::new_empty(COLLECTION.into());
    remove_source.set_shard_replica_changes(vec![replica_set::Change::Remove(0, PEER_ID)]);
    let remove_source =
        collection_meta_op(CollectionMetaOperations::UpdateCollection(remove_source));
    let deactivate_source =
        set_replica_state_op(0, PEER_ID, ReplicaState::Dead, Some(ReplicaState::Active));

    for sync in [true, false] {
        for operation in [&remove_source, &deactivate_source] {
            let (mut machine, ..) = activate_transfer_destination("1.21.1", sync);
            machine
                .apply(operation)
                .expect("the destination is another active replica");

            assert_eq!(
                shard_replicas(&machine).get(&OTHER_PEER_ID),
                Some(&ReplicaState::Active),
                "sync: {sync}, operation: {operation:?}",
            );
        }
    }
}

/// The driver of the transfer may have proposed its abort before the activation was applied
#[test]
fn late_abort_leaves_activated_transfer_destination_alone() {
    let (mut machine, transfer, _) = activate_transfer_destination("1.21.1", true);
    machine
        .apply(&set_replica_state_op(
            0,
            PEER_ID,
            ReplicaState::Partial,
            Some(ReplicaState::Active),
        ))
        .expect("the destination is another active replica");
    let state = machine.state().clone();

    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Abort {
        transfer: transfer.key(),
        reason: "driver failed".into(),
    }));

    assert!(matches!(outcome, Err(StorageError::BadRequest { .. })));
    assert_eq!(machine.state(), &state);
}

/// A later transfer between the same peers must not be registered next to the old one.
/// Peers would then disagree on which of the two a transfer key refers to.
#[test]
fn start_after_activating_transfer_destination_registers_one_transfer() {
    let (mut machine, ..) = activate_transfer_destination("1.21.1", true);
    let next = shard_transfer(PEER_ID, OTHER_PEER_ID, false, ShardTransferMethod::Snapshot);
    machine
        .apply(&transfer_op(ShardTransferOperations::Start(next.clone())))
        .expect("the old transfer should not block a new one");

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(collection.transfers.iter().collect::<Vec<_>>(), [&next]);
}

#[test]
fn activating_transfer_destination_is_replay_safe() {
    for sync in [true, false] {
        let mut setup = state_machine(transfer_state_at("1.21.1"));
        setup
            .apply(&transfer_op(ShardTransferOperations::Start(
                shard_transfer(
                    PEER_ID,
                    OTHER_PEER_ID,
                    sync,
                    ShardTransferMethod::StreamRecords,
                ),
            )))
            .expect("transfer start should be accepted");
        let state = setup.state().clone();

        let operation = set_replica_state_op(
            0,
            OTHER_PEER_ID,
            ReplicaState::Active,
            Some(ReplicaState::Partial),
        );
        let mut uncrashed = state_machine(state.clone());
        let Plan { actions, .. } = uncrashed.apply(&operation).expect("activation accepted");
        let goal = uncrashed.state();

        for crash_after in 0..actions.len() {
            let mut crashed = state.clone();
            for action in &actions[..crash_after] {
                crashed.apply_action(action);
            }

            let mut replay = state_machine(crashed);
            replay
                .apply(&operation)
                .expect("replay of a partial activation should be accepted");
            assert_eq!(
                replay.state(),
                goal,
                "sync: {sync}, replay after {crash_after} of {} actions",
                actions.len(),
            );
        }
    }
}
