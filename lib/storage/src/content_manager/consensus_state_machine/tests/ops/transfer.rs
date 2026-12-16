//! Shard transfer operations

use std::collections::HashMap;
use std::num::NonZeroU32;

use collection::collection_state::ShardInfo;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::config_diff::OptimizersConfigDiff;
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

fn shard_transfer_with_destination(
    shard_id: ShardId,
    to_shard_id: Option<ShardId>,
    from: PeerId,
    to: PeerId,
    sync: bool,
    method: ShardTransferMethod,
) -> ShardTransfer {
    ShardTransfer {
        shard_id,
        to_shard_id,
        from,
        to,
        sync,
        method: Some(method),
        filter: None,
    }
}

fn start_transfer_op(transfer: &ShardTransfer) -> ConsensusOperations {
    transfer_op(ShardTransferOperations::Start(transfer.clone()))
}

fn resharding_operation_op(operation: ReshardingOperation) -> ConsensusOperations {
    collection_meta_op(CollectionMetaOperations::Resharding(
        COLLECTION.into(),
        operation,
    ))
}

fn create_shard_key_op(shard_key: &str, placement: Vec<Vec<PeerId>>) -> ConsensusOperations {
    collection_meta_op(CollectionMetaOperations::CreateShardKey(CreateShardKey {
        collection_name: COLLECTION.into(),
        shard_key: ShardKey::from(shard_key),
        placement,
        initial_state: Some(ReplicaState::Active),
    }))
}

/// Registered transfers whose source or destination shard does not exist.
fn transfers_of_missing_shards(machine: &ConsensusStateMachine) -> Vec<String> {
    let collection = machine.state().collection(COLLECTION).expect("collection");
    let mut transfers: Vec<String> = collection
        .transfers
        .iter()
        .filter(|transfer| {
            !collection.shards.contains_key(&transfer.shard_id)
                || transfer
                    .to_shard_id
                    .is_some_and(|shard_id| !collection.shards.contains_key(&shard_id))
        })
        .map(|transfer| {
            format!(
                "{}@{} -> {}@{}",
                transfer.shard_id,
                transfer.from,
                transfer.to_shard_id.unwrap_or(transfer.shard_id),
                transfer.to,
            )
        })
        .collect();
    transfers.sort();
    transfers
}

fn shard_replicas(machine: &ConsensusStateMachine) -> Vec<String> {
    let collection = machine.state().collection(COLLECTION).expect("collection");
    let mut shards: Vec<String> = collection
        .shards
        .iter()
        .map(|(shard_id, shard)| {
            let mut replicas: Vec<String> = shard
                .replicas
                .iter()
                .map(|(peer_id, state)| format!("{peer_id}:{state:?}"))
                .collect();
            replicas.sort();
            format!("{shard_id}[{}]", replicas.join(","))
        })
        .collect();
    shards.sort();
    shards
}

fn custom_sharding_transfer_state() -> ClusterState {
    let mut state = custom_sharding_state();
    add_peer(&mut state, PEER_ID, Some("1.18.0"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.18.0"));
    state
}

#[test]
fn dropping_shard_key_leaves_no_transfer_of_its_shards() {
    // (a) A replication of a shard in the dropped key
    let mut state = custom_sharding_transfer_state();
    add_shard_key(&mut state, ShardKey::from("north"), &[1]);
    let mut machine = state_machine(state);
    let replication = shard_transfer_with_destination(
        1,
        None,
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    let start = machine.apply(&start_transfer_op(&replication));
    let drop = machine.apply(&drop_shard_key_op(ShardKey::from("north")));
    let left_a = transfers_of_missing_shards(&machine);

    // (b) A filtered transfer into a shard in the dropped key
    let mut state = custom_sharding_transfer_state();
    add_shard_key(&mut state, ShardKey::from("shared"), &[1]);
    add_shard_key(&mut state, ShardKey::from("tenant"), &[2]);
    let mut machine = state_machine(state);
    let mut points = shard_transfer_with_destination(
        1,
        Some(2),
        PEER_ID,
        PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    points.filter = Some(Filter::default());
    let start_b = machine.apply(&start_transfer_op(&points));
    let drop_b = machine.apply(&drop_shard_key_op(ShardKey::from("tenant")));
    let left_b = transfers_of_missing_shards(&machine);

    assert!(start.is_ok(), "{start:?}");
    assert!(drop.is_ok(), "{drop:?}");
    assert!(start_b.is_ok(), "{start_b:?}");
    assert!(drop_b.is_ok(), "{drop_b:?}");
    assert!(
        left_a.is_empty() && left_b.is_empty(),
        "a registered transfer names a dropped shard: {left_a:?}, {left_b:?}",
    );
}

#[test]
fn aborting_transfer_of_dropped_shard_leaves_new_shard_alone() {
    let mut state = custom_sharding_transfer_state();
    add_shard_key(&mut state, ShardKey::from("north"), &[1]);
    let mut machine = state_machine(state);
    let replication = shard_transfer_with_destination(
        1,
        None,
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    machine
        .apply(&start_transfer_op(&replication))
        .expect("start");
    machine
        .apply(&drop_shard_key_op(ShardKey::from("north")))
        .expect("drop");

    let create = machine.apply(&create_shard_key_op("south", vec![vec![OTHER_PEER_ID]]));
    let abort = machine.apply(&transfer_op(ShardTransferOperations::Abort {
        transfer: replication.key(),
        reason: "transfer failed".into(),
    }));
    let collection = machine.state().collection(COLLECTION).expect("collection");

    assert!(create.is_ok(), "{create:?}");
    assert!(
        collection
            .shards
            .values()
            .all(|shard| shard.replicas.values().any(|state| state.is_active())),
        "the abort of a transfer of the dropped shard left the new shard with no Active replica: {} (abort: {abort:?})",
        shard_replicas(&machine).join(", "),
    );
}

#[test]
fn finishing_scale_down_leaves_no_transfer_of_its_shard() {
    // (a) An ordinary replication of the shard the scale-down drops
    let mut state = auto_resharding_state(2);
    add_peer(&mut state, PEER_ID, Some("1.18.0"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.18.0"));
    let mut machine = state_machine(state.clone());
    let key = resharding_key(ReshardingDirection::Down, 1);
    let replication = shard_transfer_with_destination(
        1,
        None,
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    machine
        .apply(&start_transfer_op(&replication))
        .expect("replication start");
    for operation in [
        ReshardingOperation::Start(key.clone()),
        ReshardingOperation::CommitRead(key.clone()),
        ReshardingOperation::CommitWrite(key.clone()),
        ReshardingOperation::Finish(key.clone()),
    ] {
        machine
            .apply(&resharding_operation_op(operation))
            .expect("resharding step");
    }
    let left_a = transfers_of_missing_shards(&machine);

    // (b) A resharding transfer still registered when the scale-down finishes
    let mut machine = state_machine(state.clone());
    let migration = shard_transfer_with_destination(
        1,
        Some(0),
        PEER_ID,
        PEER_ID,
        true,
        ShardTransferMethod::ReshardingStreamRecords,
    );
    machine
        .apply(&resharding_operation_op(ReshardingOperation::Start(
            key.clone(),
        )))
        .expect("resharding start");
    machine
        .apply(&start_transfer_op(&migration))
        .expect("resharding transfer start");
    for operation in [
        ReshardingOperation::CommitRead(key.clone()),
        ReshardingOperation::CommitWrite(key.clone()),
        ReshardingOperation::Finish(key),
    ] {
        machine
            .apply(&resharding_operation_op(operation))
            .expect("resharding step");
    }
    let left_b = transfers_of_missing_shards(&machine);
    let finish = machine.apply(&transfer_op(ShardTransferOperations::Finish(migration)));
    let collection = machine.state().collection(COLLECTION).expect("collection");

    assert!(
        left_a.is_empty() && left_b.is_empty(),
        "a registered transfer names the shard the scale-down dropped: {left_a:?}, {left_b:?}",
    );
    assert!(
        collection.shards[&0]
            .replicas
            .values()
            .any(|state| state.is_active()),
        "no Active replica left on shard 0: {} (finish: {finish:?})",
        shard_replicas(&machine).join(", "),
    );
}

#[test]
fn aborting_scale_up_leaves_no_transfer_of_its_shard() {
    let mut state = auto_resharding_state(2);
    add_peer(&mut state, PEER_ID, Some("1.18.0"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.18.0"));
    let mut machine = state_machine(state);
    let key = resharding_key(ReshardingDirection::Up, 2);
    machine
        .apply(&resharding_operation_op(ReshardingOperation::Start(
            key.clone(),
        )))
        .expect("scale-up start");
    machine
        .apply(&set_replica_state_op(
            2,
            PEER_ID,
            ReplicaState::Active,
            Some(ReplicaState::Resharding),
        ))
        .expect("new replica set Active");
    let replication = shard_transfer_with_destination(
        2,
        None,
        PEER_ID,
        OTHER_PEER_ID,
        true,
        ShardTransferMethod::StreamRecords,
    );
    let start = machine.apply(&start_transfer_op(&replication));
    let abort = machine.apply(&resharding_operation_op(ReshardingOperation::Abort(key)));
    let left = transfers_of_missing_shards(&machine);

    assert!(start.is_ok(), "{start:?}");
    assert!(abort.is_ok(), "{abort:?}");
    assert!(
        left.is_empty(),
        "a registered transfer names the shard the aborted scale-up dropped: {left:?}",
    );
}

#[test]
fn finishing_resharding_transfer_after_resharding_does_not_kill_destination() {
    let mut state = auto_resharding_state(1);
    add_peer(&mut state, OTHER_PEER_ID, Some("1.18.0"));
    let leftover = shard_transfer_with_destination(
        1,
        Some(0),
        OTHER_PEER_ID,
        PEER_ID,
        true,
        ShardTransferMethod::ReshardingStreamRecords,
    );
    state
        .collections
        .get_mut(COLLECTION)
        .expect("collection")
        .transfers
        .insert(leftover.clone());

    let mut machine = state_machine(state);
    let outcome = machine.apply(&transfer_op(ShardTransferOperations::Finish(leftover)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("finishing a leftover resharding transfer should be accepted, got {outcome:?}");
    };
    assert!(
        !actions.iter().any(|action| matches!(
            action,
            Action::SetReplicaState {
                state: ReplicaState::Dead,
                ..
            }
        )),
        "finishing a resharding transfer after its resharding ended must not mark the destination Dead: {actions:?}",
    );

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&0].replicas.get(&PEER_ID),
        Some(&ReplicaState::Active),
    );
    assert!(collection.transfers.is_empty());
}
