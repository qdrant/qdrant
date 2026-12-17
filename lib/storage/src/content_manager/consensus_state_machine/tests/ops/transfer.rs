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

        // On peers before 1.20.5, a shard snapshot recovery activates the destination, and the
        // transfer stays registered. Since 1.20.5 it aborts the transfer instead.
        let mut setup = state_machine(transfer_state_at("1.20.4"));
        setup.apply(&operation).expect("start");
        setup
            .apply(&set_replica_state_op(
                0,
                OTHER_PEER_ID,
                ReplicaState::Active,
                None,
            ))
            .expect("activate destination");
        let mut state = setup.state().clone();
        // Then the peers upgrade
        add_peer(&mut state, PEER_ID, Some(version));
        add_peer(&mut state, OTHER_PEER_ID, Some(version));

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

/// A transfer from 42 to 43 is registered with 43 `Partial`, with both peers at the given version
fn registered_transfer_state(version: &str, sync: bool) -> ClusterState {
    let mut state = transfer_state();
    add_peer(&mut state, PEER_ID, Some(version));
    add_peer(&mut state, OTHER_PEER_ID, Some(version));

    let mut machine = state_machine(state);
    machine
        .apply(&transfer_op(ShardTransferOperations::Start(
            shard_transfer(
                PEER_ID,
                OTHER_PEER_ID,
                sync,
                ShardTransferMethod::StreamRecords,
            ),
        )))
        .expect("start");

    machine.state().clone()
}

/// Setting a transfer's destination `Active`, as shard snapshot recovery does, aborts the
/// transfer but keeps the replica, so the shard keeps a source of truth if the source goes away.
#[test]
fn set_replica_state_active_aborts_transfer_into_replica() {
    for sync in [true, false] {
        let mut machine = state_machine(registered_transfer_state("1.20.5", sync));
        let outcome = machine.apply(&set_replica_state_op(
            0,
            OTHER_PEER_ID,
            ReplicaState::Active,
            None,
        ));

        let Ok(Plan { actions, .. }) = outcome else {
            panic!("activating the destination should be accepted, got {outcome:?}");
        };
        assert!(
            matches!(
                actions.as_slice(),
                [
                    Action::StopTransferDriver { .. },
                    Action::RevertProxyShard { shard_id: 0, .. },
                    Action::UnregisterTransfer { .. },
                    Action::SetReplicaState {
                        peer_id: OTHER_PEER_ID,
                        state: ReplicaState::Active,
                        ..
                    },
                ]
            ),
            "sync={sync}, got {actions:?}",
        );

        let collection = machine.state().collection(COLLECTION).expect("collection");
        assert!(collection.transfers.is_empty());
        assert_eq!(
            collection.shards[&0].replicas,
            HashMap::from([
                (PEER_ID, ReplicaState::Active),
                (OTHER_PEER_ID, ReplicaState::Active),
            ]),
        );
    }
}

/// While a peer runs an older version, the transfer stays registered, as older peers keep it
#[test]
fn set_replica_state_active_keeps_transfer_on_older_peers() {
    let mut machine = state_machine(registered_transfer_state("1.20.4", true));
    let outcome = machine.apply(&set_replica_state_op(
        0,
        OTHER_PEER_ID,
        ReplicaState::Active,
        None,
    ));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("activating the destination should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [Action::SetReplicaState {
            state: ReplicaState::Active,
            ..
        }]
    ));
    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(collection.transfers.len(), 1);
}

/// Finishing the migration of points into a replica leaves a resharding transfer into it
/// registered: aborting it would abort the resharding and drop the new shard
#[test]
fn set_replica_state_active_keeps_resharding_transfer_into_replica() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut state = transfer_state();
    add_peer(&mut state, PEER_ID, Some("1.20.5"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.20.5"));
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
    collection.transfers.insert(ShardTransfer {
        shard_id: 0,
        to_shard_id: Some(1),
        from: PEER_ID,
        to: OTHER_PEER_ID,
        sync: true,
        method: Some(ShardTransferMethod::ReshardingStreamRecords),
        filter: None,
    });

    let mut machine = state_machine(state);
    let outcome = machine.apply(&set_replica_state_op(
        1,
        OTHER_PEER_ID,
        ReplicaState::Active,
        Some(ReplicaState::Resharding),
    ));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("finishing the migration should be accepted, got {outcome:?}");
    };
    assert!(matches!(
        actions.as_slice(),
        [Action::SetReplicaState {
            state: ReplicaState::Active,
            ..
        }]
    ));
    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(collection.resharding.is_some());
    assert_eq!(collection.transfers.len(), 1);
    assert_eq!(
        collection.shards[&1].replicas.get(&OTHER_PEER_ID),
        Some(&ReplicaState::Active),
    );
}
