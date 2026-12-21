//! Resharding operations

use std::collections::{HashMap, HashSet};

use collection::config::ShardingMethod;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::{ReshardState, ReshardingStage};
use segment::types::*;

use super::*;
use crate::content_manager::collection_meta_ops::*;
use crate::content_manager::consensus_ops::ConsensusOperations;
use crate::content_manager::consensus_state_machine::*;
use crate::content_manager::errors::StorageError;

#[test]
fn resharding_start_up() {
    let state = auto_resharding_state(1);
    let key = resharding_key(ReshardingDirection::Up, 1);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key.clone())));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("starting scale-up resharding should be accepted, got {outcome:?}");
    };

    assert!(matches!(
        actions.as_slice(),
        [
            Action::CreateAndRegisterShards { .. },
            Action::SetReshardingState { .. },
            Action::SetShardNumber { .. },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.resharding.as_ref().map(ReshardState::key),
        Some(key)
    );
    assert_eq!(collection.config.params.shard_number.get(), 2);
    assert_eq!(
        collection.shards[&1].replicas,
        HashMap::from([(PEER_ID, ReplicaState::Resharding)]),
    );
}

#[test]
fn resharding_start_up_replay() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut machine = state_machine(auto_resharding_state(1));
    machine
        .apply(&resharding_op(ReshardingOperation::Start(key.clone())))
        .unwrap();

    let goal = machine.state().clone();
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("replaying resharding start should be accepted, got {outcome:?}");
    };

    assert!(actions.is_empty());
    assert_eq!(machine.state(), &goal);
}

#[test]
fn resharding_start_up_partial_replay() {
    let state = auto_resharding_state(2);
    let operation = resharding_op(ReshardingOperation::Start(resharding_key(
        ReshardingDirection::Up,
        2,
    )));

    let mut machine = state_machine(state.clone());
    let Ok(Plan { actions, .. }) = machine.apply(&operation) else {
        panic!("starting scale-up resharding should be accepted");
    };
    let goal = machine.state().clone();

    // Replay after creating the target shard must not count it as the last shard
    for cut in 0..=actions.len() {
        let mut partial = state.clone();
        for action in &actions[..cut] {
            partial.apply_action(action);
        }

        let mut replay = state_machine(partial);
        let outcome = replay.apply(&operation);

        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(replay.state(), &goal);
    }
}

#[test]
fn resharding_start_up_reject_target() {
    // Existing shards, including the last one, and a gap after the last shard
    for shard_id in [0, 1, 3] {
        resharding_start_rejects_without_change(
            auto_resharding_state(2),
            resharding_key(ReshardingDirection::Up, shard_id),
        );
    }

    // Shard 0 of a single-shard collection would derive zero shards on abort
    resharding_start_rejects_without_change(
        auto_resharding_state(1),
        resharding_key(ReshardingDirection::Up, 0),
    );

    // Shard `u32::MAX` would derive a shard count that doesn't fit into `u32` on start
    let mut state = auto_resharding_state(1);
    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    let last_shard = collection.shards[&0].clone();
    collection.shards.insert(u32::MAX - 1, last_shard);

    resharding_start_rejects_without_change(
        state,
        resharding_key(ReshardingDirection::Up, u32::MAX),
    );
}

#[test]
fn resharding_start_down_reject_target() {
    // Shards other than the last one
    for shard_id in [0, 1] {
        resharding_start_rejects_without_change(
            auto_resharding_state(3),
            resharding_key(ReshardingDirection::Down, shard_id),
        );
    }
}

#[test]
fn resharding_start_up_custom_reject_target() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[1]);
    add_shard_key(&mut state, "south".into(), &[2]);

    // A shard of this key, a shard of another key, and a gap after the last shard
    for shard_id in [1, 2, 4] {
        let mut key = resharding_key(ReshardingDirection::Up, shard_id);
        key.shard_key = Some(shard_key.clone());

        resharding_start_rejects_without_change(state.clone(), key);
    }
}

#[test]
fn resharding_start_down_custom_reject_target() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[1, 2]);
    add_shard_key(&mut state, "south".into(), &[3]);

    // Shard of another key
    let mut key = resharding_key(ReshardingDirection::Down, 3);
    key.shard_key = Some(shard_key);

    resharding_start_rejects_without_change(state, key);
}

#[test]
fn resharding_start_down_custom() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[1, 2]);
    add_shard_key(&mut state, "south".into(), &[3]);

    // Not the last shard of the key, but still one of its shards
    let mut key = resharding_key(ReshardingDirection::Down, 1);
    key.shard_key = Some(shard_key);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key)));

    assert!(outcome.is_ok(), "{outcome:?}");
}

fn resharding_start_rejects_without_change(state: ClusterState, key: ReshardKey) {
    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key.clone())));

    assert!(
        matches!(outcome, Err(StorageError::BadRequest { .. })),
        "starting resharding with {key:?} should be rejected, got {outcome:?}",
    );
    assert_eq!(machine.state(), &state);
}

#[test]
fn resharding_start_up_reject_missing_shard_key() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[1]);
    add_shard_key(&mut state, "south".into(), &[2]);

    let mut key = resharding_key(ReshardingDirection::Up, 3);
    key.shard_key = Some(shard_key.clone());

    let mut machine = state_machine(state);
    let outcome = machine.apply(&drop_shard_key_op(shard_key));
    assert!(outcome.is_ok());
    let state = machine.state().clone();

    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key)));

    assert!(matches!(
        outcome,
        Err(StorageError::BadRequest { ref description })
            if description == "\"north\" hashring does not exist"
    ));
    assert_eq!(machine.state(), &state);
}

#[test]
fn resharding_start_up_custom_shard_key_replay() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[1]);

    let mut key = resharding_key(ReshardingDirection::Up, 2);
    key.shard_key = Some(shard_key);
    let operation = resharding_op(ReshardingOperation::Start(key));

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&operation);
    let Ok(Plan { actions, .. }) = outcome else {
        panic!("starting custom scale-up resharding should be accepted, got {outcome:?}");
    };
    let goal = machine.state().clone();

    assert!(matches!(
        actions.as_slice(),
        [
            Action::CreateAndRegisterShards { .. },
            Action::SetReshardingState { .. },
        ]
    ));

    for cut in 0..=actions.len() {
        let mut partial = state.clone();
        for action in &actions[..cut] {
            partial.apply_action(action);
        }

        let mut replay = state_machine(partial);
        let outcome = replay.apply(&operation);

        assert!(outcome.is_ok(), "{outcome:?}");
        assert_eq!(replay.state(), &goal);
    }
}

#[test]
fn resharding_start_down_reject_last_shard() {
    let state = auto_resharding_state(1);
    let key = resharding_key(ReshardingDirection::Down, 0);

    let mut machine = state_machine(state.clone());
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Start(key)));

    assert!(matches!(outcome, Err(StorageError::BadRequest { .. })));
    assert_eq!(machine.state(), &state);
}

#[test]
fn resharding_commit_stages() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut machine = state_machine(auto_resharding_state(1));
    machine
        .apply(&resharding_op(ReshardingOperation::Start(key.clone())))
        .unwrap();

    let outcome = machine.apply(&resharding_op(ReshardingOperation::CommitRead(key.clone())));
    let Ok(Plan { actions, .. }) = outcome else {
        panic!("committing the read hash ring should be accepted, got {outcome:?}");
    };

    assert!(matches!(
        actions.as_slice(),
        [
            Action::SetReshardingStage {
                stage: ReshardingStage::ReadHashRingCommitted,
                ..
            },
            Action::InvalidateCleanLocalShards { .. },
        ]
    ));

    let outcome = machine.apply(&resharding_op(ReshardingOperation::CommitWrite(
        key.clone(),
    )));
    let Ok(Plan { actions, .. }) = outcome else {
        panic!("committing the write hash ring should be accepted, got {outcome:?}");
    };

    assert!(matches!(
        actions.as_slice(),
        [Action::SetReshardingStage {
            stage: ReshardingStage::WriteHashRingCommitted,
            ..
        }]
    ));

    assert_eq!(
        machine
            .state()
            .collection(COLLECTION)
            .and_then(|collection| collection.resharding.as_ref())
            .map(|resharding| resharding.stage),
        Some(ReshardingStage::WriteHashRingCommitted),
    );
}

#[test]
fn resharding_finish_down() {
    let key = resharding_key(ReshardingDirection::Down, 1);
    let mut state = auto_resharding_state(2);
    let mut resharding = ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    );
    resharding.stage = ReshardingStage::WriteHashRingCommitted;
    state
        .collections
        .get_mut(COLLECTION)
        .expect("collection")
        .resharding = Some(resharding);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Finish(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("finishing scale-down resharding should be accepted, got {outcome:?}");
    };

    assert!(matches!(
        actions.as_slice(),
        [
            Action::SetShardNumber { .. },
            Action::DropShard { shard_id: 1, .. },
            Action::SetReshardingState { state: None, .. },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(collection.config.params.shard_number.get(), 1);
    assert!(!collection.shards.contains_key(&1));
    assert!(collection.resharding.is_none());
}

/// Scale-up into shard 1 up to the write hash ring commit. The replica of the new shard is still
/// `Resharding`.
fn resharding_up_write_committed() -> (ConsensusStateMachine, ReshardKey) {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut state = auto_resharding_state(1);
    add_peer(&mut state, PEER_ID, None);

    let mut machine = state_machine(state);
    for operation in [
        ReshardingOperation::Start(key.clone()),
        ReshardingOperation::CommitRead(key.clone()),
        ReshardingOperation::CommitWrite(key.clone()),
    ] {
        machine
            .apply(&resharding_op(operation))
            .expect("resharding step");
    }

    (machine, key)
}

#[test]
fn resharding_finish_up_rejects_inactive_shard() {
    let (mut machine, key) = resharding_up_write_committed();
    let state = machine.state().clone();

    let outcome = machine.apply(&resharding_op(ReshardingOperation::Finish(key.clone())));

    assert!(
        matches!(outcome, Err(StorageError::BadRequest { .. })),
        "got {outcome:?}",
    );
    assert_eq!(machine.state(), &state);

    // Finish migrating points, which activates the new replica
    machine
        .apply(&set_replica_state_op(
            1,
            PEER_ID,
            ReplicaState::Active,
            Some(ReplicaState::Resharding),
        ))
        .expect("activate new replica");

    let outcome = machine.apply(&resharding_op(ReshardingOperation::Finish(key)));
    assert!(outcome.is_ok(), "got {outcome:?}");
}

#[test]
fn resharding_finish_down_aborts_transfers() {
    let key = resharding_key(ReshardingDirection::Down, 1);
    let mut state = auto_resharding_state(2);
    add_peer(&mut state, PEER_ID, Some("1.20.5"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.20.5"));
    let transfer = add_replication(&mut state, 1);

    let mut resharding = ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    );
    resharding.stage = ReshardingStage::WriteHashRingCommitted;
    state
        .collections
        .get_mut(COLLECTION)
        .expect("collection")
        .resharding = Some(resharding);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Finish(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("finishing scale-down resharding should be accepted, got {outcome:?}");
    };

    let drop = vec![
        Action::SetShardNumber {
            collection: COLLECTION.into(),
            shard_number: NonZeroU32::new(1).unwrap(),
        },
        Action::DropShard {
            collection: COLLECTION.into(),
            shard_id: 1,
        },
    ];
    let clear = vec![Action::SetReshardingState {
        collection: COLLECTION.into(),
        state: None,
    }];
    assert_eq!(
        actions,
        [drop, abort_dropped_transfer_actions(&transfer), clear].concat(),
    );

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(collection.transfers.is_empty());
}

#[test]
fn resharding_abort_up() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut machine = state_machine(auto_resharding_state(1));
    machine
        .apply(&resharding_op(ReshardingOperation::Start(key.clone())))
        .unwrap();

    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting scale-up resharding should be accepted, got {outcome:?}");
    };

    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [actions @ .., Action::TestPauseReshardingAbort] = actions else {
        panic!("abort hooks must follow the state clear, got {actions:?}");
    };

    assert!(matches!(
        actions,
        [
            Action::InvalidateCleanLocalShards { .. },
            Action::RevertHashRing { .. },
            Action::SetShardNumber { .. },
            Action::DropShard { shard_id: 1, .. },
            Action::SetReshardingState { state: None, .. },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(collection.config.params.shard_number.get(), 1);
    assert!(!collection.shards.contains_key(&1));
    assert!(collection.resharding.is_none());
}

#[test]
fn resharding_abort_up_aborts_transfers() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut state = auto_resharding_state(1);
    add_peer(&mut state, PEER_ID, Some("1.20.5"));
    add_peer(&mut state, OTHER_PEER_ID, Some("1.20.5"));

    let mut machine = state_machine(state);
    machine
        .apply(&resharding_op(ReshardingOperation::Start(key.clone())))
        .unwrap();

    // The new shard is replicated when the scale-up is aborted
    let mut state = machine.state().clone();
    let transfer = add_replication(&mut state, 1);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key.clone())));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting scale-up resharding should be accepted, got {outcome:?}");
    };

    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [actions @ .., Action::TestPauseReshardingAbort] = actions else {
        panic!("abort hooks must follow the state clear, got {actions:?}");
    };

    let drop = vec![
        Action::InvalidateCleanLocalShards {
            collection: COLLECTION.into(),
            shard_ids: vec![1],
        },
        Action::RevertHashRing {
            collection: COLLECTION.into(),
            key,
        },
        Action::SetShardNumber {
            collection: COLLECTION.into(),
            shard_number: NonZeroU32::new(1).unwrap(),
        },
        Action::DropShard {
            collection: COLLECTION.into(),
            shard_id: 1,
        },
    ];
    let clear = vec![Action::SetReshardingState {
        collection: COLLECTION.into(),
        state: None,
    }];
    assert_eq!(
        actions,
        [drop, abort_dropped_transfer_actions(&transfer), clear].concat(),
    );

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert!(collection.transfers.is_empty());
}

#[test]
fn resharding_abort_up_removes_custom_mapping() {
    let shard_key = ShardKey::from("north");
    let mut state = custom_sharding_state();
    add_shard_key(&mut state, shard_key.clone(), &[0, 1]);
    set_resharding(&mut state, shard_key.clone(), 1);
    let key = state
        .collection(COLLECTION)
        .and_then(|collection| collection.resharding.as_ref())
        .map(ReshardState::key)
        .expect("resharding");

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting custom scale-up should be accepted, got {outcome:?}");
    };
    assert!(actions.iter().any(|action| matches!(
        action,
        Action::RemoveShardFromKeyMapping { shard_id: 1, .. }
    )));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards_key_mapping[&shard_key],
        HashSet::from([0]),
    );
    assert!(!collection.shards.contains_key(&1));
}

#[test]
fn resharding_abort_down_reverts_replicas() {
    let key = resharding_key(ReshardingDirection::Down, 1);
    let mut state = auto_resharding_state(2);

    let resharding = ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    );

    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.resharding = Some(resharding);
    collection
        .shards
        .get_mut(&0)
        .expect("shard")
        .replicas
        .insert(OTHER_PEER_ID, ReplicaState::ReshardingScaleDown);

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting scale-down resharding should be accepted, got {outcome:?}");
    };

    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [
        actions @ ..,
        Action::TestCrashAfterScaleDownStateClear,
        Action::TestPauseReshardingAbort,
    ] = actions
    else {
        panic!("abort hooks must follow the state clear, got {actions:?}");
    };

    assert!(matches!(
        actions,
        [
            Action::InvalidateCleanLocalShards { .. },
            Action::SetReplicaState {
                shard_id: 0,
                peer_id: OTHER_PEER_ID,
                state: ReplicaState::Active,
                ..
            },
            Action::MarkScaleDownReceivers { .. },
            Action::RevertHashRing { .. },
            Action::SetReshardingState { state: None, .. },
        ]
    ));
}

#[test]
fn resharding_abort_down_without_key_matches_unmapped_shards() {
    let key = resharding_key(ReshardingDirection::Down, 1);
    let mut state = auto_resharding_state(3);

    let resharding = ReshardState::new(
        key.uuid,
        key.direction,
        key.peer_id,
        key.shard_id,
        key.shard_key.clone(),
    );

    let collection = state.collections.get_mut(COLLECTION).expect("collection");
    collection.config.params.sharding_method = Some(ShardingMethod::Custom);
    collection
        .shards_key_mapping
        .entry(ShardKey::from("north"))
        .or_default()
        .insert(0);
    collection.resharding = Some(resharding);

    for shard_id in [0, 2] {
        collection
            .shards
            .get_mut(&shard_id)
            .expect("shard")
            .replicas
            .insert(OTHER_PEER_ID, ReplicaState::ReshardingScaleDown);
    }

    let mut machine = state_machine(state);
    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key)));

    let Ok(Plan { actions, .. }) = outcome else {
        panic!("aborting scale-down resharding should be accepted, got {outcome:?}");
    };

    let Action::InvalidateCleanLocalShards { shard_ids, .. } = &actions[0] else {
        panic!("abort should invalidate shard cleanup, got {actions:?}");
    };
    assert_eq!(shard_ids, &[1, 2]);

    let actions = actions.as_slice();

    #[cfg(feature = "staging")]
    let [
        actions @ ..,
        Action::TestCrashAfterScaleDownStateClear,
        Action::TestPauseReshardingAbort,
    ] = actions
    else {
        panic!("abort hooks must follow the state clear, got {actions:?}");
    };

    assert!(matches!(
        actions,
        [
            Action::InvalidateCleanLocalShards { .. },
            Action::SetReplicaState {
                shard_id: 2,
                peer_id: OTHER_PEER_ID,
                state: ReplicaState::Active,
                ..
            },
            Action::MarkScaleDownReceivers { .. },
            Action::RevertHashRing { .. },
            Action::SetReshardingState { state: None, .. },
        ]
    ));

    let collection = machine.state().collection(COLLECTION).expect("collection");
    assert_eq!(
        collection.shards[&0].replicas[&OTHER_PEER_ID],
        ReplicaState::ReshardingScaleDown,
    );
    assert_eq!(
        collection.shards[&2].replicas[&OTHER_PEER_ID],
        ReplicaState::Active,
    );
}

#[test]
fn resharding_abort_reject_after_read_commit() {
    let key = resharding_key(ReshardingDirection::Up, 1);
    let mut machine = state_machine(auto_resharding_state(1));
    machine
        .apply(&resharding_op(ReshardingOperation::Start(key.clone())))
        .unwrap();
    machine
        .apply(&resharding_op(ReshardingOperation::CommitRead(key.clone())))
        .unwrap();
    let state = machine.state().clone();

    let outcome = machine.apply(&resharding_op(ReshardingOperation::Abort(key)));

    assert!(matches!(outcome, Err(StorageError::BadRequest { .. })));
    assert_eq!(machine.state(), &state);
}

fn resharding_op(operation: ReshardingOperation) -> ConsensusOperations {
    let operation = CollectionMetaOperations::Resharding(COLLECTION.into(), operation);

    collection_meta_op(operation)
}
