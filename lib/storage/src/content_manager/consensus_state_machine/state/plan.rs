use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;

use collection::collection::{ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION, vector_name_schema};
use collection::collection_state::ShardInfo;
use collection::config::ShardingMethod;
use collection::operations::cluster_ops::ReshardingDirection;
use collection::operations::config_diff::DiffConfig as _;
use collection::operations::types::PeerMetadata;
use collection::shards::replica_set::replica_set_state::ReplicaState;
use collection::shards::resharding::{ReshardKey, ReshardState, ReshardingStage};
use collection::shards::shard::{PeerId, ShardId};
use collection::shards::transfer::helpers::{
    check_resharding_destination, check_transfer_conflicts,
};
use collection::shards::transfer::{
    ShardTransfer, ShardTransferKey, ShardTransferMethod, ShardTransferRestart,
};
use segment::types::ShardKey;
use semver::Version;

use super::*;
use crate::content_manager::collection_meta_ops::*;
use crate::content_manager::consensus_state_machine::{
    Action, CollectionConfigDiff, LocalShardInitMode, NodeContext, TransferOutcome,
    apply_collection_config_diffs,
};
use crate::content_manager::toc::apply_alias_actions;
use crate::shared_indexing::SharedIndexingConfig;

type Actions = Vec<Action>;

#[derive(Copy, Clone, Debug, Default)]
struct AbortReshardingScope {
    skip_replica: Option<(ShardId, PeerId)>,
    skip_transfer: Option<ShardTransferKey>,
}

#[derive(Clone, Copy, Debug, Default)]
struct AbortTransferScope {
    skip_replica: Option<(ShardId, PeerId)>,
}

impl ClusterState {
    /// One action: `Collection::new` saves the config as its last step, and a collection whose
    /// config is missing does not load, so creation is atomic already.
    ///
    /// The config is resolved here, from the operation and node-local defaults, because
    /// `TableOfContent::create_collection` resolves it before it writes anything.
    pub fn plan_create_collection(
        &self,
        context: &NodeContext,
        op: &CreateCollectionOperation,
    ) -> StorageResult<Actions> {
        let collection = &op.collection_name;

        if self.has_collection(collection) {
            return Err(StorageError::already_exists(format!(
                "Collection `{collection}` already exists!"
            )));
        }

        if let Some(max_collections) = context.max_collections
            && self.collections.len() >= max_collections
        {
            return Err(StorageError::bad_request(format!(
                "Can't create collection with name {collection}. \
                 Max collections limit reached: {max_collections}",
            )));
        }

        if self.aliases.get(collection).is_some() {
            return Err(StorageError::bad_input(format!(
                "Can't create collection with name {collection}. \
                 Alias with the same name already exists",
            )));
        }

        // `CreateCollectionOperation::new` validates vector names before proposal, but a committed
        // entry does not have to come through it. Segment creation would reject an invalid name
        // when applying the action, a failed action is a service error, and consensus would retry
        // the entry forever. A dense and a sparse vector with the same name would share storage.
        op.create_collection.validate_vector_names()?;

        let distribution = context.shard_distribution(op);
        let config = context.collection_config(&op.create_collection, distribution.len())?;

        // Every replica of a new collection starts `Initializing`, and the peer that has a local
        // one proposes `SetShardReplicaState` once the shard is built
        let shards = distribution
            .into_iter()
            .map(|(shard_id, peers)| {
                let replicas = peers
                    .into_iter()
                    .map(|peer_id| (peer_id, ReplicaState::Initializing))
                    .collect();

                (shard_id, ShardInfo { replicas })
            })
            .collect();

        let state = collection_state::State {
            config,
            shards,
            resharding: None,
            transfers: Default::default(),
            // Shard keys are set up after the collection is created
            shards_key_mapping: Default::default(),
            payload_index_schema: Default::default(),
        };

        Ok(vec![Action::CreateCollection {
            collection: collection.clone(),
            state: Box::new(state),
        }])
    }

    pub fn plan_delete_collection(&self, op: &DeleteCollectionOperation) -> Actions {
        let DeleteCollectionOperation(collection) = op;

        // Collection name is *not* resolved through aliases, `DeleteCollection` must name existing
        // collection directly
        let remove: BTreeSet<_> = self.aliases.collection_aliases(collection).collect();

        // Remove aliases first, then collection itself.
        // Either order is fine, this one simply follows the order `ToC::delete_collection` uses.
        let mut actions = Actions::new();

        // Collection without aliases does not produce an empty `UpdateAliases` action
        // (similar to `plan_change_aliases`)
        if !remove.is_empty() {
            actions.push(Action::UpdateAliases {
                set: Default::default(),
                remove,
            });
        }

        // Produce `DropCollection` action, even if collection does not exist:
        // it removes leftover aliases and storage directory
        actions.push(Action::DropCollection {
            collection: collection.clone(),
        });

        actions
    }

    pub fn plan_update_collection(
        &self,
        context: &NodeContext,
        op: &UpdateCollectionOperation,
    ) -> StorageResult<Actions> {
        let UpdateCollectionOperation {
            collection_name,
            update_collection,
            shard_replica_changes,
        } = op;

        let collection = self.resolve_collection(collection_name)?;

        // Validate operation by updating a copy of the config,
        // so that `plan` and `apply_action` are always in sync.
        //
        // `ToC::update_collection` checks the operation with the same call, against a copy of
        // the config it applies nothing to on rejection.
        let mut config = self
            .collection(&collection)
            .expect("collection exists")
            .config
            .clone();

        // One action per diff `apply_collection_config_diffs` applies.
        //
        // Every diff kind is idempotent, except `Metadata` on a collection that has none.
        //
        // The first apply saves the whole payload as-is, `null`s included, because there is
        // nothing to merge it into. A replay then merges the payload into what the first apply
        // saved, and a merge *drops* every key set to `null`.
        //
        // E.g., take `{"a": 1, "b": null}` on a collection without metadata.
        //
        // The first apply saves it whole, leaving `{"a": 1, "b": null}`.
        // A replay merges it into itself, leaving `{"a": 1}`.
        //
        // `replay_may_diverge` in `tests/replay.rs` exempts it.

        let diffs = apply_collection_config_diffs(&mut config, update_collection)?;
        let split = diffs
            .iter()
            .position(|diff| {
                matches!(
                    diff,
                    CollectionConfigDiff::StrictMode(_) | CollectionConfigDiff::Metadata(_)
                )
            })
            .unwrap_or(diffs.len());
        let config_action = |diff: &CollectionConfigDiff| Action::UpdateCollectionConfig {
            collection: collection.clone(),
            diff: Box::new(diff.clone()),
        };
        let mut planned: Actions = diffs[..split].iter().map(&config_action).collect();

        if let Some(changes) = shard_replica_changes {
            planned.extend(self.plan_replica_changes(context, &collection, changes)?);
        }

        planned.extend(diffs[split..].iter().map(config_action));

        Ok(planned)
    }

    fn plan_replica_changes(
        &self,
        context: &NodeContext,
        collection: &str,
        changes: &[collection::shards::replica_set::Change],
    ) -> StorageResult<Actions> {
        let state = self.collection(collection).expect("collection exists");
        let fixed_cancellation =
            self.all_peers_at_version(&ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION);
        let resume_dropped_shard =
            self.all_peers_at_version(&RESUME_REPLICA_REMOVAL_OF_DROPPED_SHARD_FROM_VERSION);
        let mut validated = Vec::with_capacity(changes.len());

        // Replicas left after earlier removals in the same batch.
        // Validating each removal against the initial replica set would let a batch remove
        // the same replica twice, or remove the last source of truth.
        let mut remaining_replicas = BTreeMap::new();

        let replica_transfers = |shard_id, peer_id| {
            let mut transfers: Vec<_> = state
                .transfers
                .iter()
                .filter(|transfer| {
                    if fixed_cancellation {
                        transfer.is_source_or_target(peer_id, shard_id)
                    } else {
                        transfer.from == peer_id || transfer.to == peer_id
                    }
                })
                .map(ShardTransfer::key)
                .collect();
            transfers.sort_by_key(|&key| transfer_sort_key(key));
            transfers
        };

        for change in changes {
            let &collection::shards::replica_set::Change::Remove(shard_id, peer_id) = change;
            let Some(shard) = state.shards.get(&shard_id) else {
                // Aborting a resharding transfer of this replica aborts a scale-up, which drops
                // this shard. If a crash interrupted that, finish aborting the transfers left.
                let transfers = replica_transfers(shard_id, peer_id);
                if !resume_dropped_shard || transfers.is_empty() {
                    return Err(StorageError::bad_request(format!(
                        "Shard {shard_id} of {collection} not found"
                    )));
                }
                validated.push((shard_id, peer_id, transfers));
                continue;
            };

            let replicas = remaining_replicas
                .entry(shard_id)
                .or_insert_with(|| shard.replicas.clone());

            if !replicas.contains_key(&peer_id) {
                return Err(StorageError::bad_request(format!(
                    "Peer {peer_id} has no replica of shard {shard_id}"
                )));
            }

            if replicas.len() == 1 || is_last_source_of_truth(replicas, peer_id) {
                return Err(StorageError::bad_request(format!(
                    "Shard {shard_id} must have at least one active replica after removing \
                     {peer_id}",
                )));
            }

            replicas.remove(&peer_id);
            validated.push((shard_id, peer_id, replica_transfers(shard_id, peer_id)));
        }

        let mut planned = self.clone();
        let mut actions = Actions::new();

        for (shard_id, peer_id, transfers) in validated {
            for key in transfers {
                let transfer = transfer_by_key(
                    planned.collection(collection).expect("collection exists"),
                    key,
                );

                if transfer.is_none() {
                    continue;
                }

                let abort = planned.plan_abort_transfer_scoped(
                    context,
                    collection.into(),
                    key,
                    AbortTransferScope {
                        skip_replica: Some((shard_id, peer_id)),
                    },
                )?;
                apply_actions(&mut planned, &abort);
                actions.extend(abort);
            }

            // The aborts above dropped the shard if they aborted a scale-up that creates it
            let shard_exists = planned
                .collection(collection)
                .expect("collection exists")
                .shards
                .contains_key(&shard_id);

            if !shard_exists {
                continue;
            }

            let remove = Action::RemoveReplica {
                collection: collection.into(),
                shard_id,
                peer_id,
            };
            planned.apply_action(&remove);
            actions.push(remove);
        }

        Ok(actions)
    }

    pub fn plan_create_named_vector(&self, op: &CreateNamedVector) -> StorageResult<Actions> {
        let CreateNamedVector {
            collection_name,
            vector_name,
            config,
        } = op;

        let collection = self.resolve_collection(collection_name)?;

        // Same as in `plan_create_collection`: the API validates the name before proposal,
        // but a committed entry does not have to come through it.
        //
        // Peers older than `REJECT_EMPTY_SPARSE_VECTOR_NAME_FROM_VERSION` accept a sparse vector
        // named `""`. Reject it only once every peer rejects it too, so that during a rolling
        // upgrade all peers apply the same entry the same way.
        if self.all_peers_at_version(&REJECT_EMPTY_SPARSE_VECTOR_NAME_FROM_VERSION) {
            op.validate_vector_name()?;
        } else {
            common::validation::validate_vector_name(vector_name).map_err(|err| {
                StorageError::bad_input(format!("Invalid vector name `{vector_name}`: {err}"))
            })?;
        }

        // Reject vector that already exists with different config.
        //
        // Validate by adding vector to the config, so that `plan` and `apply_action`
        // are always in sync.

        let mut params = self
            .collection(&collection)
            .expect("collection exists")
            .config
            .params
            .clone();

        vector_name_schema::add_vector_to_config(&mut params, vector_name, config)?;

        Ok(vec![Action::AddNamedVector {
            collection,
            vector_name: vector_name.clone(),
            config: Box::new(config.clone()),
        }])
    }

    pub fn plan_delete_named_vector(&self, op: &DeleteNamedVector) -> StorageResult<Actions> {
        let DeleteNamedVector {
            collection_name,
            vector_name,
        } = op;

        let collection = self.resolve_collection(collection_name)?;

        // Deleting vector that does not exist is a no-op, not an error

        Ok(vec![Action::DropNamedVector {
            collection,
            vector_name: vector_name.clone(),
        }])
    }

    pub fn plan_change_aliases(&self, op: &ChangeAliasesOperation) -> StorageResult<Actions> {
        let ChangeAliasesOperation { actions } = op;

        // Validate all `actions` before emitting anything, and emit a single `UpdateAliases`,
        // which the applier writes in one go. So either all `actions` apply, or none of them do.
        //
        // `ToC::update_aliases` runs the same actions against a copy of the mapping it saves
        // once, and owns the function both call.

        let mut aliases = self.aliases.clone();

        apply_alias_actions(&mut aliases, actions, |collection| {
            self.has_collection(collection)
        })?;

        let set: BTreeMap<_, _> = aliases
            .iter()
            .filter(|(alias, collection)| self.aliases.get(alias) != Some(collection))
            .map(|(alias, collection)| (alias.clone(), collection.clone()))
            .collect();

        let remove: BTreeSet<_> = self
            .aliases
            .iter()
            .map(|(alias, _)| alias)
            .filter(|alias| aliases.get(alias).is_none())
            .cloned()
            .collect();

        if set.is_empty() && remove.is_empty() {
            return Ok(Actions::new());
        }

        Ok(vec![Action::UpdateAliases { set, remove }])
    }

    pub fn plan_create_payload_index(&self, op: &CreatePayloadIndex) -> StorageResult<Actions> {
        let CreatePayloadIndex {
            collection_name,
            field_name,
            field_schema,
        } = op;

        let collection = self.resolve_collection(collection_name)?;

        Ok(vec![Action::SetPayloadIndex {
            collection,
            field_name: field_name.clone(),
            field_schema: field_schema.clone(),
        }])
    }

    pub fn plan_drop_payload_index(&self, op: &DropPayloadIndex) -> StorageResult<Actions> {
        let DropPayloadIndex {
            collection_name,
            field_name,
        } = op;

        let collection = self.resolve_collection(collection_name)?;

        Ok(vec![Action::DropPayloadIndex {
            collection,
            field_name: field_name.clone(),
        }])
    }

    pub fn plan_create_shard_key(
        &self,
        context: &NodeContext,
        op: &CreateShardKey,
    ) -> StorageResult<Actions> {
        let CreateShardKey {
            collection_name,
            shard_key,
            placement,
            initial_state,
        } = op;

        let collection = self.resolve_collection(collection_name)?;
        let collection_state = self.collection(&collection).expect("collection exists");

        let sharding_method = collection_state
            .config
            .params
            .sharding_method
            .unwrap_or_default();

        if sharding_method != ShardingMethod::Custom {
            return Err(StorageError::bad_request(format!(
                "Shard Key {shard_key} cannot be created with Auto sharding method"
            )));
        }

        if collection_state.shards_key_mapping.contains_key(shard_key) {
            return Err(StorageError::bad_request(format!(
                "Shard key {shard_key} already exists"
            )));
        }

        if placement.is_empty() {
            return Err(StorageError::bad_request(format!(
                "Shard key {shard_key} placement cannot be empty"
            )));
        }

        if placement.iter().any(|replicas| replicas.is_empty()) {
            return Err(StorageError::bad_request(format!(
                "Shard key {shard_key} placement cannot contain empty replica lists"
            )));
        }

        let unknown_peers: Vec<_> = placement
            .iter()
            .flatten()
            .filter(|peer_id| !self.peer_address_by_id.contains_key(peer_id))
            .collect();

        if !unknown_peers.is_empty() {
            return Err(StorageError::bad_request(format!(
                "Shard Key {shard_key} placement contains unknown peers: {unknown_peers:?}"
            )));
        }

        let max_id = collection_state
            .shards_key_mapping
            .iter_shard_ids()
            .max()
            .unwrap_or(0);

        let base_id = max_id + 1;

        // The dispatcher always sets the initial state when proposing `CreateShardKey`.
        // Operations proposed by older peers, or by cluster migration, can still omit it,
        // and then each peer resolves it here, as older versions do.
        let init_state = initial_state.unwrap_or_else(|| {
            let use_initializing = context.is_distributed
                && self.all_peers_at_version(&CREATE_CUSTOM_SHARDS_IN_INITIALIZING_STATE);

            if use_initializing {
                ReplicaState::Initializing
            } else {
                ReplicaState::Active
            }
        });

        let shards: Vec<_> = placement
            .iter()
            .enumerate()
            .map(|(idx, replicas)| (base_id + idx as ShardId, replicas.clone(), init_state))
            .collect();

        Ok(vec![Action::CreateAndRegisterShards {
            collection,
            shard_key: Some(shard_key.clone()),
            shards,
        }])
    }

    pub fn plan_drop_shard_key(
        &self,
        context: &NodeContext,
        op: &DropShardKey,
    ) -> StorageResult<Actions> {
        let DropShardKey {
            collection_name,
            shard_key,
        } = op;

        let collection = self.resolve_collection(collection_name)?;
        let collection_state = self.collection(&collection).expect("collection exists");

        let sharding_method = collection_state
            .config
            .params
            .sharding_method
            .unwrap_or_default();

        if sharding_method != ShardingMethod::Custom {
            return Err(StorageError::bad_request(format!(
                "shard key {shard_key} cannot be removed with Auto sharding method"
            )));
        }

        let mut planned = self.clone();
        let mut actions = Actions::new();

        if let Some(resharding) = &collection_state.resharding
            && let Some(resharding_shard_key) = &resharding.shard_key
            && resharding_shard_key == shard_key
        {
            let abort = self.plan_abort_resharding(
                context,
                collection.clone(),
                &resharding.key(),
                true,
                AbortReshardingScope::default(),
            )?;

            apply_actions(&mut planned, &abort);
            actions.extend(abort);
        }

        let collection_state = planned.collection(&collection).expect("collection exists");

        let Some(shard_ids) = collection_state.shards_key_mapping.get(shard_key) else {
            return Ok(actions);
        };

        let mut shard_ids: Vec<_> = shard_ids.iter().copied().collect();
        shard_ids.sort_unstable();

        // Abort before `RemoveShardKey`: replay after a crash past it finds the key gone and plans
        // nothing
        actions.extend(planned.plan_abort_transfers_of_dropped_shards(
            context,
            &collection,
            &shard_ids,
            None,
        ));

        actions.extend([
            Action::InvalidateCleanLocalShards {
                collection: collection.clone(),
                shard_ids: shard_ids.clone(),
            },
            Action::RemoveShardKey {
                collection: collection.clone(),
                shard_key: shard_key.clone(),
            },
        ]);

        actions.extend(shard_ids.into_iter().map(|shard_id| Action::DropShard {
            collection: collection.clone(),
            shard_id,
        }));

        Ok(actions)
    }

    pub fn plan_resharding(
        &self,
        context: &NodeContext,
        collection_name: &str,
        op: &ReshardingOperation,
    ) -> StorageResult<Actions> {
        let collection = self.resolve_collection(collection_name)?;

        if !context.is_distributed {
            return Err(StorageError::service_error(
                "Can't handle resharding, this is a single node deployment",
            ));
        }

        match op {
            ReshardingOperation::Start(key) => self.plan_start_resharding(collection, key),

            ReshardingOperation::CommitRead(key) => {
                self.plan_commit_read_resharding(collection, key)
            }

            ReshardingOperation::CommitWrite(key) => {
                self.plan_commit_write_resharding(collection, key)
            }

            ReshardingOperation::Finish(key) => {
                self.plan_finish_resharding(context, collection, key)
            }

            ReshardingOperation::Abort(key) => self.plan_abort_resharding(
                context,
                collection,
                key,
                false,
                AbortReshardingScope::default(),
            ),
        }
    }

    fn plan_start_resharding(
        &self,
        collection: String,
        key: &ReshardKey,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let sharding_method = state.config.params.sharding_method.unwrap_or_default();

        match (sharding_method, &key.shard_key) {
            (ShardingMethod::Auto, None) => (),
            (ShardingMethod::Custom, Some(_)) => (),

            (ShardingMethod::Auto, Some(shard_key)) => {
                return Err(StorageError::bad_request(format!(
                    "cannot specify shard key {shard_key} on collection with auto sharding",
                )));
            }

            (ShardingMethod::Custom, None) => {
                return Err(StorageError::bad_request(
                    "must specify shard key on collection with custom sharding",
                ));
            }
        }

        // The shard key may have been dropped after Start was proposed
        if let Some(shard_key) = &key.shard_key
            && !state.shards_key_mapping.contains_key(shard_key)
        {
            return Err(StorageError::bad_request(format!(
                "{shard_key} hashring does not exist"
            )));
        }

        if let Some(current) = &state.resharding
            && !current.matches(key)
        {
            return Err(StorageError::bad_request(format!(
                "another resharding is in progress:\n{current:#?}"
            )));
        }

        let is_new_resharding = state.resharding.is_none();

        if is_new_resharding && key.direction == ReshardingDirection::Down {
            let shard_ids = shard_ids_for_key(state, key.shard_key.as_ref());

            if shard_ids.len() <= 1 {
                return Err(StorageError::bad_request(format!(
                    "cannot remove shard {} by resharding down, it is the last shard",
                    key.shard_id,
                )));
            }

            if !state.shards.contains_key(&key.shard_id) {
                return Err(StorageError::bad_request(format!(
                    "shard holder does not contain shard {} replica set",
                    key.shard_id,
                )));
            }
        }

        // With auto sharding, finish and abort derive the shard count from the target shard ID,
        // so it must be the last shard (for scale-down) or the one after it (for scale-up).
        //
        // Finishing scale-down drops the target shard,
        // so with custom sharding it must belong to the given shard key.
        if is_new_resharding {
            validate_resharding_target(state, sharding_method, key)?;
        }

        let mut actions = Actions::new();

        if key.direction == ReshardingDirection::Up && !state.shards.contains_key(&key.shard_id) {
            actions.push(Action::CreateAndRegisterShards {
                collection: collection.clone(),
                shard_key: key.shard_key.clone(),
                shards: vec![(key.shard_id, vec![key.peer_id], ReplicaState::Resharding)],
            });
        }

        if is_new_resharding {
            let resharding = ReshardState::new(
                key.uuid,
                key.direction,
                key.peer_id,
                key.shard_id,
                key.shard_key.clone(),
            );

            actions.push(Action::SetReshardingState {
                collection: collection.clone(),
                state: Some(resharding),
            });
        }

        if key.direction == ReshardingDirection::Up && sharding_method == ShardingMethod::Auto {
            let shard_number = key
                .shard_id
                .checked_add(1)
                .and_then(NonZeroU32::new)
                .expect("cannot have more than u32::MAX shards after resharding");

            if state.config.params.shard_number != shard_number {
                actions.push(Action::SetShardNumber {
                    collection,
                    shard_number,
                });
            }
        }

        Ok(actions)
    }

    fn plan_commit_read_resharding(
        &self,
        collection: String,
        key: &ReshardKey,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let Some(resharding) = &state.resharding else {
            return Ok(Actions::new());
        };

        if resharding.matches(key) && resharding.stage >= ReshardingStage::ReadHashRingCommitted {
            return Ok(Actions::new());
        }

        check_resharding_state(resharding, key, ReshardingStage::MigratingPoints)?;

        let shard_ids = match key.direction {
            ReshardingDirection::Up => shard_ids_for_key(state, key.shard_key.as_ref())
                .into_iter()
                .filter(|&shard_id| shard_id != key.shard_id)
                .collect(),

            ReshardingDirection::Down => vec![key.shard_id],
        };

        Ok(vec![
            Action::SetReshardingStage {
                collection: collection.clone(),
                stage: ReshardingStage::ReadHashRingCommitted,
            },
            Action::InvalidateCleanLocalShards {
                collection,
                shard_ids,
            },
        ])
    }

    fn plan_commit_write_resharding(
        &self,
        collection: String,
        key: &ReshardKey,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let Some(resharding) = &state.resharding else {
            return Ok(Actions::new());
        };

        if resharding.matches(key) && resharding.stage >= ReshardingStage::WriteHashRingCommitted {
            return Ok(Actions::new());
        }

        check_resharding_state(resharding, key, ReshardingStage::ReadHashRingCommitted)?;

        Ok(vec![Action::SetReshardingStage {
            collection,
            stage: ReshardingStage::WriteHashRingCommitted,
        }])
    }

    fn plan_finish_resharding(
        &self,
        context: &NodeContext,
        collection: String,
        key: &ReshardKey,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let Some(resharding) = &state.resharding else {
            return Ok(Actions::new());
        };

        check_resharding_state(resharding, key, ReshardingStage::WriteHashRingCommitted)?;

        // The new shard can't be activated anymore once resharding is finished
        if key.direction == ReshardingDirection::Up {
            let has_active_replica = state.shards.get(&key.shard_id).is_some_and(|shard| {
                shard
                    .replicas
                    .values()
                    .any(|replica_state| replica_state.is_active())
            });

            if !has_active_replica {
                return Err(StorageError::bad_request(format!(
                    "Can't finish resharding, because new shard {} has no active replica, \
                     finish migrating points first",
                    key.shard_id,
                )));
            }
        }

        let mut actions = Actions::new();

        if key.direction == ReshardingDirection::Down {
            if let Some(shard_key) = &key.shard_key
                && let Some(shard_ids) = state.shards_key_mapping.get(shard_key)
                && shard_ids.contains(&key.shard_id)
            {
                actions.push(Action::RemoveShardFromKeyMapping {
                    collection: collection.clone(),
                    shard_id: key.shard_id,
                    shard_key: shard_key.clone(),
                });
            }

            let is_auto_sharding =
                state.config.params.sharding_method.unwrap_or_default() == ShardingMethod::Auto;

            if is_auto_sharding {
                // When starting scale-down resharding, we validate that there are at least
                // two shards and that resharding targets the last one, so it's never zero
                let shard_number = NonZeroU32::new(key.shard_id)
                    .expect("cannot have zero shards after finishing resharding down");

                if state.config.params.shard_number != shard_number {
                    actions.push(Action::SetShardNumber {
                        collection: collection.clone(),
                        shard_number,
                    });
                }
            }

            if state.shards.contains_key(&key.shard_id) {
                actions.push(Action::DropShard {
                    collection: collection.clone(),
                    shard_id: key.shard_id,
                });
            }

            actions.extend(self.plan_abort_transfers_of_dropped_shards(
                context,
                &collection,
                &[key.shard_id],
                None,
            ));
        }

        actions.push(Action::SetReshardingState {
            collection,
            state: None,
        });

        Ok(actions)
    }

    fn plan_abort_resharding(
        &self,
        context: &NodeContext,
        collection: String,
        key: &ReshardKey,
        force: bool,
        scope: AbortReshardingScope,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        if !force {
            let Some(resharding) = &state.resharding else {
                return Ok(Actions::new());
            };

            if !resharding.matches(key) {
                return Ok(Actions::new());
            }

            if resharding.stage >= ReshardingStage::ReadHashRingCommitted {
                return Err(StorageError::bad_request(format!(
                    "can't abort resharding {key}, because read hash ring has been committed \
                     already, resharding must be completed",
                )));
            }
        }

        let shard_ids = match key.direction {
            ReshardingDirection::Up => vec![key.shard_id],
            ReshardingDirection::Down => shard_ids_for_key(state, key.shard_key.as_ref()),
        };

        let mut actions = vec![Action::InvalidateCleanLocalShards {
            collection: collection.clone(),
            shard_ids,
        }];

        if key.direction == ReshardingDirection::Down {
            actions.extend(self.plan_restore_resharding_replicas(&collection, key, scope));

            actions.push(Action::MarkScaleDownReceivers {
                collection: collection.clone(),
                key: key.clone(),
            });
        }

        actions.push(Action::RevertHashRing {
            collection: collection.clone(),
            key: key.clone(),
        });

        if key.direction == ReshardingDirection::Up {
            actions.extend(self.plan_abort_resharding_up(&collection, key));
        }

        let mut transfers: Vec<_> = state
            .transfers
            .iter()
            .filter(|transfer| {
                let is_related = transfer.is_related_to_resharding(key);
                let should_skip = scope.skip_transfer == Some(transfer.key());
                is_related && !should_skip
            })
            .collect();

        transfers.sort_by_key(|transfer| transfer_sort_key(transfer.key()));

        for transfer in transfers {
            let transfer_key = transfer.key();

            actions.push(Action::StopTransferDriver {
                collection: collection.clone(),
                key: transfer_key,
            });

            if context.peer_id == transfer.from {
                actions.push(Action::RevertProxyShard {
                    collection: collection.clone(),
                    shard_id: transfer.shard_id,
                });
            }

            actions.push(Action::UnregisterTransfer {
                collection: collection.clone(),
                key: transfer_key,
                outcome: TransferOutcome::Abort,
            });
        }

        // Abort the remaining transfers of the dropped shard, which are not related to resharding
        if key.direction == ReshardingDirection::Up {
            let mut planned = self.clone();
            apply_actions(&mut planned, &actions);

            actions.extend(planned.plan_abort_transfers_of_dropped_shards(
                context,
                &collection,
                &[key.shard_id],
                scope.skip_transfer,
            ));
        }

        actions.push(Action::SetReshardingState {
            collection,
            state: None,
        });

        #[cfg(feature = "staging")]
        if let Some(resharding) = &state.resharding
            && resharding.stage < ReshardingStage::ReadHashRingCommitted
        {
            if resharding.direction == ReshardingDirection::Down {
                actions.push(Action::TestCrashAfterScaleDownStateClear);
            }

            actions.push(Action::TestPauseReshardingAbort);
        }

        Ok(actions)
    }

    fn plan_restore_resharding_replicas(
        &self,
        collection: &str,
        key: &ReshardKey,
        scope: AbortReshardingScope,
    ) -> Actions {
        let state = self.collection(collection).expect("collection exists");

        let mut actions = Actions::new();
        for (&shard_id, shard) in &state.shards {
            if !shard_belongs_to_key(state, shard_id, key.shard_key.as_ref()) {
                continue;
            }

            if shard_id == key.shard_id {
                continue;
            }

            for (&peer_id, &replica_state) in &shard.replicas {
                if !replica_state.is_resharding() {
                    continue;
                }

                if scope.skip_replica == Some((shard_id, peer_id)) {
                    continue;
                }

                actions.push(Action::SetReplicaState {
                    collection: collection.into(),
                    shard_id,
                    peer_id,
                    state: ReplicaState::Active,
                });
            }
        }

        actions
    }

    fn plan_abort_resharding_up(&self, collection: &str, key: &ReshardKey) -> Actions {
        let state = self.collection(collection).expect("collection exists");

        let mut actions = Actions::new();

        let is_auto_sharding =
            state.config.params.sharding_method.unwrap_or_default() == ShardingMethod::Auto;

        if is_auto_sharding {
            // When starting scale-up resharding, we validate that resharding targets
            // the shard after the last one, so it's never zero
            let shard_number = NonZeroU32::new(key.shard_id)
                .expect("cannot have zero shards after aborting resharding up");

            if state.config.params.shard_number != shard_number {
                actions.push(Action::SetShardNumber {
                    collection: collection.into(),
                    shard_number,
                });
            }
        } else if let Some(shard_key) = &key.shard_key
            && let Some(shard_ids) = state.shards_key_mapping.get(shard_key)
            && shard_ids.contains(&key.shard_id)
        {
            actions.push(Action::RemoveShardFromKeyMapping {
                collection: collection.into(),
                shard_id: key.shard_id,
                shard_key: shard_key.clone(),
            });
        }

        if state.shards.contains_key(&key.shard_id) {
            actions.push(Action::DropShard {
                collection: collection.into(),
                shard_id: key.shard_id,
            });
        }

        actions
    }

    pub fn plan_transfer(
        &self,
        context: &NodeContext,
        collection_name: &str,
        op: &ShardTransferOperations,
    ) -> StorageResult<Actions> {
        // TODO: Validate transfer keys and operations.
        //
        // `StreamRecords` may specify `to_shard_id`, with or without `filter`;
        // `filter` always requires `to_shard_id`.
        // `Snapshot` and `WalDelta` must specify neither `to_shard_id` nor `filter`.
        // `ReshardingStreamRecords` must specify `to_shard_id` and must not specify `filter`.
        //
        // `Restart` can only restart a non-resharding transfer with neither
        // `to_shard_id` nor `filter`.
        //
        // Current validation accepts some invalid combinations and rejects some valid ones.

        let collection = self.resolve_collection(collection_name)?;

        if !context.is_distributed {
            return Err(StorageError::service_error(
                "Can't handle transfer, this is a single node deployment",
            ));
        }

        match op {
            ShardTransferOperations::Start(transfer) => {
                self.plan_start_transfer(context, collection, transfer)
            }

            ShardTransferOperations::Restart(restart) => {
                self.plan_restart_transfer(context, collection, restart)
            }

            ShardTransferOperations::Finish(transfer) => {
                self.plan_finish_transfer(context, collection, transfer)
            }

            &ShardTransferOperations::SnapshotRecovered(key)
            | &ShardTransferOperations::RecoveryToPartial(key) => {
                self.plan_recovery_to_partial(collection, key)
            }

            &ShardTransferOperations::Abort {
                transfer,
                reason: _,
            } => self.plan_abort_transfer(context, collection, transfer),
        }
    }

    fn plan_start_transfer(
        &self,
        context: &NodeContext,
        collection: String,
        transfer: &ShardTransfer,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");
        validate_transfer(transfer, &self.peer_address_by_id, state)?;

        if self.is_transfer_start_applied(state, transfer) {
            return Err(StorageError::bad_request(format!(
                "Shard {} is already involved in transfer {} -> {}",
                transfer.shard_id, transfer.from, transfer.to,
            )));
        }

        // Aborting resharding only aborts its related transfers, reject unrelated ones
        if let Some(resharding) = &state.resharding
            && transfer.method == Some(ShardTransferMethod::ReshardingStreamRecords)
            && !transfer.is_related_to_resharding(&resharding.key())
        {
            let direction = match resharding.direction {
                ReshardingDirection::Up => "into",
                ReshardingDirection::Down => "out of",
            };

            return Err(StorageError::bad_request(format!(
                "Resharding shard transfer can't be started, because it doesn't move points \
                 {direction} resharding shard {}",
                resharding.shard_id,
            )));
        }

        let method = self.resolve_transfer_method(context, state, transfer)?;

        let mut transfer = transfer.clone();
        transfer.method = Some(method);

        let mut actions = Actions::new();

        #[cfg(feature = "staging")]
        if context.peer_id == transfer.from {
            actions.push(Action::TestPauseShardTransferStart);
        }

        let destination_shard = transfer.to_shard_id.unwrap_or(transfer.shard_id);

        if context.peer_id == transfer.to {
            actions.push(Action::InitLocalShard {
                collection: collection.clone(),
                shard_id: destination_shard,
                mode: LocalShardInitMode::EnsureExists,
            });
        }

        let initial_state = initial_replica_state_for_transfer(state, method)?;

        actions.push(Action::SetReplicaState {
            collection: collection.clone(),
            shard_id: destination_shard,
            peer_id: transfer.to,
            state: initial_state,
        });

        // Register last: replay treats a registered transfer as a completed start
        actions.push(Action::RegisterTransfer {
            collection: collection.clone(),
            transfer: transfer.clone(),
        });

        if context.peer_id == transfer.from {
            actions.push(Action::SpawnTransferDriver {
                collection,
                transfer,
            });
        }

        Ok(actions)
    }

    /// Check if a transfer start operation is already applied in full
    fn is_transfer_start_applied(
        &self,
        state: &collection::collection_state::State,
        transfer: &ShardTransfer,
    ) -> bool {
        if transfer_by_key(state, transfer.key()).is_none() {
            return false;
        }

        // When transfer start operation is applied it does two actions (that matter for this check):
        // set destination replica state (e.g., to `Partial`) and register shard transfer.
        //
        // Since `REGISTER_TRANSFER_LAST_FROM_VERSION` it sets replica state first
        // and registers transfer last.
        //
        // So if transfer is registered, operation is already applied completely.
        if self.all_peers_at_version(&REGISTER_TRANSFER_LAST_FROM_VERSION) {
            return true;
        }

        // Before `REGISTER_TRANSFER_LAST_FROM_VERSION` it registered transfer first
        // and set replica state last.
        //
        // So if an older peer crashed in between these two steps, the transfer is registered,
        // but replica state might not be set yet.
        //
        // We need to check if replica is in transfer-related state,
        // and re-apply the operation if it's not.
        let destination_shard_id = transfer.to_shard_id.unwrap_or(transfer.shard_id);

        state
            .shards
            .get(&destination_shard_id)
            .and_then(|shard| shard.replicas.get(&transfer.to))
            .is_some_and(|&replica_state| replica_state.is_partial_or_recovery())
    }

    fn resolve_transfer_method(
        &self,
        context: &NodeContext,
        state: &collection::collection_state::State,
        transfer: &ShardTransfer,
    ) -> StorageResult<ShardTransferMethod> {
        if let Some(method) = transfer.method {
            return Ok(method);
        }

        if self.all_peers_at_version(&Version::new(1, 18, 0)) {
            return Err(StorageError::service_error(format!(
                "Shard transfer {}:{} -> {} has no method set; the coordinating peer must pick a \
                 transfer method before submitting to consensus",
                transfer.shard_id, transfer.from, transfer.to,
            )));
        }

        let optimizers = match &context.optimizers_overwrite {
            Some(overwrite) => state.config.optimizer_config.update(overwrite),
            None => state.config.optimizer_config.clone(),
        };

        let prevent_unoptimized = optimizers.prevent_unoptimized.unwrap_or(false);

        let method = if prevent_unoptimized {
            ShardTransferMethod::Snapshot
        } else {
            context
                .default_shard_transfer_method
                .unwrap_or(ShardTransferMethod::StreamRecords)
        };

        Ok(method)
    }

    fn plan_restart_transfer(
        &self,
        context: &NodeContext,
        collection: String,
        restart: &ShardTransferRestart,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let key = restart.key();
        let method = restart.method;

        let Some(mut transfer) = transfer_by_key(state, key).cloned() else {
            return Err(missing_transfer(key));
        };

        if transfer.method == Some(method) {
            return Ok(Actions::new());
        }

        let initial_state = initial_replica_state_for_transfer(state, method)?;

        if !state.shards.contains_key(&transfer.shard_id) {
            return Err(StorageError::bad_request(format!(
                "Shard {} doesn't exist",
                transfer.shard_id,
            )));
        }

        // Transfer restart should only be used for *ordinary* transfers.
        // Ordinary transfers must never specify `to_shard_id` and `filter`.

        let is_ordinary_transfer =
            // inhibit rustfmt
            transfer.method != Some(ShardTransferMethod::ReshardingStreamRecords)
            && transfer.to_shard_id.is_none()
            && transfer.filter.is_none();

        if !is_ordinary_transfer {
            log::error!(
                "Unsupported restart of transfer {key:?} (method: {:?}); \
                 only non-resharding transfers without `to_shard_id` or `filter` can be restarted",
                transfer.method,
            );

            debug_assert_ne!(
                transfer.method,
                Some(ShardTransferMethod::ReshardingStreamRecords),
            );

            debug_assert_eq!(transfer.to_shard_id, None);
            debug_assert_eq!(transfer.filter, None);
        }

        if method == ShardTransferMethod::ReshardingStreamRecords {
            log::error!(
                "Unsupported restart method `ReshardingStreamRecords` requested \
                 for transfer {key:?}",
            );

            debug_assert_ne!(method, ShardTransferMethod::ReshardingStreamRecords);
        }

        transfer.method = Some(method);
        transfer.to_shard_id = None;
        transfer.filter = None;

        let mut actions = vec![Action::StopTransferDriver {
            collection: collection.clone(),
            key,
        }];

        if context.peer_id == transfer.from {
            actions.push(Action::RevertProxyShard {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
            });
        }

        if context.peer_id == restart.to {
            actions.push(Action::InitLocalShard {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
                mode: LocalShardInitMode::ResetToEmpty,
            });
        }

        actions.extend([
            Action::SetReplicaState {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
                peer_id: transfer.to,
                state: initial_state,
            },
            Action::SetTransferMethod {
                collection: collection.clone(),
                key,
                method,
            },
        ]);

        if context.peer_id == restart.from {
            actions.push(Action::SpawnTransferDriver {
                collection,
                transfer,
            });
        }

        Ok(actions)
    }

    fn plan_finish_transfer(
        &self,
        context: &NodeContext,
        collection: String,
        transfer: &ShardTransfer,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let key = transfer.key();

        if transfer_by_key(state, key).is_none() {
            return Err(missing_transfer(key));
        }

        let mut actions = vec![Action::StopTransferDriver {
            collection: collection.clone(),
            key,
        }];

        let is_resharding = transfer.is_resharding();
        let destination_shard = transfer.to_shard_id.unwrap_or(transfer.shard_id);

        let mut is_destination_active = false;

        if let Some(shard) = state.shards.get(&destination_shard)
            && shard.replicas.contains_key(&transfer.to)
        {
            let replica_state = if is_resharding {
                match state.resharding.as_ref().map(|state| state.direction) {
                    Some(ReshardingDirection::Up) => ReplicaState::Resharding,
                    Some(ReshardingDirection::Down) => ReplicaState::ReshardingScaleDown,
                    None => ReplicaState::Dead,
                }
            } else {
                ReplicaState::Active
            };

            actions.push(Action::SetReplicaState {
                collection: collection.clone(),
                shard_id: destination_shard,
                peer_id: transfer.to,
                state: replica_state,
            });

            is_destination_active = replica_state == ReplicaState::Active;
        }

        let source_exists = state.shards.contains_key(&transfer.shard_id);
        let keep_source = transfer.sync || is_resharding;

        if source_exists && keep_source && context.peer_id == transfer.from {
            actions.push(Action::UnproxifyShard {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
            });
        }

        if source_exists && !keep_source && is_destination_active {
            if context.peer_id == transfer.from {
                actions.push(Action::InvalidateCleanLocalShards {
                    collection: collection.clone(),
                    shard_ids: vec![transfer.shard_id],
                });
            }

            actions.push(Action::RemoveReplica {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
                peer_id: transfer.from,
            });
        }

        actions.push(Action::UnregisterTransfer {
            collection,
            key,
            outcome: TransferOutcome::Finish,
        });

        Ok(actions)
    }

    fn plan_recovery_to_partial(
        &self,
        collection: String,
        key: ShardTransferKey,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let Some(transfer) = transfer_by_key(state, key) else {
            return Err(missing_transfer(key));
        };

        // `RecoveryToPartial` should only be used for `Snapshot` and `WalDelta` transfers.
        // These transfer methods must never specify `to_shard_id` or `filter`.

        let is_snapshot_or_wal_delta = matches!(
            transfer.method,
            Some(ShardTransferMethod::Snapshot | ShardTransferMethod::WalDelta),
        );

        let has_optional_fields = transfer.to_shard_id.is_some() || transfer.filter.is_some();

        if !is_snapshot_or_wal_delta || has_optional_fields {
            log::error!(
                "Unsupported `RecoveryToPartial` for transfer {key:?} (method: {:?}); \
                 expected a `Snapshot` or `WalDelta` transfer without `to_shard_id` or `filter`",
                transfer.method,
            );

            debug_assert!(is_snapshot_or_wal_delta);
            debug_assert_eq!(transfer.to_shard_id, None);
            debug_assert_eq!(transfer.filter, None);
        }

        let current = state
            .shards
            .get(&key.shard_id)
            .and_then(|shard| shard.replicas.get(&key.to))
            .copied()
            .ok_or_else(|| {
                StorageError::bad_input(format!(
                    "Replica {} of {collection}:{} does not exist",
                    key.to, key.shard_id,
                ))
            })?;

        let is_partial_snapshot_or_recovery = matches!(
            current,
            ReplicaState::PartialSnapshot | ReplicaState::Recovery
        );

        if !is_partial_snapshot_or_recovery {
            return Err(StorageError::bad_input(format!(
                "Replica {} of {collection}:{} has unexpected {current:?} (expected {:?} or {:?})",
                key.to,
                key.shard_id,
                ReplicaState::PartialSnapshot,
                ReplicaState::Recovery,
            )));
        }

        Ok(vec![Action::SetReplicaState {
            collection,
            shard_id: key.shard_id,
            peer_id: key.to,
            state: ReplicaState::Partial,
        }])
    }

    fn plan_abort_transfer(
        &self,
        context: &NodeContext,
        collection: String,
        key: ShardTransferKey,
    ) -> StorageResult<Actions> {
        self.plan_abort_transfer_scoped(context, collection, key, AbortTransferScope::default())
    }

    fn plan_abort_transfer_scoped(
        &self,
        context: &NodeContext,
        collection: String,
        key: ShardTransferKey,
        scope: AbortTransferScope,
    ) -> StorageResult<Actions> {
        let state = self.collection(&collection).expect("collection exists");

        let Some(transfer) = transfer_by_key(state, key).cloned() else {
            return Err(missing_transfer(key));
        };

        let mut actions = Actions::new();

        if transfer.is_resharding()
            && let Some(resharding) = &state.resharding
        {
            let abort = self.plan_abort_resharding(
                context,
                collection.clone(),
                &resharding.key(),
                false,
                AbortReshardingScope {
                    skip_transfer: Some(key),
                    ..Default::default()
                },
            )?;

            actions.extend(abort);
        }

        actions.extend(self.plan_abort_transfer_record(context, collection, &transfer, scope));
        Ok(actions)
    }

    fn plan_abort_transfer_record(
        &self,
        context: &NodeContext,
        collection: String,
        transfer: &ShardTransfer,
        scope: AbortTransferScope,
    ) -> Actions {
        let state = self.collection(&collection).expect("collection exists");

        let key = transfer.key();

        let mut actions = vec![Action::StopTransferDriver {
            collection: collection.clone(),
            key,
        }];

        let destination_shard = key.to_shard_id.unwrap_or(key.shard_id);

        // Mark an existing destination replica `Dead` for a sync transfer,
        // or remove it for a move, unless the caller removes it.
        //
        // Resharding transfers skip this step because `plan_abort_resharding`
        // restores replica states or drops the new shard.
        if !transfer.is_resharding()
            && scope.skip_replica != Some((destination_shard, transfer.to))
            && let Some(shard) = state.shards.get(&destination_shard)
            && shard.replicas.contains_key(&transfer.to)
        {
            if transfer.sync {
                actions.push(Action::SetReplicaState {
                    collection: collection.clone(),
                    shard_id: destination_shard,
                    peer_id: transfer.to,
                    state: ReplicaState::Dead,
                });
            } else {
                actions.extend([
                    Action::InvalidateCleanLocalShards {
                        collection: collection.clone(),
                        shard_ids: vec![destination_shard],
                    },
                    Action::RemoveReplica {
                        collection: collection.clone(),
                        shard_id: destination_shard,
                        peer_id: transfer.to,
                    },
                ]);
            }
        }

        if context.peer_id == transfer.from {
            actions.push(Action::RevertProxyShard {
                collection: collection.clone(),
                shard_id: transfer.shard_id,
            });
        }

        actions.push(Action::UnregisterTransfer {
            collection,
            key,
            outcome: TransferOutcome::Abort,
        });

        actions
    }

    /// Abort the transfers from or to dropped shards, leaving the replicas of these shards alone
    ///
    /// Otherwise the transfers stay registered, and their abort or finish would later change a
    /// new shard that reuses the ID.
    fn plan_abort_transfers_of_dropped_shards(
        &self,
        context: &NodeContext,
        collection: &str,
        shard_ids: &[ShardId],
        skip_transfer: Option<ShardTransferKey>,
    ) -> Actions {
        if !self.all_peers_at_version(&ABORT_TRANSFERS_OF_DROPPED_SHARDS_FROM_VERSION) {
            return Actions::new();
        }

        let state = self.collection(collection).expect("collection exists");

        let mut transfers: Vec<_> = state
            .transfers
            .iter()
            .filter(|transfer| {
                let to_shard_id = transfer.to_shard_id.unwrap_or(transfer.shard_id);
                let is_dropped =
                    shard_ids.contains(&transfer.shard_id) || shard_ids.contains(&to_shard_id);
                is_dropped && skip_transfer != Some(transfer.key())
            })
            .cloned()
            .collect();

        transfers.sort_by_key(|transfer| transfer_sort_key(transfer.key()));

        let mut planned = self.clone();
        let mut actions = Actions::new();

        for transfer in transfers {
            let to_shard_id = transfer.to_shard_id.unwrap_or(transfer.shard_id);
            let skip_replica = shard_ids
                .contains(&to_shard_id)
                .then_some((to_shard_id, transfer.to));

            let abort = planned.plan_abort_transfer_record(
                context,
                collection.into(),
                &transfer,
                AbortTransferScope { skip_replica },
            );
            apply_actions(&mut planned, &abort);
            actions.extend(abort);
        }

        actions
    }

    pub fn plan_set_shard_replica_state(
        &self,
        context: &NodeContext,
        op: &SetShardReplicaState,
    ) -> StorageResult<Actions> {
        let &SetShardReplicaState {
            ref collection_name,
            shard_id,
            peer_id,
            state: new_state,
            from_state,
        } = op;

        let collection = self.resolve_collection(collection_name)?;
        let state = self.collection(&collection).expect("collection exists");

        let Some(shard) = state.shards.get(&shard_id) else {
            if new_state == ReplicaState::Dead
                && let Some(resharding) = &state.resharding
                && resharding.shard_id == shard_id
            {
                let abort = self.plan_abort_resharding(
                    context,
                    collection,
                    &resharding.key(),
                    false,
                    AbortReshardingScope::default(),
                )?;

                return Ok(abort);
            }

            return Err(StorageError::not_found(format!("shard {shard_id}")));
        };

        let peer_exists = self.peer_address_by_id.contains_key(&peer_id);
        let current_state = shard.replicas.get(&peer_id).copied();

        if !peer_exists && current_state.is_none() {
            return Err(StorageError::bad_input(format!(
                "Can't set replica {peer_id}:{shard_id} state to {new_state:?}, \
                 because replica {peer_id}:{shard_id} does not exist \
                 and peer {peer_id} is not part of the cluster",
            )));
        }

        if from_state.is_some() && current_state != from_state {
            return Err(StorageError::bad_input(format!(
                "Replica {peer_id} of shard {shard_id} has state {current_state:?}, \
                 but expected {from_state:?}"
            )));
        }

        if is_last_source_of_truth(&shard.replicas, peer_id) && !new_state.is_active() {
            return Err(StorageError::bad_input(format!(
                "Cannot deactivate the last active replica {peer_id} of shard {shard_id}"
            )));
        }

        let mut planned = self.clone();
        let mut actions = Actions::new();

        if new_state == ReplicaState::Dead
            && let Some(current_state) = current_state
            && current_state.is_resharding()
            && let Some(resharding) = &state.resharding
        {
            let abort = self.plan_abort_resharding(
                context,
                collection.clone(),
                &resharding.key(),
                false,
                AbortReshardingScope {
                    skip_replica: Some((shard_id, peer_id)),
                    ..Default::default()
                },
            )?;

            apply_actions(&mut planned, &abort);
            actions.extend(abort);

            let shard_exists = planned
                .collection(&collection)
                .expect("collection exists")
                .shards
                .contains_key(&shard_id);

            if !shard_exists {
                return Ok(actions);
            }
        }

        if new_state == ReplicaState::Dead {
            let planned_collection = planned.collection(&collection).expect("collection exists");

            let fixed_cancellation =
                planned.all_peers_at_version(&ABORT_TRANSFERS_ON_SHARD_DROP_FIX_FROM_VERSION);

            let mut transfers: Vec<_> = planned_collection
                .transfers
                .iter()
                .filter(|transfer| {
                    if fixed_cancellation {
                        transfer.is_source_or_target(peer_id, shard_id)
                    } else {
                        transfer.shard_id == shard_id
                            && (transfer.from == peer_id || transfer.to == peer_id)
                    }
                })
                .map(ShardTransfer::key)
                .collect();

            transfers.sort_by_key(|&key| transfer_sort_key(key));

            for key in transfers {
                // Aborting a resharding transfer aborts resharding, which unregisters
                // other related transfers and, when resharding up, drops the new shard
                let planned_collection =
                    planned.collection(&collection).expect("collection exists");

                if transfer_by_key(planned_collection, key).is_none() {
                    continue;
                }

                // The transfer abort must leave this replica untouched, because the final
                // `SetReplicaState` below writes `Dead` anyway. Otherwise a non-sync transfer
                // abort removes the replica, and a replay after a crash right after the removal
                // is rejected if the peer has left the cluster, because the replica is missing.
                let abort = planned.plan_abort_transfer_scoped(
                    context,
                    collection.clone(),
                    key,
                    AbortTransferScope {
                        skip_replica: Some((shard_id, peer_id)),
                    },
                )?;
                apply_actions(&mut planned, &abort);
                actions.extend(abort);
            }

            // Keep aborting after a resharding abort drops the shard: an ordinary transfer of
            // the dropped shard is not related to resharding, so the resharding abort leaves it
            // registered until all peers run `ABORT_TRANSFERS_OF_DROPPED_SHARDS_FROM_VERSION`.
            // The retained handler aborts it too, then fails its final write to the
            // dropped shard. Skip that write instead, as the resharding branch above does.
            let shard_exists = planned
                .collection(&collection)
                .expect("collection exists")
                .shards
                .contains_key(&shard_id);

            if !shard_exists {
                return Ok(actions);
            }
        }

        if new_state != ReplicaState::Dead {
            // Abort before `SetReplicaState`: replay after a crash past it may be rejected,
            // because the replica is no longer in `from_state`
            actions.extend(self.plan_abort_transfers_into_activated_replica(
                context,
                &collection,
                shard_id,
                peer_id,
                new_state,
            ));
        }

        actions.push(Action::SetReplicaState {
            collection,
            shard_id,
            peer_id,
            state: new_state,
        });

        Ok(actions)
    }

    /// Abort the transfers into a replica that is set to a state outside of a transfer,
    /// leaving the replica itself alone
    ///
    /// Otherwise the replica counts as a source of truth while its transfer is registered. The
    /// last other active replica can then be removed or deactivated, and aborting the transfer
    /// discards this replica too, which leaves the shard without an active replica.
    ///
    /// Resharding transfers are kept, their destinations are activated as a part of resharding.
    fn plan_abort_transfers_into_activated_replica(
        &self,
        context: &NodeContext,
        collection: &str,
        shard_id: ShardId,
        peer_id: PeerId,
        new_state: ReplicaState,
    ) -> Actions {
        // `ReshardingScaleDown` is both a transfer state and an active one
        let is_transfer_state = new_state.is_partial_or_recovery() && !new_state.is_active();

        if is_transfer_state
            || !self.all_peers_at_version(&ABORT_TRANSFERS_INTO_ACTIVATED_REPLICA_FROM_VERSION)
        {
            return Actions::new();
        }

        let state = self.collection(collection).expect("collection exists");

        let mut transfers: Vec<_> = state
            .transfers
            .iter()
            .filter(|transfer| {
                let to_shard_id = transfer.to_shard_id.unwrap_or(transfer.shard_id);
                let is_destination = transfer.to == peer_id && to_shard_id == shard_id;
                is_destination && !transfer.is_resharding()
            })
            .collect();

        transfers.sort_by_key(|transfer| transfer_sort_key(transfer.key()));

        transfers
            .into_iter()
            .flat_map(|transfer| {
                self.plan_abort_transfer_record(
                    context,
                    collection.into(),
                    transfer,
                    AbortTransferScope {
                        skip_replica: Some((shard_id, peer_id)),
                    },
                )
            })
            .collect()
    }

    pub fn plan_update_peer_metadata(&self, peer_id: PeerId, metadata: &PeerMetadata) -> Actions {
        // Check if operation is already applied
        if self.peer_metadata_by_id.get(&peer_id) == Some(metadata) {
            return Actions::new();
        }

        vec![Action::SetPeerMetadata {
            peer_id,
            metadata: metadata.clone(),
        }]
    }

    pub fn plan_update_cluster_metadata(&self, key: &str, value: &serde_json::Value) -> Actions {
        let current = self.cluster_metadata.get(key);

        // Check if operation is already applied
        let applied = match value.is_null() {
            true => current.is_none(),
            false => current == Some(value),
        };

        if applied {
            return Actions::new();
        }

        vec![Action::SetClusterMetadataKey {
            key: key.into(),
            value: value.clone(),
        }]
    }

    pub fn plan_set_quota_config(&self, &config: &QuotaConfig) -> StorageResult<Actions> {
        // The API validates the config before proposal, but a committed entry does not have to
        // come through it. Quota storage would reject an invalid config when applying the action,
        // a failed action is a service error, and consensus would retry the entry forever.
        config.ensure_valid()?;

        // `QuotaManager::set_config` additionally clears exceeded-quota flags,
        // so we always emit the action, even if the config is the same
        Ok(vec![Action::SetQuotaConfig { config }])
    }

    pub fn plan_set_shared_indexing(&self, &config: &SharedIndexingConfig) -> Actions {
        // Always emitted, so that a peer whose switch file diverged gets it back in line
        vec![Action::SetSharedIndexing { config }]
    }

    pub fn plan_add_peer(&self, peer_id: PeerId, uri: &str) -> StorageResult<Actions> {
        let uri = uri.parse().map_err(|err| {
            StorageError::service_error(format!("failed to parse peer URI: {err}"))
        })?;

        if self.peer_address_by_id.get(&peer_id) == Some(&uri) {
            return Ok(Actions::new());
        }

        Ok(vec![Action::AddPeer { peer_id, uri }])
    }

    pub fn plan_remove_peer(
        &self,
        context: &NodeContext,
        peer_id: PeerId,
    ) -> StorageResult<Actions> {
        let mut planned = self.clone();
        let mut actions = Actions::new();
        let mut collections: Vec<_> = self.collections.keys().cloned().collect();
        collections.sort();

        for collection in collections {
            let collection_actions =
                planned.plan_remove_peer_from_collection(context, &collection, peer_id)?;
            apply_actions(&mut planned, &collection_actions);
            actions.extend(collection_actions);
        }

        // Channel-service cleanup is applier-internal, so the action is still needed when
        // modeled peer state is already absent.
        actions.push(Action::RemovePeer { peer_id });

        Ok(actions)
    }

    fn plan_remove_peer_from_collection(
        &self,
        context: &NodeContext,
        collection: &str,
        peer_id: PeerId,
    ) -> StorageResult<Actions> {
        let state = self.collection(collection).expect("collection exists");
        let mut planned = self.clone();
        let mut actions = Actions::new();

        if let Some(resharding) = state
            .resharding
            .as_ref()
            .filter(|resharding| resharding.peer_id == peer_id)
        {
            let abort = self.plan_abort_resharding(
                context,
                collection.into(),
                &resharding.key(),
                true,
                AbortReshardingScope::default(),
            )?;
            apply_actions(&mut planned, &abort);
            actions.extend(abort);
        }

        let mut transfers: Vec<_> = planned
            .collection(collection)
            .expect("collection exists")
            .transfers
            .iter()
            .filter(|transfer| transfer.from == peer_id || transfer.to == peer_id)
            .map(ShardTransfer::key)
            .collect();
        transfers.sort_by_key(|&key| transfer_sort_key(key));

        for key in transfers {
            // An earlier resharding abort can unregister other related transfers
            let transfer = transfer_by_key(
                planned.collection(collection).expect("collection exists"),
                key,
            );

            if transfer.is_none() {
                continue;
            }

            let abort = planned.plan_abort_transfer(context, collection.into(), key)?;
            apply_actions(&mut planned, &abort);
            actions.extend(abort);
        }

        let mut shards: Vec<_> = planned
            .collection(collection)
            .expect("collection exists")
            .shards
            .iter()
            .filter_map(|(&shard_id, shard)| {
                shard.replicas.contains_key(&peer_id).then_some(shard_id)
            })
            .collect();
        shards.sort_unstable();

        actions.extend(shards.into_iter().map(|shard_id| Action::RemoveReplica {
            collection: collection.into(),
            shard_id,
            peer_id,
        }));

        Ok(actions)
    }
}

fn check_resharding_state(
    state: &ReshardState,
    key: &ReshardKey,
    expected_stage: ReshardingStage,
) -> StorageResult<()> {
    if !state.matches(key) {
        return Err(StorageError::bad_request(format!(
            "another resharding is in progress:\n{state:#?}"
        )));
    }

    if state.stage != expected_stage {
        return Err(StorageError::bad_request(format!(
            "expected resharding stage {expected_stage:?}, got {:?}",
            state.stage,
        )));
    }

    Ok(())
}

fn shard_ids_for_key(
    state: &collection::collection_state::State,
    shard_key: Option<&ShardKey>,
) -> Vec<ShardId> {
    let mut shard_ids: Vec<_> = match shard_key {
        Some(shard_key) => state
            .shards_key_mapping
            .get(shard_key)
            .into_iter()
            .flatten()
            .copied()
            .collect(),

        None => state
            .shards
            .keys()
            .copied()
            .filter(|&shard_id| shard_belongs_to_key(state, shard_id, None))
            .collect(),
    };

    shard_ids.sort_unstable();
    shard_ids
}

fn shard_belongs_to_key(
    state: &collection::collection_state::State,
    shard_id: ShardId,
    shard_key: Option<&ShardKey>,
) -> bool {
    match shard_key {
        Some(shard_key) => state
            .shards_key_mapping
            .get(shard_key)
            .is_some_and(|shard_ids| shard_ids.contains(&shard_id)),

        None => state
            .shards_key_mapping
            .values()
            .all(|shard_ids| !shard_ids.contains(&shard_id)),
    }
}

fn transfer_by_key(
    state: &collection::collection_state::State,
    key: ShardTransferKey,
) -> Option<&ShardTransfer> {
    state
        .transfers
        .iter()
        .find(|transfer| transfer.key() == key)
}

fn transfer_sort_key(key: ShardTransferKey) -> (ShardId, Option<ShardId>, PeerId, PeerId) {
    (key.shard_id, key.to_shard_id, key.from, key.to)
}

fn apply_actions(state: &mut ClusterState, actions: &[Action]) {
    for action in actions {
        state.apply_action(action);
    }
}

fn is_last_source_of_truth(
    replicas: &std::collections::HashMap<PeerId, ReplicaState>,
    peer_id: PeerId,
) -> bool {
    let active_peers: Vec<_> = replicas
        .iter()
        .filter_map(|(&peer_id, &state)| state.is_active().then_some(peer_id))
        .collect();

    if active_peers.is_empty()
        && let Some(state) = replicas.get(&peer_id)
        && matches!(state, ReplicaState::Initializing | ReplicaState::Listener)
    {
        return true;
    }

    active_peers.len() == 1 && active_peers.contains(&peer_id)
}

fn missing_transfer(key: ShardTransferKey) -> StorageError {
    StorageError::bad_request(format!(
        "There is no transfer for shard {} from {} to {}",
        key.shard_id, key.from, key.to,
    ))
}

fn initial_replica_state_for_transfer(
    state: &collection::collection_state::State,
    method: ShardTransferMethod,
) -> StorageResult<ReplicaState> {
    match method {
        ShardTransferMethod::StreamRecords => Ok(ReplicaState::Partial),
        ShardTransferMethod::Snapshot | ShardTransferMethod::WalDelta => Ok(ReplicaState::Recovery),
        ShardTransferMethod::ReshardingStreamRecords => {
            let direction = state
                .resharding
                .as_ref()
                .map(|resharding| resharding.direction)
                .ok_or_else(|| {
                    StorageError::bad_input(
                        "can't start resharding transfer, because resharding is not in progress",
                    )
                })?;

            match direction {
                ReshardingDirection::Up => Ok(ReplicaState::Resharding),
                ReshardingDirection::Down => Ok(ReplicaState::ReshardingScaleDown),
            }
        }
    }
}

/// Check that resharding targets the shard the API selects.
///
/// Scaling up targets the shard after the last one, across all shard keys.
/// Scaling down targets the last shard with auto sharding,
/// and a shard of the given shard key with custom sharding.
fn validate_resharding_target(
    state: &collection::collection_state::State,
    sharding_method: ShardingMethod,
    key: &ReshardKey,
) -> StorageResult<()> {
    if key.direction == ReshardingDirection::Down && sharding_method == ShardingMethod::Custom {
        let key_shard_ids = shard_ids_for_key(state, key.shard_key.as_ref());

        if !key_shard_ids.contains(&key.shard_id) {
            return Err(StorageError::bad_request(format!(
                "resharding down must target a shard of shard key {:?}, but targets shard {}",
                key.shard_key, key.shard_id,
            )));
        }

        return Ok(());
    }

    // When scaling up, Start creates the target shard before saving the resharding state.
    // If Start is replayed in between (after a crash or a failed write),
    // the target shard already exists, and must not count as the last shard.
    //
    // Start creates the target shard with exactly one replica,
    // in `Resharding` state on the target peer, so we check for that.
    let target_shard_is_already_created = key.direction == ReshardingDirection::Up
        && state.shards.get(&key.shard_id).is_some_and(|shard| {
            shard.replicas.get(&key.peer_id) == Some(&ReplicaState::Resharding)
                && shard.replicas.len() == 1
        });

    // Skip the target shard when calculating the last shard ID, if it's already created
    let last_shard_id = state
        .shards
        .keys()
        .copied()
        .filter(|&shard_id| !(shard_id == key.shard_id && target_shard_is_already_created))
        .max();

    let Some(last_shard_id) = last_shard_id else {
        return Err(StorageError::bad_request(
            "cannot reshard collection without shards",
        ));
    };

    let expected_shard_id = match key.direction {
        ReshardingDirection::Up => {
            // Scale-up must target `last_shard + 1`, and with auto sharding,
            // Start sets the shard count to `target_shard + 1`,
            // so `last_shard + 2` must fit into `u32`
            if last_shard_id > u32::MAX - 2 {
                return Err(StorageError::bad_request(format!(
                    "cannot add shard after shard {last_shard_id} by resharding up",
                )));
            }

            last_shard_id + 1
        }

        ReshardingDirection::Down => last_shard_id,
    };

    if key.shard_id != expected_shard_id {
        return Err(StorageError::bad_request(format!(
            "resharding {:?} must target shard {expected_shard_id}, but targets shard {}",
            key.direction, key.shard_id,
        )));
    }

    Ok(())
}

fn validate_transfer(
    transfer: &ShardTransfer,
    peer_addresses: &crate::types::PeerAddressById,
    state: &collection::collection_state::State,
) -> StorageResult<()> {
    let source_replicas = state
        .shards
        .get(&transfer.shard_id)
        .map(|shard| &shard.replicas);

    let Some(source_replicas) = source_replicas else {
        return Err(StorageError::bad_request(format!(
            "Shard {} does not exist",
            transfer.shard_id,
        )));
    };

    if !peer_addresses.contains_key(&transfer.from) {
        return Err(StorageError::bad_request(format!(
            "Peer {} does not exist",
            transfer.from,
        )));
    }
    if !peer_addresses.contains_key(&transfer.to) {
        return Err(StorageError::bad_request(format!(
            "Peer {} does not exist",
            transfer.to,
        )));
    }

    let is_active_or_resharding_scale_down = matches!(
        source_replicas.get(&transfer.from),
        Some(ReplicaState::Active | ReplicaState::ReshardingScaleDown),
    );

    if !is_active_or_resharding_scale_down {
        return Err(StorageError::bad_request(format!(
            "Shard {} is not active on peer {}",
            transfer.shard_id, transfer.from,
        )));
    }

    let destination_replicas = transfer
        .to_shard_id
        .and_then(|shard_id| state.shards.get(&shard_id))
        .map(|shard| &shard.replicas);

    let conflicting_transfer = check_transfer_conflicts(
        transfer,
        state
            .transfers
            .iter()
            .filter(|existing| existing.key() != transfer.key()),
    );

    if let Some(existing) = conflicting_transfer {
        return Err(StorageError::bad_request(format!(
            "Shard {} is already involved in transfer {} -> {}",
            transfer.shard_id, existing.from, existing.to,
        )));
    }

    let is_resharding = transfer.method == Some(ShardTransferMethod::ReshardingStreamRecords);

    let (transfer_kind, transfer_name) = if is_resharding {
        ("resharding", "Resharding")
    } else if transfer.filter.is_some() {
        ("filtered points", "Filtered")
    } else {
        if let Some(to_shard_id) = transfer.to_shard_id {
            return Err(StorageError::bad_request(format!(
                "Target shard {to_shard_id} can only be set for {:?} \
                 or filtered streaming records transfers",
                ShardTransferMethod::ReshardingStreamRecords,
            )));
        }

        return Ok(());
    };

    let Some(to_shard_id) = transfer.to_shard_id else {
        return Err(StorageError::bad_request(format!(
            "Target shard is not set for {transfer_kind} transfer",
        )));
    };

    let Some(destination_replicas) = destination_replicas else {
        return Err(StorageError::bad_request(format!(
            "Destination shard {to_shard_id} does not exist",
        )));
    };

    if transfer.shard_id == to_shard_id {
        return Err(StorageError::bad_request(format!(
            "Source and target shard must be different for {transfer_kind} transfer, both are \
             {to_shard_id}",
        )));
    }

    if destination_replicas.get(&transfer.to) == Some(&ReplicaState::Dead) {
        return Err(StorageError::bad_request(format!(
            "{transfer_name} shard transfer can't be started, because destination shard {}/{to_shard_id} is dead",
            transfer.to,
        )));
    }

    if !is_resharding {
        return Ok(());
    }

    check_resharding_destination(
        transfer.to,
        to_shard_id,
        destination_replicas.get(&transfer.to).copied(),
        state
            .resharding
            .as_ref()
            .map(|resharding| resharding.direction),
    )
    .map_err(StorageError::bad_request)?;

    let source_key = state
        .shards_key_mapping
        .iter()
        .find(|(_, shard_ids)| shard_ids.contains(&transfer.shard_id))
        .map(|(key, _)| key);

    let target_key = state
        .shards_key_mapping
        .iter()
        .find(|(_, shard_ids)| shard_ids.contains(&to_shard_id))
        .map(|(key, _)| key);

    if source_key != target_key {
        return Err(StorageError::bad_request(format!(
            "Source and target shard must have the same shard key, but they have \
             {source_key:?} and {target_key:?}",
        )));
    }

    Ok(())
}
