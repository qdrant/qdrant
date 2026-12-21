use std::sync::Arc;

use super::replica_set_state::ReplicaState;
use crate::shards::shard::{PeerId, ShardId};
use crate::shards::transfer::ShardTransfer;

/// Callback that proposes to change the state of a replica, if the replica is in `from_state`.
///
/// The target state is captured by the callback.
#[derive(Clone)]
pub struct ChangePeerFromState(Arc<dyn Fn(PeerId, ShardId, Option<ReplicaState>) + Send + Sync>);

impl ChangePeerFromState {
    pub fn new(
        callback: impl Fn(PeerId, ShardId, Option<ReplicaState>) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, peer_id: PeerId, shard_id: ShardId, from_state: Option<ReplicaState>) {
        (self.0)(peer_id, shard_id, from_state)
    }
}

/// Callback that proposes to change the state of a replica.
///
/// The target state and the expected current state are captured by the callback.
#[derive(Clone)]
pub struct ChangePeerState(Arc<dyn Fn(PeerId, ShardId) + Send + Sync>);

impl ChangePeerState {
    pub fn new(callback: impl Fn(PeerId, ShardId) + Send + Sync + 'static) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, peer_id: PeerId, shard_id: ShardId) {
        (self.0)(peer_id, shard_id)
    }
}

/// Callback that proposes to abort a shard transfer, with the given reason.
#[derive(Clone)]
#[expect(clippy::type_complexity)]
pub struct AbortShardTransferCallback(Arc<dyn Fn(ShardTransfer, &str) + Send + Sync>);

impl AbortShardTransferCallback {
    pub fn new(callback: impl Fn(ShardTransfer, &str) + Send + Sync + 'static) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, transfer: ShardTransfer, reason: &str) {
        (self.0)(transfer, reason)
    }
}
