use std::sync::Arc;

use crate::shards::CollectionId;
use crate::shards::transfer::ShardTransfer;

/// Callback that proposes to start a shard transfer.
#[derive(Clone)]
pub struct RequestShardTransfer(Arc<dyn Fn(ShardTransfer) + Send + Sync>);

impl RequestShardTransfer {
    pub fn new(callback: impl Fn(ShardTransfer) + Send + Sync + 'static) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, transfer: ShardTransfer) {
        (self.0)(transfer)
    }
}

/// Callback that proposes to abort a shard transfer of the given collection, with the given reason.
#[derive(Clone)]
#[expect(clippy::type_complexity)]
pub struct OnTransferFailure(Arc<dyn Fn(ShardTransfer, CollectionId, &str) + Send + Sync>);

impl OnTransferFailure {
    pub fn new(
        callback: impl Fn(ShardTransfer, CollectionId, &str) + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, transfer: ShardTransfer, collection_id: CollectionId, reason: &str) {
        (self.0)(transfer, collection_id, reason)
    }
}

/// Callback that proposes to finish a shard transfer of the given collection.
#[derive(Clone)]
pub struct OnTransferSuccess(Arc<dyn Fn(ShardTransfer, CollectionId) + Send + Sync>);

impl OnTransferSuccess {
    pub fn new(callback: impl Fn(ShardTransfer, CollectionId) + Send + Sync + 'static) -> Self {
        Self(Arc::new(callback))
    }

    pub fn call(&self, transfer: ShardTransfer, collection_id: CollectionId) {
        (self.0)(transfer, collection_id)
    }
}
