use std::sync::Arc;

use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::CollectionConfigInternal;

/// Collection config shared between the collection, its shard replica sets and local shards.
#[derive(Clone, Debug)]
pub struct SharedCollectionConfig(Arc<RwLock<CollectionConfigInternal>>);

impl SharedCollectionConfig {
    pub fn new(config: CollectionConfigInternal) -> Self {
        Self(Arc::new(RwLock::new(config)))
    }

    pub async fn read(&self) -> RwLockReadGuard<'_, CollectionConfigInternal> {
        self.0.read().await
    }

    pub async fn write(&self) -> RwLockWriteGuard<'_, CollectionConfigInternal> {
        self.0.write().await
    }

    pub fn blocking_read(&self) -> RwLockReadGuard<'_, CollectionConfigInternal> {
        self.0.blocking_read()
    }
}
