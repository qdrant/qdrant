use std::sync::Arc;

use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Lock that blocks updates of a local shard during critical sections
/// that are not compatible with updates.
///
/// Updates take the write lock. Critical sections take the read lock.
///
/// Currently used for:
///
/// * Blocking updates during scroll + retrieve operations
///   Consistency of scroll operations is especially important for internal processes like
///   re-sharding and shard transfer, so explicit lock for those operations is required.
#[derive(Clone, Debug, Default)]
pub struct UpdateOperationLock(Arc<RwLock<()>>);

impl UpdateOperationLock {
    pub fn new() -> Self {
        Self::default()
    }

    /// Block updates until the guard is dropped.
    pub async fn read(&self) -> RwLockReadGuard<'_, ()> {
        self.0.read().await
    }

    /// Take the lock for an update operation.
    pub fn blocking_write(&self) -> RwLockWriteGuard<'_, ()> {
        self.0.blocking_write()
    }
}
