use std::sync::Arc;

use shard::wal::SerdeWal;
use tokio::sync::{Mutex, MutexGuard, OwnedMutexGuard};

use crate::operations::OperationWithClockTag;

/// WAL of a local shard, shared between the shard, its update handler and the update workers.
#[derive(Clone)]
pub struct LockedWal(Arc<Mutex<SerdeWal<OperationWithClockTag>>>);

impl LockedWal {
    pub fn new(wal: SerdeWal<OperationWithClockTag>) -> Self {
        Self(Arc::new(Mutex::new(wal)))
    }

    pub async fn lock(&self) -> MutexGuard<'_, SerdeWal<OperationWithClockTag>> {
        self.0.lock().await
    }

    pub async fn lock_owned(&self) -> OwnedMutexGuard<SerdeWal<OperationWithClockTag>> {
        Arc::clone(&self.0).lock_owned().await
    }

    pub fn blocking_lock(&self) -> MutexGuard<'_, SerdeWal<OperationWithClockTag>> {
        self.0.blocking_lock()
    }

    pub fn blocking_lock_owned(&self) -> OwnedMutexGuard<SerdeWal<OperationWithClockTag>> {
        Arc::clone(&self.0).blocking_lock_owned()
    }

    /// Whether `guard` is a lock on this WAL.
    pub fn is_locked_by(&self, guard: &MutexGuard<'_, SerdeWal<OperationWithClockTag>>) -> bool {
        std::ptr::eq(MutexGuard::mutex(guard), Arc::as_ptr(&self.0))
    }
}
