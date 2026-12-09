use super::TableOfContent;
use crate::content_manager::errors::StorageError;

impl TableOfContent {
    /// Reject a request that would create more shards at once than
    /// `storage.limits.max_shard_number` allows.
    ///
    /// Check this before an operation is proposed to consensus, not while applying it: peers may
    /// be configured differently, and must not disagree on whether a committed operation applies.
    pub fn check_shard_number_limit(&self, shard_number: u32) -> Result<(), StorageError> {
        if let Some(max_shard_number) = self.storage_config.limits.max_shard_number
            && shard_number > max_shard_number
        {
            return Err(StorageError::bad_request(format!(
                "Shard number {shard_number} exceeds the limit of {max_shard_number}, \
                 set by `storage.limits.max_shard_number` in the configuration",
            )));
        }
        Ok(())
    }
}
