use segment::types::VectorName;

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

    /// Reject a collection with more vectors, dense and sparse together, than
    /// `storage.limits.max_named_vectors` allows.
    ///
    /// Like [`Self::check_shard_number_limit`], check this before proposing an operation.
    pub fn check_named_vector_limit(&self, vector_count: usize) -> Result<(), StorageError> {
        if let Some(max_named_vectors) = self.storage_config.limits.max_named_vectors
            && vector_count > max_named_vectors
        {
            return Err(StorageError::bad_request(format!(
                "Number of vectors {vector_count} exceeds the limit of {max_named_vectors}, \
                 set by `storage.limits.max_named_vectors` in the configuration",
            )));
        }
        Ok(())
    }

    /// Reject adding a vector to a collection that already has as many vectors as
    /// `storage.limits.max_named_vectors` allows.
    ///
    /// A vector that already exists passes: creating it again is a no-op, or fails later on its
    /// config.
    pub async fn check_named_vector_limit_for_new_vector(
        &self,
        collection_name: &str,
        vector_name: &VectorName,
    ) -> Result<(), StorageError> {
        if self.storage_config.limits.max_named_vectors.is_none() {
            return Ok(());
        }

        let collection = self.get_collection_unchecked(collection_name).await?;
        let params = collection.config().await.params;
        let sparse_vectors = params.sparse_vectors.unwrap_or_default();

        if params.vectors.get_params(vector_name).is_some()
            || sparse_vectors.contains_key(vector_name)
        {
            return Ok(());
        }

        self.check_named_vector_limit(params.vectors.vectors_num() + sparse_vectors.len() + 1)
    }
}
