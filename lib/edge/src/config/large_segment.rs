use std::collections::HashMap;

use segment::common::operation_error::{OperationError, OperationResult};
use segment::types::VectorNameBuf;
use shard::optimizers::config::LargeSegmentConfig;

use super::shard::EdgeConfig;
use super::vectors::EdgeVectorParams;

/// Vectors an indexed new segment holds at least `threshold_bytes` of (available original vectors,
/// summed over the sources) are built with these params instead of the shard's.
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeLargeSegment {
    pub threshold_bytes: usize,
    pub vectors: HashMap<VectorNameBuf, EdgeVectorParams>,
}

impl EdgeLargeSegment {
    pub(crate) fn optimizer_config(
        &self,
        config: &EdgeConfig,
    ) -> OperationResult<LargeSegmentConfig> {
        let Self {
            threshold_bytes,
            vectors,
        } = self;
        let dense_vectors = vectors
            .iter()
            .map(|(name, params)| {
                let Some(shard_params) = config.vectors.get(name) else {
                    return Err(OperationError::validation_error(format!(
                        "large segment vector `{name}` is not a dense vector of the shard"
                    )));
                };
                // A segment that changes these could not be opened with the shard's config
                if params.size != shard_params.size
                    || params.distance != shard_params.distance
                    || params.datatype != shard_params.datatype
                    || params.multivector_config != shard_params.multivector_config
                {
                    return Err(OperationError::validation_error(format!(
                        "large segment vector `{name}` must keep the shard's size, distance, datatype and multivector config"
                    )));
                }
                Ok((name.clone(), config.dense_vector_optimizer_config(params)))
            })
            .collect::<OperationResult<_>>()?;
        Ok(LargeSegmentConfig {
            threshold_bytes: *threshold_bytes,
            dense_vectors,
        })
    }
}
