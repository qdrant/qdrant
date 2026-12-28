use std::collections::HashMap;

use segment::types::VectorNameBuf;
use shard::optimizers::config::LargeSegmentConfig;

use super::shard::EdgeConfig;
use super::vectors::EdgeVectorParams;

/// Vectors a new segment holds at least `threshold_bytes` of are built with these params.
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeLargeSegment {
    pub threshold_bytes: usize,
    pub vectors: HashMap<VectorNameBuf, EdgeVectorParams>,
}

impl EdgeLargeSegment {
    pub(crate) fn optimizer_config(&self, config: &EdgeConfig) -> LargeSegmentConfig {
        let Self {
            threshold_bytes,
            vectors,
        } = self;
        LargeSegmentConfig {
            threshold_bytes: *threshold_bytes,
            dense_vectors: vectors
                .iter()
                .map(|(name, params)| (name.clone(), config.dense_vector_optimizer_config(params)))
                .collect(),
        }
    }
}
