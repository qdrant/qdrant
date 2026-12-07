//! Generations as a shard reports them, in cluster info and telemetry.

use schemars::JsonSchema;
use segment::types::SeqNumberType;
use serde::{Deserialize, Serialize};

use super::{Generation, ShardGenerations};

/// Generations of a shard, with the version they were judged against. Both are needed to tell how
/// much history two replicas share.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ShardGenerationsInfo {
    /// Highest segment version of the shard
    pub version: SeqNumberType,
    /// Generations of the shard, oldest first, without an empty last generation. Each covers the
    /// versions above its start, up to the start of the next one, or up to `version` for the last.
    #[schemars(with = "Vec<Generation>")]
    pub generations: ShardGenerations,
}

impl ShardGenerationsInfo {
    /// Info of a shard with `generations`, at `version`.
    pub fn new(generations: &ShardGenerations, version: SeqNumberType) -> Self {
        Self {
            version,
            generations: generations.visible(version),
        }
    }
}
