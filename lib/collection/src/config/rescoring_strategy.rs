use schemars::JsonSchema;
use segment::common::anonymize::Anonymize;
use serde::{Deserialize, Serialize};

/// How a search that rescores quantized results with the original vectors splits the rescoring
/// work across the segments of a shard.
///
/// Transitional setting: it lets existing collections keep their search results while new
/// collections use `by_shard`. It is expected to be deprecated in a future release.
#[derive(
    Debug, Deserialize, Serialize, JsonSchema, Anonymize, PartialEq, Eq, Hash, Clone, Copy,
)]
#[serde(rename_all = "snake_case")]
pub enum RescoringStrategy {
    /// Each segment returns up to `limit` points, raised to `hnsw_ef`, and rescores
    /// `oversampling` times that many candidates.
    /// A shard with many segments reads many more original vectors than
    /// `oversampling * limit`.
    ///
    /// Default for collections created before this setting existed.
    BySegment,
    /// `oversampling` applies to the shard: each segment returns its probabilistic share of
    /// `limit` and rescores its probabilistic share of `oversampling * limit` candidates.
    /// A segment whose share turns out too small is searched again without sampling.
    ///
    /// Default for new collections.
    ByShard,
}

impl RescoringStrategy {
    /// Strategy of a collection whose stored config, or create operation, predates this setting.
    pub const fn existing_collection_default() -> Self {
        Self::BySegment
    }

    /// Strategy of a collection created without an explicit one.
    pub const fn new_collection_default() -> Self {
        Self::ByShard
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CollectionParams;

    #[test]
    fn stored_config_without_the_setting_rescores_by_segment() {
        let params: CollectionParams = serde_json::from_str("{}").unwrap();
        assert_eq!(params.rescoring_strategy, RescoringStrategy::BySegment);
    }

    #[test]
    fn stored_setting_round_trips() {
        let mut params: CollectionParams = serde_json::from_str("{}").unwrap();
        params.rescoring_strategy = RescoringStrategy::ByShard;
        let json = serde_json::to_string(&params).unwrap();
        assert!(
            json.contains(r#""rescoring_strategy":"by_shard""#),
            "{json}"
        );
        let read: CollectionParams = serde_json::from_str(&json).unwrap();
        assert_eq!(read.rescoring_strategy, RescoringStrategy::ByShard);
    }
}
