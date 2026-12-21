use schemars::JsonSchema;
use segment::common::anonymize::Anonymize;
use serde::{Deserialize, Serialize};

/// How a search that rescores quantized results with the original vectors splits the rescoring
/// work across the segments of a shard.
///
/// Transitional setting: it lets existing collections keep their search results while new
/// collections use `by_shard`. It is expected to be deprecated in a future release.
///
/// * `auto` - Not chosen by the user: the strategy recommended by this Qdrant version,
///   `by_shard`. Default for new collections. Not shown in collection info.
///
/// * `by_segment` - Each segment returns up to `limit` points, raised to `hnsw_ef`, and
///   rescores `oversampling` times that many candidates. A shard with many segments reads many
///   more original vectors than `oversampling * limit`. Collections created before this setting
///   existed use it.
///
/// * `by_shard` - `oversampling` applies to the shard: each segment returns its probabilistic
///   share of `limit` and rescores its probabilistic share of `oversampling * limit` candidates.
///   A segment whose share turns out too small is searched again without sampling.
#[derive(
    Debug, Deserialize, Serialize, JsonSchema, Anonymize, PartialEq, Eq, Hash, Clone, Copy,
)]
#[serde(rename_all = "snake_case")]
pub enum RescoringStrategy {
    // Not chosen by the user: the strategy recommended by this Qdrant version, `by_shard`.
    //
    // Default for new collections. Not shown in collection info.
    Auto,
    // Each segment returns up to `limit` points, raised to `hnsw_ef`, and rescores
    // `oversampling` times that many candidates.
    // A shard with many segments reads many more original vectors than
    // `oversampling * limit`.
    //
    // Collections created before this setting existed use it.
    BySegment,
    // `oversampling` applies to the shard: each segment returns its probabilistic share of
    // `limit` and rescores its probabilistic share of `oversampling * limit` candidates.
    // A segment whose share turns out too small is searched again without sampling.
    ByShard,
}

/// The strategy a search actually runs with, once `auto` is resolved.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum EffectiveRescoringStrategy {
    BySegment,
    ByShard,
}

impl RescoringStrategy {
    /// Strategy of a collection whose stored config, or create operation, predates this setting.
    pub const fn existing_collection_default() -> Self {
        Self::BySegment
    }

    /// Strategy of a collection created without an explicit one.
    pub const fn new_collection_default() -> Self {
        Self::Auto
    }

    /// The strategy a search runs with.
    pub const fn effective(self) -> EffectiveRescoringStrategy {
        match self {
            Self::Auto | Self::ByShard => EffectiveRescoringStrategy::ByShard,
            Self::BySegment => EffectiveRescoringStrategy::BySegment,
        }
    }

    /// The value collection info shows: `None` for `auto`, so collections that keep the
    /// recommended strategy don't list this transitional setting.
    pub const fn shown_in_info(self) -> Option<Self> {
        match self {
            Self::Auto => None,
            Self::BySegment | Self::ByShard => Some(self),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CollectionConfigInternal;

    /// Stored config as an older version writes it: without `rescoring_strategy`
    fn stored_config_without_strategy() -> serde_json::Value {
        let config = crate::tests::fixtures::create_collection_config();
        let mut json = serde_json::to_value(&config).unwrap();
        json.as_object_mut().unwrap().remove("rescoring_strategy");
        json
    }

    #[test]
    fn stored_config_without_the_setting_rescores_by_segment() {
        let config: CollectionConfigInternal =
            serde_json::from_value(stored_config_without_strategy()).unwrap();
        assert_eq!(config.rescoring_strategy, RescoringStrategy::BySegment);
    }

    #[test]
    fn every_stored_setting_round_trips() {
        for strategy in [
            RescoringStrategy::Auto,
            RescoringStrategy::BySegment,
            RescoringStrategy::ByShard,
        ] {
            let mut config: CollectionConfigInternal =
                serde_json::from_value(stored_config_without_strategy()).unwrap();
            config.rescoring_strategy = strategy;
            let json = serde_json::to_value(&config).unwrap();
            // Always written, `auto` included: a missing field means an older collection
            assert!(json.get("rescoring_strategy").is_some(), "{json}");
            let read: CollectionConfigInternal = serde_json::from_value(json).unwrap();
            assert_eq!(read.rescoring_strategy, strategy);
        }
    }

    #[test]
    fn auto_is_hidden_from_info_and_searches_by_shard() {
        assert_eq!(RescoringStrategy::Auto.shown_in_info(), None);
        assert_eq!(
            RescoringStrategy::BySegment.shown_in_info(),
            Some(RescoringStrategy::BySegment),
        );
        assert_eq!(
            RescoringStrategy::ByShard.shown_in_info(),
            Some(RescoringStrategy::ByShard),
        );
        assert_eq!(
            RescoringStrategy::Auto.effective(),
            EffectiveRescoringStrategy::ByShard,
        );
    }
}
