use std::collections::HashSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use ahash::AHashMap;
use api::rest::BatchErrorMode;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::budget::ResourceBudget;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, NamedQuery, VectorInternal};
use segment::data_types::with_prefetch_scores::WithPrefetchScores;
use segment::json_path::JsonPath;
use segment::types::{Distance, WithPayloadInterface, WithVector};
use shard::query::query_enum::QueryEnum;
use tempfile::Builder;

use crate::collection::Collection;
use crate::collection::distance_matrix::CollectionSearchMatrixRequest;
use crate::config::{CollectionConfigInternal, CollectionParams, ShardingMethod, WalConfig};
use crate::grouping::GroupBy;
use crate::grouping::group_by::{GroupRequest, SourceRequest};
use crate::operations::shard_selector_internal::ShardSelectorInternal;
use crate::operations::shared_storage_config::SharedStorageConfig;
use crate::operations::types::VectorsConfig;
use crate::operations::universal_query::collection_query::{
    CollectionPrefetch, CollectionQueryRequest, Query, VectorInputInternal, VectorQuery,
};
use crate::operations::universal_query::shard_query::{
    FusionInternal, ScoringQuery, ShardPrefetch, ShardQueryRequest,
};
use crate::operations::vector_params_builder::VectorParamsBuilder;
use crate::optimizers_builder::OptimizersConfig;
use crate::shards::channel_service::ChannelService;
use crate::shards::collection_shard_distribution::CollectionShardDistribution;
use crate::shards::shard::{PeerId, ShardId};

const DIM: u64 = 2;
const PEER_ID: u64 = 1;

async fn custom_sharded_collection(shards: AHashMap<ShardId, HashSet<PeerId>>) -> Collection {
    let wal_config = WalConfig {
        wal_capacity_mb: 1,
        wal_segments_ahead: 0,
        wal_retain_closed: 1,
    };

    let collection_params = CollectionParams {
        vectors: VectorsConfig::Single(VectorParamsBuilder::new(DIM, Distance::Dot).build()),
        shard_number: NonZeroU32::new(1).unwrap(),
        sharding_method: Some(ShardingMethod::Custom),
        replication_factor: NonZeroU32::new(1).unwrap(),
        write_consistency_factor: NonZeroU32::new(1).unwrap(),
        ..CollectionParams::empty()
    };

    let config = CollectionConfigInternal {
        params: collection_params,
        optimizer_config: OptimizersConfig::fixture(),
        wal_config,
        hnsw_config: Default::default(),
        quantization_config: Default::default(),
        strict_mode_config: Default::default(),
        uuid: None,
        metadata: None,
        created_at: None,
        rescoring_strategy: crate::config::RescoringStrategy::Auto,
    };

    let collection_dir = Builder::new().prefix("test_collection").tempdir().unwrap();
    let snapshots_path = Builder::new().prefix("test_snapshots").tempdir().unwrap();

    Collection::new(
        "test".to_string(),
        PEER_ID,
        collection_dir.path(),
        snapshots_path.path(),
        &config,
        Arc::new(SharedStorageConfig::default()),
        CollectionShardDistribution { shards },
        None,
        ChannelService::default(),
        Arc::new(|_, _, _| {}),
        Arc::new(|_| {}),
        Arc::new(|_, _| {}),
        None,
        None,
        ResourceBudget::default(),
        None,
    )
    .await
    .unwrap()
}

fn sample_shard_query() -> ShardQueryRequest {
    ShardQueryRequest {
        prefetches: vec![],
        query: Some(ScoringQuery::Vector(QueryEnum::Nearest(
            NamedQuery::default_dense(vec![1.0, 0.0]),
        ))),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    }
}

fn sample_shard_fusion_query() -> ShardQueryRequest {
    ShardQueryRequest {
        prefetches: vec![
            ShardPrefetch {
                prefetches: vec![],
                query: Some(ScoringQuery::Vector(QueryEnum::Nearest(
                    NamedQuery::default_dense(vec![1.0, 0.0]),
                ))),
                filter: None,
                params: None,
                limit: 5,
                score_threshold: None,
            },
            ShardPrefetch {
                prefetches: vec![],
                query: Some(ScoringQuery::Vector(QueryEnum::Nearest(
                    NamedQuery::default_dense(vec![0.0, 1.0]),
                ))),
                filter: None,
                params: None,
                limit: 5,
                score_threshold: None,
            },
        ],
        query: Some(ScoringQuery::Fusion(FusionInternal::Rrf {
            k: 60,
            weights: None,
        })),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    }
}

fn sample_collection_query() -> CollectionQueryRequest {
    CollectionQueryRequest {
        prefetch: vec![],
        query: Some(Query::Vector(VectorQuery::Nearest(
            VectorInputInternal::Vector(VectorInternal::Dense(vec![1.0, 0.0])),
        ))),
        using: DEFAULT_VECTOR_NAME.to_owned(),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        lookup_from: None,
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    }
}

fn sample_collection_fusion_query() -> CollectionQueryRequest {
    CollectionQueryRequest {
        prefetch: vec![
            CollectionPrefetch {
                prefetch: vec![],
                query: Some(Query::Vector(VectorQuery::Nearest(
                    VectorInputInternal::Vector(VectorInternal::Dense(vec![1.0, 0.0])),
                ))),
                using: DEFAULT_VECTOR_NAME.to_owned(),
                filter: None,
                score_threshold: None,
                limit: 5,
                params: None,
                lookup_from: None,
            },
            CollectionPrefetch {
                prefetch: vec![],
                query: Some(Query::Vector(VectorQuery::Nearest(
                    VectorInputInternal::Vector(VectorInternal::Dense(vec![0.0, 1.0])),
                ))),
                using: DEFAULT_VECTOR_NAME.to_owned(),
                filter: None,
                score_threshold: None,
                limit: 5,
                params: None,
                lookup_from: None,
            },
        ],
        query: Some(Query::Fusion(FusionInternal::Rrf {
            k: 60,
            weights: None,
        })),
        using: DEFAULT_VECTOR_NAME.to_owned(),
        filter: None,
        score_threshold: None,
        limit: 5,
        offset: 0,
        params: None,
        with_vector: WithVector::Bool(false),
        with_payload: WithPayloadInterface::Bool(false),
        lookup_from: None,
        with_prefetch_scores: WithPrefetchScores::DISABLED,
    }
}

#[tokio::test]
async fn test_query_apis_with_no_selected_shards() {
    let empty_custom_collection = custom_sharded_collection(AHashMap::new()).await;

    let points = empty_custom_collection
        .query(
            sample_shard_query(),
            None,
            None,
            ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());

    let batch = empty_custom_collection
        .query_batch_with_error_mode(
            vec![
                (sample_collection_query(), ShardSelectorInternal::All),
                (sample_collection_fusion_query(), ShardSelectorInternal::All),
            ],
            |_| async { None },
            None,
            None,
            None,
            BatchErrorMode::FailBatch,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch[0].as_ref().unwrap().is_empty());
    assert!(batch[1].as_ref().unwrap().is_empty());

    let internal_batch = empty_custom_collection
        .query_batch_internal(
            vec![sample_shard_query(), sample_shard_fusion_query()],
            &ShardSelectorInternal::All,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(internal_batch, vec![vec![vec![]], vec![vec![], vec![]]]);

    let groups = GroupBy::new(
        GroupRequest {
            source: SourceRequest::Query(sample_collection_query()),
            group_by: JsonPath::new("tenant"),
            group_size: 2,
            limit: 5,
            with_lookup: None,
        },
        &empty_custom_collection,
        |_| async { None },
    )
    .execute()
    .measured(AmbientContext::new())
    .await
    .unwrap();
    assert!(groups.is_empty());

    let matrix = empty_custom_collection
        .search_points_matrix(
            CollectionSearchMatrixRequest {
                sample_size: 10,
                limit_per_sample: 3,
                filter: None,
                using: DEFAULT_VECTOR_NAME.to_owned(),
            },
            ShardSelectorInternal::All,
            None,
            None,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(matrix.sample_ids.is_empty());
    assert!(matrix.nearests.is_empty());

    // Explicit empty shard-key selector on a non-empty collection also resolves zero shards.
    let non_empty_collection =
        custom_sharded_collection(AHashMap::from([(0, HashSet::from([PEER_ID]))])).await;
    let empty_keys_selector = ShardSelectorInternal::ShardKeys(vec![]);

    let points = non_empty_collection
        .query(
            sample_shard_query(),
            None,
            None,
            empty_keys_selector.clone(),
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert!(points.is_empty());

    let internal_batch = non_empty_collection
        .query_batch_internal(
            vec![sample_shard_query(), sample_shard_fusion_query()],
            &empty_keys_selector,
            None,
        )
        .measured(AmbientContext::new())
        .await
        .unwrap();
    assert_eq!(internal_batch, vec![vec![vec![]], vec![vec![], vec![]]]);
}
