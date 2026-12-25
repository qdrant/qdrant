use collection::collection::Collection;
use collection::grouping::group_by::{GroupRequest, SourceRequest};
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::WriteOrdering;
use collection::operations::types::{RecommendRequestInternal, UpdateStatus};
use common::ambient::AmbientFutureExt;
use itertools::Itertools;
use rand::RngExt;
use rand::distr::Uniform;
use rand::rngs::ThreadRng;
use segment::data_types::vectors::DenseVector;
use segment::json_path::JsonPath;
use segment::types::{Filter, WithPayloadInterface, WithVector};
use serde_json::json;

use crate::common::simple_collection_fixture;

fn rand_dense_vector(rng: &mut ThreadRng, size: usize) -> DenseVector {
    rng.sample_iter(Uniform::new(0.4, 0.6).unwrap())
        .take(size)
        .collect()
}

mod group_by {
    use api::rest::SearchRequestInternal;
    use collection::grouping::GroupBy;
    use collection::operations::point_ops::{
        BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    };
    use common::ambient::AmbientContext;
    use segment::payload_json;

    use super::*;

    struct Resources {
        request: GroupRequest,
        collection: Collection,
    }

    async fn setup(docs: u64, chunks: u64) -> Resources {
        let mut rng = rand::rng();

        let source = SourceRequest::Search(SearchRequestInternal {
            vector: vec![0.5, 0.5, 0.5, 0.5].into(),
            filter: None,
            params: None,
            limit: 4,
            offset: None,
            with_payload: None,
            with_vector: None,
            score_threshold: None,
        });

        let request = GroupRequest::with_limit_from_request(source, JsonPath::new("docId"), 3);

        let collection_dir = tempfile::Builder::new()
            .prefix("collection")
            .tempdir()
            .unwrap();

        let collection = simple_collection_fixture(collection_dir.path(), 1).await;

        let batch = BatchPersisted {
            ids: (0..docs * chunks).map(u64::into).collect_vec(),
            vectors: BatchVectorStructPersisted::Single(
                (0..docs * chunks)
                    .map(|_| rand_dense_vector(&mut rng, 4))
                    .collect_vec(),
            ),
            payloads: (0..docs)
                .flat_map(|x| {
                    (0..chunks).map(move |_| {
                        Some(payload_json! { "docId": x , "other_stuff": x.to_string() + "foo" })
                    })
                })
                .collect_vec()
                .into(),
        };

        let insert_points = CollectionUpdateOperations::PointOperation(
            PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
        );

        let insert_result = collection
            .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
            .measured(AmbientContext::new())
            .await
            .expect("insert failed");

        assert_eq!(insert_result.status, UpdateStatus::Completed);

        Resources {
            request,
            collection,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn searching() {
        let resources = setup(16, 8).await;

        let group_by = GroupBy::new(
            resources.request.clone(),
            &resources.collection,
            |_| async { unreachable!() },
        );

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        let group_req = resources.request;

        assert_eq!(result.len(), group_req.limit);
        assert_eq!(result[0].hits.len(), group_req.group_size);

        // is sorted?
        let mut last_group_best_score = f32::MAX;
        for group in result {
            assert!(group.hits[0].score <= last_group_best_score);
            last_group_best_score = group.hits[0].score;

            let mut last_score = f32::MAX;
            for hit in group.hits {
                assert!(hit.score <= last_score);
                last_score = hit.score;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn recommending() {
        let resources = setup(16, 8).await;

        let request = GroupRequest::with_limit_from_request(
            SourceRequest::Recommend(RecommendRequestInternal {
                strategy: Default::default(),
                filter: None,
                params: None,
                limit: 4,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
                positive: vec![1.into(), 2.into(), 3.into()],
                negative: Vec::new(),
                using: None,
                lookup_from: None,
            }),
            JsonPath::new("docId"),
            2,
        );

        let group_by = GroupBy::new(request.clone(), &resources.collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), request.limit);

        let mut last_group_best_score = f32::MAX;
        for group in result {
            assert_eq!(group.hits.len(), request.group_size);

            // is sorted?
            assert!(group.hits[0].score <= last_group_best_score);
            last_group_best_score = group.hits[0].score;

            let mut last_score = f32::MAX;
            for hit in group.hits {
                assert!(hit.score <= last_score);
                last_score = hit.score;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn with_filter() {
        let resources = setup(16, 8).await;

        let filter: Filter = serde_json::from_value(json!({
            "must": [
                {
                    "key": "docId",
                    "range": {
                        "gte": 1,
                        "lte": 2
                    }
                }
            ]
        }))
        .unwrap();

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: Some(filter.clone()),
                params: None,
                limit: 4,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            3,
        );

        let group_by = GroupBy::new(group_by_request, &resources.collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn with_payload_and_vectors() {
        let resources = setup(16, 8).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 4,
                offset: None,
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: Some(WithVector::Bool(true)),
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            3,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &resources.collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), 4);

        for group in result {
            assert_eq!(group.hits.len(), group_by_request.group_size);
            assert!(group.hits[0].payload.is_some());
            assert!(group.hits[0].vector.is_some());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_by_string_field() {
        let Resources { collection, .. } = setup(16, 8).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 4,
                offset: None,
                with_payload: Some(WithPayloadInterface::Bool(true)),
                with_vector: Some(WithVector::Bool(true)),
                score_threshold: None,
            }),
            JsonPath::new("other_stuff"),
            3,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), 4);

        for group in result {
            assert_eq!(group.hits.len(), group_by_request.group_size);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn zero_group_size() {
        let Resources { collection, .. } = setup(16, 8).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 4,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            0,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn zero_limit_groups() {
        let Resources { collection, .. } = setup(16, 8).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 0,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            3,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn big_limit_groups() {
        let Resources { collection, .. } = setup(1000, 5).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 500,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            3,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), group_by_request.limit);

        for group in result {
            assert_eq!(group.hits.len(), group_by_request.group_size);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn big_group_size_groups() {
        let Resources { collection, .. } = setup(10, 500).await;

        let group_by_request = GroupRequest::with_limit_from_request(
            SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 3,
                offset: None,
                with_payload: None,
                with_vector: None,
                score_threshold: None,
            }),
            JsonPath::new("docId"),
            400,
        );

        let group_by = GroupBy::new(group_by_request.clone(), &collection, |_| async {
            unreachable!()
        });

        let result = group_by.execute().measured(AmbientContext::new()).await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), group_by_request.limit);

        for group in result {
            assert_eq!(group.hits.len(), group_by_request.group_size);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_by_with_indexed_keys_matches_unindexed() {
        use collection::operations::universal_query::collection_query::CollectionQueryRequest;
        use segment::data_types::groups::GroupId;
        use segment::data_types::vectors::DEFAULT_VECTOR_NAME;
        use segment::types::{PayloadFieldSchema, PayloadSchemaType};

        let mut rng = rand::rng();
        let collection_dir = tempfile::Builder::new()
            .prefix("collection_indexed")
            .tempdir()
            .unwrap();
        let indexed_collection = simple_collection_fixture(collection_dir.path(), 1).await;

        let unindexed_dir = tempfile::Builder::new()
            .prefix("collection_unindexed")
            .tempdir()
            .unwrap();
        let unindexed_collection = simple_collection_fixture(unindexed_dir.path(), 1).await;

        let vectors = (0..12)
            .map(|_| rand_dense_vector(&mut rng, 4))
            .collect_vec();
        let payloads = (0..12)
            .map(|i| {
                let doc_id: i64 = match i % 4 {
                    0 => -5,
                    1 => 0,
                    2 => 7,
                    _ => 42,
                };
                let kw = format!("tag_{}", i % 3);
                let nested = vec![json!({"k": format!("n_{}", i % 2)})];
                Some(payload_json! {
                    "docId": doc_id,
                    "kw": kw,
                    "items": nested,
                    "other_stuff": format!("extra_{i}"),
                })
            })
            .collect_vec();

        for coll in [&indexed_collection, &unindexed_collection] {
            let batch = BatchPersisted {
                ids: (0..12u64).map(u64::into).collect_vec(),
                vectors: BatchVectorStructPersisted::Single(vectors.clone()),
                payloads: payloads.clone().into(),
            };
            let insert_points = CollectionUpdateOperations::PointOperation(
                PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
            );
            let res = coll
                .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
                .measured(AmbientContext::new())
                .await
                .unwrap();
            assert_eq!(res.status, UpdateStatus::Completed);
        }

        indexed_collection
            .create_payload_index_with_wait(
                JsonPath::new("docId"),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
                true,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        indexed_collection
            .create_payload_index_with_wait(
                JsonPath::new("kw"),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
                true,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        indexed_collection
            .create_payload_index_with_wait(
                JsonPath::new("items[].k"),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
                true,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();

        let normalize_unordered = |groups: &[collection::operations::types::PointGroup]| {
            let mut out = groups
                .iter()
                .map(|g| {
                    let mut hits = g
                        .hits
                        .iter()
                        .map(|h| (h.id, h.payload.clone()))
                        .collect_vec();
                    hits.sort_by_key(|(id, _)| *id);
                    (g.id.clone(), hits)
                })
                .collect_vec();
            out.sort_by(|(a, _), (b, _)| format!("{a:?}").cmp(&format!("{b:?}")));
            out
        };

        for (field, expected_groups) in [
            (
                "docId",
                vec![
                    GroupId::from(42u64),
                    GroupId::from(7u64),
                    GroupId::from(0u64),
                    GroupId::from(-5i64),
                ],
            ),
            (
                "kw",
                vec![
                    GroupId::from("tag_0"),
                    GroupId::from("tag_1"),
                    GroupId::from("tag_2"),
                ],
            ),
            (
                "items[].k",
                vec![GroupId::from("n_0"), GroupId::from("n_1")],
            ),
        ] {
            let source_search = || {
                SourceRequest::Search(SearchRequestInternal {
                    vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                    filter: None,
                    params: None,
                    limit: 10,
                    offset: None,
                    with_payload: Some(WithPayloadInterface::Fields(vec![JsonPath::new(
                        "other_stuff",
                    )])),
                    with_vector: None,
                    score_threshold: None,
                })
            };
            let req_search =
                GroupRequest::with_limit_from_request(source_search(), JsonPath::new(field), 3);
            let indexed_res = GroupBy::new(req_search.clone(), &indexed_collection, |_| async {
                unreachable!()
            })
            .execute()
            .measured(AmbientContext::new())
            .await
            .unwrap();
            let unindexed_res = GroupBy::new(req_search, &unindexed_collection, |_| async {
                unreachable!()
            })
            .execute()
            .measured(AmbientContext::new())
            .await
            .unwrap();
            assert_eq!(
                normalize_unordered(&indexed_res),
                normalize_unordered(&unindexed_res)
            );
            for expected in &expected_groups {
                assert!(indexed_res.iter().any(|g| &g.id == expected));
            }
            for hit in indexed_res.iter().flat_map(|g| &g.hits) {
                let payload = hit.payload.as_ref().unwrap();
                assert!(payload.0.contains_key("other_stuff"));
            }

            // Also cover the scroll leaf path via universal query scroll (query: None).
            let source_scroll = SourceRequest::Query(CollectionQueryRequest {
                prefetch: vec![],
                query: None,
                using: DEFAULT_VECTOR_NAME.to_owned(),
                filter: None,
                score_threshold: None,
                params: None,
                limit: 12,
                offset: 0,
                with_vector: WithVector::Bool(false),
                with_payload: WithPayloadInterface::Bool(false),
                lookup_from: None,
                with_prefetch_scores:
                    segment::data_types::with_prefetch_scores::WithPrefetchScores::DISABLED,
            });
            let mut req_scroll =
                GroupRequest::with_limit_from_request(source_scroll, JsonPath::new(field), 3);
            req_scroll.group_size = 6;
            let indexed_scroll = GroupBy::new(req_scroll.clone(), &indexed_collection, |_| async {
                unreachable!()
            })
            .execute()
            .measured(AmbientContext::new())
            .await
            .unwrap();
            let unindexed_scroll = GroupBy::new(req_scroll, &unindexed_collection, |_| async {
                unreachable!()
            })
            .execute()
            .measured(AmbientContext::new())
            .await
            .unwrap();
            assert_eq!(
                normalize_unordered(&indexed_scroll),
                normalize_unordered(&unindexed_scroll)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_by_with_index_and_many_shards_avoids_payload_storage_reads() {
        use collection::operations::shard_selector_internal::ShardSelectorInternal;
        use common::ambient::hw::HwMetric;
        use segment::types::{PayloadFieldSchema, PayloadSchemaType};

        let mut rng = rand::rng();
        let indexed_dir = tempfile::Builder::new()
            .prefix("collection_indexed_io")
            .tempdir()
            .unwrap();
        let unindexed_dir = tempfile::Builder::new()
            .prefix("collection_unindexed_io")
            .tempdir()
            .unwrap();
        let many_shards_dir = tempfile::Builder::new()
            .prefix("collection_many_shards_io")
            .tempdir()
            .unwrap();

        let indexed_collection = simple_collection_fixture(indexed_dir.path(), 1).await;
        let unindexed_collection = simple_collection_fixture(unindexed_dir.path(), 1).await;
        // 12 shards exceeds PAYLOAD_TRANSFERS_FACTOR_THRESHOLD (10), forcing the
        // two-phase query -> fill_search_result_with_payload path even at offset 0.
        let many_shards_collection = simple_collection_fixture(many_shards_dir.path(), 12).await;

        let vectors = (0..24)
            .map(|_| rand_dense_vector(&mut rng, 4))
            .collect_vec();
        let payloads = (0..24)
            .map(|i| {
                Some(payload_json! {
                    "kw": format!("tag_{}", i % 4),
                    "extra": format!("pad_{i}"),
                })
            })
            .collect_vec();

        for coll in [
            &indexed_collection,
            &unindexed_collection,
            &many_shards_collection,
        ] {
            let batch = BatchPersisted {
                ids: (0..24u64).map(u64::into).collect_vec(),
                vectors: BatchVectorStructPersisted::Single(vectors.clone()),
                payloads: payloads.clone().into(),
            };
            let insert_points = CollectionUpdateOperations::PointOperation(
                PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
            );
            let res = coll
                .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
                .measured(AmbientContext::new())
                .await
                .unwrap();
            assert_eq!(res.status, UpdateStatus::Completed);
        }

        for coll in [&indexed_collection, &many_shards_collection] {
            coll.create_payload_index_with_wait(
                JsonPath::new("kw"),
                PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
                true,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
        }

        let make_group_request = || {
            let source = SourceRequest::Search(SearchRequestInternal {
                vector: vec![0.5, 0.5, 0.5, 0.5].into(),
                filter: None,
                params: None,
                limit: 4,
                offset: None,
                with_payload: Some(WithPayloadInterface::Bool(false)),
                with_vector: None,
                score_threshold: None,
            });
            GroupRequest::with_limit_from_request(source, JsonPath::new("kw"), 2)
        };

        let indexed_ctx = AmbientContext::new();
        let indexed_res = GroupBy::new(make_group_request(), &indexed_collection, |_| async {
            unreachable!()
        })
        .execute()
        .measured(AmbientContext::clone(&indexed_ctx))
        .await
        .unwrap();
        assert_eq!(indexed_res.len(), 4);
        assert_eq!(
            indexed_ctx.hw_data()[HwMetric::PayloadIoRead],
            0,
            "indexed group_by with_payload=false should not read payload storage",
        );

        let unindexed_ctx = AmbientContext::new();
        let unindexed_res = GroupBy::new(make_group_request(), &unindexed_collection, |_| async {
            unreachable!()
        })
        .execute()
        .measured(AmbientContext::clone(&unindexed_ctx))
        .await
        .unwrap();
        assert_eq!(unindexed_res.len(), 4);
        assert!(unindexed_ctx.hw_data()[HwMetric::PayloadIoRead] > 0);

        let many_shards_ctx = AmbientContext::new();
        let many_shards_res =
            GroupBy::new(make_group_request(), &many_shards_collection, |_| async {
                unreachable!()
            })
            .execute()
            .measured(AmbientContext::clone(&many_shards_ctx))
            .await
            .unwrap();
        assert_eq!(many_shards_res.len(), 4);
        assert_eq!(
            many_shards_ctx.hw_data()[HwMetric::PayloadIoRead],
            0,
            ">10 shard collection must still propagate payload_from_index through fill_search_result_with_payload",
        );

        // Also verify single-shard routing on the 12-shard collection, which still enters
        // `fill_search_result_with_payload` because `shards_holder.len() > 10`.
        let single_shard_ctx = AmbientContext::new();
        let single_shard_res =
            GroupBy::new(make_group_request(), &many_shards_collection, |_| async {
                unreachable!()
            })
            .set_shard_selection(ShardSelectorInternal::ShardId(0))
            .execute()
            .measured(AmbientContext::clone(&single_shard_ctx))
            .await
            .unwrap();
        assert!(!single_shard_res.is_empty());
        assert_eq!(single_shard_ctx.hw_data()[HwMetric::PayloadIoRead], 0);
    }
}

/// Tests out the different features working together. The individual features are already tested in other places.
mod group_by_builder {
    use std::sync::Arc;

    use api::rest::SearchRequestInternal;
    use collection::grouping::GroupBy;
    use collection::lookup::WithLookup;
    use collection::lookup::types::PseudoId;
    use collection::operations::point_ops::{
        BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    };
    use common::ambient::AmbientContext;
    use segment::json_path::JsonPath;
    use segment::payload_json;

    use super::*;

    const BODY_TEXT: &str = "lorem ipsum dolor sit amet";

    struct Resources {
        request: GroupRequest,
        lookup_collection: Arc<Collection>,
        collection: Collection,
    }

    /// Sets up two collections: one for chunks and one for docs.
    async fn setup(docs: u64, chunks_per_doc: u64) -> Resources {
        let mut rng = rand::rng();

        let source_request = SourceRequest::Search(SearchRequestInternal {
            vector: vec![0.5, 0.5, 0.5, 0.5].into(),
            filter: None,
            params: None,
            limit: 4,
            offset: None,
            with_payload: None,
            with_vector: None,
            score_threshold: None,
        });

        let request =
            GroupRequest::with_limit_from_request(source_request, JsonPath::new("docId"), 3);

        let collection_dir = tempfile::Builder::new().prefix("chunks").tempdir().unwrap();
        let collection = simple_collection_fixture(collection_dir.path(), 1).await;

        let ctx = AmbientContext::new();

        // insert chunk points
        {
            let batch = BatchPersisted {
                ids: (0..docs * chunks_per_doc).map(u64::into).collect_vec(),
                vectors: BatchVectorStructPersisted::Single(
                    (0..docs * chunks_per_doc)
                        .map(|_| rand_dense_vector(&mut rng, 4))
                        .collect_vec(),
                ),
                payloads: (0..docs)
                    .flat_map(|x| {
                        (0..chunks_per_doc).map(move |_| Some(payload_json! {"docId": x}))
                    })
                    .collect_vec()
                    .into(),
            };

            let insert_points = CollectionUpdateOperations::PointOperation(
                PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
            );

            let insert_result = collection
                .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
                .measured(AmbientContext::clone(&ctx))
                .await
                .expect("insert failed");

            assert_eq!(insert_result.status, UpdateStatus::Completed);
        }

        let lookup_dir = tempfile::Builder::new().prefix("lookup").tempdir().unwrap();
        let lookup_collection = simple_collection_fixture(lookup_dir.path(), 1).await;

        // insert doc points
        {
            let batch = BatchPersisted {
                ids: (0..docs).map(u64::into).collect_vec(),
                vectors: BatchVectorStructPersisted::Single(
                    (0..docs)
                        .map(|_| rand_dense_vector(&mut rng, 4))
                        .collect_vec(),
                ),
                payloads: (0..docs)
                    .map(|x| Some(payload_json! {"docId": x, "body": format!("{x} {BODY_TEXT}")}))
                    .collect_vec()
                    .into(),
            };

            let insert_points = CollectionUpdateOperations::PointOperation(
                PointOperations::UpsertPoints(PointInsertOperationsInternal::from(batch)),
            );
            let insert_result = lookup_collection
                .update_from_client_simple(insert_points, true, None, WriteOrdering::default())
                .measured(AmbientContext::clone(&ctx))
                .await
                .expect("insert failed");

            assert_eq!(insert_result.status, UpdateStatus::Completed);
        }

        let lookup_collection = Arc::new(lookup_collection);

        Resources {
            request,
            lookup_collection,
            collection,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_group_by() {
        let Resources {
            request,
            collection,
            ..
        } = setup(16, 8).await;

        let collection_by_name = |_: String| async { unreachable!() };

        let result = GroupBy::new(request.clone(), &collection, collection_by_name)
            .execute()
            .measured(AmbientContext::new())
            .await;

        assert!(result.is_ok());

        let result = result.unwrap();

        // minimal assertion
        assert_eq!(result.len(), request.limit);
        for group in result {
            assert_eq!(group.hits.len(), request.group_size);
            assert!(group.lookup.is_none());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_by_with_lookup() {
        let Resources {
            mut request,
            collection,
            lookup_collection,
            ..
        } = setup(16, 8).await;

        request.with_lookup = Some(WithLookup {
            collection_name: "test".to_string(),
            with_payload: Some(true.into()),
            with_vectors: Some(true.into()),
        });

        let collection_by_name = |_: String| async { Some(lookup_collection.clone()) };

        let result = GroupBy::new(request.clone(), &collection, collection_by_name)
            .execute()
            .measured(AmbientContext::new())
            .await;

        assert!(result.is_ok());

        let result = result.unwrap();

        assert_eq!(result.len(), request.limit);

        for group in result {
            assert_eq!(group.hits.len(), request.group_size);

            let lookup = group.lookup.expect("lookup not found");

            assert_eq!(PseudoId::from(group.id), PseudoId::from(lookup.id));

            let payload = lookup.payload.unwrap();
            let body = payload.0.get("body").unwrap().as_str().unwrap();
            assert_eq!(body, &format!("{} {BODY_TEXT}", lookup.id));
        }
    }
}
