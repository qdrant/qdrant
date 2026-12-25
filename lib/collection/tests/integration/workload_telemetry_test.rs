use std::time::{Duration, Instant};

use api::rest::SearchRequestInternal;
use collection::operations::CollectionUpdateOperations;
use collection::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, PointInsertOperationsInternal, PointOperations,
    WriteOrdering,
};
use collection::operations::shard_selector_internal::ShardSelectorInternal;
use common::ambient::{AmbientContext, AmbientFutureExt};
use common::types::{DetailsLevel, TelemetryDetail};
use segment::types::{Condition, ExtendedPointId, Filter, HasIdCondition};
use tempfile::Builder;

use crate::common::{N_SHARDS, simple_collection_fixture};

#[tokio::test(flavor = "multi_thread")]
async fn test_workload_telemetry_covers_all_shards() {
    let dir = Builder::new().prefix("collection").tempdir().unwrap();
    let collection = simple_collection_fixture(dir.path(), N_SHARDS).await;

    let batch = BatchPersisted {
        ids: (0..200).map(ExtendedPointId::from).collect(),
        vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 1.0, 1.0]; 200]),
        payloads: None,
    };
    let upsert = CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::from(batch),
    ));
    collection
        .update_from_client_simple(upsert, true, None, WriteOrdering::default())
        .measured(AmbientContext::new())
        .await
        .unwrap();

    let ids = [ExtendedPointId::from(1)];
    let filter = Filter::new_must(Condition::HasId(HasIdCondition::from(
        ids.into_iter().collect::<ahash::AHashSet<_>>(),
    )));
    for filter in [None, Some(filter)] {
        let request = SearchRequestInternal {
            vector: vec![1.0, 1.0, 1.0, 1.0].into(),
            with_payload: None,
            with_vector: None,
            filter,
            params: None,
            limit: 3,
            offset: None,
            score_threshold: None,
        };
        collection
            .search(
                request.into(),
                None,
                None,
                &ShardSelectorInternal::All,
                None,
            )
            .measured(AmbientContext::new())
            .await
            .unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let workload = collection
        .get_workload_telemetry(deadline)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(workload.num_points, 200);
    assert_eq!(workload.num_vectors, 200);
    assert!(workload.searches.unfiltered_plain.count >= N_SHARDS as usize);
    assert!(workload.searches.filtered_plain.count >= 1);

    // Other telemetry consumers don't get it
    let detail = TelemetryDetail::new(DetailsLevel::Level4, false);
    let telemetry = collection
        .get_telemetry_data(detail, Duration::from_secs(10))
        .await
        .unwrap();
    let json = serde_json::to_value(&telemetry).unwrap();
    assert!(json.get("workload").is_none());
}
