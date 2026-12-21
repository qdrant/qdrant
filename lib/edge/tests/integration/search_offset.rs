use std::collections::HashMap;

use edge::{Distance, EdgeConfig, EdgeShard, EdgeVectorParams, QueryEnum, SearchRequestBuilder};
use segment::data_types::vectors::{NamedQuery, VectorInternal, VectorStructInternal};
use shard::operations::CollectionUpdateOperations::PointOperation;
use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
use shard::operations::point_ops::PointOperations::UpsertPoints;
use shard::operations::point_ops::{PointStructPersisted, VectorStructPersisted};

/// A huge `limit` with a non-zero `offset` must not overflow `limit + offset`.
#[test]
fn search_huge_limit_with_offset() {
    let dir = tempfile::tempdir().unwrap();
    let config = EdgeConfig::builder()
        .vector("v", EdgeVectorParams::builder(1, Distance::Dot).build())
        .build();
    let shard = EdgeShard::new(dir.path(), config).unwrap();

    let points = (1..=3)
        .map(|id: u64| PointStructPersisted {
            id: id.into(),
            vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([(
                "v".to_string(),
                VectorInternal::from(vec![id as f32]),
            )]))),
            payload: None,
        })
        .collect();
    shard
        .update(PointOperation(UpsertPoints(PointsList(points))))
        .unwrap();

    let query = QueryEnum::Nearest(NamedQuery::new(VectorInternal::from(vec![1.0]), "v"));
    let request = SearchRequestBuilder::new(query, usize::MAX)
        .offset(1)
        .build();
    assert_eq!(shard.search(request).unwrap().len(), 2);
}
