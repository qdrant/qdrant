//! Loading a shard replays WAL operations its segments already hold.
#![allow(deprecated)]

use std::collections::BTreeMap;

use edge::{Distance, EdgeConfig, EdgeShard, EdgeVectorParams, ScrollRequest, WAL_PATH};
use segment::data_types::vectors::VectorStructInternal;
use segment::types::{
    Condition, FieldCondition, Filter, Match, Payload, PointIdType, WithPayloadInterface,
};
use serde_json::json;
use shard::operations::CollectionUpdateOperations;
use shard::operations::CollectionUpdateOperations::{PayloadOperation, PointOperation};
use shard::operations::payload_ops::{PayloadOps, SetPayloadOp};
use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
use shard::operations::point_ops::PointOperations::{DeletePointsByFilter, UpsertPoints};
use shard::operations::point_ops::{PointStructPersisted, VectorStructPersisted};

fn config() -> EdgeConfig {
    EdgeConfig::builder()
        .on_disk_payload(true)
        .vector(
            "",
            EdgeVectorParams {
                size: 1,
                distance: Distance::Dot,
                quantization_config: None,
                multivector_config: None,
                datatype: None,
                on_disk: None,
                memory: None,
                hnsw_config: None,
            },
        )
        .build()
}

fn payload(value: serde_json::Value) -> Payload {
    serde_json::from_value(value).unwrap()
}

fn upsert(ids: impl IntoIterator<Item = u64>, group: &str) -> CollectionUpdateOperations {
    let points = ids
        .into_iter()
        .map(|id| PointStructPersisted {
            id: PointIdType::NumId(id),
            vector: VectorStructPersisted::from(VectorStructInternal::from(vec![id as f32])),
            payload: Some(payload(json!({ "group": group }))),
        })
        .collect();
    PointOperation(UpsertPoints(PointsList(points)))
}

fn in_group(group: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "group".parse().unwrap(),
        Match::from(group.to_string()),
    )))
}

fn delete_group(group: &str) -> CollectionUpdateOperations {
    PointOperation(DeletePointsByFilter(in_group(group)))
}

fn move_group(from: &str, to: &str) -> CollectionUpdateOperations {
    PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
        payload: payload(json!({ "group": to })),
        points: None,
        filter: Some(in_group(from)),
        key: None,
    }))
}

fn points(shard: &EdgeShard) -> BTreeMap<PointIdType, Option<Payload>> {
    let (records, next) = shard
        .scroll(ScrollRequest {
            offset: None,
            limit: Some(1000),
            filter: None,
            with_payload: Some(WithPayloadInterface::Bool(true)),
            with_vector: false.into(),
            order_by: None,
        })
        .unwrap();
    assert!(next.is_none());
    records
        .into_iter()
        .map(|record| (record.id, record.payload))
        .collect()
}

/// A shard that crashed before it acknowledged its WAL replays all of it. Points that were deleted
/// or updated by filter must end up as they were, and not come back from the older operations.
#[test]
fn replaying_the_whole_wal_changes_nothing() {
    let dir = tempfile::Builder::new()
        .prefix("edge-wal-replay-all")
        .tempdir()
        .unwrap();

    let expected = {
        let shard = EdgeShard::new(dir.path(), config()).unwrap();
        for operation in [
            upsert(0..10, "a"),
            upsert(10..20, "b"),
            upsert(20..30, "c"),
            delete_group("a"),
            move_group("b", "d"),
            // Inserted again after a delete by filter
            upsert(0..5, "a"),
            // Selected by a filter only because of an earlier update by filter
            upsert(15..20, "e"),
            delete_group("d"),
            move_group("c", "a"),
        ] {
            shard.update(operation).unwrap();
        }
        points(&shard)
    };
    assert_eq!(expected.len(), 5 + 5 + 10);

    // Forget which operations were acknowledged
    fs_err::remove_file(dir.path().join(WAL_PATH).join("first-index")).unwrap();

    for _ in 0..2 {
        let shard = EdgeShard::load(dir.path(), None).unwrap();
        assert_eq!(points(&shard), expected);
    }
}
