use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use common::ambient;
use common::types::DeferredBehavior;
use parking_lot::RwLock;
use segment::common::operation_error::OperationError;
use segment::data_types::index::TextIndexParams;
use segment::data_types::named_vectors::NamedVectors;
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use segment::entry::entry_point::SegmentEntry;
use segment::entry::{
    NonAppendableSegmentEntry as _, ReadSegmentEntry as _, StorageSegmentEntry as _,
};
use segment::json_path::{JsonPath, MAX_PAYLOAD_NESTING_DEPTH};
use segment::payload_json;
use segment::segment_constructor::load_segment;
use segment::segment_constructor::simple_segment_constructor::{
    VECTOR1_NAME, VECTOR2_NAME, build_segment_with_two_named_vecs,
};
use segment::types::{
    AnyVariants, Condition, Distance, FieldCondition, Filter, HasVectorCondition, Match,
    MatchExcept, MatchPhrase, MatchText, MatchValue, Nested, NestedCondition,
    PayloadContainer as _, PayloadFieldSchema, PayloadKeyType, PayloadSchemaParams,
    PayloadSchemaType, PointIdType, ValueVariants,
};
use tempfile::Builder;
use uuid::Uuid;

use crate::fixtures::{
    build_segment_1, build_segment_2, empty_segment, empty_segment_with_deferred,
};
use crate::operations::payload_ops::{PayloadOps, SetPayloadOp};
use crate::operations::point_ops::{
    BatchPersisted, BatchVectorStructPersisted, ConditionalInsertOperationInternal,
    PointInsertOperationsInternal, PointStructPersisted, PointStructRawPersisted,
    RawVectorsPersisted, UpdateMode, VectorPersisted, VectorStructPersisted,
};
use crate::segment_holder::{FlushMode, SegmentHolder};
use crate::update::payload::PAYLOAD_OP_BATCH_SIZE;
use crate::update::{
    clear_payload_by_filter, conditional_upsert, create_field_index, delete_payload_by_filter,
    delete_points_by_filter, delete_vectors_by_filter, overwrite_payload_by_filter,
    process_payload_operation, set_payload, set_payload_by_filter, sync_points_raw, upsert_points,
    upsert_points_raw,
};

#[test]
fn test_delete_by_filter_version_bump() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let segment1 = build_segment_1(dir.path());
    let segment2 = build_segment_2(dir.path());

    let _scope = ambient::test_guard();

    let mut holder = SegmentHolder::default();

    let _sid1 = holder.add_new(segment1);
    let _sid2 = holder.add_new(segment2);

    const DELETE_OP_NUM: u64 = 16;

    assert!(
        holder
            .iter()
            .all(|i| i.1.get().read().version() < DELETE_OP_NUM)
    );

    let old_version = holder
        .flush_all(FlushMode::Sync, false)
        .expect("Failed to flush test segment holder");

    let segments = Arc::new(RwLock::new(holder));

    // A filter that matches no points.
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        "color".parse().unwrap(),
        Match::Value(MatchValue {
            value: ValueVariants::String("white".to_string()),
        }),
    )));

    let deleted_count = delete_points_by_filter(&segments.read(), DELETE_OP_NUM, &filter).unwrap();
    assert_eq!(deleted_count, 0);

    let new_version = segments
        .read()
        .flush_all(FlushMode::Sync, false)
        .expect("Failed to flush test segment holder");

    // Flushing again inrceases by 1 and is now equal to `DELETE_OP_NUM` as we want to acknowledge the empty
    // delete operation in WAL.
    assert_eq!(old_version + 1, new_version);
    assert_eq!(new_version, DELETE_OP_NUM);
}

fn retrieve_raw_record(
    holder: &SegmentHolder,
    segment_id: crate::segment_holder::SegmentId,
    point_id: u64,
) -> Option<segment::data_types::segment_record::SegmentRecordRaw> {
    let is_stopped = std::sync::atomic::AtomicBool::new(false);
    let segment = holder.get(segment_id).unwrap().get();
    let segment = segment.read();
    segment
        .retrieve_raw(
            &[point_id.into()],
            &segment::types::WithVector::Bool(true),
            &is_stopped,
            common::types::DeferredBehavior::WithDeferred,
        )
        .unwrap()
        .remove(&point_id.into())
}

/// A stored record turned into a point ready to apply, with the blob already decoded.
fn incoming_raw_point(
    record: segment::data_types::segment_record::SegmentRecordRaw,
) -> PointStructRawPersisted {
    let mut point = PointStructRawPersisted::from(record);
    point.decode_payload_raw().unwrap();
    point
}

/// The payload a raw record carries, parsed; `None` when the point has none
/// stored or stores an empty one.
fn stored_payload(
    record: &segment::data_types::segment_record::SegmentRecordRaw,
) -> Option<segment::types::Payload> {
    let payload = record.payload.as_ref()?.decode().unwrap();
    (!payload.is_empty()).then_some(payload)
}

#[test]
fn test_upsert_points_raw_moves_point_from_non_appendable() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut non_appendable = build_segment_1(dir.path()); // points 1-5
    non_appendable.appendable_flag = false;
    let appendable = empty_segment(dir.path());

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let new_vector: Vec<f32> = vec![9.0, 8.0, 7.0, 6.0];
    let new_bytes: Vec<u8> = new_vector.iter().flat_map(|v| v.to_le_bytes()).collect();
    let payload: segment::types::Payload = payload_json! {"city": "Berlin"};

    let points = [
        PointStructRawPersisted {
            id: 1.into(),
            vectors: vec![(DEFAULT_VECTOR_NAME.to_owned(), new_bytes.clone())].into(),
            payload: Some(payload.clone()),
            payload_raw: None,
        },
        PointStructRawPersisted {
            id: 100.into(),
            vectors: vec![(DEFAULT_VECTOR_NAME.to_owned(), new_bytes.clone())].into(),
            payload: None,
            payload_raw: None,
        },
    ];

    let updated = upsert_points_raw(&holder, 100, &points, None).unwrap();
    assert_eq!(updated, 1);

    {
        let non_app = holder.get(sid_non_app).unwrap().get();
        let non_app = non_app.read();
        assert!(!non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred));
    }

    for point_id in [1, 100] {
        let record = retrieve_raw_record(&holder, sid_app, point_id)
            .unwrap_or_else(|| panic!("point {point_id} must be in the appendable segment"));
        let vectors = record.vectors.expect("vectors were requested");
        assert_eq!(
            vectors.to_vec(),
            vec![(DEFAULT_VECTOR_NAME.to_owned(), new_bytes.clone())],
            "raw bytes of point {point_id} must round-trip exactly",
        );
    }

    let record = retrieve_raw_record(&holder, sid_app, 1).unwrap();
    assert_eq!(stored_payload(&record), Some(payload));
    let record = retrieve_raw_record(&holder, sid_app, 100).unwrap();
    assert_eq!(stored_payload(&record), None);
}

/// Applying reads the parsed payload, so a point that still holds a blob would be
/// stored with no payload at all. Both raw entry points refuse it instead.
#[test]
fn test_apply_refuses_an_undecoded_payload_blob() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));

    let points = [PointStructRawPersisted {
        id: PointIdType::from(1),
        vectors: RawVectorsPersisted::from(vec![(
            DEFAULT_VECTOR_NAME.to_owned(),
            [1.0f32, 2.0, 3.0, 4.0]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
        )]),
        payload: None,
        payload_raw: Some(segment::types::RawPayload::from_storage_bytes(
            br#"{"city":"Berlin"}"#.to_vec(),
        )),
    }];

    assert!(upsert_points_raw(&holder, 100, &points, None).is_err());
    assert!(sync_points_raw(&holder, 101, None, None, &points, None).is_err());

    assert!(
        retrieve_raw_record(&holder, holder.iter().next().unwrap().0, 1).is_none(),
        "a refused point must not be stored at all",
    );
}

#[test]
fn test_sync_points_raw() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let segment = build_segment_1(dir.path()); // points 1-5
    let mut holder = SegmentHolder::default();
    let sid = holder.add_new(segment);

    let point_2 = incoming_raw_point(retrieve_raw_record(&holder, sid, 2).unwrap());
    let point_2_version_before = holder
        .get(sid)
        .unwrap()
        .get()
        .read()
        .point_version(2.into());

    let mut point_3 = incoming_raw_point(retrieve_raw_record(&holder, sid, 3).unwrap());
    let changed_bytes: Vec<u8> = [9.0f32, 8.0, 7.0, 6.0]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    point_3.vectors = vec![(DEFAULT_VECTOR_NAME.to_owned(), changed_bytes.clone())].into();

    let point_100 = PointStructRawPersisted {
        id: 100.into(),
        vectors: vec![(DEFAULT_VECTOR_NAME.to_owned(), changed_bytes.clone())].into(),
        payload: None,
        payload_raw: None,
    };

    let (deleted, new, updated) = sync_points_raw(
        &holder,
        100,
        None,
        None,
        &[point_2, point_3, point_100],
        None,
    )
    .unwrap();

    assert_eq!(deleted, 3, "points 1, 4 and 5 are not in the sync set");
    assert_eq!(new, 1, "point 100 is new");
    assert_eq!(updated, 1, "only point 3 has different bytes");

    {
        let segment = holder.get(sid).unwrap().get();
        let segment = segment.read();
        for point_id in [1, 4, 5] {
            assert!(
                !segment.has_point(
                    point_id.into(),
                    common::types::DeferredBehavior::WithDeferred
                ),
                "point {point_id} must be deleted",
            );
        }
        assert_eq!(segment.point_version(2.into()), point_2_version_before);
        assert_eq!(segment.point_version(3.into()), Some(100));
    }

    let record = retrieve_raw_record(&holder, sid, 3).unwrap();
    assert_eq!(
        record.vectors.unwrap().to_vec(),
        vec![(DEFAULT_VECTOR_NAME.to_owned(), changed_bytes)],
    );
}

/// Helper: creates a non-appendable segment with a single point at the given version and city payload.
fn build_non_appendable_with_city(
    path: &std::path::Path,
    point_id: u64,
    version: u64,
    city: &str,
) -> segment::segment::Segment {
    let _scope = ambient::test_guard();
    let mut seg = empty_segment(path);
    seg.upsert_point(
        version,
        point_id.into(),
        only_default_vector(&[1.0, 0.0, 0.0, 0.0]),
    )
    .unwrap();
    let payload: segment::types::Payload = payload_json! {"city": city.to_owned()};
    seg.set_payload(version, point_id.into(), &payload, &None)
        .unwrap();
    seg.appendable_flag = false;
    seg
}

/// Helper: creates an appendable segment with deferred threshold 0 (all points deferred),
/// containing a single point with the given city payload.
fn build_deferred_with_city(
    path: &std::path::Path,
    point_id: u64,
    version: u64,
    city: &str,
) -> segment::segment::Segment {
    let _scope = ambient::test_guard();
    // threshold 0 => every point is deferred
    let mut seg = empty_segment_with_deferred(path, 0);
    seg.upsert_point(
        version,
        point_id.into(),
        only_default_vector(&[1.0, 0.0, 0.0, 0.0]),
    )
    .unwrap();
    let payload: segment::types::Payload = payload_json! {"city": city.to_owned()};
    seg.set_payload(version, point_id.into(), &payload, &None)
        .unwrap();
    assert!(
        seg.point_is_deferred(point_id.into()),
        "Point {point_id} should be deferred"
    );
    seg
}

fn city_filter(city: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "city".parse().unwrap(),
        Match::Value(MatchValue {
            value: ValueVariants::String(city.to_string()),
        }),
    )))
}

/// Delete by filter with deferred points corner case:
///   - Non-appendable segment: point 1 at version 1, city=Berlin
///   - Appendable+deferred segment: point 1 at version 2, city=Amsterdam
///   - Delete by filter on city=Amsterdam
///
/// The deferred point (newest) matches the filter, so both copies must be deleted.
#[test]
fn test_delete_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let deleted = delete_points_by_filter(&holder, 10, &filter).unwrap();

    // The deferred version matches the filter => both copies deleted.
    assert!(deleted > 0, "Should have deleted at least one copy");

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        !app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy should be deleted (matches filter)"
    );
    assert!(
        !non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy should also be deleted (deferred version matched filter)"
    );
}

/// Delete by filter with deferred points corner case:
///   - Non-appendable segment: point 1 at version 1, city=Berlin
///   - Appendable+deferred segment: point 1 at version 2, city=Amsterdam
///   - Delete by filter on city=Berlin
///
/// The old copy matches the filter, but the newest version is deferred and does NOT
/// match city=Berlin. The delete must be skipped for all copies so that after
/// optimization deduplication we're left with the Amsterdam version.
#[test]
fn test_delete_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let _deleted = delete_points_by_filter(&holder, 10, &filter).unwrap();

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    // The deferred version (Amsterdam) does NOT match the filter (Berlin),
    // so both copies must be kept. Once the optimizer kicks in and deduplicates,
    // only the Amsterdam version will remain.
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept (does not match filter, is newest)"
    );
    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept (deferred version is newer and does not match filter)"
    );
}

// --- set_payload_by_filter deferred tests ---

/// Set payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Amsterdam (matches deferred copy)
///
/// The deferred point (newest) matches the filter, so the operation should be applied.
#[test]
fn test_set_payload_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    holder.add_new(non_appendable);
    holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let payload: segment::types::Payload = payload_json! {"color": "red"};
    let updated = set_payload_by_filter(&holder, 10, &payload, &filter, &None, None).unwrap();

    assert!(updated > 0, "Should have updated at least one point");
}

/// Set payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Berlin (matches old copy only)
///
/// The deferred version does NOT match, so the operation must be skipped.
#[test]
fn test_set_payload_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let payload: segment::types::Payload = payload_json! {"color": "red"};
    let updated = set_payload_by_filter(&holder, 10, &payload, &filter, &None, None).unwrap();

    assert_eq!(
        updated, 0,
        "Operation should be skipped (deferred version does not match filter)"
    );

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept"
    );
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept"
    );
}

// --- delete_payload_by_filter deferred tests ---

/// Delete payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Amsterdam (matches deferred copy)
///
/// The deferred point (newest) matches, so the payload key should be deleted.
#[test]
fn test_delete_payload_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    holder.add_new(non_appendable);
    holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let keys: Vec<PayloadKeyType> = vec!["city".parse().unwrap()];
    let updated = delete_payload_by_filter(&holder, 10, &filter, &keys, None).unwrap();

    assert!(updated > 0, "Should have updated at least one point");
}

/// Delete payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Berlin (matches old copy only)
///
/// The deferred version does NOT match, so the operation must be skipped.
#[test]
fn test_delete_payload_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let keys: Vec<PayloadKeyType> = vec!["city".parse().unwrap()];
    let updated = delete_payload_by_filter(&holder, 10, &filter, &keys, None).unwrap();

    assert_eq!(
        updated, 0,
        "Operation should be skipped (deferred version does not match filter)"
    );

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept"
    );
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept"
    );
}

// --- clear_payload_by_filter deferred tests ---

/// Clear payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Amsterdam (matches deferred copy)
///
/// The deferred point (newest) matches, so the payload should be cleared.
#[test]
fn test_clear_payload_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    holder.add_new(non_appendable);
    holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let updated = clear_payload_by_filter(&holder, 10, &filter, None).unwrap();

    assert!(updated > 0, "Should have updated at least one point");
}

/// Clear payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Berlin (matches old copy only)
///
/// The deferred version does NOT match, so the operation must be skipped.
#[test]
fn test_clear_payload_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let updated = clear_payload_by_filter(&holder, 10, &filter, None).unwrap();

    assert_eq!(
        updated, 0,
        "Operation should be skipped (deferred version does not match filter)"
    );

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept"
    );
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept"
    );
}

// --- overwrite_payload_by_filter deferred tests ---

/// Overwrite payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Amsterdam (matches deferred copy)
///
/// The deferred point (newest) matches, so the payload should be overwritten.
#[test]
fn test_overwrite_payload_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    holder.add_new(non_appendable);
    holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let payload: segment::types::Payload = payload_json! {"color": "red"};
    let updated = overwrite_payload_by_filter(&holder, 10, &payload, &filter, None).unwrap();

    assert!(updated > 0, "Should have updated at least one point");
}

/// Overwrite payload by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Berlin (matches old copy only)
///
/// The deferred version does NOT match, so the operation must be skipped.
#[test]
fn test_overwrite_payload_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let payload: segment::types::Payload = payload_json! {"color": "red"};
    let updated = overwrite_payload_by_filter(&holder, 10, &payload, &filter, None).unwrap();

    assert_eq!(
        updated, 0,
        "Operation should be skipped (deferred version does not match filter)"
    );

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept"
    );
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept"
    );
}

// --- delete_vectors_by_filter deferred tests ---

/// Delete vectors by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Amsterdam (matches deferred copy)
///
/// The deferred point (newest) matches, so the vector should be deleted.
#[test]
fn test_delete_vectors_by_filter_deferred_filter_matches_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    holder.add_new(non_appendable);
    holder.add_new(appendable);

    let filter = city_filter("Amsterdam");
    let vector_names = vec![DEFAULT_VECTOR_NAME.into()];
    let deleted = delete_vectors_by_filter(&holder, 10, &filter, &vector_names, None).unwrap();

    assert!(deleted > 0, "Should have deleted at least one vector");
}

/// Delete vectors by filter with deferred points:
///   - Non-appendable: point 1 v1, city=Berlin
///   - Deferred: point 1 v2, city=Amsterdam
///   - Filter: city=Berlin (matches old copy only)
///
/// The deferred version does NOT match, so the operation must be skipped.
#[test]
fn test_delete_vectors_by_filter_deferred_filter_matches_old_copy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let non_appendable = build_non_appendable_with_city(dir.path(), 1, 1, "Berlin");
    let appendable = build_deferred_with_city(dir.path(), 1, 2, "Amsterdam");

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    let filter = city_filter("Berlin");
    let vector_names = vec![DEFAULT_VECTOR_NAME.into()];
    let deleted = delete_vectors_by_filter(&holder, 10, &filter, &vector_names, None).unwrap();

    assert_eq!(
        deleted, 0,
        "Operation should be skipped (deferred version does not match filter)"
    );

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    assert!(
        non_app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Old copy must be kept"
    );
    assert!(
        app.has_point(1.into(), common::types::DeferredBehavior::WithDeferred),
        "Deferred copy must be kept"
    );
}

/// Upsert of a point that lives in a non-appendable segment takes the
/// CoW-move arm of `apply_points_with_conditional_move`. The moved record
/// must match in-place upsert semantics (`upsert_with_payload`): named
/// vectors and payload absent from the incoming point are dropped, not
/// carried over from the old record.
#[test]
fn test_upsert_cow_move_replaces_whole_point() {
    const DIM: usize = 4;
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let point_id: PointIdType = 7.into();

    // Old record: both named vectors plus a payload.
    let seed = |segment: &mut segment::segment::Segment| {
        segment
            .upsert_point(
                100,
                point_id,
                NamedVectors::from_pairs([
                    (VECTOR1_NAME.to_owned(), vec![0.1, 0.2, 0.3, 0.4]),
                    (VECTOR2_NAME.to_owned(), vec![0.5, 0.6, 0.7, 0.8]),
                ]),
            )
            .unwrap();
        segment
            .set_payload(100, point_id, &payload_json! {"city": "Berlin"}, &None)
            .unwrap();
    };

    // Incoming upsert: only `vector1`, no payload.
    let incoming = PointStructPersisted {
        id: point_id,
        vector: VectorStructPersisted::Named(HashMap::from([(
            VECTOR1_NAME.to_owned(),
            VectorPersisted::Dense(vec![1.0, 1.0, 1.0, 1.0]),
        )])),
        payload: None,
    };

    let check = |segment: &dyn SegmentEntry, path: &str| {
        assert!(segment.has_point(point_id, DeferredBehavior::WithDeferred));
        assert!(
            segment.vector(VECTOR1_NAME, point_id).unwrap().is_some(),
            "{path}: upserted vector must be present",
        );
        assert!(
            segment.vector(VECTOR2_NAME, point_id).unwrap().is_none(),
            "{path}: named vector absent from the upsert must be dropped",
        );
        assert!(
            segment.payload(point_id).unwrap().is_empty(),
            "{path}: payload absent from the upsert must be cleared",
        );
    };

    // Oracle: in-place upsert into an appendable segment.
    let mut in_place =
        build_segment_with_two_named_vecs(dir.path(), DIM, DIM, Distance::Dot).unwrap();
    seed(&mut in_place);
    let mut holder = SegmentHolder::default();
    let sid = holder.add_new(in_place);
    upsert_points(&holder, 101, [&incoming], None).unwrap();
    let segment = holder.get(sid).unwrap().get();
    check(&*segment.read(), "in-place");

    // CoW move: the point's segment is non-appendable, so the upsert must
    // move it into the appendable destination with the same semantics.
    let mut source =
        build_segment_with_two_named_vecs(dir.path(), DIM, DIM, Distance::Dot).unwrap();
    seed(&mut source);
    source.appendable_flag = false;
    let destination =
        build_segment_with_two_named_vecs(dir.path(), DIM, DIM, Distance::Dot).unwrap();
    let mut holder = SegmentHolder::default();
    holder.add_new(source);
    let sid = holder.add_new(destination);
    upsert_points(&holder, 101, [&incoming], None).unwrap();
    let segment = holder.get(sid).unwrap().get();
    check(&*segment.read(), "CoW move");
}

/// Failure-direction regression test for the payload index durability fix: an
/// index built while a payload change is still pending must not let the durable
/// index config outrun the state the build observed. `create_field_index` flushes
/// the segment (serialized with the flush pipeline) before building, so the
/// pending change becomes durable together with the index: after a crash the
/// reloaded segment sees the cleared payload, the re-applied `CreateFieldIndex`
/// (WAL replay) stays a truthful no-op (`AlreadyBuilt`), and filtered reads agree
/// with full scans.
///
/// Without the pre-build flush, the reloaded segment resurrects the cleared
/// payload row while the durable index has no posting for it, and the row stays
/// invisible to filtered reads forever.
#[test]
fn create_field_index_pins_pending_payload_state() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let key: PayloadKeyType = "city".parse().unwrap();
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);
    let is_stopped = AtomicBool::new(false);

    let mut seg = empty_segment(dir.path());
    seg.upsert_point(1, 0.into(), only_default_vector(&[1.0, 0.0, 0.0, 0.0]))
        .unwrap();
    let payload: segment::types::Payload = payload_json! {"city": "Berlin"};
    seg.set_payload(2, 0.into(), &payload, &None).unwrap();
    seg.flush(true).unwrap();

    // Pending payload clear: stays in memory until the next flush cycle.
    seg.clear_payload(3, 0.into()).unwrap();
    let segment_path = seg.segment_path.clone();

    let mut holder = SegmentHolder::default();
    holder.add_new(seg);

    // The build observes the cleared row and must pin it durably before the
    // index config becomes durable.
    create_field_index(&holder, 4, &key, Some(&schema)).unwrap();

    // Simulated crash: dropped without any flush after the op.
    drop(holder);

    let mut segment = load_segment(
        &segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .expect("segment must load after simulated crash");

    // The pre-build flush persisted the pending clear together with the index.
    let reloaded = segment.payload(0.into()).unwrap();
    assert!(
        !reloaded.0.contains_key("city"),
        "the payload state observed by the index build must be durable",
    );

    // WAL replay re-applies the CreateFieldIndex op; the config is truthful, so
    // `AlreadyBuilt` is a correct no-op.
    segment.create_field_index(4, &key, Some(&schema)).unwrap();

    let hits = segment
        .read_filtered(
            None,
            None,
            Some(&city_filter("Berlin")),
            &is_stopped,
            DeferredBehavior::VisibleOnly,
        )
        .unwrap();
    assert!(
        hits.is_empty(),
        "filtered reads must agree with payload storage: the row was cleared",
    );
}

/// The pre-build flush of `create_field_index` durably advances a segment past the
/// delete halves of its pending copy-on-write moves. The destinations of those moves
/// must be durable at or beyond the moves FIRST: otherwise the moves' WAL entries stop
/// being replayable (the durable pre-image is deleted while the only current copy sits
/// in the unflushed destination) and a graceful close loses the points. The destination
/// cannot be relied on to flush itself during the same pass: the `already_indexed`
/// short-circuit skips its flush, e.g. when it is proxy-wrapped by a running
/// optimization and the proxy reports the field as present. Root cause of the nightly
/// model-testing reload divergence (#10095).
#[test]
fn create_field_index_flushes_cow_destinations_before_source() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let key: PayloadKeyType = "color".parse().unwrap();
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);

    let mut source = build_segment_1(dir.path()); // points 1-5, version 6
    source.appendable_flag = false;
    let mut destination = empty_segment(dir.path());
    // The destination already carries the index, so its own pre-build flush below is
    // skipped by the `already_indexed` short-circuit; only the dependency-aware flush
    // of the source's visit can cover it.
    destination
        .create_field_index(7, &key, Some(&schema))
        .unwrap();

    let mut holder = SegmentHolder::default();
    let source_id = holder.add_new(source);
    let destination_id = holder.add_new(destination);

    // Durable baseline.
    holder.flush_all(FlushMode::Sync, true).unwrap();

    // Op 100 modifies point 1, which lives in the non-appendable source: the
    // copy-on-write arm upserts the updated point into the destination, deletes it from
    // the source, and records the flush dependency edge.
    let payload = payload_json! {"other": "value"};
    let moved = set_payload(&holder, 100, &payload, &[1.into()], &None, None).unwrap();
    assert_eq!(moved, 1);

    create_field_index(&holder, 200, &key, Some(&schema)).unwrap();

    let source_persisted = holder
        .get(source_id)
        .unwrap()
        .get()
        .read()
        .persistent_version();
    let destination_persisted = holder
        .get(destination_id)
        .unwrap()
        .get()
        .read()
        .persistent_version();

    assert!(
        source_persisted >= 100,
        "the source's pre-build flush must cover the move's delete half to arm the \
         hazard, got {source_persisted}",
    );
    assert!(
        destination_persisted >= 100,
        "the move's destination must be durable at or beyond the move once the source \
         flushed past it; anything lower durably deletes the WAL replay pre-image while \
         the only remaining copy is memory-only, got {destination_persisted}",
    );
}

/// One update operation is applied to a segment in several separately locked steps, and a flush
/// pass can land in any of the gaps. `set_payload` walks its points in chunks of
/// [`PAYLOAD_OP_BATCH_SIZE`], each chunk taking the segment write lock on its own, so a
/// thousand-point payload update offers 31 such gaps. The first chunk already raises the segment
/// to the operation's version while most of its points are untouched.
///
/// A flush there must not claim that version. Claiming it makes the segment clean at
/// `version == persisted_version`, so the chunks that follow are never flushed, the WAL entry
/// that would replay them is acknowledged away, and the points come back missing after a
/// restart. That is #10402.
#[test]
fn flush_between_batches_of_one_operation_keeps_the_rest_replayable() {
    /// More than one batch, so the operation cannot be applied in a single locked step
    const POINT_COUNT: u64 = PAYLOAD_OP_BATCH_SIZE as u64 + 8;

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let is_stopped = AtomicBool::new(false);
    let _scope = ambient::test_guard();

    let mut segment = empty_segment(dir.path());
    let segment_path = segment.segment_path.clone();
    let ids: Vec<PointIdType> = (1..=POINT_COUNT).map(PointIdType::from).collect();
    for id in &ids {
        segment
            .upsert_point(1, *id, only_default_vector(&[1.0, 0.0, 0.0, 0.0]))
            .unwrap();
    }

    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(segment);
    holder.flush_all(FlushMode::Sync, true).unwrap();

    // Operation 10 sets a payload on every point. This is its first batch; the update worker
    // has not returned, so the last fully applied operation is still 9.
    let payload = payload_json! {"city": "Berlin"};
    set_payload(
        &holder,
        10,
        &payload,
        &ids[..PAYLOAD_OP_BATCH_SIZE],
        &None,
        None,
    )
    .unwrap();
    assert_eq!(
        holder.get(segment_id).unwrap().get().read().version(),
        10,
        "the first batch already carries the segment to the operation's version",
    );

    // A flush pass lands in the gap before the next batch.
    assert_eq!(
        holder
            .flush_all_up_to(FlushMode::Sync, false, Some(9))
            .unwrap(),
        9,
        "the acknowledged version must leave the unfinished operation replayable",
    );

    // The remaining batches of the same operation.
    set_payload(
        &holder,
        10,
        &payload,
        &ids[PAYLOAD_OP_BATCH_SIZE..],
        &None,
        None,
    )
    .unwrap();

    // The next pass sees operation 10 finished and must persist the rest of it. Had the pass
    // above claimed version 10, the segment would look clean here and be skipped.
    assert_eq!(
        holder
            .flush_all_up_to(FlushMode::Sync, false, Some(10))
            .unwrap(),
        10,
    );

    drop(holder);
    let reloaded = load_segment(
        &segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .unwrap();
    let hits = reloaded
        .read_filtered(
            None,
            None,
            Some(&city_filter("Berlin")),
            &is_stopped,
            DeferredBehavior::VisibleOnly,
        )
        .unwrap();
    assert_eq!(
        hits.len(),
        POINT_COUNT as usize,
        "every point of operation 10 must survive a restart, not just its first batch",
    );
}

/// A `set_payload` that would nest the payload too deep to read back is refused as invalid
/// input, before it changes anything. Not a service error, so the segment stays healthy and WAL
/// replay skips it.
#[test]
fn test_set_payload_refuses_too_deep_payload() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut non_appendable = build_segment_1(dir.path()); // points 1-5
    non_appendable.appendable_flag = false;
    let mut holder = SegmentHolder::default();
    let sid_app = holder.add_new(build_segment_2(dir.path())); // points 4-5, 11-15
    let sid_non_app = holder.add_new(non_appendable);

    let key_path = |len: usize| -> JsonPath { vec!["a"; len].join(".").parse().unwrap() };
    let set_payload = |op_num, point: u64, key| {
        let operation = PayloadOps::SetPayload(SetPayloadOp {
            payload: payload_json! {"x": 1},
            points: Some(vec![point.into()]),
            filter: None,
            key: Some(key),
        });
        process_payload_operation(&holder, op_num, operation, None)
    };

    // Point 1 lives in the non-appendable segment, point 11 in the appendable one
    for point in [1, 11] {
        for len in [MAX_PAYLOAD_NESTING_DEPTH, 1_000_000] {
            let err = set_payload(100, point, key_path(len)).unwrap_err();
            assert!(
                matches!(err, OperationError::ValidationError { .. }),
                "point {point}, key length {len}: {err}",
            );
        }
    }

    let non_app = holder.get(sid_non_app).unwrap().get();
    assert!(
        non_app
            .read()
            .has_point(1.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert_eq!(
        stored_payload(&retrieve_raw_record(&holder, sid_non_app, 1).unwrap()),
        Some(payload_json! {"color": ["red"]}),
        "a refused operation must not change the payload",
    );

    // The deepest supported key still works, and the payload reads back
    let key = key_path(MAX_PAYLOAD_NESTING_DEPTH - 1);
    for (op_num, point) in [(101, 1), (102, 11)] {
        set_payload(op_num, point, key.clone()).unwrap();
        let payload = stored_payload(&retrieve_raw_record(&holder, sid_app, point).unwrap())
            .unwrap_or_else(|| panic!("point {point} must have a payload"));
        let path = key.extend(&"x".parse().unwrap());
        assert_eq!(
            payload.get_value(&path).to_vec(),
            vec![&serde_json::json!(1)]
        );
    }
}

fn int_eq_filter(key: &str, value: i64) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        key.parse().unwrap(),
        Match::Value(MatchValue {
            value: ValueVariants::Integer(value),
        }),
    )))
}

fn str_eq_filter(key: &str, value: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        key.parse().unwrap(),
        Match::Value(MatchValue {
            value: ValueVariants::String(value.to_string()),
        }),
    )))
}

fn read_point_payload(holder: &SegmentHolder, point_id: u64) -> Option<segment::types::Payload> {
    for (_, seg) in holder.iter() {
        let seg = seg.get().read();
        if seg.has_point(point_id.into(), DeferredBehavior::WithDeferred) {
            return Some(seg.payload(point_id.into()).unwrap());
        }
    }
    None
}

#[test]
fn test_conditional_upsert_insert_only_duplicate_ids() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    // PointsList: repeated new id keeps the first copy; repeated existing id is ignored.
    let mut holder_list = SegmentHolder::default();
    holder_list.add_new(build_segment_1(dir.path())); // points 1-5
    conditional_upsert(
        &holder_list,
        100,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"source": "overwrite_existing_1"}),
                },
                PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructPersisted::Single(vec![0.0, 1.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"source": "overwrite_existing_2"}),
                },
                PointStructPersisted {
                    id: 100.into(),
                    vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"source": "first"}),
                },
                PointStructPersisted {
                    id: 100.into(),
                    vector: VectorStructPersisted::Single(vec![0.0, 1.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"source": "second"}),
                },
            ]),
            condition: Filter::default(),
            update_mode: Some(UpdateMode::InsertOnly),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder_list, 1),
        Some(payload_json! {"color": ["red"]})
    );
    assert_eq!(
        read_point_payload(&holder_list, 100),
        Some(payload_json! {"source": "first"})
    );

    // PointsBatch: same sequential semantics for batch form.
    let mut holder_batch = SegmentHolder::default();
    holder_batch.add_new(build_segment_1(dir.path()));
    conditional_upsert(
        &holder_batch,
        100,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsBatch(BatchPersisted {
                ids: vec![1.into(), 100.into(), 100.into()],
                vectors: BatchVectorStructPersisted::Single(vec![
                    vec![1.0, 0.0, 0.0, 0.0],
                    vec![1.0, 0.0, 0.0, 0.0],
                    vec![0.0, 1.0, 0.0, 0.0],
                ]),
                payloads: Some(vec![
                    Some(payload_json! {"source": "existing"}),
                    Some(payload_json! {"source": "first"}),
                    Some(payload_json! {"source": "second"}),
                ]),
            }),
            condition: Filter::default(),
            update_mode: Some(UpdateMode::InsertOnly),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder_batch, 1),
        Some(payload_json! {"color": ["red"]})
    );
    assert_eq!(
        read_point_payload(&holder_batch, 100),
        Some(payload_json! {"source": "first"})
    );
}

#[test]
fn test_conditional_upsert_update_filter_duplicate_ids() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    // 1. Optimistic concurrency (PointsList, Upsert & UpdateOnly):
    // existing point has rev=1; filter requires rev=1; copies write rev=2 then rev=3.
    // Copy 2 must fail the filter against copy 1's state (rev=2), leaving rev=2.
    for mode in [UpdateMode::Upsert, UpdateMode::UpdateOnly] {
        let mut holder = SegmentHolder::default();
        holder.add_new(empty_segment(dir.path()));
        upsert_points(
            &holder,
            1,
            &[PointStructPersisted {
                id: 1.into(),
                vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                payload: Some(payload_json! {"rev": 1}),
            }],
            None,
        )
        .unwrap();

        conditional_upsert(
            &holder,
            2,
            ConditionalInsertOperationInternal {
                points_op: PointInsertOperationsInternal::PointsList(vec![
                    PointStructPersisted {
                        id: 1.into(),
                        vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                        payload: Some(payload_json! {"rev": 2}),
                    },
                    PointStructPersisted {
                        id: 1.into(),
                        vector: VectorStructPersisted::Single(vec![0.0, 1.0, 0.0, 0.0]),
                        payload: Some(payload_json! {"rev": 3}),
                    },
                ]),
                condition: int_eq_filter("rev", 1),
                update_mode: Some(mode),
            },
            None,
        )
        .unwrap();
        assert_eq!(
            read_point_payload(&holder, 1),
            Some(payload_json! {"rev": 2}),
            "mode={mode:?}"
        );
    }

    // 2. PointsBatch form with optimistic concurrency + new point + sequential chain.
    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));
    upsert_points(
        &holder,
        1,
        &[PointStructPersisted {
            id: 10.into(),
            vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
            payload: Some(payload_json! {"tag": "a", "step": 1}),
        }],
        None,
    )
    .unwrap();

    // Filter requires tag == "a":
    // - id 10 (existing tag="a"): step 2 (tag="a") applies, step 3 (tag="b") applies, step 4 skipped.
    // - id 20 (new): step 1 (tag="b") inserts, step 2 fails tag=="a" and is skipped.
    // - id 21 (new): step 1 (tag="a") inserts, step 2 matches tag=="a" and applies.
    conditional_upsert(
        &holder,
        2,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsBatch(BatchPersisted {
                ids: vec![
                    10.into(),
                    10.into(),
                    10.into(),
                    20.into(),
                    20.into(),
                    21.into(),
                    21.into(),
                ],
                vectors: BatchVectorStructPersisted::Single(vec![vec![1.0, 0.0, 0.0, 0.0]; 7]),
                payloads: Some(vec![
                    Some(payload_json! {"tag": "a", "step": 2}),
                    Some(payload_json! {"tag": "b", "step": 3}),
                    Some(payload_json! {"tag": "a", "step": 4}),
                    Some(payload_json! {"tag": "b", "step": 1}),
                    Some(payload_json! {"tag": "a", "step": 2}),
                    Some(payload_json! {"tag": "a", "step": 1}),
                    Some(payload_json! {"tag": "b", "step": 2}),
                ]),
            }),
            condition: str_eq_filter("tag", "a"),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 10),
        Some(payload_json! {"tag": "b", "step": 3})
    );
    assert_eq!(
        read_point_payload(&holder, 20),
        Some(payload_json! {"tag": "b", "step": 1})
    );
    assert_eq!(
        read_point_payload(&holder, 21),
        Some(payload_json! {"tag": "b", "step": 2})
    );
}

#[test]
fn test_conditional_upsert_has_vector_filter_duplicate_ids() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut holder = SegmentHolder::default();
    holder.add_new(build_segment_with_two_named_vecs(dir.path(), 4, 4, Distance::Dot).unwrap());

    // Point 1 starts with VECTOR1_NAME.
    let v1_only = || {
        VectorStructPersisted::Named(HashMap::from([(
            VECTOR1_NAME.to_owned(),
            VectorPersisted::Dense(vec![1.0, 0.0, 0.0, 0.0]),
        )]))
    };
    let v2_only = || {
        VectorStructPersisted::Named(HashMap::from([(
            VECTOR2_NAME.to_owned(),
            VectorPersisted::Dense(vec![0.0, 1.0, 0.0, 0.0]),
        )]))
    };
    upsert_points(
        &holder,
        1,
        &[PointStructPersisted {
            id: 1.into(),
            vector: v1_only(),
            payload: Some(payload_json! {"step": 0}),
        }],
        None,
    )
    .unwrap();

    // Copy 1 matches HasVector(VECTOR1_NAME) and replaces the point with only VECTOR2_NAME.
    // Copy 2 must now fail HasVector(VECTOR1_NAME) and be skipped.
    conditional_upsert(
        &holder,
        2,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 1.into(),
                    vector: v2_only(),
                    payload: Some(payload_json! {"step": 1}),
                },
                PointStructPersisted {
                    id: 1.into(),
                    vector: v1_only(),
                    payload: Some(payload_json! {"step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::HasVector(HasVectorCondition::from(
                VECTOR1_NAME.to_owned(),
            ))),
            update_mode: Some(UpdateMode::UpdateOnly),
        },
        None,
    )
    .unwrap();

    assert_eq!(
        read_point_payload(&holder, 1),
        Some(payload_json! {"step": 1})
    );
}

#[test]
fn test_conditional_upsert_custom_text_index_duplicate_ids() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));

    let text_params = TextIndexParams {
        lowercase: Some(false),
        ..Default::default()
    };
    create_field_index(
        &holder,
        1,
        &"title".parse().unwrap(),
        Some(&PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(
            text_params,
        ))),
    )
    .unwrap();

    upsert_points(
        &holder,
        2,
        &[PointStructPersisted {
            id: 1.into(),
            vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
            payload: Some(payload_json! {"title": "Alpha", "step": 0}),
        }],
        None,
    )
    .unwrap();

    // Case-sensitive text index requires exact "Alpha":
    // copy 1 changes title to lowercase "alpha", so copy 2 must NOT match "Alpha".
    conditional_upsert(
        &holder,
        3,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"title": "alpha", "step": 1}),
                },
                PointStructPersisted {
                    id: 1.into(),
                    vector: VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]),
                    payload: Some(payload_json! {"title": "Beta", "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Field(FieldCondition::new_match(
                "title".parse().unwrap(),
                Match::Text(MatchText {
                    text: "Alpha".to_string(),
                }),
            ))),
            update_mode: Some(UpdateMode::UpdateOnly),
        },
        None,
    )
    .unwrap();

    assert_eq!(
        read_point_payload(&holder, 1),
        Some(payload_json! {"title": "alpha", "step": 1})
    );
}

#[test]
fn test_conditional_upsert_indexed_semantics_and_empty_should_duplicate_ids() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));

    // 1. Text index with phrase_matching=false: phrase query must NOT match copy 2,
    //    while Match::Text("red blue") MUST match array ["red", "blue"] across elements.
    create_field_index(
        &holder,
        1,
        &"title".parse().unwrap(),
        Some(&PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(
            TextIndexParams {
                phrase_matching: Some(false),
                ..Default::default()
            },
        ))),
    )
    .unwrap();
    // 2. UUID index: case-insensitive UUID matching.
    create_field_index(
        &holder,
        2,
        &"uid".parse().unwrap(),
        Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Uuid)),
    )
    .unwrap();
    // 3. Keyword index: except ignores non-string elements in heterogeneous arrays.
    create_field_index(
        &holder,
        3,
        &"tag".parse().unwrap(),
        Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
    )
    .unwrap();

    let uuid_lower = "550e8400-e29b-41d4-a716-446655440000";
    let uuid_upper = "550E8400-E29B-41D4-A716-446655440000";
    let single = || VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]);

    // P1 #1: phrase_matching=false => new point written with "red blue", copy 2 skipped.
    conditional_upsert(
        &holder,
        4,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 10.into(),
                    vector: single(),
                    payload: Some(payload_json! {"title": "red blue", "step": 1}),
                },
                PointStructPersisted {
                    id: 10.into(),
                    vector: single(),
                    payload: Some(payload_json! {"title": "red blue", "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Field(FieldCondition::new_match(
                "title".parse().unwrap(),
                Match::Phrase(MatchPhrase {
                    phrase: "red blue".to_string(),
                }),
            ))),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 10),
        Some(payload_json! {"title": "red blue", "step": 1})
    );

    // P1 #2: indexed text array ["red", "blue"] matches Match::Text("red blue") across elements.
    conditional_upsert(
        &holder,
        5,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 11.into(),
                    vector: single(),
                    payload: Some(payload_json! {"title": ["red", "blue"], "step": 1}),
                },
                PointStructPersisted {
                    id: 11.into(),
                    vector: single(),
                    payload: Some(payload_json! {"title": "done", "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Field(FieldCondition::new_match(
                "title".parse().unwrap(),
                Match::Text(MatchText {
                    text: "red blue".to_string(),
                }),
            ))),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 11),
        Some(payload_json! {"title": "done", "step": 2})
    );

    // P1 #3a: UUID index matches uppercase UUID against lowercase filter.
    conditional_upsert(
        &holder,
        6,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 12.into(),
                    vector: single(),
                    payload: Some(payload_json! {"uid": uuid_upper, "step": 1}),
                },
                PointStructPersisted {
                    id: 12.into(),
                    vector: single(),
                    payload: Some(payload_json! {"uid": uuid_upper, "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Field(FieldCondition::new_match(
                "uid".parse().unwrap(),
                Match::Value(MatchValue {
                    value: ValueVariants::String(uuid_lower.to_string()),
                }),
            ))),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 12),
        Some(payload_json! {"uid": uuid_upper, "step": 2})
    );

    // P1 #3b: Keyword index `except: ["blocked"]` ignores non-string 7 in ["blocked", 7].
    conditional_upsert(
        &holder,
        7,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 13.into(),
                    vector: single(),
                    payload: Some(payload_json! {"tag": ["blocked", 7], "step": 1}),
                },
                PointStructPersisted {
                    id: 13.into(),
                    vector: single(),
                    payload: Some(payload_json! {"tag": "escaped", "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Field(FieldCondition::new_match(
                "tag".parse().unwrap(),
                Match::Except(MatchExcept {
                    except: AnyVariants::Strings(["blocked".to_string()].into_iter().collect()),
                }),
            ))),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 13),
        Some(payload_json! {"tag": ["blocked", 7], "step": 1})
    );

    // P1 #4: Top-level empty `should: Some([])` matches all (copy 2 overwrites copy 1),
    // while `Nested` empty `should: Some([])` matches nothing (copy 2 skipped).
    upsert_points(
        &holder,
        8,
        &[PointStructPersisted {
            id: 14.into(),
            vector: single(),
            payload: Some(payload_json! {"items": [{"k": 1}], "step": 0}),
        }],
        None,
    )
    .unwrap();
    conditional_upsert(
        &holder,
        9,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 14.into(),
                    vector: single(),
                    payload: Some(payload_json! {"items": [{"k": 1}], "step": 1}),
                },
                PointStructPersisted {
                    id: 14.into(),
                    vector: single(),
                    payload: Some(payload_json! {"items": [{"k": 1}], "step": 2}),
                },
            ]),
            condition: Filter {
                should: Some(vec![]),
                ..Default::default()
            },
            update_mode: Some(UpdateMode::UpdateOnly),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 14),
        Some(payload_json! {"items": [{"k": 1}], "step": 2})
    );

    conditional_upsert(
        &holder,
        10,
        ConditionalInsertOperationInternal {
            points_op: PointInsertOperationsInternal::PointsList(vec![
                PointStructPersisted {
                    id: 15.into(),
                    vector: single(),
                    payload: Some(payload_json! {"items": [{"k": 1}], "step": 1}),
                },
                PointStructPersisted {
                    id: 15.into(),
                    vector: single(),
                    payload: Some(payload_json! {"items": [{"k": 1}], "step": 2}),
                },
            ]),
            condition: Filter::new_must(Condition::Nested(NestedCondition::new(Nested {
                key: "items".parse().unwrap(),
                filter: Filter {
                    should: Some(vec![]),
                    ..Default::default()
                },
            }))),
            update_mode: Some(UpdateMode::Upsert),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        read_point_payload(&holder, 15),
        Some(payload_json! {"items": [{"k": 1}], "step": 1})
    );
}

#[test]
fn test_conditional_upsert_duplicate_ids_match_sequential_requests() {
    use std::str::FromStr;

    use segment::data_types::index::{IntegerIndexParams, KeywordIndexParams};
    use segment::types::{DateTimeWrapper, GeoBoundingBox, GeoPoint, MatchTextAny, Range};

    let (dir_b, dir_s) = (
        Builder::new().prefix("seg_batch").tempdir().unwrap(),
        Builder::new().prefix("seg_seq").tempdir().unwrap(),
    );
    let _scope = ambient::test_guard();
    let (mut batch_holder, mut seq_holder) = (SegmentHolder::default(), SegmentHolder::default());
    batch_holder.add_new(empty_segment(dir_b.path()));
    seq_holder.add_new(empty_segment(dir_s.path()));

    let schemas = [
        (
            "items[].tag",
            PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
        ),
        (
            "items[].title",
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(TextIndexParams {
                phrase_matching: Some(false),
                ..Default::default()
            })),
        ),
        (
            "pitems[].tag",
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
                nested: Some("pitems[]".parse().unwrap()),
                ..Default::default()
            })),
        ),
        (
            "n",
            PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
        ),
        (
            "n_norng",
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
                lookup: Some(true),
                range: Some(false),
                ..Default::default()
            })),
        ),
        (
            "n_nolookup",
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
                lookup: Some(false),
                range: Some(true),
                ..Default::default()
            })),
        ),
        ("f", PayloadFieldSchema::FieldType(PayloadSchemaType::Float)),
        (
            "ts",
            PayloadFieldSchema::FieldType(PayloadSchemaType::Datetime),
        ),
        ("loc", PayloadFieldSchema::FieldType(PayloadSchemaType::Geo)),
        (
            "offers[].title",
            PayloadFieldSchema::FieldParams(PayloadSchemaParams::Text(TextIndexParams {
                phrase_matching: Some(true),
                nested: Some("offers[]".parse().unwrap()),
                ..Default::default()
            })),
        ),
    ];

    let mut op = 1;
    for (field, schema) in &schemas {
        let path: JsonPath = field.parse().unwrap();
        create_field_index(&batch_holder, op, &path, Some(schema)).unwrap();
        create_field_index(&seq_holder, op, &path, Some(schema)).unwrap();
        op += 1;
    }

    let vec4 = || VectorStructPersisted::Single(vec![1.0, 0.0, 0.0, 0.0]);
    let nested = |key: &str, filter: Filter| {
        Filter::new_must(Condition::Nested(NestedCondition::new(Nested {
            key: key.parse().unwrap(),
            filter,
        })))
    };
    let field_match =
        |key: &str, m: Match| Condition::Field(FieldCondition::new_match(key.parse().unwrap(), m));
    let text = |s: &str| {
        Match::Text(MatchText {
            text: s.to_string(),
        })
    };
    let phrase = |s: &str| {
        Match::Phrase(MatchPhrase {
            phrase: s.to_string(),
        })
    };
    let except_blocked = || {
        field_match(
            "tag",
            Match::Except(MatchExcept {
                except: AnyVariants::Strings(["blocked".to_string()].into_iter().collect()),
            }),
        )
    };
    let dt = |s: &str| DateTimeWrapper::from_str(s).unwrap();
    let ge_1 = |k: &str| {
        Condition::Field(FieldCondition::new_range(
            k.parse().unwrap(),
            Range::from_bounds_float(1.0..),
        ))
    };
    let run = |holder: &SegmentHolder, op_num, points, condition| {
        conditional_upsert(
            holder,
            op_num,
            ConditionalInsertOperationInternal {
                points_op: PointInsertOperationsInternal::PointsList(points),
                condition,
                update_mode: Some(UpdateMode::Upsert),
            },
            None,
        )
        .unwrap();
    };

    let cases: Vec<(&str, segment::types::Payload, Filter, i64)> = vec![
        // Bug 1: nested fallback vs per-element index
        (
            "kw_fallback",
            payload_json! {"items": [{"tag": ["blocked", 7]}], "step": 1},
            nested("items", Filter::new_must(except_blocked())),
            2,
        ),
        (
            "kw_per_elem",
            payload_json! {"pitems": [{"tag": ["blocked", 7]}], "step": 1},
            nested("pitems", Filter::new_must(except_blocked())),
            1,
        ),
        (
            "kw_mixed_fallback",
            payload_json! {"pitems": [{"tag": ["blocked", 7], "other": 1}], "step": 1},
            nested(
                "pitems",
                Filter {
                    must: Some(vec![
                        except_blocked(),
                        field_match(
                            "other",
                            Match::Value(MatchValue {
                                value: ValueVariants::Integer(1),
                            }),
                        ),
                    ]),
                    ..Default::default()
                },
            ),
            2,
        ),
        // Bug 2: numeric/range indexes
        (
            "int_frac_skip",
            payload_json! {"n": 1.5, "step": 1},
            Filter::new_must_not(ge_1("n")),
            2,
        ),
        (
            "int_no_range_fb",
            payload_json! {"n_norng": 1.5, "step": 1},
            Filter::new_must_not(ge_1("n_norng")),
            1,
        ),
        (
            "int_no_lookup_rng",
            payload_json! {"n_nolookup": 1.5, "step": 1},
            Filter::new_must_not(ge_1("n_nolookup")),
            2,
        ),
        (
            "float_range",
            payload_json! {"f": 1.5, "step": 1},
            Filter::new_must(ge_1("f")),
            2,
        ),
        (
            "dt_micro_lt",
            payload_json! {"ts": "2020-02-15T00:00:00.500001Z", "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_datetime_range(
                "ts".parse().unwrap(),
                Range::from_bounds(dt("2020-02-15T00:00:00.500002Z")..),
            ))),
            1,
        ),
        (
            "dt_micro_eq",
            payload_json! {"ts": "2020-02-15T00:00:00.500001Z", "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_datetime_range(
                "ts".parse().unwrap(),
                Range::from_bounds(dt("2020-02-15T00:00:00.500001Z")..),
            ))),
            2,
        ),
        (
            "dt_float_range",
            payload_json! {"ts": "2020-02-15T00:00:00.500001Z", "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_range(
                "ts".parse().unwrap(),
                Range::from_bounds_float(0.0..),
            ))),
            2,
        ),
        // Bug 3: per-element text index (`nested: "offers[]"`)
        (
            "txt_nested_split",
            payload_json! {"offers": [{"title": "red"}, {"title": "blue"}], "step": 1},
            Filter::new_must(field_match("offers[].title", text("red blue"))),
            1,
        ),
        (
            "txt_nested_same_arr",
            payload_json! {"offers": [{"title": ["red", "blue"]}], "step": 1},
            Filter::new_must(field_match("offers[].title", text("red blue"))),
            2,
        ),
        (
            "txt_nested_phrase_split",
            payload_json! {"offers": [{"title": "red"}, {"title": "blue"}], "step": 1},
            Filter::new_must(field_match("offers[].title", phrase("red blue"))),
            1,
        ),
        (
            "txt_nested_any",
            payload_json! {"offers": [{"title": "red"}, {"title": "blue"}], "step": 1},
            Filter::new_must(field_match(
                "offers[].title",
                Match::TextAny(MatchTextAny {
                    text_any: "blue green".to_string(),
                }),
            )),
            2,
        ),
        (
            "txt_inside_nested",
            payload_json! {"offers": [{"title": "red blue"}], "step": 1},
            nested(
                "offers",
                Filter::new_must(field_match("title", text("red blue"))),
            ),
            2,
        ),
        // P1 #1: nested fallback full-text per-string + phrase regardless of phrase_matching=false
        (
            "fb_txt_split_arr",
            payload_json! {"items": [{"title": ["red", "blue"]}], "step": 1},
            nested(
                "items",
                Filter::new_must(field_match("title", text("red blue"))),
            ),
            1,
        ),
        (
            "fb_phrase_no_pos_hit",
            payload_json! {"items": [{"title": "red blue"}], "step": 1},
            nested(
                "items",
                Filter::new_must(field_match("title", phrase("red blue"))),
            ),
            2,
        ),
        (
            "fb_phrase_no_pos_split",
            payload_json! {"items": [{"title": ["red", "blue"]}], "step": 1},
            nested(
                "items",
                Filter::new_must(field_match("title", phrase("red blue"))),
            ),
            1,
        ),
        // P1 #2: primary index runs before NullIndex; NullIndex classifies [null, 1] as non-empty
        (
            "missing_int_rng_and_empty",
            payload_json! {"step": 1},
            Filter::new_must(Condition::Field(FieldCondition {
                is_empty: Some(true),
                ..FieldCondition::new_range("n".parse().unwrap(), Range::from_bounds_float(1.0..))
            })),
            1,
        ),
        (
            "nested_null_array_is_empty",
            payload_json! {"pitems": [{"tag": [null, 1]}], "step": 1},
            nested(
                "pitems",
                Filter::new_must(Condition::Field(FieldCondition::new_is_empty(
                    "tag".parse().unwrap(),
                    true,
                ))),
            ),
            1,
        ),
        // P2: GeoIndex rejects invalid lon=181 inside cross-dateline bbox
        (
            "geo_invalid_dateline",
            payload_json! {"loc": {"lon": 181, "lat": 0}, "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_geo_bounding_box(
                "loc".parse().unwrap(),
                GeoBoundingBox {
                    top_left: GeoPoint::new(170.0, 10.0).unwrap(),
                    bottom_right: GeoPoint::new(-170.0, -10.0).unwrap(),
                },
            ))),
            1,
        ),
        // Finding 1: text schema without `match` must still reach empty/null checks
        (
            "txt_nested_match_and_not_empty",
            payload_json! {"offers": [{"title": ["red", "blue"]}], "step": 1},
            nested(
                "offers",
                Filter {
                    must: Some(vec![
                        field_match("title", text("red blue")),
                        Condition::Field(FieldCondition::new_is_empty(
                            "title".parse().unwrap(),
                            false,
                        )),
                    ]),
                    ..Default::default()
                },
            ),
            2,
        ),
        // Finding 2: top-level is_empty/is_null on nested schema with empty/absent outer array
        (
            "txt_nested_empty_array_is_empty",
            payload_json! {"offers": [], "step": 1},
            Filter::new_must(Condition::IsEmpty(segment::types::IsEmptyCondition::from(
                "offers[].title".parse::<JsonPath>().unwrap(),
            ))),
            1,
        ),
        (
            "txt_nested_absent_array_is_empty",
            payload_json! {"step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_is_empty(
                "offers[].title".parse().unwrap(),
                true,
            ))),
            1,
        ),
        (
            "txt_nested_absent_array_is_not_empty",
            payload_json! {"step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_is_empty(
                "offers[].title".parse().unwrap(),
                false,
            ))),
            1,
        ),
        (
            "txt_nested_split_elem_is_empty",
            payload_json! {"offers": [{"title": "red"}, {}], "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_is_empty(
                "offers[].title".parse().unwrap(),
                true,
            ))),
            2,
        ),
        (
            "kw_nested_empty_array_is_not_null",
            payload_json! {"pitems": [], "step": 1},
            Filter::new_must(Condition::Field(FieldCondition::new_is_null(
                "pitems[].tag".parse().unwrap(),
                false,
            ))),
            1,
        ),
    ];

    let second = payload_json! {"step": 2};
    for (idx, (name, first, condition, expected_step)) in cases.into_iter().enumerate() {
        let id = 100 + idx as u64;
        let p1 = PointStructPersisted {
            id: id.into(),
            vector: vec4(),
            payload: Some(first.clone()),
        };
        let p2 = PointStructPersisted {
            id: id.into(),
            vector: vec4(),
            payload: Some(second.clone()),
        };

        run(
            &batch_holder,
            op,
            vec![p1.clone(), p2.clone()],
            condition.clone(),
        );
        run(&seq_holder, op, vec![p1], condition.clone());
        run(&seq_holder, op + 1, vec![p2], condition);
        op += 2;

        let (batched, sequential) = (
            read_point_payload(&batch_holder, id),
            read_point_payload(&seq_holder, id),
        );
        assert_eq!(
            batched, sequential,
            "case {name}: batched diverged from sequential"
        );
        assert_eq!(
            batched,
            Some(if expected_step == 2 {
                second.clone()
            } else {
                first
            }),
            "case {name}: unexpected payload"
        );
    }

    // Three-copy chain (accept, accept, reject): copy 1 is accepted,
    // copy 2 matches copy 1 and is accepted (overwriting with non-matching payload),
    // so copy 3 fails against copy 2 and is rejected.
    let chain_id = 500u64;
    let chain_cond = Filter::new_must(field_match("offers[].title", text("red blue")));
    let c1 = PointStructPersisted {
        id: chain_id.into(),
        vector: vec4(),
        payload: Some(payload_json! {"offers": [{"title": ["red", "blue"]}], "step": 1}),
    };
    let c2 = PointStructPersisted {
        id: chain_id.into(),
        vector: vec4(),
        payload: Some(payload_json! {"offers": [{"title": "red"}], "step": 2}),
    };
    let c3 = PointStructPersisted {
        id: chain_id.into(),
        vector: vec4(),
        payload: Some(payload_json! {"step": 3}),
    };
    let expected_c2 = c2.payload.clone();
    run(
        &batch_holder,
        op,
        vec![c1.clone(), c2.clone(), c3.clone()],
        chain_cond.clone(),
    );
    run(&seq_holder, op, vec![c1], chain_cond.clone());
    run(&seq_holder, op + 1, vec![c2], chain_cond.clone());
    run(&seq_holder, op + 2, vec![c3], chain_cond);
    let (batched, sequential) = (
        read_point_payload(&batch_holder, chain_id),
        read_point_payload(&seq_holder, chain_id),
    );
    assert_eq!(
        batched, sequential,
        "case chain: batched diverged from sequential"
    );
    assert_eq!(batched, expected_c2, "case chain: unexpected payload");
}
