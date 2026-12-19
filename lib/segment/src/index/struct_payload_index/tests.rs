// Deprecated storage placement params (`on_disk`, `always_ram`, `on_disk_payload`) are still
// handled here for backward compatibility with the new `memory` parameter
#![allow(deprecated)]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use ahash::AHashSet;
use atomic_refcell::AtomicRefCell;
use common::ambient;
use common::condition_checker::{ConditionChecker, assert_congruence};
use common::flags::FeatureFlags;
use common::progress_tracker::ProgressTracker;
use common::types::DeferredBehavior;
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde_json::{Value, json};
use tempfile::Builder;
use uuid::Uuid;

use super::{IndexLoadMode, MaterializationHint, StorageType, StructPayloadIndex};
use crate::common::operation_error::OperationError;
use crate::common::utils::IndexesMap;
use crate::data_types::index::{IntegerIndexParams, KeywordIndexParams, UuidIndexParams};
use crate::data_types::vectors::{DEFAULT_VECTOR_NAME, only_default_vector};
use crate::entry::{
    NonAppendableSegmentEntry, ReadSegmentEntry, SegmentEntry, StorageSegmentEntry,
};
use crate::fixtures::payload_context_fixture::{
    create_id_tracker_fixture, create_payload_storage_fixture, create_struct_payload_index,
};
use crate::fixtures::payload_fixtures::INT_KEY;
use crate::id_tracker::IdTrackerRead;
use crate::index::field_index::{
    ExactMatchKind, ExactMatchValues, FieldIndexRead as _, PayloadFieldIndexRead,
};
use crate::index::payload_config::{
    FullPayloadIndexType, IndexMutability, PayloadConfig, PayloadIndexType,
};
use crate::index::query_optimization::expected_checks::ExpectedChecks;
use crate::index::{BuildIndexResult, PayloadIndex, PayloadIndexRead};
use crate::json_path::JsonPath;
use crate::payload_storage::PayloadStorageRead;
use crate::payload_storage::payload_storage_enum::PayloadStorageEnum;
use crate::payload_storage::query_checker::check_payload;
use crate::segment::Segment;
use crate::segment_constructor::load_segment;
use crate::segment_constructor::segment_builder::SegmentBuilder;
use crate::segment_constructor::simple_segment_constructor::{
    build_simple_segment, build_simple_segment_with_payload_storage,
};
use crate::types::{
    Condition, Distance, FieldCondition, Filter, HasIdCondition, HnswGlobalConfig, Indexes, Match,
    Memory, OwnedPayloadRef, Payload, PayloadFieldSchema, PayloadSchemaParams, PayloadSchemaType,
    PayloadStorageType, PointIdType, SegmentConfig, ValueVariants, VectorDataConfig,
    VectorStorageType,
};

#[test]
fn test_load_payload_index() {
    let data = r#"
               {
                   "name": "John Doe"
               }"#;

    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let dim = 2;

    let _scope = ambient::test_guard();

    let key = JsonPath::from_str("name").unwrap();

    let full_segment_path = {
        let mut segment = build_simple_segment(dir.path(), dim, Distance::Dot).unwrap();
        segment
            .upsert_point(0, 0.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();

        let payload: Payload = serde_json::from_str(data).unwrap();

        segment.set_full_payload(0, 0.into(), &payload).unwrap();

        segment
            .create_field_index(
                0,
                &key,
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();

        segment.segment_path.clone()
    };

    let check_index_types = |index_types: &[FullPayloadIndexType]| -> bool {
        index_types.len() == 2
            && index_types[0].index_type == PayloadIndexType::KeywordIndex
            && index_types[0].mutability == IndexMutability::Mutable
            && index_types[1].index_type == PayloadIndexType::NullIndex
            && index_types[1].mutability == IndexMutability::Mutable
    };

    let payload_config_path = full_segment_path.join("payload_index/config.json");
    let mut payload_config = PayloadConfig::load(&payload_config_path).unwrap();

    assert_eq!(payload_config.indices.len(), 1);

    let schema = payload_config.indices.get_mut(&key).unwrap();
    assert!(check_index_types(&schema.types));

    // Clear index types to check loading from an old segment.
    schema.types.clear();
    payload_config.save(&payload_config_path).unwrap();
    drop(payload_config);

    // Load once and drop.
    load_segment(
        &full_segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .unwrap();

    // Check that index type has been written to disk again.
    // Proves we'll always persist the exact index type if it wasn't known yet at that time
    let payload_config = PayloadConfig::load(&payload_config_path).unwrap();
    assert_eq!(payload_config.indices.len(), 1);

    let schema = payload_config.indices.get(&key).unwrap();
    assert!(check_index_types(&schema.types));
}

fn name_filter(key: &JsonPath, value: &str) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        key.clone(),
        Match::new_value(ValueVariants::String(value.to_string())),
    )))
}

/// The durable config must never list an index whose data is still buffered in
/// memory. `Segment::build_field_index` flushes the built indexes before
/// `apply_index` saves the config, so a crash right after `create_field_index`
/// reloads a complete index.
///
/// Invariant guard rather than a failing-direction regression test: without the
/// flush, this scenario recovers only by accident — the mutable index files were
/// never created, so loading fails and triggers a rebuild. Index types whose build
/// writes files immediately (mmap/on-disk) load "successfully" incomplete instead;
/// the flush-before-config makes the guarantee structural for all of them.
#[test]
fn create_field_index_persists_index_data_with_config() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let key = JsonPath::from_str("name").unwrap();
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);
    let payload: Payload = serde_json::from_str(r#"{ "name": "John Doe" }"#).unwrap();

    let segment_path = {
        let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
        segment
            .upsert_point(1, 0.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        segment.set_full_payload(2, 0.into(), &payload).unwrap();
        segment.flush(true).unwrap();

        // No flush after this op: its own persistence must be self-contained.
        segment.create_field_index(4, &key, Some(&schema)).unwrap();

        segment.segment_path.clone()
        // Dropped without a further flush: simulates a crash right after the op.
    };

    // The op committed the index durably: the config lists the field.
    let payload_config =
        PayloadConfig::load(&segment_path.join("payload_index/config.json")).unwrap();
    assert!(
        payload_config.indices.contains_key(&key),
        "create_field_index must durably commit the config",
    );

    let segment = load_segment(
        &segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .expect("segment must load after simulated crash");

    // Queried before any replay on purpose: the index data itself must be complete,
    // not repaired by re-applied operations.
    let hits = segment
        .payload_index
        .borrow()
        .with_view(|view| {
            view.query_points(&name_filter(&key, "John Doe"), &AtomicBool::new(false))
        })
        .unwrap();
    assert_eq!(
        hits,
        vec![0],
        "the index listed by the durable config must cover the durable payload rows",
    );
}

/// Switching a field's index to an incompatible type (keyword → full-text) must
/// leave a complete, durable new index even across a crash. The ordering that makes
/// `wipe_field_dirs` safe here: the incompatible keyword index is dropped (config
/// entry, in-memory index, and files) by `delete_field_index_if_incompatible`
/// *before* the text build starts, so the wipe never touches a live index's files —
/// it only clears leftovers for a field the config no longer lists. The rebuilt
/// index is then flushed before the config commits it.
#[test]
fn switch_incompatible_index_type_survives_crash() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let key = JsonPath::from_str("name").unwrap();
    let keyword_schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);
    let text_schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Text);
    let payload: Payload = serde_json::from_str(r#"{ "name": "John Doe" }"#).unwrap();

    let segment_path = {
        let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
        segment
            .upsert_point(1, 0.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        segment.set_full_payload(2, 0.into(), &payload).unwrap();
        segment
            .create_field_index(3, &key, Some(&keyword_schema))
            .unwrap();
        segment.flush(true).unwrap();

        // Incompatible switch: drops the keyword index, then builds full-text.
        // No flush after this op: its own persistence must be self-contained.
        segment
            .create_field_index(4, &key, Some(&text_schema))
            .unwrap();

        segment.segment_path.clone()
        // Dropped without a further flush: simulates a crash right after the op.
    };

    // The switch committed durably: the config lists the field with the new schema.
    let payload_config =
        PayloadConfig::load(&segment_path.join("payload_index/config.json")).unwrap();
    assert_eq!(
        payload_config.indices.get(&key).map(|entry| &entry.schema),
        Some(&text_schema),
        "the durable config must list the new index schema",
    );

    let segment = load_segment(
        &segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .expect("segment must load after simulated crash");

    // Queried before any replay on purpose: the new index data must be complete.
    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        key,
        Match::Text("John".into()),
    )));
    let hits = segment
        .payload_index
        .borrow()
        .with_view(|view| view.query_points(&filter, &AtomicBool::new(false)))
        .unwrap();
    assert_eq!(
        hits,
        vec![0],
        "the full-text index must be complete after the crash",
    );
}

#[test]
fn drop_index_if_incompatible_keeps_non_appendable_index_on_on_disk_only_change() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let payload_storage = Arc::new(AtomicRefCell::new(
        create_payload_storage_fixture(100, 42).into(),
    ));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(100)));

    // Non-appendable: `on_disk` is meaningful, so an on_disk-only change is
    // reused (reloaded in `build_index`), not dropped.
    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::NonAppendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    let field = JsonPath::from_str(INT_KEY).unwrap();
    ambient::test(|| index.set_indexed(&field, PayloadSchemaType::Integer)).unwrap();

    // Same integer index, but with on_disk flipped to true.
    let on_disk_schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            on_disk: Some(true),
            ..Default::default()
        }));

    let dropped = index
        .drop_index_if_incompatible(&field, &on_disk_schema)
        .unwrap();

    assert!(
        !dropped,
        "a non-appendable on_disk-only change must be reused, not dropped",
    );
    assert!(
        index.field_indexes.contains_key(&field),
        "the index must remain present after an on_disk-only change",
    );
}

#[test]
fn drop_index_if_incompatible_drops_appendable_index_on_on_disk_only_change() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    // Appendable Gridstore: `on_disk` has no storage-layer effect, so an
    // on_disk-only change falls back to the drop-and-rebuild path (optimizing
    // the appendable case is handled separately).
    let mut index = create_struct_payload_index(dir.path(), 100, 42);
    let field = JsonPath::from_str(INT_KEY).unwrap();

    let on_disk_schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            on_disk: Some(true),
            ..Default::default()
        }));

    let dropped = index
        .drop_index_if_incompatible(&field, &on_disk_schema)
        .unwrap();

    assert!(
        dropped,
        "an appendable on_disk-only change drops (rebuild path) on this branch",
    );
    assert!(
        !index.field_indexes.contains_key(&field),
        "the appendable index is removed by the drop",
    );
}

#[test]
fn drop_index_if_incompatible_keeps_index_on_enable_hnsw_only_change() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    // Appendable: enable_hnsw does not affect index format, so the index must
    // be kept (unlike on_disk, which still drops on appendable segments).
    let mut index = create_struct_payload_index(dir.path(), 100, 42);
    let field = JsonPath::from_str(INT_KEY).unwrap();

    let schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            enable_hnsw: Some(false),
            ..Default::default()
        }));

    let dropped = index.drop_index_if_incompatible(&field, &schema).unwrap();

    assert!(
        !dropped,
        "an enable_hnsw-only change must keep the index on appendable segments",
    );
    assert!(
        index.field_indexes.contains_key(&field),
        "the index must remain present after an enable_hnsw-only change",
    );
}

#[test]
fn set_indexed_updates_schema_in_place_on_enable_hnsw_change() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let mut index = create_struct_payload_index(dir.path(), 100, 42);
    let field = JsonPath::from_str(INT_KEY).unwrap();

    let before_count: usize = index
        .field_indexes
        .get(&field)
        .unwrap()
        .iter()
        .map(|i| i.count_indexed_points().unwrap())
        .sum();
    assert!(before_count > 0, "fixture should index some integer points");

    let schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            enable_hnsw: Some(false),
            ..Default::default()
        }));
    index.set_indexed(&field, schema.clone()).unwrap();

    let stored = index
        .config()
        .indices
        .get(&field)
        .expect("index config must still list the field");
    assert_eq!(
        stored.schema, schema,
        "enable_hnsw flip must persist the new schema without rebuild",
    );
    assert!(
        !stored.schema.enable_hnsw(),
        "persisted schema must reflect enable_hnsw=false",
    );

    let after_count: usize = index
        .field_indexes
        .get(&field)
        .unwrap()
        .iter()
        .map(|i| i.count_indexed_points().unwrap())
        .sum();
    assert_eq!(
        after_count, before_count,
        "enable_hnsw in-place update must preserve indexed points",
    );
}

#[test]
fn set_indexed_enable_hnsw_change_keeps_unflushed_appendable_updates() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let mut index = create_struct_payload_index(dir.path(), 100, 42);
    let field = JsonPath::from_str(INT_KEY).unwrap();
    let _scope = ambient::test_guard();

    // Not flushed: only the live index handles know about this value.
    let payload: Payload = serde_json::from_str(r#"{"int": 123456789}"#).unwrap();
    index.overwrite_payload(0, &payload).unwrap();

    let schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            enable_hnsw: Some(false),
            ..Default::default()
        }));
    index.set_indexed(&field, schema).unwrap();

    let filter = Filter::new_must(Condition::Field(FieldCondition::new_match(
        field,
        Match::new_value(ValueVariants::Integer(123456789)),
    )));
    let hits = index
        .with_view(|view| view.query_points(&filter, &AtomicBool::new(false)))
        .unwrap();
    assert_eq!(
        hits,
        vec![0],
        "an enable_hnsw-only change must keep the live index handles",
    );
}

#[test]
fn build_index_reloads_in_new_mode_on_on_disk_change() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let payload_storage = Arc::new(AtomicRefCell::new(
        create_payload_storage_fixture(100, 42).into(),
    ));
    let id_tracker = Arc::new(AtomicRefCell::new(create_id_tracker_fixture(100)));

    // Non-appendable: indexes are mmap-backed, so `on_disk` is meaningful.
    let mut index = StructPayloadIndex::open(
        payload_storage,
        id_tracker,
        HashMap::new(),
        dir.path(),
        StorageType::NonAppendable,
        IndexLoadMode::CreateIfMissing,
    )
    .unwrap();

    let field = JsonPath::from_str(INT_KEY).unwrap();
    let _scope = ambient::test_guard();
    index
        .set_indexed(&field, PayloadSchemaType::Integer)
        .unwrap();

    // Indexed-point count of the freshly built (on_disk = false) index.
    let before_count: usize = index
        .field_indexes
        .get(&field)
        .unwrap()
        .iter()
        .map(|i| i.count_indexed_points().unwrap())
        .sum();
    assert!(before_count > 0, "fixture should index some integer points");

    // Same integer index, but with on_disk flipped to true.
    let on_disk_schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Integer(IntegerIndexParams {
            on_disk: Some(true),
            ..Default::default()
        }));

    match index.build_index(&field, &on_disk_schema).unwrap() {
        BuildIndexResult::Built(indexes) => {
            assert!(
                indexes.iter().any(|i| i.is_cold()),
                "an on_disk-only change must reload the existing index in on-disk mode",
            );
            let after_count: usize = indexes
                .iter()
                .map(|i| i.count_indexed_points().unwrap())
                .sum();
            assert_eq!(
                after_count, before_count,
                "reloading in the new mode must preserve the indexed points",
            );
        }
        BuildIndexResult::AlreadyBuilt => {
            panic!("expected Built (reloaded from files), got AlreadyBuilt")
        }
        BuildIndexResult::IncompatibleSchema => {
            panic!("expected Built (reloaded from files), got IncompatibleSchema")
        }
    }
}

/// A mutable keyword index with corrupt data must be rebuilt from payload storage when the
/// segment loads, instead of failing to load the segment.
///
/// Corrupt data can be left behind by a torn write after a hard crash, or by a bit flip. Here a
/// pointer in the index's Gridstore tracker points at zeroed blocks, so its value fails to
/// decode. This used to panic on startup, failing to load the local shard.
///
/// See: <github.com/qdrant/qdrant/issues/9857>
#[test]
fn test_rebuild_corrupt_mutable_keyword_index_on_load() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let key = JsonPath::from_str("name").unwrap();
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);

    let segment_path = {
        let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
        for i in 0..3 {
            segment
                .upsert_point(1 + i, i.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            let payload: Payload =
                serde_json::from_str(&format!(r#"{{ "name": "name_{i}" }}"#)).unwrap();
            segment
                .set_full_payload(10 + i, i.into(), &payload)
                .unwrap();
        }
        segment.create_field_index(20, &key, Some(&schema)).unwrap();
        segment.flush(true).unwrap();
        segment.segment_path.clone()
    };

    let map_index_dir = fs_err::read_dir(segment_path.join("payload_index"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().ends_with("-map"))
        .expect("keyword index must be stored in a map index directory");
    let tracker_path = map_index_dir.join("tracker.dat");

    // Tracker file layout: a 4-byte header, then one 16-byte record per point offset holding
    // `[discriminant][page_id][block_offset][length]` as little-endian `u32`s
    let record_start = 4 + 16; // point offset 1
    let block_offset_range = record_start + 8..record_start + 12;
    let read_block_offset =
        |bytes: &[u8]| u32::from_le_bytes(bytes[block_offset_range.clone()].try_into().unwrap());

    // Point the value of point offset 1 at zeroed blocks far behind the stored values
    let corrupt_block_offset = 100;
    let mut tracker_bytes = fs_err::read(&tracker_path).unwrap();
    assert_eq!(
        tracker_bytes[record_start..record_start + 4],
        1u32.to_le_bytes(),
        "record must hold a Some pointer",
    );
    let block_offset = read_block_offset(&tracker_bytes);
    assert!(block_offset < corrupt_block_offset);
    tracker_bytes[block_offset_range.clone()].copy_from_slice(&corrupt_block_offset.to_le_bytes());
    fs_err::write(&tracker_path, &tracker_bytes).unwrap();

    // Remove the tracker journal, loading would repair the tracker from it. Simulates corruption
    // the journal doesn't cover, such as a bit flip
    fs_err::remove_file(map_index_dir.join("tracker_journal.dat")).unwrap();

    let segment = load_segment(
        &segment_path,
        Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .expect("segment must load, rebuilding the corrupt index");

    // The rebuilt index covers all points, including the one with the corrupt value
    for i in 0..3 {
        let hits = segment
            .payload_index
            .borrow()
            .with_view(|view| {
                view.query_points(
                    &name_filter(&key, &format!("name_{i}")),
                    &AtomicBool::new(false),
                )
            })
            .unwrap();
        assert_eq!(hits, vec![i as u32], "name_{i}");
    }

    // The rebuilt index is persisted, the corrupt pointer is gone from disk
    let tracker_bytes = fs_err::read(&tracker_path).unwrap();
    assert_ne!(read_block_offset(&tracker_bytes), corrupt_block_offset);
}

/// Field indices built after `disable_journal`, as by the segment builder, flush their Gridstore
/// without a tracker journal. Other builds journal their flush.
#[test]
fn test_build_field_index_without_journal() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let schema = PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword);

    let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
    segment
        .upsert_point(1, 0.into(), only_default_vector(&[1.0, 1.0]))
        .unwrap();
    let payload: Payload = serde_json::from_str(r#"{ "first": "a", "second": "b" }"#).unwrap();
    segment.set_full_payload(2, 0.into(), &payload).unwrap();

    // The journal of a Gridstore lives next to its tracker file
    let has_journal = |segment: &Segment, key: &JsonPath| {
        segment.payload_index.borrow().field_indexes[key]
            .iter()
            .flat_map(|index| index.files())
            .filter_map(|file| blobstore::tracker_journal_path(&file))
            .any(|journal| journal.exists())
    };

    let first = JsonPath::from_str("first").unwrap();
    segment
        .create_field_index(3, &first, Some(&schema))
        .unwrap();
    assert!(has_journal(&segment, &first));

    segment.payload_index.borrow_mut().disable_journal();
    let second = JsonPath::from_str("second").unwrap();
    segment
        .create_field_index(4, &second, Some(&schema))
        .unwrap();
    assert!(!has_journal(&segment, &second));
}

/// Conditions read up front into point sets (a [`MaterializationHint`] given) must accept
/// exactly the points the per-point index checks accept, for every clause that merges
/// posting lists (`must` intersects, `should` and `must_not` unite) and with the primary
/// clauses excluded, and the plain path built on them must return the brute-force matches.
#[test]
fn materialized_conditions_match_per_point_checks() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let narrow = JsonPath::from_str("narrow").unwrap();
    let small = JsonPath::from_str("small").unwrap();
    let mid = JsonPath::from_str("mid").unwrap();
    let num_points = 6600u64;
    // `narrow = "n7"` holds 66 points, `small = "s"` holds 200 and `mid = "m"` 3300: with
    // 66 checks, `small` passes the in-RAM ratio (4) and `mid` doesn't.
    let in_narrow = |i: u64| i % 100 == 7;
    let in_small = |i: u64| i.is_multiple_of(33);
    let in_mid = |i: u64| !i.is_multiple_of(2);

    let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
    for i in 0..num_points {
        segment
            .upsert_point(0, i.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        let payload: Payload = serde_json::from_value(serde_json::json!({
            "narrow": format!("n{}", i % 100),
            "small": if in_small(i) { "s" } else { "t" },
            "mid": if in_mid(i) { "m" } else { "x" },
        }))
        .unwrap();
        segment.set_full_payload(0, i.into(), &payload).unwrap();
    }
    for key in [&narrow, &small, &mid] {
        segment
            .create_field_index(
                0,
                key,
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
    }

    let cond = |key: &JsonPath, value: &str| {
        Condition::Field(FieldCondition::new_match(
            key.clone(),
            Match::new_value(ValueVariants::String(value.to_string())),
        ))
    };
    let filter = |must: Vec<Condition>,
                  should: Option<Vec<Condition>>,
                  must_not: Option<Vec<Condition>>| Filter {
        should,
        min_should: None,
        must: Some(must),
        must_not,
    };
    // (filter, brute force)
    #[expect(clippy::type_complexity)]
    let cases: Vec<(Filter, Box<dyn Fn(u64) -> bool>)> = vec![
        (
            filter(vec![cond(&narrow, "n7"), cond(&small, "s")], None, None),
            Box::new(move |i| in_narrow(i) && in_small(i)),
        ),
        (
            filter(
                vec![
                    cond(&narrow, "n7"),
                    cond(&small, "s"),
                    cond(&small, "s"),
                    cond(&mid, "m"),
                ],
                None,
                None,
            ),
            Box::new(move |i| in_narrow(i) && in_small(i) && in_mid(i)),
        ),
        (
            filter(
                vec![cond(&narrow, "n7")],
                Some(vec![cond(&small, "s"), cond(&narrow, "n8")]),
                None,
            ),
            Box::new(move |i| in_narrow(i) && (in_small(i) || i % 100 == 8)),
        ),
        (
            filter(
                vec![cond(&narrow, "n7")],
                None,
                Some(vec![cond(&small, "s"), cond(&narrow, "n9")]),
            ),
            Box::new(move |i| in_narrow(i) && !in_small(i)),
        ),
    ];

    segment.payload_index.borrow().with_view(|view| {
        for (case, (filter, brute_force)) in cases.iter().enumerate() {
            let expected: Vec<u64> = (0..num_points).filter(|&i| brute_force(i)).collect();
            assert!(!expected.is_empty(), "case {case}");

            let estimation = view.estimate_cardinality(filter).unwrap();
            let per_point = view
                .optimized_filter(filter, DeferredBehavior::VisibleOnly, None)
                .unwrap();
            for primary in [None, Some(&estimation)] {
                let hint = MaterializationHint {
                    expected_checks: ExpectedChecks::Batched { count: 66 },
                    primary,
                };
                let materialized = view
                    .optimized_filter(filter, DeferredBehavior::VisibleOnly, Some(hint))
                    .unwrap();
                for point in 0..num_points as u32 {
                    assert_eq!(
                        per_point.check(point).unwrap(),
                        materialized.check(point).unwrap(),
                        "case {case}, primary {}, point {point}",
                        primary.is_some(),
                    );
                }
            }

            let mut hits = view.query_points(filter, &AtomicBool::new(false)).unwrap();
            hits.sort_unstable();
            let hits: Vec<u64> = hits.into_iter().map(u64::from).collect();
            assert_eq!(hits, expected, "case {case}");
        }
    });
}

/// Unindexed field, `is_empty` and `is_null` conditions read only the first key of their path
/// from the Mmap payload storage. They must match a check on the full payload, for deep paths
/// and payloads where the path is missing, null, empty or has another shape.
#[test]
fn unindexed_conditions_on_mmap_match_full_payload_checks() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let num_points = 600u64;
    let payload_for = |i: u64| -> Payload {
        // `z` has the shape of `a`, so a check reading the wrong key would see other values
        let a = match i % 7 {
            0 => json!({
                "b": {"c": i % 10, "k": format!("k{}", i % 3), "tags": [i % 4, (i + 1) % 4]},
                "arr": [{"v": i % 5}, {"v": (i + 1) % 5}],
            }),
            1 => json!({"b": {"c": null, "k": null}, "arr": []}),
            2 => json!({"b": [{"c": i % 10}, {"c": (i + 3) % 10}], "arr": [{"v": null}]}),
            3 => json!({"b": {}, "arr": [{"w": 1}, 7]}),
            4 => Value::Null,
            5 => json!([{"b": {"c": i % 10}}]),
            _ => json!({"b": {"c": [i % 10, 9], "k": ["k0", "k2"]}, "arr": [{"v": [2, 4]}]}),
        };
        let mut payload = json!({
            "pad": {"blob": "x".repeat((i % 13) as usize), "list": [i, i + 1, {"c": i}]},
            "a": a,
            "z": {"b": {"c": 3, "k": "k1"}, "arr": [{"v": 2}]},
            // Keys the storage writes with a JSON escape. Paths can't express a `"` or `\`
            // in a key, so only the tab key is used in filters.
            "q\"k": i,
            "b\\s": [i, "x"],
        });
        if !i.is_multiple_of(3) {
            let k = if i.is_multiple_of(4) {
                Value::Null
            } else {
                json!(format!("k{}", i % 2))
            };
            let tab = json!({"c": i % 6, "k": k});
            payload
                .as_object_mut()
                .unwrap()
                .insert("tab\tkey".to_string(), tab);
        }
        if i.is_multiple_of(11) {
            payload.as_object_mut().unwrap().remove("a");
        }
        serde_json::from_value(payload).unwrap()
    };

    // No field index: every condition below falls back to the payload storage
    let mut segment = build_simple_segment(dir.path(), 2, Distance::Dot).unwrap();
    for i in 0..num_points {
        segment
            .upsert_point(0, i.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        segment
            .set_full_payload(0, i.into(), &payload_for(i))
            .unwrap();
    }

    let payload_storage = segment.payload_storage.borrow();
    assert!(
        matches!(&*payload_storage, PayloadStorageEnum::Mmap(_)),
        "test must run on the storage that parses partially",
    );

    // Storage level: only the requested first key, with the same value as the full payload
    for point in 0..num_points as u32 {
        let full = payload_storage.get(point).unwrap();
        for key in ["a", "z", "pad", "missing", "q\"k", "b\\s", "tab\tkey"] {
            let partial = payload_storage.payload_ref_field(point, key).unwrap();
            assert!(partial.len() <= 1, "point {point}, key {key}");
            assert_eq!(
                partial.get(key),
                full.0.get(key),
                "point {point}, key {key}"
            );
        }
    }

    // The escaped keys are stored, so the checks above compared real values
    let stored = payload_storage.get(1).unwrap();
    for key in ["q\"k", "b\\s", "tab\tkey"] {
        assert!(stored.0.contains_key(key), "{key:?}");
    }

    let filters = [
        json!({"must": [{"key": "a.b.c", "match": {"value": 3}}]}),
        json!({"must": [{"key": "a.b.c", "range": {"gte": 5}}]}),
        json!({"must": [{"key": "a.b.c", "values_count": {"gte": 2}}]}),
        json!({"must": [{"key": "a.b.k", "match": {"value": "k1"}}]}),
        json!({"must": [{"key": "a.b.k", "match": {"any": ["k0", "k2"]}}]}),
        json!({"must": [{"key": "a.b.tags[]", "match": {"value": 1}}]}),
        json!({"must": [{"key": "a.b.tags[1]", "range": {"lt": 2}}]}),
        json!({"must": [{"key": "a.arr[].v", "match": {"value": 2}}]}),
        json!({"must": [{"key": "a.arr[0].v", "range": {"lte": 1}}]}),
        json!({"must": [{"key": "a[].b.c", "match": {"value": 4}}]}),
        json!({"must": [{"is_empty": {"key": "a.b.c"}}]}),
        json!({"must": [{"is_null": {"key": "a.b.c"}}]}),
        json!({"must": [{"is_empty": {"key": "a.arr[].v"}}]}),
        json!({"must": [{"is_empty": {"key": "a"}}]}),
        json!({"must": [{"is_null": {"key": "a"}}]}),
        json!({"must_not": [{"key": "a.b.c", "range": {"lt": 5}}]}),
        json!({
            "should": [
                {"key": "a.b.c", "match": {"value": 1}},
                {"key": "a.arr[].v", "match": {"value": 4}},
            ],
            "must": [{"key": "z.b.c", "match": {"value": 3}}],
            "must_not": [{"is_null": {"key": "a.b.k"}}],
        }),
        // First key stored with a JSON escape
        json!({"must": [{"key": "\"tab\tkey\".c", "range": {"gte": 3}}]}),
        json!({"must": [{"key": "\"tab\tkey\".k", "match": {"value": "k1"}}]}),
        json!({"must": [{"is_empty": {"key": "\"tab\tkey\".c"}}]}),
        json!({"must": [{"is_null": {"key": "\"tab\tkey\".k"}}]}),
        // Nested keeps the full parse, mixed with a partial one
        json!({"must": [
            {"nested": {"key": "a.arr", "filter": {"must": [{"key": "v", "match": {"value": 2}}]}}},
            {"key": "a.b.c", "range": {"gte": 2}},
        ]}),
    ];

    let field_indexes = IndexesMap::new();
    let vector_storages = std::collections::HashMap::new();

    segment.payload_index.borrow().with_view(|view| {
        for (case, filter) in filters.iter().enumerate() {
            let filter: Filter = serde_json::from_value(filter.clone()).unwrap();

            let expected: Vec<u32> = (0..num_points as u32)
                .filter(|&point| {
                    let full = payload_storage.get(point).unwrap();
                    check_payload(
                        Box::new(|| OwnedPayloadRef::from(&full)),
                        None,
                        &vector_storages,
                        &filter,
                        point,
                        &field_indexes,
                    )
                })
                .collect();
            assert!(
                !expected.is_empty() && expected.len() < num_points as usize,
                "case {case} should split the points, matched {}",
                expected.len(),
            );

            let checker = view
                .optimized_filter(&filter, DeferredBehavior::VisibleOnly, None)
                .unwrap();
            for point in 0..num_points as u32 {
                assert_eq!(
                    checker.check(point).unwrap(),
                    expected.binary_search(&point).is_ok(),
                    "case {case}, point {point}",
                );
            }

            let mut hits = view.query_points(&filter, &AtomicBool::new(false)).unwrap();
            hits.sort_unstable();
            assert_eq!(hits, expected, "case {case}");
        }
    });
}

/// A point is rejected by the first `must_not` condition it matches, so the condition
/// most points match is checked first.
#[test]
fn must_not_checks_most_probable_condition_first() {
    let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let index = create_struct_payload_index(dir.path(), 100, 42);

    let has_id = |ids: std::ops::Range<u64>| {
        let ids: AHashSet<_> = ids.map(PointIdType::NumId).collect();
        Condition::HasId(HasIdCondition::from(ids))
    };
    // Least probable first.
    let filter = Filter {
        should: None,
        min_should: None,
        must: None,
        must_not: Some(vec![has_id(0..1), has_id(0..50)]),
    };

    index.with_view(|view| {
        let filter = view.filter_context(&filter).unwrap();
        // Point 10 is only in the larger set.
        assert!(filter.must_not()[0].check(10).unwrap());
    });
}

/// Conditions that fall back to the payload check a batch with one pipelined read.
/// The batched check must agree with checking each point on its own, for a single
/// field (`match`, `is_empty`, `values_count`), the whole payload (`nested`), and
/// points the storage doesn't have.
#[test]
fn payload_checks_batched_agree_with_single() {
    let _scope = ambient::test_guard();
    let num_points = 3000;

    for storage_type in [PayloadStorageType::Mmap, PayloadStorageType::InRamMmap] {
        let dir = Builder::new().prefix("payload_dir").tempdir().unwrap();
        let mut segment =
            build_simple_segment_with_payload_storage(dir.path(), 2, Distance::Dot, storage_type)
                .unwrap();
        for i in 0..num_points as u64 {
            segment
                .upsert_point(0, i.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            // Every 7th point has no payload at all
            if i % 7 == 0 {
                continue;
            }
            let color = ["red", "green", "blue"][i as usize % 3];
            let tags: Vec<_> = (0..i % 4).map(|t| format!("t{t}")).collect();
            let payload: Payload = serde_json::from_value(json!({
                "color": color,
                "tags": tags,
                "items": [{"n": i % 5}, {"n": i % 11}],
                "filler": "x".repeat(i as usize % 200),
            }))
            .unwrap();
            segment.set_full_payload(0, i.into(), &payload).unwrap();
        }

        let filters = [
            json!({"must": [{"key": "color", "match": {"value": "red"}}]}),
            json!({"must_not": [{"key": "color", "match": {"value": "red"}}]}),
            json!({"must": [{"is_empty": {"key": "tags"}}]}),
            json!({"must": [{"key": "tags", "values_count": {"gte": 2}}]}),
            json!({"should": [
                {"key": "color", "match": {"value": "green"}},
                {"key": "tags", "values_count": {"lt": 1}}
            ]}),
            json!({"must": [{"nested": {"key": "items", "filter": {
                "must": [{"key": "n", "match": {"value": 3}}]
            }}}]}),
        ];

        // Only a cold payload takes the batched path
        let is_cold = segment.payload_storage.borrow().is_cold();
        assert_eq!(is_cold, storage_type == PayloadStorageType::Mmap);

        let mut rng = StdRng::seed_from_u64(42);
        segment.payload_index.borrow().with_view(|view| {
            for filter in &filters {
                let filter: Filter = serde_json::from_value(filter.clone()).unwrap();
                let checker = view
                    .optimized_filter(&filter, DeferredBehavior::VisibleOnly, None)
                    .unwrap();
                assert_congruence(&checker, num_points, &mut rng);

                let matched = (0..num_points as u32)
                    .filter(|&point| checker.check(point).unwrap())
                    .count();
                assert!(0 < matched && matched < num_points, "{filter:?}");
            }
        });
    }
}

/// A bulk build keeps the indexes that already exist, and applies no new one when cancelled.
#[test]
fn bulk_build_keeps_existing_indexes_and_can_be_cancelled() {
    let dir = Builder::new().prefix("payload_index").tempdir().unwrap();
    let mut index = create_struct_payload_index(dir.path(), 1000, 42);
    let _scope = ambient::test_guard();

    let existing = JsonPath::from_str(INT_KEY).unwrap();
    let new = JsonPath::from_str("new").unwrap();
    let fields = || {
        [&existing, &new]
            .map(|field| {
                (
                    field.clone(),
                    PayloadFieldSchema::FieldType(PayloadSchemaType::Integer),
                    ProgressTracker::new_for_test(),
                )
            })
            .into_iter()
            .collect::<Vec<_>>()
    };
    let indexed = |index: &StructPayloadIndex, field| index.field_indexes.contains_key(field);
    let count_before = index.config.indices.len();

    let result = index.set_indexed_bulk(fields(), 2, &AtomicBool::new(true));
    assert!(matches!(result, Err(OperationError::Cancelled { .. })));
    assert_eq!(index.config.indices.len(), count_before);
    assert!(indexed(&index, &existing) && !indexed(&index, &new));

    index
        .set_indexed_bulk(fields(), 2, &AtomicBool::new(false))
        .unwrap();
    assert!(indexed(&index, &existing) && indexed(&index, &new));
}

fn optimize_segment_for_test(segment: &Segment, dir: &std::path::Path) -> Segment {
    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: 2,
                distance: Distance::Dot,
                storage_type: VectorStorageType::Mmap,
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config: None,
                datatype: None,
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    fs_err::create_dir_all(dir).unwrap();
    let temp_dir = Builder::new().prefix("temp").tempdir_in(dir).unwrap();
    let mut builder = SegmentBuilder::new(
        temp_dir.path(),
        &config,
        &HnswGlobalConfig::default(),
        FeatureFlags::default(),
    )
    .unwrap();
    builder.update(&[segment], &AtomicBool::new(false)).unwrap();
    let optimized = builder.build_for_test(dir);
    assert!(!optimized.appendable_flag);
    optimized
}

fn match_str_cond(key: &str, value: &str) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_value(ValueVariants::String(value.to_string())),
    ))
}

fn match_any_str_cond(key: &str, values: &[&str]) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_any(crate::types::AnyVariants::Strings(
            values.iter().map(|s| (*s).to_string()).collect(),
        )),
    ))
}

fn match_int_cond(key: &str, value: i64) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_value(ValueVariants::Integer(value)),
    ))
}

fn match_any_int_cond(key: &str, values: &[i64]) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_any(crate::types::AnyVariants::Integers(
            values.iter().copied().collect(),
        )),
    ))
}

fn match_bool_cond(key: &str, value: bool) -> Condition {
    Condition::Field(FieldCondition::new_match(
        JsonPath::new(key),
        Match::new_value(ValueVariants::Bool(value)),
    ))
}

#[test]
fn issue_10125_single_valued_keyword_variants() {
    let _scope = ambient::test_guard();
    let key = JsonPath::new("status");

    for (label, memory_opt) in [
        ("mutable", None),
        ("immutable", Some(Memory::Cached)),
        ("on_disk", Some(Memory::Cold)),
    ] {
        let dir = Builder::new().prefix("issue_10125_kw").tempdir().unwrap();
        let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();
        // 500 points: 100 active, 300 deleted, 100 archived.
        for i in 0..500u64 {
            let status = if i < 100 {
                "active"
            } else if i < 400 {
                "deleted"
            } else {
                "archived"
            };
            segment
                .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            let payload: Payload = serde_json::from_value(json!({ "status": status })).unwrap();
            segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
        }
        let schema = match memory_opt {
            None => PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword),
            Some(memory) => {
                PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
                    memory: Some(memory),
                    ..Default::default()
                }))
            }
        };
        segment
            .create_field_index(600, &key, Some(&schema))
            .unwrap();

        let segment = if memory_opt.is_some() {
            optimize_segment_for_test(&segment, &dir.path().join("opt"))
        } else {
            segment
        };

        let must_and_must_not = Filter {
            must: Some(vec![match_str_cond("status", "active")]),
            must_not: Some(vec![match_str_cond("status", "deleted")]),
            should: None,
            min_should: None,
        };
        let standalone_any =
            Filter::new_must(match_any_str_cond("status", &["active", "archived"]));
        let should_disjoint = Filter {
            should: Some(vec![
                match_str_cond("status", "active"),
                match_str_cond("status", "archived"),
            ]),
            must: None,
            must_not: None,
            min_should: None,
        };
        let must_disjoint = Filter {
            must: Some(vec![
                match_str_cond("status", "active"),
                match_str_cond("status", "deleted"),
            ]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let multiple_must_not = Filter {
            must_not: Some(vec![
                match_str_cond("status", "active"),
                match_str_cond("status", "deleted"),
            ]),
            must: None,
            should: None,
            min_should: None,
        };

        segment.payload_index.borrow().with_view(|view| {
            let est = view.estimate_cardinality(&must_and_must_not).unwrap();
            assert_eq!((est.min, est.exp, est.max), (100, 100, 100), "{label}");

            let est = view.estimate_cardinality(&standalone_any).unwrap();
            assert_eq!((est.min, est.exp, est.max), (200, 200, 200), "{label}");

            let est = view.estimate_cardinality(&should_disjoint).unwrap();
            assert_eq!((est.min, est.exp, est.max), (200, 200, 200), "{label}");
            assert_eq!(est.primary_clauses.len(), 2, "{label}");

            let est = view.estimate_cardinality(&must_disjoint).unwrap();
            assert_eq!((est.min, est.exp, est.max), (0, 0, 0), "{label}");

            let est = view.estimate_cardinality(&multiple_must_not).unwrap();
            assert_eq!((est.min, est.exp, est.max), (100, 100, 100), "{label}");
        });

        // For OnDiskMapIndex, deleting 1 point must cause safe fallback (values_count > indexed_points).
        if memory_opt == Some(Memory::Cold) {
            let mut segment = segment;
            segment.delete_point(700, 499.into()).unwrap();
            segment.payload_index.borrow().with_view(|view| {
                let est = view.estimate_cardinality(&must_and_must_not).unwrap();
                assert!(est.min <= est.exp && est.exp <= est.max && est.max <= 499);
                // Safe fallback uses independent multiplication instead of exact single-valued sum.
                assert!(est.exp < 100, "{est:?}");
            });
        }
    }
}

#[test]
fn exact_match_int_dual_bool_uuid_indexes() {
    let _scope = ambient::test_guard();
    let dir = Builder::new()
        .prefix("exact_match_types")
        .tempdir()
        .unwrap();
    let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();

    let u1_lower = "550e8400-e29b-41d4-a716-446655440000";
    let u1_upper = "550E8400-E29B-41D4-A716-446655440000";
    let u2 = "660e8400-e29b-41d4-a716-446655440000";
    let u3 = "770e8400-e29b-41d4-a716-446655440000";

    for i in 0..100u64 {
        let code = (i % 4) as i64;
        let flag = i < 30;
        let uid = match i % 3 {
            0 => u1_lower,
            1 => u2,
            _ => u3,
        };
        let multi_uid = if i < 20 {
            json!([u1_lower, u2])
        } else {
            json!(u3)
        };
        let multi_flag = if i < 10 {
            json!([true, false])
        } else {
            json!(i < 60)
        };
        segment
            .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        let payload: Payload = serde_json::from_value(json!({
            "code_map": code,
            "code_dual": code,
            "flag_single": flag,
            "flag_multi": multi_flag,
            "uid_single": uid,
            "uid_multi": multi_uid,
        }))
        .unwrap();
        segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
    }

    // IntMapIndex only.
    segment
        .create_field_index(
            200,
            &JsonPath::new("code_map"),
            Some(&PayloadFieldSchema::FieldParams(
                PayloadSchemaParams::Integer(IntegerIndexParams {
                    lookup: Some(true),
                    range: Some(false),
                    ..Default::default()
                }),
            )),
        )
        .unwrap();
    // Dual [IntIndex, IntMapIndex].
    segment
        .create_field_index(
            201,
            &JsonPath::new("code_dual"),
            Some(&PayloadFieldSchema::FieldParams(
                PayloadSchemaParams::Integer(IntegerIndexParams {
                    lookup: Some(true),
                    range: Some(true),
                    ..Default::default()
                }),
            )),
        )
        .unwrap();
    segment
        .create_field_index(
            202,
            &JsonPath::new("flag_single"),
            Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Bool)),
        )
        .unwrap();
    segment
        .create_field_index(
            203,
            &JsonPath::new("flag_multi"),
            Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Bool)),
        )
        .unwrap();
    segment
        .create_field_index(
            204,
            &JsonPath::new("uid_single"),
            Some(&PayloadFieldSchema::FieldParams(PayloadSchemaParams::Uuid(
                UuidIndexParams::default(),
            ))),
        )
        .unwrap();
    segment
        .create_field_index(
            205,
            &JsonPath::new("uid_multi"),
            Some(&PayloadFieldSchema::FieldParams(PayloadSchemaParams::Uuid(
                UuidIndexParams::default(),
            ))),
        )
        .unwrap();

    segment.payload_index.borrow().with_view(|view| {
        // Standalone Match::Any and must+must_not on IntMapIndex and dual [IntIndex, IntMapIndex].
        for key in ["code_map", "code_dual"] {
            let any_filter = Filter::new_must(match_any_int_cond(key, &[0, 1, 2]));
            let est = view.estimate_cardinality(&any_filter).unwrap();
            assert_eq!((est.min, est.exp, est.max), (75, 75, 75), "{key}");

            let sub_filter = Filter {
                must: Some(vec![match_any_int_cond(key, &[0, 1])]),
                must_not: Some(vec![match_int_cond(key, 1)]),
                should: None,
                min_should: None,
            };
            let est = view.estimate_cardinality(&sub_filter).unwrap();
            assert_eq!((est.min, est.exp, est.max), (25, 25, 25), "{key}");
        }

        // Single-valued bool index.
        let bool_sv = Filter {
            must: Some(vec![match_bool_cond("flag_single", true)]),
            must_not: Some(vec![match_bool_cond("flag_single", false)]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&bool_sv).unwrap();
        assert_eq!((est.min, est.exp, est.max), (30, 30, 30));

        let bool_sv_none = Filter {
            must_not: Some(vec![
                match_bool_cond("flag_single", true),
                match_bool_cond("flag_single", false),
            ]),
            must: None,
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&bool_sv_none).unwrap();
        assert_eq!((est.min, est.exp, est.max), (0, 0, 0));

        // Multi-valued bool index ([true, false] points exist) stays independent.
        let bool_mv = Filter {
            must: Some(vec![match_bool_cond("flag_multi", true)]),
            must_not: Some(vec![match_bool_cond("flag_multi", false)]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&bool_mv).unwrap();
        assert!(est.exp < 60, "{est:?}");

        // Single-valued UuidMapIndex: standalone Match::Any and canonical subtraction.
        let uuid_any = Filter::new_must(match_any_str_cond("uid_single", &[u1_upper, u2]));
        let est = view.estimate_cardinality(&uuid_any).unwrap();
        // i % 3 == 0 -> 34 points, i % 3 == 1 -> 33 points.
        assert_eq!((est.min, est.exp, est.max), (67, 67, 67));

        let uuid_sub = Filter {
            must: Some(vec![match_any_str_cond("uid_single", &[u1_lower, u2])]),
            must_not: Some(vec![match_str_cond("uid_single", u1_upper)]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&uuid_sub).unwrap();
        assert_eq!((est.min, est.exp, est.max), (33, 33, 33));

        // Multi-valued UuidMapIndex stays independent for disjoint values, zero on canonical contradiction.
        let uuid_mv_indep = Filter {
            must: Some(vec![match_str_cond("uid_multi", u1_lower)]),
            must_not: Some(vec![match_str_cond("uid_multi", u3)]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&uuid_mv_indep).unwrap();
        assert!(est.exp < 20, "{est:?}");

        let uuid_mv_contra = Filter {
            must: Some(vec![match_str_cond("uid_multi", u1_lower)]),
            must_not: Some(vec![match_str_cond("uid_multi", u1_upper)]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&uuid_mv_contra).unwrap();
        assert_eq!((est.min, est.exp, est.max), (0, 0, 0));
    });
}

#[test]
fn multi_valued_keyword_arrays_duplicates_and_live_mutation() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("mv_and_mutation").tempdir().unwrap();
    let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();

    for i in 0..100u64 {
        let ab = json!([format!("a-{}", i % 2), format!("b-{}", i % 2)]);
        // 0-value (empty array) and 2-value points.
        let zero_two = if i < 50 { json!([]) } else { json!(["x", "y"]) };
        // Duplicate values within a single point are deduplicated by MapIndex.
        let dup_single = if i % 2 == 0 {
            json!(["red"])
        } else {
            json!(["red", "red"])
        };
        let live = json!(if i < 50 { "one" } else { "two" });

        segment
            .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        let payload: Payload = serde_json::from_value(json!({
            "ab": ab,
            "zero_two": zero_two,
            "dup_single": dup_single,
            "live": live,
        }))
        .unwrap();
        segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
    }

    for key in ["ab", "zero_two", "dup_single", "live"] {
        segment
            .create_field_index(
                200,
                &JsonPath::new(key),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
    }

    segment.payload_index.borrow().with_view(|view| {
        // Multi-valued a-*/b-* stays independent.
        let ab_filter = Filter {
            must: Some(vec![match_str_cond("ab", "a-0")]),
            must_not: Some(vec![match_str_cond("ab", "b-0")]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&ab_filter).unwrap();
        assert_eq!(est.exp, 25);

        // 0-value + 2-value field has values_count = 100, indexed_points = 50 -> PotentiallyMultiValued.
        let zt_filter = Filter {
            must: Some(vec![match_str_cond("zero_two", "x")]),
            must_not: Some(vec![match_str_cond("zero_two", "y")]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&zt_filter).unwrap();
        assert_eq!(est.exp, 25);

        // ["red"] + ["red", "red"] is deduplicated -> SingleValued.
        let dup_filter = Filter {
            must: Some(vec![match_str_cond("dup_single", "red")]),
            must_not: Some(vec![match_str_cond("dup_single", "blue")]),
            should: None,
            min_should: None,
        };
        let est = view.estimate_cardinality(&dup_filter).unwrap();
        assert_eq!((est.min, est.exp, est.max), (100, 100, 100));
    });

    // Live mutation: single -> multi -> single on mutable KeywordIndex.
    let live_filter = Filter {
        must: Some(vec![match_str_cond("live", "one")]),
        must_not: Some(vec![match_str_cond("live", "two")]),
        should: None,
        min_should: None,
    };
    segment.payload_index.borrow().with_view(|view| {
        let est = view.estimate_cardinality(&live_filter).unwrap();
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));
    });

    let multi_payload: Payload = serde_json::from_value(json!({ "live": ["one", "two"] })).unwrap();
    segment
        .set_payload(300, 0.into(), &multi_payload, &None)
        .unwrap();
    segment.payload_index.borrow().with_view(|view| {
        let est = view.estimate_cardinality(&live_filter).unwrap();
        assert!(
            est.exp < 50,
            "expected fallback after multi mutation: {est:?}"
        );
    });

    let single_payload: Payload = serde_json::from_value(json!({ "live": "one" })).unwrap();
    segment
        .set_payload(301, 0.into(), &single_payload, &None)
        .unwrap();
    segment.payload_index.borrow().with_view(|view| {
        let est = view.estimate_cardinality(&live_filter).unwrap();
        assert_eq!((est.min, est.exp, est.max), (50, 50, 50));
    });
}

#[test]
fn nested_field_index_returns_none_for_exact_match() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("nested_exact").tempdir().unwrap();
    let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();

    for i in 0..10u64 {
        segment
            .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
            .unwrap();
        let payload: Payload =
            serde_json::from_value(json!({ "offers": [{ "shop": "a" }] })).unwrap();
        segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
    }

    let key = JsonPath::from_str("offers[].shop").unwrap();
    let schema =
        PayloadFieldSchema::FieldParams(PayloadSchemaParams::Keyword(KeywordIndexParams {
            nested: Some(JsonPath::new("offers[]")),
            ..Default::default()
        }));
    segment
        .create_field_index(100, &key, Some(&schema))
        .unwrap();

    let values = ExactMatchValues::Strings(["a".to_string()].into_iter().collect());
    let payload_index = segment.payload_index.borrow();
    let indexes = payload_index.field_indexes.get(&key).unwrap();
    let nested = indexes
        .iter()
        .find(|index| index.is_nested())
        .expect("expected nested field index");
    assert_eq!(
        nested.exact_match_index(ExactMatchKind::Strings).unwrap(),
        None
    );
    assert_eq!(nested.single_valued_exact_match_sum(&values).unwrap(), None);
}

#[test]
fn tombstone_only_delete_falls_back_for_must_not_and_match_any() {
    let _scope = ambient::test_guard();

    // Case (a): 2 "a", 2 "b", 4 "c"; tombstone all "a" and "b" without clearing postings.
    {
        let dir = Builder::new()
            .prefix("tombstone_must_not")
            .tempdir()
            .unwrap();
        let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();
        for i in 0..8u64 {
            let value = if i < 2 {
                "a"
            } else if i < 4 {
                "b"
            } else {
                "c"
            };
            segment
                .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            let payload: Payload = serde_json::from_value(json!({ "k": value })).unwrap();
            segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
        }
        segment
            .create_field_index(
                100,
                &JsonPath::new("k"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();

        segment.appendable_flag = false;
        segment.append_only_mutations = true;
        for id in 0..4u64 {
            assert!(segment.delete_point(200 + id, id.into()).unwrap());
        }
        assert_eq!(segment.id_tracker.borrow().deleted_point_count(), 4);
        assert_eq!(segment.available_point_count(), 4);

        let must_not_ab = Filter {
            must: None,
            must_not: Some(vec![match_str_cond("k", "a"), match_str_cond("k", "b")]),
            should: None,
            min_should: None,
        };
        let disjoint_must = Filter {
            must: Some(vec![match_str_cond("k", "a"), match_str_cond("k", "b")]),
            must_not: None,
            should: None,
            min_should: None,
        };
        let must_excluded = Filter {
            must: Some(vec![match_str_cond("k", "a")]),
            must_not: Some(vec![match_str_cond("k", "a"), match_str_cond("k", "b")]),
            should: None,
            min_should: None,
        };

        segment.payload_index.borrow().with_view(|view| {
            // Must NOT return exact (0, 0, 0) when tombstoned postings remain in the index.
            let est = view.estimate_cardinality(&must_not_ab).unwrap();
            assert_eq!((est.min, est.exp, est.max), (0, 1, 2), "{est:?}");

            // Multiplicity metadata stays active, so exact contradictions still yield 0.
            let est = view.estimate_cardinality(&disjoint_must).unwrap();
            assert_eq!((est.min, est.exp, est.max), (0, 0, 0), "{est:?}");

            let est = view.estimate_cardinality(&must_excluded).unwrap();
            assert_eq!((est.min, est.exp, est.max), (0, 0, 0), "{est:?}");
        });
    }

    // Case (b): 3 "a", 3 "b", 4 "c" across keyword, integer, and UUID; tombstone 1 "a" and 1 "b".
    {
        let dir = Builder::new()
            .prefix("tombstone_match_any")
            .tempdir()
            .unwrap();
        let mut segment = build_simple_segment(&dir.path().join("src"), 2, Distance::Dot).unwrap();

        let u1_lower = "550e8400-e29b-41d4-a716-446655440000";
        let u1_upper = "550E8400-E29B-41D4-A716-446655440000";
        let u2 = "660e8400-e29b-41d4-a716-446655440000";
        let u3 = "770e8400-e29b-41d4-a716-446655440000";

        for i in 0..10u64 {
            let (kw, int_val, uuid_val) = if i < 3 {
                ("a", 1i64, u1_lower)
            } else if i < 6 {
                ("b", 2i64, u2)
            } else {
                ("c", 3i64, u3)
            };
            segment
                .upsert_point(i + 1, i.into(), only_default_vector(&[1.0, 1.0]))
                .unwrap();
            let payload: Payload = serde_json::from_value(json!({
                "kw": kw,
                "num": int_val,
                "uid": uuid_val,
            }))
            .unwrap();
            segment.set_full_payload(i + 1, i.into(), &payload).unwrap();
        }
        segment
            .create_field_index(
                100,
                &JsonPath::new("kw"),
                Some(&PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
            )
            .unwrap();
        segment
            .create_field_index(
                101,
                &JsonPath::new("num"),
                Some(&PayloadFieldSchema::FieldParams(
                    PayloadSchemaParams::Integer(IntegerIndexParams {
                        lookup: Some(true),
                        range: Some(false),
                        ..Default::default()
                    }),
                )),
            )
            .unwrap();
        segment
            .create_field_index(
                102,
                &JsonPath::new("uid"),
                Some(&PayloadFieldSchema::FieldParams(PayloadSchemaParams::Uuid(
                    UuidIndexParams::default(),
                ))),
            )
            .unwrap();

        let kw_any = Filter::new_must(match_any_str_cond("kw", &["a", "b"]));
        let int_any = Filter::new_must(match_any_int_cond("num", &[1, 2]));
        let uuid_any = Filter::new_must(match_any_str_cond("uid", &[u1_lower, u2]));
        let uuid_alias = Filter::new_must(match_any_str_cond("uid", &[u1_lower, u1_upper]));
        let uuid_invalid = Filter::new_must(match_any_str_cond("uid", &[u1_lower, "not-a-uuid"]));

        // Without tombstones, standalone Match::Any is exact and UUID aliases collapse cleanly.
        segment.payload_index.borrow().with_view(|view| {
            for (label, filter) in [("kw", &kw_any), ("int", &int_any), ("uuid", &uuid_any)] {
                let est = view.estimate_cardinality(filter).unwrap();
                assert_eq!((est.min, est.exp, est.max), (6, 6, 6), "{label}");
                assert_eq!(est.primary_clauses.len(), 1, "{label}");
            }

            let est = view.estimate_cardinality(&uuid_alias).unwrap();
            assert_eq!((est.min, est.exp, est.max), (3, 3, 3), "{est:?}");

            let est = view.estimate_cardinality(&uuid_invalid).unwrap();
            assert_eq!((est.min, est.max), (0, 10), "{est:?}");
        });

        // Tombstone 1 "a" (id 0) and 1 "b" (id 3) without clearing payload indexes.
        segment.appendable_flag = false;
        segment.append_only_mutations = true;
        assert!(segment.delete_point(200, 0.into()).unwrap());
        assert!(segment.delete_point(201, 3.into()).unwrap());
        assert_eq!(segment.id_tracker.borrow().deleted_point_count(), 2);
        assert_eq!(segment.available_point_count(), 8);

        segment.payload_index.borrow().with_view(|view| {
            for (label, filter) in [("kw", &kw_any), ("int", &int_any), ("uuid", &uuid_any)] {
                let est = view.estimate_cardinality(filter).unwrap();
                assert_eq!((est.min, est.exp, est.max), (3, 5, 6), "{label}: {est:?}");
                assert_eq!(est.primary_clauses.len(), 1, "{label}");
            }

            // `uuid.rs` collapses canonical UUID aliases into a single posting lookup.
            let est = view.estimate_cardinality(&uuid_alias).unwrap();
            assert_eq!((est.min, est.exp, est.max), (3, 3, 3), "{est:?}");

            let est = view.estimate_cardinality(&uuid_invalid).unwrap();
            assert_eq!((est.min, est.max), (0, 8), "{est:?}");
        });
    }
}
