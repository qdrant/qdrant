use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::atomic::AtomicUsize;

use common::flags::FeatureFlags;
use common::tar_unpack::tar_unpack_file;
use common::{ambient, tar_ext};
use rand::RngExt;
use segment::data_types::vector_name_config::{DenseVectorConfig, VectorNameConfig};
use segment::data_types::vectors::{DEFAULT_VECTOR_NAME, VectorInternal, only_default_vector};
use segment::entry::SnapshotEntry as _;
use segment::id_tracker::IdTrackerRead as _;
use segment::json_path::JsonPath;
use segment::payload_json;
use segment::pending_changes::{
    PersistedProxyChanges, list_pending_changes_log_files, recover_pending_changes,
};
use segment::segment_constructor::segment_builder::SegmentBuilder;
use segment::segment_constructor::simple_segment_constructor::build_simple_segment;
use segment::segment_constructor::{get_vector_storage_path, load_segment, normalize_segment_dir};
use segment::types::{
    Distance, HnswGlobalConfig, Indexes, PayloadContainer, SnapshotFormat, VectorDataConfig,
    VectorStorageDatatype, VectorStorageType,
};
use serde_json::Value;
use tempfile::Builder;

use super::*;
use crate::fixtures::*;
use crate::operations::point_ops::{PointStructPersisted, VectorStructPersisted};
use crate::optimize::unwrap_proxy;
use crate::proxy_segment::ProxySegment;
use crate::segment_holder::locked::LockedSegmentHolder;
use crate::segment_manifest::SegmentsManifest;
use crate::update::upsert_points;

#[test]
fn test_add_and_swap() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment1 = build_segment_1(dir.path());
    let segment2 = build_segment_2(dir.path());

    let mut holder = SegmentHolder::default();

    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    assert_ne!(sid1, sid2);

    let segment3 = build_simple_segment(dir.path(), 4, Distance::Dot).unwrap();

    let (_sid3, replaced_segments) = holder.swap_new(segment3, &[sid1, sid2]);
    replaced_segments
        .into_iter()
        .for_each(|s| s.drop_data().unwrap());
}

#[test]
fn test_apply_to_appendable() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let appendable_segment = build_segment_1(dir.path());

    let mut immutable_segment = build_segment_2(dir.path());
    immutable_segment.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let appendable_id = holder.add_new(appendable_segment);
    let immutable_id = holder.add_new(immutable_segment);

    let point_ids = [1.into(), 2.into(), 11.into(), 12.into()];
    let mut updated_in_place = Vec::new();
    let mut moved_to_appendable = Vec::new();

    ambient::test(|| {
        holder.apply_points_with_conditional_move(
            100,
            &point_ids,
            |point_id, segment| {
                updated_in_place.push(point_id);
                assert!(segment.has_point(point_id, common::types::DeferredBehavior::WithDeferred));
                Ok(true)
            },
            |point_id, _, _, _| {
                moved_to_appendable.push(point_id);
            },
            None,
        )
    })
    .unwrap();

    // All points were updated
    assert_eq!(
        point_ids.len(),
        updated_in_place.len() + moved_to_appendable.len()
    );

    let appendable_segment = holder.get(appendable_id).unwrap().get();
    let appendable_segment = appendable_segment.read();

    let immutable_segment = holder.get(immutable_id).unwrap().get();
    let immutable_segment = immutable_segment.read();

    // All points were moved from immutable into appendable segment
    for point_id in point_ids {
        assert!(
            appendable_segment.has_point(point_id, common::types::DeferredBehavior::WithDeferred)
        );
    }

    assert!(!immutable_segment.has_point(11.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(!immutable_segment.has_point(12.into(), common::types::DeferredBehavior::WithDeferred));
}

/// A whole-point replace (upsert) must not read the moved point's old data:
/// the CoW callback gets empty buffers, while the regular move pre-fills them.
#[test]
fn test_conditional_replace_does_not_read_source_point() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut immutable_segment = build_segment_2(dir.path()); // has points 11 and 12
    immutable_segment.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let appendable_id = holder.add_new(empty_segment(dir.path()));
    let immutable_id = holder.add_new(immutable_segment);

    let new_vector = vec![0.0, 0.0, 1.0, 0.0];
    let new_payload = payload_json! {"replaced": true};

    // Regular move: the callback sees the existing vector.
    ambient::test(|| {
        holder.apply_points_with_conditional_move(
            100,
            &[11.into()],
            |_, _| unreachable!("point is in a non-appendable segment"),
            |_, raw_vectors, _, _| {
                assert_eq!(raw_vectors.len(), 1, "move must hand over the old vector");
            },
            None,
        )
    })
    .unwrap();

    // Replace: the callback gets nothing of the old point and writes it whole.
    let mut moved = Vec::new();
    ambient::test(|| {
        holder.apply_points_with_conditional_replace(
            101,
            &[12.into()],
            |_, _| unreachable!("point is in a non-appendable segment"),
            |point_id, raw_vectors, updated_vectors, payload| {
                assert!(raw_vectors.is_empty(), "replace must not read old vectors");
                assert!(payload.is_empty(), "replace must not read old payload");
                updated_vectors.insert(
                    DEFAULT_VECTOR_NAME.into(),
                    VectorInternal::from(new_vector.clone()),
                );
                *payload = new_payload.clone();
                moved.push(point_id);
            },
            None,
        )
    })
    .unwrap();
    assert_eq!(moved, vec![PointIdType::from(12)]);

    let immutable_segment = holder.get(immutable_id).unwrap().get();
    assert!(
        !immutable_segment
            .read()
            .has_point(12.into(), common::types::DeferredBehavior::WithDeferred)
    );

    let appendable_segment = holder.get(appendable_id).unwrap().get();
    let appendable_segment = appendable_segment.read();
    assert_eq!(
        appendable_segment
            .vector(DEFAULT_VECTOR_NAME, 12.into())
            .unwrap(),
        Some(VectorInternal::from(new_vector)),
    );
    assert_eq!(appendable_segment.payload(12.into()).unwrap(), new_payload);
}

/// Test applying points and conditionally moving them if operation versions are off
///
/// More specifically, this tests the move is still applied correctly even if segments already
/// have a newer version. That very situation can happen when replaying the WAL after a crash
/// where only some of the segments have been flushed properly.
///
/// Before <https://github.com/qdrant/qdrant/pull/4060> the copy and delete operation to move a
/// point to another segment may only be partially executed if an operation ID was given that
/// is older than the current segment version. It resulted in missing points. This test asserts
/// this cannot happen anymore.
#[rstest::rstest]
#[case::segments_older(false, false)]
#[case::non_appendable_newer_appendable_older(true, false)]
#[case::non_appendable_older_appendable_newer(false, true)]
#[case::segments_newer(true, true)]
fn test_apply_and_move_old_versions(
    #[case] segment_1_high_version: bool,
    #[case] segment_2_high_version: bool,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut segment1 = build_segment_1(dir.path());
    let mut segment2 = build_segment_2(dir.path());

    let _scope = ambient::test_guard();

    // Insert operation 100 with point 123 and 456 into segment 1, and 789 into segment 2
    segment1
        .upsert_point(
            100,
            123.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 1.0, 2.0, 3.0]),
        )
        .unwrap();
    segment1
        .upsert_point(
            100,
            456.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 1.0, 2.0, 3.0]),
        )
        .unwrap();
    segment2
        .upsert_point(
            100,
            789.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 1.0, 2.0, 3.0]),
        )
        .unwrap();

    // Bump segment version of segment 1 and/or 2 to a high value
    // Here we insert a random point to achieve this, normally this could happen on restart if
    // segments are not all flushed at the same time
    if segment_1_high_version {
        segment1
            .upsert_point(
                99999,
                99999.into(),
                segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]),
            )
            .unwrap();
    }
    if segment_2_high_version {
        segment2
            .upsert_point(
                99999,
                99999.into(),
                segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]),
            )
            .unwrap();
    }

    // Segment 1 is non-appendable, segment 2 is appendable
    segment1.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    // Update point 123, 456 and 789 in the non-appendable segment to move it to segment 2
    let op_num = 101;
    let mut processed_points: Vec<PointIdType> = vec![];
    let mut processed_points2: Vec<PointIdType> = vec![];
    holder
        .apply_points_with_conditional_move(
            op_num,
            &[123.into(), 456.into(), 789.into()],
            |point_id, segment| {
                processed_points.push(point_id);
                assert!(segment.has_point(point_id, common::types::DeferredBehavior::WithDeferred));
                Ok(true)
            },
            |point_id, _, _, _| processed_points2.push(point_id),
            None,
        )
        .unwrap();
    assert_eq!(3, processed_points.len() + processed_points2.len());

    let locked_segment_1 = holder.get(sid1).unwrap().get();
    let read_segment_1 = locked_segment_1.read();
    let locked_segment_2 = holder.get(sid2).unwrap().get();
    let read_segment_2 = locked_segment_2.read();

    for i in &processed_points2 {
        assert!(read_segment_2.has_point(*i, common::types::DeferredBehavior::WithDeferred));
    }

    // Point 123 and 456 should have moved from segment 1 into 2
    assert!(!read_segment_1.has_point(123.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(!read_segment_1.has_point(456.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(!read_segment_1.has_point(789.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(read_segment_2.has_point(123.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(read_segment_2.has_point(456.into(), common::types::DeferredBehavior::WithDeferred));
    assert!(read_segment_2.has_point(789.into(), common::types::DeferredBehavior::WithDeferred));
}

#[test]
fn test_cow_operation() {
    const PAYLOAD_KEY: &str = "test-value";

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let segment1 = build_segment_1(dir.path());
    let mut segment2 = build_segment_1(dir.path());

    let _scope = ambient::test_guard();

    segment2
        .upsert_point(
            100,
            123.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 1.0, 2.0, 3.0]),
        )
        .unwrap();
    let mut payload = Payload::default();
    payload.0.insert(PAYLOAD_KEY.to_string(), 42.into());
    segment2
        .set_full_payload(100, 123.into(), &payload)
        .unwrap();
    segment2.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    {
        let locked_segment_1 = holder.get(sid1).unwrap().get();
        let read_segment_1 = locked_segment_1.read();
        assert!(
            !read_segment_1.has_point(123.into(), common::types::DeferredBehavior::WithDeferred)
        );

        let locked_segment_2 = holder.get(sid2).unwrap().get();
        let read_segment_2 = locked_segment_2.read();
        assert!(
            read_segment_2.has_point(123.into(), common::types::DeferredBehavior::WithDeferred)
        );
        let vector = read_segment_2
            .vector(DEFAULT_VECTOR_NAME, 123.into())
            .unwrap()
            .unwrap();
        assert_ne!(vector, VectorInternal::Dense(vec![9.0; 4]));
        assert_eq!(
            read_segment_2
                .payload(123.into())
                .unwrap()
                .get_value(&JsonPath::from_str(PAYLOAD_KEY).unwrap())[0],
            &Value::from(42)
        );
    }

    holder
        .apply_points_with_conditional_move(
            1010,
            &[123.into()],
            |_, _| unreachable!(),
            |_point_id, _raw_vectors, vectors, payload| {
                vectors.insert(
                    DEFAULT_VECTOR_NAME.to_owned(),
                    VectorInternal::Dense(vec![9.0; 4]),
                );
                payload.0.insert(PAYLOAD_KEY.to_string(), 2.into());
            },
            None,
        )
        .unwrap();

    let locked_segment_1 = holder.get(sid1).unwrap().get();
    let read_segment_1 = locked_segment_1.read();

    assert!(read_segment_1.has_point(123.into(), common::types::DeferredBehavior::WithDeferred));

    let new_vector = read_segment_1
        .vector(DEFAULT_VECTOR_NAME, 123.into())
        .unwrap()
        .unwrap();
    assert_eq!(new_vector, VectorInternal::Dense(vec![9.0; 4]));
    let new_payload_value = read_segment_1.payload(123.into()).unwrap();
    assert_eq!(
        new_payload_value.get_value(&JsonPath::from_str(PAYLOAD_KEY).unwrap())[0],
        &Value::from(2)
    );
}

/// A CoW move into an append-only destination must allocate exactly one
/// internal slot: raw vectors, updated vectors and payload travel in one
/// fused write (`upsert_moved_point`), not one clone per part.
#[test]
fn test_cow_move_append_only_single_slot() {
    const PAYLOAD_KEY: &str = "test-value";

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut destination = empty_segment(dir.path());
    destination.append_only_mutations = true;
    let destination_id_tracker = destination.id_tracker.clone();

    let mut source = build_segment_1(dir.path());
    let _scope = ambient::test_guard();
    source
        .upsert_point(
            100,
            123.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 1.0, 2.0, 3.0]),
        )
        .unwrap();
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let dst_sid = holder.add_new(destination);
    holder.add_new(source);

    holder
        .apply_points_with_conditional_move(
            1010,
            &[123.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_point_id, _raw_vectors, vectors, payload| {
                vectors.insert(
                    DEFAULT_VECTOR_NAME.to_owned(),
                    VectorInternal::Dense(vec![9.0; 4]),
                );
                payload.0.insert(PAYLOAD_KEY.to_string(), 2.into());
            },
            None,
        )
        .unwrap();

    // The moved point occupies exactly one slot in the destination, with the
    // overlaid vector and payload.
    assert_eq!(destination_id_tracker.borrow().total_point_count(), 1);
    let locked_destination = holder.get(dst_sid).unwrap().get();
    let read_destination = locked_destination.read();
    assert_eq!(
        read_destination
            .vector(DEFAULT_VECTOR_NAME, 123.into())
            .unwrap(),
        Some(VectorInternal::Dense(vec![9.0; 4])),
    );
    assert_eq!(
        read_destination
            .payload(123.into())
            .unwrap()
            .get_value(&JsonPath::from_str(PAYLOAD_KEY).unwrap())[0],
        &Value::from(2)
    );
}

/// TurboQuant-as-datatype vectors must survive repeated CoW moves between
/// segments without degrading.
///
/// The CoW arm of [`SegmentHolder::apply_points_with_conditional_move`] reads
/// the point's vectors decoded to `f32` and re-inserts them with
/// `upsert_point`, so a TQ-datatype vector is dequantized and requantized on
/// every move. TurboQuant requantization is not idempotent — for Dot/L2 the
/// stored per-vector scale factor picks up the centroid-norm bias on every
/// cycle — so each move degrades the vector a little further beyond the
/// initial (expected, one-off) quantization loss.
///
/// This test ping-pongs one point between two TQ segments, and asserts the
/// decoded vector never drifts from its first-generation value (the read-back
/// right after initial ingestion). The holder classifies segments as
/// (non-)appendable once, at insertion, so each round uses a fresh holder with
/// the segment roles swapped instead of flipping flags under a live holder.
#[test]
fn test_cow_move_does_not_degrade_turbo_vectors() {
    const DIM: usize = 128;
    const ROUNDTRIPS: u64 = 32;

    let config = SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Dot,
                storage_type: VectorStorageType::ChunkedMmap,
                index: Indexes::Plain {},
                quantization_config: None,
                multivector_config: None,
                datatype: Some(VectorStorageDatatype::Turbo4),
            },
        )]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (mut segment_a, _) = build_segment(dir.path(), &config, None, true).unwrap();
    let (segment_b, _) = build_segment(dir.path(), &config, None, true).unwrap();

    let _scope = ambient::test_guard();
    let point_id: PointIdType = 7.into();
    let original: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.37).sin()).collect();
    segment_a
        .upsert_point(100, point_id, only_default_vector(&original))
        .unwrap();

    let read_dense = |segment: &dyn SegmentEntry| -> Vec<f32> {
        match segment
            .vector(DEFAULT_VECTOR_NAME, point_id)
            .unwrap()
            .unwrap()
        {
            VectorInternal::Dense(vector) => vector,
            VectorInternal::Sparse(_) | VectorInternal::MultiDense(_) => {
                panic!("expected a dense vector")
            }
        }
    };

    // First-generation read-back: the original vector after its initial
    // (expected, one-off) quantization. Moves must preserve it exactly.
    let first_generation = read_dense(&segment_a);

    let segment_a = Arc::new(RwLock::new(segment_a));
    let segment_b = Arc::new(RwLock::new(segment_b));

    // L2 distance of each round's read-back from the first generation.
    let mut drift = Vec::new();
    for round in 0..ROUNDTRIPS {
        let (source, destination) = if round % 2 == 0 {
            (&segment_a, &segment_b)
        } else {
            (&segment_b, &segment_a)
        };

        // The segment holding the point is non-appendable and the other one is
        // the only appendable destination, so the call must take the CoW-move
        // arm.
        source.write().appendable_flag = false;
        destination.write().appendable_flag = true;
        let mut holder = SegmentHolder::default();
        holder.add_new_locked(LockedSegment::Original(source.clone()));
        holder.add_new_locked(LockedSegment::Original(destination.clone()));

        holder
            .apply_points_with_conditional_move(
                101 + round,
                &[point_id],
                |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
                |_, _, _, _| {}, // no-op: a pure move
                None,
            )
            .unwrap();

        let source = source.read();
        let destination = destination.read();
        assert!(!source.has_point(point_id, DeferredBehavior::WithDeferred));
        assert!(destination.has_point(point_id, DeferredBehavior::WithDeferred));

        let read_back = read_dense(&*destination);
        drift.push(
            first_generation
                .iter()
                .zip(&read_back)
                .map(|(&a, &b)| (a - b).powi(2))
                .sum::<f32>()
                .sqrt(),
        );
    }

    assert!(
        drift.iter().all(|&distance| distance == 0.0),
        "TurboQuant vector degraded across CoW moves; L2 distance from the \
         first-generation read-back after each move: {drift:?}",
    );
}

/// A CoW move where the operation overlays one named vector must re-encode
/// only that name: the untouched sibling TQ vector travels as verbatim bytes
/// (bit-identical read-back), and the overlaid name reads back exactly like a
/// fresh direct ingest of the same data.
#[test]
fn test_cow_move_overlay_preserves_untouched_turbo_vector() {
    const DIM: usize = 128;
    const KEEP: &str = "keep";
    const REPLACE: &str = "replace";

    let vector_config = VectorDataConfig {
        size: DIM,
        distance: Distance::Dot,
        storage_type: VectorStorageType::ChunkedMmap,
        index: Indexes::Plain {},
        quantization_config: None,
        multivector_config: None,
        datatype: Some(VectorStorageDatatype::Turbo4),
    };
    let config = SegmentConfig {
        vector_data: HashMap::from([
            (KEEP.to_owned(), vector_config.clone()),
            (REPLACE.to_owned(), vector_config),
        ]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (mut source, _) = build_segment(dir.path(), &config, None, true).unwrap();
    let (destination, _) = build_segment(dir.path(), &config, None, true).unwrap();

    let _scope = ambient::test_guard();
    let point_id: PointIdType = 7.into();
    let keep_vec: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.37).sin()).collect();
    let old_replace: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.11).cos()).collect();
    let fresh_replace: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.73).sin()).collect();

    source
        .upsert_point(
            100,
            point_id,
            NamedVectors::from_pairs([
                (KEEP.to_owned(), keep_vec.clone()),
                (REPLACE.to_owned(), old_replace.clone()),
            ]),
        )
        .unwrap();

    let read_dense = |segment: &dyn SegmentEntry, name: &str| -> Vec<f32> {
        match segment.vector(name, point_id).unwrap().unwrap() {
            VectorInternal::Dense(vector) => vector,
            VectorInternal::Sparse(_) | VectorInternal::MultiDense(_) => {
                panic!("expected a dense vector")
            }
        }
    };

    // First-generation read-back of the untouched name: must survive the move
    // bit-identically.
    let first_generation_keep = read_dense(&source, KEEP);

    // Oracle for the overlaid name: a fresh direct ingest into a same-config
    // segment (TQ encoding is deterministic for equal configs).
    let (mut oracle, _) = build_segment(dir.path(), &config, None, true).unwrap();
    oracle
        .upsert_point(
            100,
            point_id,
            NamedVectors::from_pairs([
                (KEEP.to_owned(), keep_vec.clone()),
                (REPLACE.to_owned(), fresh_replace.clone()),
            ]),
        )
        .unwrap();
    let expected_replace = read_dense(&oracle, REPLACE);

    // Same pattern as test_cow_move_does_not_degrade_turbo_vectors: keep own
    // Arc handles so the read-back guard derefs to &Segment (→ &dyn SegmentEntry).
    source.appendable_flag = false;
    let source = Arc::new(RwLock::new(source));
    let destination = Arc::new(RwLock::new(destination));
    let mut holder = SegmentHolder::default();
    holder.add_new_locked(LockedSegment::Original(source.clone()));
    holder.add_new_locked(LockedSegment::Original(destination.clone()));

    holder
        .apply_points_with_conditional_move(
            101,
            &[point_id],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _raw_vectors, updated_vectors, _| {
                updated_vectors.insert(
                    REPLACE.to_owned(),
                    VectorInternal::Dense(fresh_replace.clone()),
                );
            },
            None,
        )
        .unwrap();

    let destination = destination.read();
    assert!(destination.has_point(point_id, DeferredBehavior::WithDeferred));

    assert_eq!(
        read_dense(&*destination, KEEP),
        first_generation_keep,
        "untouched named vector must travel as verbatim bytes",
    );
    assert_eq!(
        read_dense(&*destination, REPLACE),
        expected_replace,
        "overlaid named vector must equal a fresh direct ingest",
    );
}

/// A CoW move where the operation deletes one named vector must drop exactly
/// that name at the destination while the surviving TQ vector travels as
/// verbatim bytes (bit-identical read-back).
#[test]
fn test_cow_move_delete_name_preserves_survivor() {
    const DIM: usize = 128;
    const KEEP: &str = "keep";
    const DROP: &str = "drop";

    let vector_config = VectorDataConfig {
        size: DIM,
        distance: Distance::Dot,
        storage_type: VectorStorageType::ChunkedMmap,
        index: Indexes::Plain {},
        quantization_config: None,
        multivector_config: None,
        datatype: Some(VectorStorageDatatype::Turbo4),
    };
    let config = SegmentConfig {
        vector_data: HashMap::from([
            (KEEP.to_owned(), vector_config.clone()),
            (DROP.to_owned(), vector_config),
        ]),
        sparse_vector_data: Default::default(),
        payload_storage_type: Default::default(),
        id_tracker_memory: None,
    };
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let (mut source, _) = build_segment(dir.path(), &config, None, true).unwrap();
    let (destination, _) = build_segment(dir.path(), &config, None, true).unwrap();

    let _scope = ambient::test_guard();
    let point_id: PointIdType = 7.into();
    let keep_vec: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.37).sin()).collect();
    let drop_vec: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.11).cos()).collect();

    source
        .upsert_point(
            100,
            point_id,
            NamedVectors::from_pairs([
                (KEEP.to_owned(), keep_vec.clone()),
                (DROP.to_owned(), drop_vec.clone()),
            ]),
        )
        .unwrap();

    let read_dense = |segment: &dyn SegmentEntry, name: &str| -> Vec<f32> {
        match segment.vector(name, point_id).unwrap().unwrap() {
            VectorInternal::Dense(vector) => vector,
            VectorInternal::Sparse(_) | VectorInternal::MultiDense(_) => {
                panic!("expected a dense vector")
            }
        }
    };
    let first_generation_keep = read_dense(&source, KEEP);

    // Own Arc handles, as in test_cow_move_does_not_degrade_turbo_vectors.
    source.appendable_flag = false;
    let source = Arc::new(RwLock::new(source));
    let destination = Arc::new(RwLock::new(destination));
    let mut holder = SegmentHolder::default();
    holder.add_new_locked(LockedSegment::Original(source.clone()));
    holder.add_new_locked(LockedSegment::Original(destination.clone()));

    holder
        .apply_points_with_conditional_move(
            101,
            &[point_id],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, raw_vectors, _, _| {
                raw_vectors.retain(|(name, _)| name != DROP);
            },
            None,
        )
        .unwrap();

    let destination = destination.read();
    assert!(destination.has_point(point_id, DeferredBehavior::WithDeferred));

    assert_eq!(
        read_dense(&*destination, KEEP),
        first_generation_keep,
        "surviving named vector must travel as verbatim bytes",
    );
    assert!(
        destination.vector(DROP, point_id).unwrap().is_none(),
        "deleted named vector must not exist at the destination",
    );
}

/// A CoW move between segments whose vector configs differ only in segment
/// role fields (storage type, index, quantization) must succeed — that is the
/// normal shape of a move out of an optimizer-built segment into an appendable
/// one. Only encoding-relevant fields (size, distance, datatype, multivector
/// config) must match for raw bytes to be portable.
///
/// Regression test: the CoW arm's config guard compared full
/// `VectorDataConfig` structs and panicked (debug builds) on every move out of
/// an optimized segment.
#[test]
fn test_cow_move_allows_role_config_differences() {
    const DIM: usize = 128;

    let make_config = |storage_type: VectorStorageType| SegmentConfig {
        vector_data: HashMap::from([(
            DEFAULT_VECTOR_NAME.to_owned(),
            VectorDataConfig {
                size: DIM,
                distance: Distance::Dot,
                storage_type,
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

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    // Source and destination differ in storage type only; the byte encoding
    // (f32 dense) is identical on both sides.
    let (mut source, _) = build_segment(
        dir.path(),
        &make_config(VectorStorageType::InRamChunkedMmap),
        None,
        true,
    )
    .unwrap();
    let (destination, _) = build_segment(
        dir.path(),
        &make_config(VectorStorageType::ChunkedMmap),
        None,
        true,
    )
    .unwrap();

    let _scope = ambient::test_guard();
    let point_id: PointIdType = 7.into();
    let original: Vec<f32> = (0..DIM).map(|i| (i as f32 * 0.37).sin()).collect();
    source
        .upsert_point(
            100,
            point_id,
            segment::data_types::vectors::only_default_vector(&original),
        )
        .unwrap();

    // Own Arc handles, as in test_cow_move_does_not_degrade_turbo_vectors.
    source.appendable_flag = false;
    let source = Arc::new(RwLock::new(source));
    let destination = Arc::new(RwLock::new(destination));
    let mut holder = SegmentHolder::default();
    holder.add_new_locked(LockedSegment::Original(source.clone()));
    holder.add_new_locked(LockedSegment::Original(destination.clone()));

    holder
        .apply_points_with_conditional_move(
            101,
            &[point_id],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {}, // no-op: a pure move
            None,
        )
        .unwrap();

    let destination = destination.read();
    assert!(destination.has_point(point_id, DeferredBehavior::WithDeferred));
    match destination
        .vector(DEFAULT_VECTOR_NAME, point_id)
        .unwrap()
        .unwrap()
    {
        VectorInternal::Dense(vector) => assert_eq!(
            vector, original,
            "f32 dense vector must travel losslessly across role-config differences",
        ),
        VectorInternal::Sparse(_) | VectorInternal::MultiDense(_) => {
            panic!("expected a dense vector")
        }
    }
}

#[test]
fn test_points_deduplication() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut segment1 = build_segment_1(dir.path());
    let mut segment2 = build_segment_1(dir.path());

    let _scope = ambient::test_guard();

    segment1
        .set_payload(100, 1.into(), &payload_json! {}, &None)
        .unwrap();
    segment1
        .set_payload(100, 2.into(), &payload_json! {}, &None)
        .unwrap();

    segment2
        .set_payload(200, 4.into(), &payload_json! {}, &None)
        .unwrap();
    segment2
        .set_payload(200, 5.into(), &payload_json! {}, &None)
        .unwrap();

    let mut holder = SegmentHolder::default();

    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    let res = deduplicate_points_sync(&holder).unwrap();

    assert_eq!(5, res);

    assert!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(1.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(2.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        !holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(1.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        !holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(2.into(), common::types::DeferredBehavior::WithDeferred)
    );

    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(4.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(5.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        !holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(4.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        !holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(5.into(), common::types::DeferredBehavior::WithDeferred)
    );
}

/// Unit test for a specific bug we caught before.
///
/// See: <https://github.com/qdrant/qdrant/pull/5585>
#[test]
fn test_points_deduplication_bug() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut segment1 = empty_segment(dir.path());
    let mut segment2 = empty_segment(dir.path());

    let _scope = ambient::test_guard();

    segment1
        .upsert_point(
            2,
            10.into(),
            segment::data_types::vectors::only_default_vector(&[0.0; 4]),
        )
        .unwrap();
    segment2
        .upsert_point(
            3,
            10.into(),
            segment::data_types::vectors::only_default_vector(&[0.0; 4]),
        )
        .unwrap();

    segment1
        .upsert_point(
            1,
            11.into(),
            segment::data_types::vectors::only_default_vector(&[0.0; 4]),
        )
        .unwrap();
    segment2
        .upsert_point(
            2,
            11.into(),
            segment::data_types::vectors::only_default_vector(&[0.0; 4]),
        )
        .unwrap();

    let mut holder = SegmentHolder::default();

    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    let duplicate_count = holder
        .find_duplicated_points()
        .values()
        .map(|ids| ids.len())
        .sum::<usize>();
    assert_eq!(2, duplicate_count);

    let removed_count = deduplicate_points_sync(&holder).unwrap();
    assert_eq!(2, removed_count);

    assert!(
        !holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(10.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(10.into(), common::types::DeferredBehavior::WithDeferred)
    );

    assert!(
        !holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred)
    );

    assert_eq!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .available_point_count(),
        0,
    );
    assert_eq!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .available_point_count(),
        2,
    );
}

/// Segment with points `0..point_count`, all of the same version.
fn segment_with_same_version_points(path: &Path, point_count: u64) -> LockedSegment {
    let mut segment = empty_segment(path);
    for id in 0..point_count {
        segment
            .upsert_point(1, id.into(), only_default_vector(&[0.0; 4]))
            .unwrap();
    }
    LockedSegment::from(segment)
}

/// Points left in each segment after deduplication, in the order of `segments`. The holder gets
/// the segments in `load_order`.
fn points_after_deduplication(
    segments: &[LockedSegment],
    load_order: &[usize],
) -> Vec<Vec<PointIdType>> {
    let mut holder = SegmentHolder::default();
    let segment_ids: HashMap<usize, SegmentId> = load_order
        .iter()
        .map(|&idx| (idx, holder.add_new_locked(segments[idx].clone())))
        .collect();
    let duplicates = holder.find_duplicated_points();

    segments
        .iter()
        .enumerate()
        .map(|(idx, segment)| {
            let LockedSegment::Original(segment) = segment else {
                panic!("expected an original segment");
            };
            let removed = duplicates.get(&segment_ids[&idx]);
            segment
                .read()
                .iter_points()
                .filter(|point_id| !removed.is_some_and(|removed| removed.contains(point_id)))
                .collect()
        })
        .collect()
}

/// Copies of the same version must stay together in the largest of equally new segments.
///
/// See: <https://github.com/qdrant/qdrant/issues/12386>
#[test]
fn test_points_deduplication_prefers_largest_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let segments =
        [2, 10, 5].map(|point_count| segment_with_same_version_points(dir.path(), point_count));
    let all_points: Vec<PointIdType> = (0..10).map(PointIdType::from).collect();

    for load_order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        assert_eq!(
            points_after_deduplication(&segments, &load_order),
            [vec![], all_points.clone(), vec![]],
            "load order {load_order:?}",
        );
    }
}

/// Copies of the same version must stay in the segment rebuilt from another one, not in its source.
///
/// Both have the same number of points after the rebuild. Points deleted from the rebuilt segment
/// later make it smaller than its source.
#[test]
fn test_points_deduplication_prefers_rebuilt_segment() {
    let _scope = ambient::test_guard();

    for deleted_after_rebuild in [0, 1] {
        let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
        let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();

        // Mostly deleted segment, as picked up by the vacuum optimizer
        let mut source = empty_segment(dir.path());
        for id in 0..10 {
            source
                .upsert_point(1, id.into(), only_default_vector(&[1.0; 4]))
                .unwrap();
        }
        for id in 0..7 {
            source.delete_point(2, id.into()).unwrap();
        }

        let mut builder = SegmentBuilder::new(
            temp_dir.path(),
            &source.segment_config,
            &HnswGlobalConfig::default(),
            FeatureFlags::default(),
        )
        .unwrap();
        builder.update(&[&source], &AtomicBool::new(false)).unwrap();
        let mut rebuilt = builder.build_for_test(dir.path());
        for id in 7..7 + deleted_after_rebuild {
            rebuilt.delete_point(3, id.into()).unwrap();
        }
        let rebuilt_points: Vec<PointIdType> = rebuilt.iter_points().collect();
        assert_eq!(rebuilt_points.len() as u64, 3 - deleted_after_rebuild);

        let segments = [LockedSegment::from(source), LockedSegment::from(rebuilt)];
        for load_order in [[0, 1], [1, 0]] {
            let points = points_after_deduplication(&segments, &load_order);
            assert_eq!(points[1], rebuilt_points, "load order {load_order:?}");
            assert!(
                points[0].iter().all(|id| !rebuilt_points.contains(id)),
                "load order {load_order:?}",
            );
        }
    }
}

/// Segments are loaded concurrently, so their order must not decide which copies are kept.
///
/// See: <https://github.com/qdrant/qdrant/issues/12386>
#[test]
fn test_points_deduplication_ignores_load_order() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let segments = [5, 5].map(|count| segment_with_same_version_points(dir.path(), count));

    assert_eq!(
        points_after_deduplication(&segments, &[0, 1]),
        points_after_deduplication(&segments, &[1, 0]),
    );
}

#[test]
fn test_points_deduplication_randomized() {
    const POINT_COUNT: usize = 1000;

    let mut rand = rand::rng();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let vector = segment::data_types::vectors::only_default_vector(&[0.0; 4]);

    let _scope = ambient::test_guard();

    let mut segments = [
        empty_segment(dir.path()),
        empty_segment(dir.path()),
        empty_segment(dir.path()),
        empty_segment(dir.path()),
        empty_segment(dir.path()),
    ];

    // Insert points into all segments with random versions
    let mut highest_point_version = HashMap::new();
    for id in 0..POINT_COUNT {
        let mut max_version = 0;
        let point_id = PointIdType::from(id as u64);

        for segment in &mut segments {
            let version = rand.random_range(1..10);
            segment
                .upsert_point(version, point_id, vector.clone())
                .unwrap();
            max_version = version.max(max_version);
        }

        highest_point_version.insert(id, max_version);
    }

    // Put segments into holder
    let mut holder = SegmentHolder::default();
    let segment_ids = segments
        .into_iter()
        .map(|segment| holder.add_new(segment))
        .collect::<Vec<_>>();

    let duplicate_count = holder
        .find_duplicated_points()
        .values()
        .map(|ids| ids.len())
        .sum::<usize>();
    assert_eq!(POINT_COUNT * (segment_ids.len() - 1), duplicate_count);

    let removed_count = deduplicate_points_sync(&holder).unwrap();
    assert_eq!(POINT_COUNT * (segment_ids.len() - 1), removed_count);

    // Assert points after deduplication
    for id in 0..POINT_COUNT {
        let point_id = PointIdType::from(id as u64);
        let max_version = highest_point_version[&id];

        let found_versions = segment_ids
            .iter()
            .filter_map(|segment_id| {
                holder
                    .get(*segment_id)
                    .unwrap()
                    .get()
                    .read()
                    .point_version(point_id)
            })
            .collect::<Vec<_>>();

        // We must have exactly one version, and it must be the highest we inserted
        assert_eq!(
            found_versions.len(),
            1,
            "point version must be maximum known version",
        );
        assert_eq!(
            found_versions[0], max_version,
            "point version must be maximum known version",
        );
    }
}

/// Base test without deferred points
#[test]
fn test_find_points_to_update_and_delete() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Segment 1: point 1 (v1), point 2 (v2), point 3 (v5), point 6 (v7)
    let mut segment1 = empty_segment(dir.path());
    segment1.upsert_point(1, 1.into(), vec4.clone()).unwrap();
    segment1.upsert_point(2, 2.into(), vec4.clone()).unwrap();
    segment1.upsert_point(5, 3.into(), vec4.clone()).unwrap();
    segment1.upsert_point(7, 6.into(), vec4.clone()).unwrap();

    // Segment 2: point 2 (v3), point 3 (v4), point 4 (v6), point 6 (v7)
    let mut segment2 = empty_segment(dir.path());
    segment2.upsert_point(3, 2.into(), vec4.clone()).unwrap();
    segment2.upsert_point(4, 3.into(), vec4.clone()).unwrap();
    segment2.upsert_point(6, 4.into(), vec4.clone()).unwrap();
    segment2.upsert_point(7, 6.into(), vec4.clone()).unwrap();

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    // Query for points 1, 2, 3, 4, 5, 6
    let ids: Vec<PointIdType> = vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into(), 6.into()];
    let (to_update, to_delete) = holder.find_points_to_update_and_delete(&ids);

    let update_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_update
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };
    let delete_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_delete
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };

    let update_1 = update_set(&sid1);
    let update_2 = update_set(&sid2);
    let delete_1 = delete_set(&sid1);
    let delete_2 = delete_set(&sid2);

    // Point 1 (v1): only in segment1 → update in seg1
    assert!(update_1.contains(&1.into()));

    // Point 2: seg1 v2, seg2 v3 → seg2 newer → update in seg2, delete from seg1
    assert!(update_2.contains(&2.into()));
    assert!(!update_1.contains(&2.into()));
    assert!(delete_1.contains(&2.into()));

    // Point 3: seg1 v5, seg2 v4 → seg1 newer → update in seg1, delete from seg2
    assert!(update_1.contains(&3.into()));
    assert!(!update_2.contains(&3.into()));
    assert!(delete_2.contains(&3.into()));

    // Point 4 (v6): only in segment2 → update in seg2
    assert!(update_2.contains(&4.into()));
    assert!(!update_1.contains(&4.into()));

    // Point 5: not in any segment → absent from both maps
    assert!(!update_1.contains(&5.into()));
    assert!(!update_2.contains(&5.into()));
    assert!(!delete_1.contains(&5.into()));
    assert!(!delete_2.contains(&5.into()));

    // Point 6: same version (v7) in both segments → both in to_update, neither in to_delete
    assert!(update_1.contains(&6.into()));
    assert!(update_2.contains(&6.into()));
    assert!(!delete_1.contains(&6.into()));
    assert!(!delete_2.contains(&6.into()));
}

/// Test that deferred points are properly handled by `find_points_to_update_and_delete`.
///
/// The logic keeps the latest non-deferred version and only keeps a deferred
/// version if it is strictly newer than all non-deferred versions.
#[test]
fn test_find_points_to_update_and_delete_with_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Segment 1 (normal): points 3, 4, 5 at version 10
    let mut segment1 = empty_segment(dir.path());
    segment1.upsert_point(10, 3.into(), vec4.clone()).unwrap();
    segment1.upsert_point(10, 4.into(), vec4.clone()).unwrap();
    segment1.upsert_point(10, 5.into(), vec4.clone()).unwrap();

    // Segment 2 (with deferred): points 1-5 at version 6
    //   Points 1, 2, 3: NOT deferred
    //   Points 4, 5: deferred
    let segment2 = build_segment_with_deferred_1(dir.path());

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    let ids: Vec<PointIdType> = vec![1.into(), 2.into(), 3.into(), 4.into(), 5.into()];
    let (to_update, to_delete) = holder.find_points_to_update_and_delete(&ids);

    let update_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_update
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };
    let delete_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_delete
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };

    let update_1 = update_set(&sid1);
    let update_2 = update_set(&sid2);
    let delete_1 = delete_set(&sid1);
    let delete_2 = delete_set(&sid2);

    // Point 1 (seg2 v6, not deferred): only in seg2 → update seg2
    assert!(update_2.contains(&1.into()));
    assert!(!update_1.contains(&1.into()));

    // Point 2 (seg2 v6, not deferred): only in seg2 → update seg2
    assert!(update_2.contains(&2.into()));
    assert!(!update_1.contains(&2.into()));

    // Point 3: seg1 v10 (non-deferred) vs seg2 v6 (non-deferred) → seg1 newer → update seg1, delete seg2
    assert!(update_1.contains(&3.into()));
    assert!(!update_2.contains(&3.into()));
    assert!(delete_2.contains(&3.into()));

    // Point 4: seg1 v10 (non-deferred) vs seg2 v6 (deferred)
    // seg1 v10 is latest → update seg1
    // seg2 v6 is deferred → never deleted (optimizer handles it)
    assert!(update_1.contains(&4.into()));
    assert!(!update_2.contains(&4.into()));
    assert!(!delete_2.contains(&4.into()));

    // Point 5: seg1 v10 (non-deferred) vs seg2 v6 (deferred) → same as point 4
    assert!(update_1.contains(&5.into()));
    assert!(!update_2.contains(&5.into()));
    assert!(!delete_2.contains(&5.into()));

    // No deletes at all — seg1 always had the latest, seg2 deferred copies are left alone
    assert!(delete_1.is_empty());
    assert!(!delete_2.contains(&4.into()));
    assert!(!delete_2.contains(&5.into()));
}

/// Test that a deferred-only point (no non-deferred copy anywhere) is kept for update.
#[test]
fn test_find_points_to_update_and_delete_with_deferred_only() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    // Segment with deferred: points 1-5 at version 6
    //   Points 1, 2, 3: NOT deferred
    //   Points 4, 5: deferred
    let segment = build_segment_with_deferred_1(dir.path());

    let mut holder = SegmentHolder::default();
    let sid = holder.add_new(segment);

    // Query only deferred points — no non-deferred copy exists for these in any segment
    let ids: Vec<PointIdType> = vec![4.into(), 5.into()];
    let (to_update, to_delete) = holder.find_points_to_update_and_delete(&ids);

    let update_set: HashSet<PointIdType> = to_update
        .get(&sid)
        .map(|v| v.iter().cloned().collect())
        .unwrap_or_default();
    let delete_set: HashSet<PointIdType> = to_delete
        .get(&sid)
        .map(|v| v.iter().cloned().collect())
        .unwrap_or_default();

    // Points 4 and 5 are deferred but have no non-deferred copy → should be kept for update
    assert!(update_set.contains(&4.into()));
    assert!(update_set.contains(&5.into()));
    assert!(delete_set.is_empty());
}

/// Test that a deferred point with a strictly higher version than all non-deferred copies
/// is kept for update alongside the latest non-deferred copy.
#[test]
fn test_find_points_to_update_and_delete_with_deferred_winning() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Segment 1 (normal): points 4, 5 at version 3 (lower than deferred v6)
    let mut segment1 = empty_segment(dir.path());
    segment1.upsert_point(3, 4.into(), vec4.clone()).unwrap();
    segment1.upsert_point(3, 5.into(), vec4.clone()).unwrap();

    // Segment 2 (with deferred): points 1-5 at version 6
    //   Points 4, 5: deferred (version 6 > non-deferred version 3)
    let segment2 = build_segment_with_deferred_1(dir.path());

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);

    let ids: Vec<PointIdType> = vec![4.into(), 5.into()];
    let (to_update, to_delete) = holder.find_points_to_update_and_delete(&ids);

    let update_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_update
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };
    let delete_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_delete
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };

    let update_1 = update_set(&sid1);
    let update_2 = update_set(&sid2);
    let delete_1 = delete_set(&sid1);
    let delete_2 = delete_set(&sid2);

    // Point 4: seg1 v3 (non-deferred) vs seg2 v6 (deferred)
    // seg2 v6 is latest → update seg2
    // seg1 v3 is older non-deferred but best is deferred → keep seg1 (don't discard
    // the non-deferred copy in favor of a deferred one)
    assert!(!update_1.contains(&4.into()));
    assert!(update_2.contains(&4.into()));
    assert!(!delete_1.contains(&4.into()));

    // Point 5: same situation as point 4
    assert!(!update_1.contains(&5.into()));
    assert!(update_2.contains(&5.into()));
    assert!(!delete_1.contains(&5.into()));

    // No deletes at all — deferred copies never deleted, non-deferred kept as safety net
    assert!(delete_2.is_empty());
}

/// Test that stale non-deferred copies are deleted even when a same-version
/// non-deferred copy is discovered after a deferred copy at the latest version.
///
/// Scenario (3 segments, point P):
///   seg1: v5 non-deferred (older, should be deleted)
///   seg2: v10 deferred (latest version)
///   seg3: v10 non-deferred (latest version, makes it safe to delete seg1)
///
/// This is order-independent: regardless of which segment is visited first,
/// seg1's stale copy must be deleted.
#[test]
fn test_find_points_to_update_and_delete_with_deferred_three_segments() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Segment 1 (normal): point 4 at version 5 (older non-deferred)
    let mut segment1 = empty_segment(dir.path());
    segment1.upsert_point(5, 4.into(), vec4.clone()).unwrap();

    // Segment 2 (with deferred): point 4 at version 6 (deferred)
    let segment2 = build_segment_with_deferred_1(dir.path());

    // Segment 3 (normal): point 4 at version 6 (non-deferred, same as deferred)
    let mut segment3 = empty_segment(dir.path());
    segment3.upsert_point(6, 4.into(), vec4.clone()).unwrap();

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);
    let sid3 = holder.add_new(segment3);

    let ids: Vec<PointIdType> = vec![4.into()];
    let (to_update, to_delete) = holder.find_points_to_update_and_delete(&ids);

    let update_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_update
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };
    let delete_set = |sid: &SegmentId| -> HashSet<PointIdType> {
        to_delete
            .get(sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };

    // Latest version (v6) in seg2 (deferred) and seg3 (non-deferred) → both updated
    assert!(!update_set(&sid1).contains(&4.into()));
    assert!(update_set(&sid2).contains(&4.into()));
    assert!(update_set(&sid3).contains(&4.into()));

    // Seg1 v5 non-deferred is older and latest has a non-deferred copy (seg3) → deleted
    assert!(delete_set(&sid1).contains(&4.into()));
    // Deferred copies are never deleted
    assert!(!delete_set(&sid2).contains(&4.into()));
    assert!(!delete_set(&sid3).contains(&4.into()));
}

/// Test deduplication with deferred points.
///
/// Exercises all deduplication rules:
/// - Non-deferred duplicate with lower version is removed when latest has non-deferred
/// - Deferred points are never removed
/// - Older non-deferred copies are kept when the latest version is deferred-only
/// - Multiple deferred copies are reduced to one
#[test]
fn test_points_deduplication_with_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0; 4]);

    // Segment 1 (normal, no deferred):
    //   Point 3 at v10, Point 4 at v10, Point 5 at v3, Point 6 at v8
    let mut segment1 = empty_segment(dir.path());
    segment1.upsert_point(10, 3.into(), vec4.clone()).unwrap();
    segment1.upsert_point(10, 4.into(), vec4.clone()).unwrap();
    segment1.upsert_point(3, 5.into(), vec4.clone()).unwrap();
    segment1.upsert_point(8, 6.into(), vec4.clone()).unwrap();

    // Segment 2 (with deferred, internal IDs >= 3 are deferred):
    //   Insert order: point 1, 2, 3 (non-deferred), then 4, 5, 6 (deferred)
    //   All at version 6
    let mut segment2 = empty_segment_with_deferred(dir.path(), 3);
    for id in 1..=6u64 {
        segment2.upsert_point(6, id.into(), vec4.clone()).unwrap();
    }
    // Verify deferred status
    assert!(!segment2.point_is_deferred(1.into()));
    assert!(!segment2.point_is_deferred(2.into()));
    assert!(!segment2.point_is_deferred(3.into()));
    assert!(segment2.point_is_deferred(4.into()));
    assert!(segment2.point_is_deferred(5.into()));
    assert!(segment2.point_is_deferred(6.into()));

    // Segment 3 (also with deferred, internal IDs >= 3) — to test multiple deferred copies:
    //   To get point 6 deferred, we need 3 dummy points first to push internal IDs up.
    let mut segment3 = empty_segment_with_deferred(dir.path(), 3);
    // Insert dummy points to push internal IDs up
    segment3.upsert_point(1, 100.into(), vec4.clone()).unwrap();
    segment3.upsert_point(1, 101.into(), vec4.clone()).unwrap();
    segment3.upsert_point(1, 102.into(), vec4.clone()).unwrap();
    // Now internal_id 3 → deferred
    segment3.upsert_point(9, 6.into(), vec4.clone()).unwrap();
    assert!(segment3.point_is_deferred(6.into()));

    let mut holder = SegmentHolder::default();
    let sid1 = holder.add_new(segment1);
    let sid2 = holder.add_new(segment2);
    let sid3 = holder.add_new(segment3);

    let duplicates = holder.find_duplicated_points();

    let removed_from = |sid: SegmentId| -> HashSet<PointIdType> {
        duplicates
            .get(&sid)
            .map(|v| v.iter().cloned().collect())
            .unwrap_or_default()
    };

    let rem1 = removed_from(sid1);
    let rem2 = removed_from(sid2);
    let rem3 = removed_from(sid3);

    // Point 1: only in seg2 (non-deferred, v6) → no dedup
    assert!(!rem2.contains(&1.into()));

    // Point 2: only in seg2 (non-deferred, v6) → no dedup
    assert!(!rem2.contains(&2.into()));

    // Point 3: seg1 v10 (non-deferred) vs seg2 v6 (non-deferred)
    //   Latest v10 has non-deferred → remove older non-deferred from seg2
    assert!(!rem1.contains(&3.into()));
    assert!(rem2.contains(&3.into()));

    // Point 4: seg1 v10 (non-deferred) vs seg2 v6 (deferred)
    //   Latest v10 has non-deferred (seg1) → seg1 kept as winner
    //   Seg2 is deferred → never removed
    assert!(!rem1.contains(&4.into()));
    assert!(!rem2.contains(&4.into()));

    // Point 5: seg1 v3 (non-deferred) vs seg2 v6 (deferred)
    //   Latest v6 is deferred-only → keep older non-deferred (seg1)
    //   Seg2 is deferred → never removed
    assert!(!rem1.contains(&5.into()));
    assert!(!rem2.contains(&5.into()));

    // Point 6: seg1 v8 (non-deferred) vs seg2 v6 (deferred) vs seg3 v9 (deferred)
    //   Latest v9 is deferred-only → keep older non-deferred (seg1)
    //   Two deferred copies (seg2, seg3) → keep one, remove the other
    assert!(!rem1.contains(&6.into()));
    let deferred_6_removed =
        usize::from(rem2.contains(&6.into())) + usize::from(rem3.contains(&6.into()));
    assert_eq!(
        deferred_6_removed, 1,
        "exactly one of the two deferred copies of point 6 should be removed"
    );

    // Now run actual dedup and verify it completes
    let removed_count = deduplicate_points_sync(&holder).unwrap();
    // Point 3 from seg2 + 1 deferred copy of point 6 = 2
    assert_eq!(removed_count, 2);

    // After dedup: point 3 should only be in seg1
    assert!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(3.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        !holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(3.into(), common::types::DeferredBehavior::WithDeferred)
    );

    // Points 4 and 5 should still be in both seg1 and seg2
    assert!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(4.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(4.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid1)
            .unwrap()
            .get()
            .read()
            .has_point(5.into(), common::types::DeferredBehavior::WithDeferred)
    );
    assert!(
        holder
            .get(sid2)
            .unwrap()
            .get()
            .read()
            .has_point(5.into(), common::types::DeferredBehavior::WithDeferred)
    );
}

/// Randomized test for deduplication with a mix of normal and deferred segments.
///
/// Verifies invariants after deduplication:
/// - Each point has at most one deferred copy remaining
/// - If a non-deferred copy was removed, a non-deferred copy with >= version remains
/// - Deferred copies are never removed (only extra deferred duplicates are)
/// - If the latest version is deferred-only, older non-deferred copies are preserved
#[test]
fn test_points_deduplication_with_deferred_randomized() {
    const POINT_COUNT: u64 = 200;
    const SEGMENT_COUNT: usize = 5;

    let mut rng = rand::rng();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0; 4]);
    let _scope = ambient::test_guard();

    // Create segments: first 3 normal, last 2 with deferred points.
    // Deferred internal ID = 3 → internal IDs >= 3 are deferred.
    let segments: Vec<_> = (0..SEGMENT_COUNT)
        .map(|i| {
            if i < 3 {
                empty_segment(dir.path())
            } else {
                empty_segment_with_deferred(dir.path(), 3)
            }
        })
        .collect();

    // Track what we inserted: point_id → [(segment_idx, version)]
    let mut point_versions: HashMap<u64, Vec<(usize, u64)>> = HashMap::new();

    // Wrap in a mutable vec to insert points
    let mut segments = segments;
    for id in 0..POINT_COUNT {
        let point_id = PointIdType::from(id);
        // Insert into a random subset of segments (at least 1, to ensure the point exists)
        let insert_count = rng.random_range(1..=SEGMENT_COUNT);
        let mut segment_indices: Vec<usize> = (0..SEGMENT_COUNT).collect();
        // Shuffle and take first insert_count
        for i in (1..segment_indices.len()).rev() {
            let j = rng.random_range(0..=i);
            segment_indices.swap(i, j);
        }
        segment_indices.truncate(insert_count);

        for &seg_idx in &segment_indices {
            let version = rng.random_range(1..20u64);
            segments[seg_idx]
                .upsert_point(version, point_id, vec4.clone())
                .unwrap();
            point_versions
                .entry(id)
                .or_default()
                .push((seg_idx, version));
        }
    }

    // Record deferred status before putting into holder
    let mut is_deferred: HashMap<(u64, usize), bool> = HashMap::new();
    for id in 0..POINT_COUNT {
        let point_id = PointIdType::from(id);
        for (seg_idx, segment) in segments.iter().enumerate() {
            if segment.has_point(point_id, common::types::DeferredBehavior::WithDeferred) {
                is_deferred.insert((id, seg_idx), segment.point_is_deferred(point_id));
            }
        }
    }

    // Put segments into holder
    let mut holder = SegmentHolder::default();
    let segment_ids: Vec<_> = segments
        .into_iter()
        .map(|segment| holder.add_new(segment))
        .collect();

    // Record versions before dedup
    let mut versions_before: HashMap<(u64, usize), Option<u64>> = HashMap::new();
    for id in 0..POINT_COUNT {
        let point_id = PointIdType::from(id);
        for (seg_idx, &sid) in segment_ids.iter().enumerate() {
            let seg = holder.get(sid).unwrap().get();
            let seg = seg.read();
            versions_before.insert((id, seg_idx), seg.point_version(point_id));
        }
    }

    // Run dedup
    let duplicates = holder.find_duplicated_points();

    // Collect what will be removed: (point_id, segment_idx)
    let mut to_remove: HashSet<(u64, usize)> = HashSet::new();
    for (&sid, point_ids) in &duplicates {
        let seg_idx = segment_ids.iter().position(|&s| s == sid).unwrap();
        for &point_id in point_ids {
            if let PointIdType::NumId(num) = point_id {
                to_remove.insert((num, seg_idx));
            }
        }
    }

    // Verify invariants
    for id in 0..POINT_COUNT {
        // Collect all copies of this point
        let copies: Vec<(usize, u64, bool)> = (0..SEGMENT_COUNT)
            .filter_map(|seg_idx| {
                versions_before
                    .get(&(id, seg_idx))
                    .and_then(|v| *v)
                    .map(|version| {
                        let deferred = *is_deferred.get(&(id, seg_idx)).unwrap_or(&false);
                        (seg_idx, version, deferred)
                    })
            })
            .collect();

        if copies.len() <= 1 {
            continue; // No duplicates possible
        }

        let max_version = copies.iter().map(|c| c.1).max().unwrap();
        let latest_has_non_deferred = copies.iter().any(|c| c.1 == max_version && !c.2);

        // Copies remaining after dedup
        let remaining: Vec<_> = copies
            .iter()
            .filter(|(seg_idx, _, _)| !to_remove.contains(&(id, *seg_idx)))
            .collect();

        // Invariant 1: At most one deferred copy remains
        let remaining_deferred = remaining.iter().filter(|c| c.2).count();
        assert!(
            remaining_deferred <= 1,
            "Point {id}: {remaining_deferred} deferred copies remain, expected at most 1"
        );

        // Invariant 2: Deferred copies in the removal set must be extra duplicates
        // (there must be another deferred copy remaining)
        for &(seg_idx, _, deferred) in &copies {
            if deferred && to_remove.contains(&(id, seg_idx)) {
                assert_eq!(
                    remaining_deferred, 1,
                    "Point {id}: deferred copy removed from seg {seg_idx} but no deferred copy remains"
                );
            }
        }

        // Invariant 3: If latest has non-deferred, exactly one non-deferred copy remains
        if latest_has_non_deferred {
            let remaining_non_deferred: Vec<_> = remaining.iter().filter(|c| !c.2).collect();
            assert_eq!(
                remaining_non_deferred.len(),
                1,
                "Point {id}: expected exactly 1 non-deferred copy when latest has non-deferred, got {}",
                remaining_non_deferred.len()
            );
            // And it should have the latest version
            assert_eq!(
                remaining_non_deferred[0].1, max_version,
                "Point {id}: remaining non-deferred copy should have latest version"
            );
        }

        // Invariant 4: If latest is deferred-only, all non-deferred copies should remain
        if !latest_has_non_deferred {
            let original_non_deferred = copies.iter().filter(|c| !c.2).count();
            let remaining_non_deferred = remaining.iter().filter(|c| !c.2).count();
            assert_eq!(
                remaining_non_deferred, original_non_deferred,
                "Point {id}: when latest is deferred-only, all non-deferred copies should be preserved"
            );
        }

        // Invariant 5: At least one copy remains
        assert!(
            !remaining.is_empty(),
            "Point {id}: all copies were removed!"
        );
    }

    // Actually apply the dedup and verify it succeeds
    let removed_count = deduplicate_points_sync(&holder).unwrap();
    assert_eq!(
        removed_count,
        to_remove.len(),
        "deduplicate_points_sync removed a different count than find_duplicated_points reported"
    );
}

fn deduplicate_points_sync(holder: &SegmentHolder) -> OperationResult<usize> {
    let mut removed_points = 0;

    for task in holder.deduplicate_points_tasks() {
        removed_points += task()?;
    }

    Ok(removed_points)
}

#[test]
fn test_double_proxies() {
    let _scope = ambient::test_guard();

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment1 = build_segment_1(dir.path());

    let mut holder = SegmentHolder::default();

    let locked_segment1 = LockedSegment::from(segment1);

    let _sid1 = holder.add_new_locked(locked_segment1.clone());

    let holder = LockedSegmentHolder::new(holder);

    let before_segment_ids = holder
        .read()
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>();

    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let payload_schema_file = dir.path().join("payload.schema");
    let schema: Arc<SaveOnDisk<PayloadIndexSchema>> =
        Arc::new(SaveOnDisk::load_or_init_default(payload_schema_file).unwrap());

    let (inner_proxies, inner_tmp_segment, inner_segments_lock) =
        SegmentHolder::proxy_all_segments(
            holder.upgradable_read(),
            segments_dir.path(),
            None,
            schema.clone(),
            None,
        )
        .unwrap();

    // check inner proxy contains points
    let points = inner_proxies[0]
        .1
        .get()
        .read()
        .read_range(Some(1.into()), None);
    assert_eq!(&points, &[1.into(), 2.into(), 3.into(), 4.into(), 5.into()]);

    // Writing to inner proxy segment
    inner_proxies[0]
        .1
        .get()
        .write()
        .delete_point(10, 1.into())
        .unwrap();

    let (outer_proxies, outer_tmp_segment, outer_segments_lock) =
        SegmentHolder::proxy_all_segments(
            inner_segments_lock,
            segments_dir.path(),
            None,
            schema,
            None,
        )
        .unwrap();

    let mut has_point = false;
    for (_proxy_id, proxy) in &outer_proxies {
        let proxy_read = proxy.get().read();

        if proxy_read.has_point(2.into(), common::types::DeferredBehavior::WithDeferred) {
            has_point = true;
            let payload = proxy_read.payload(2.into()).unwrap();

            assert!(
                payload.0.get("color").is_some(),
                "Payload should be readable in double proxy"
            );
            drop(proxy_read);

            proxy.get().write().delete_point(11, 2.into()).unwrap();

            break;
        }
    }

    assert!(has_point, "Point should be present in double proxy");

    // Unproxy once
    let outer_proxy_ids: Vec<_> = outer_proxies.iter().map(|(id, _)| *id).collect();
    SegmentHolder::unproxy_all_segments(
        &holder,
        outer_segments_lock,
        &outer_proxy_ids,
        outer_tmp_segment,
        TmpSegmentAbsorbLimits::DISABLED,
    )
    .unwrap();

    // Release the outer proxies before unproxying the inner ones. One of them wraps the inner
    // temporary segment, which the unproxy below removes: it can only drop its data once this
    // holds no reference to it anymore, and blocks for `DROP_DATA_TIMEOUT` if it does.
    drop(outer_proxies);

    // Unproxy twice
    let inner_proxy_ids: Vec<_> = inner_proxies.iter().map(|(id, _)| *id).collect();
    SegmentHolder::unproxy_all_segments(
        &holder,
        holder.upgradable_read(),
        &inner_proxy_ids,
        inner_tmp_segment,
        TmpSegmentAbsorbLimits::DISABLED,
    )
    .unwrap();

    let after_segment_ids = holder
        .read()
        .iter()
        .map(|(id, _)| id)
        .collect::<HashSet<_>>();

    // Check that we have one new segment
    let diff: HashSet<_> = after_segment_ids.difference(&before_segment_ids).collect();
    assert_eq!(
        diff.len(),
        0,
        "There should be no new segment after unproxying"
    );

    let has_point_1 = locked_segment1
        .get()
        .read()
        .has_point(1.into(), common::types::DeferredBehavior::WithDeferred); // Deleted in inner proxy
    let has_point_2 = locked_segment1
        .get()
        .read()
        .has_point(2.into(), common::types::DeferredBehavior::WithDeferred); // Deleted in outer proxy
    let has_point_3 = locked_segment1
        .get()
        .read()
        .has_point(3.into(), common::types::DeferredBehavior::WithDeferred); // Not deleted

    assert!(!has_point_1, "Point 1 should be deleted");
    assert!(!has_point_2, "Point 2 should be deleted");
    assert!(has_point_3, "Point 3 should be present");
}

/// Test that CoW skips deleting the source point when the destination copy is deferred.
///
/// When a point is moved from a non-appendable segment to an appendable segment with a
/// deferred threshold, the point may become deferred in the destination (vectors not yet
/// fully materialized). In that case, the source must NOT be deleted to avoid data loss.
#[test]
fn test_cow_skips_delete_when_destination_is_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Appendable segment with deferred threshold: points 1-5, deferred_internal_id = 3
    // Any new point gets internal_id >= 5, which is >= 3, so it will be deferred.
    let appendable = build_segment_with_deferred_1(dir.path());

    // Non-appendable segment with point 100 at version 10
    let mut non_appendable = empty_segment(dir.path());
    non_appendable
        .upsert_point(10, 100.into(), vec4.clone())
        .unwrap();
    non_appendable.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    holder
        .apply_points_with_conditional_move(
            20,
            &[100.into()],
            |_, _| unreachable!("point is in non-appendable, should take CoW path"),
            |_, _, _, _| {},
            None,
        )
        .unwrap();

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    // Point 100 was upserted into the appendable segment and became deferred
    assert!(
        app.point_is_deferred(100.into()),
        "Point 100 should be deferred in the destination"
    );
    assert!(
        app.point_version(100.into()).is_some(),
        "Point 100 should exist in the destination"
    );

    // Source should NOT be deleted because the destination copy is deferred
    assert!(
        non_app.point_version(100.into()).is_some(),
        "Point 100 should still exist in the source (delete skipped for deferred destination)"
    );
}

/// A post-flush action that does not complete keeps its ack pin in effect across flushes,
/// capping the returned WAL acknowledge until it finally completes.
#[test]
fn test_post_flush_action_retry_keeps_ack_pin() {
    const ACK_PIN: SeqNumberType = 5;
    const WATERLINE: SeqNumberType = 100;

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));
    // Make the durable waterline observably higher than the ack pin so the cap is visible.
    holder.bump_max_segment_version_overwrite(WATERLINE);

    // An action that must run three times: Retry, Retry, then Done.
    let runs = Arc::new(AtomicUsize::new(0));
    let runs_in_action = Arc::clone(&runs);
    holder.register_post_flush_action(0, ACK_PIN, move || {
        let previous = runs_in_action.fetch_add(1, Ordering::SeqCst);
        if previous < 2 {
            Ok(PostFlushOutcome::Retry)
        } else {
            Ok(PostFlushOutcome::Done)
        }
    });

    // While the action is pending, the ack pin caps the returned version.
    let version = holder.flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(version, ACK_PIN, "ack pin must cap the WAL acknowledge");
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    // Still pending after the second retry: the pin remains in effect.
    let version = holder.flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(version, ACK_PIN);
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    // The third flush completes the action, lifting the cap.
    let version = holder.flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(
        version, WATERLINE,
        "cap is lifted once the action completes"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 3);

    // The completed action is gone and is not run again.
    let version = holder.flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(version, WATERLINE);
    assert_eq!(runs.load(Ordering::SeqCst), 3);
}

/// While an action is being run it is briefly removed from the queue, but its ack pin must stay
/// visible to `pending_post_flush_ack_cap` so a concurrent flush cannot over-acknowledge the WAL.
#[test]
fn test_post_flush_action_in_flight_pin_stays_visible() {
    const ACK_PIN: SeqNumberType = 5;
    const WATERLINE: SeqNumberType = 100;

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));
    holder.bump_max_segment_version_overwrite(WATERLINE);
    let holder = Arc::new(holder);

    // From inside the action (when it is out of the queue) observe the cap a concurrent flush
    // would see.
    let observed = Arc::new(Mutex::new(None));
    let observed_in_action = Arc::clone(&observed);
    let holder_in_action = Arc::clone(&holder);
    holder.register_post_flush_action(0, ACK_PIN, move || {
        *observed_in_action.lock() = Some(holder_in_action.pending_post_flush_ack_cap());
        Ok(PostFlushOutcome::Done)
    });

    let version = holder.flush_all(FlushMode::Sync, true).unwrap();

    assert_eq!(
        *observed.lock(),
        Some(Some(ACK_PIN)),
        "in-flight action's ack pin must remain visible while it runs",
    );
    // Once it completed, the cap is lifted.
    assert_eq!(version, WATERLINE);
    assert_eq!(holder.pending_post_flush_ack_cap(), None);
}

/// A post-flush action that fails hard (not retryable) is dropped and surfaces its error; a
/// later flush is then unaffected.
#[test]
fn test_post_flush_action_hard_failure_is_dropped() {
    const WATERLINE: SeqNumberType = 100;

    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(empty_segment(dir.path()));
    holder.bump_max_segment_version_overwrite(WATERLINE);

    holder.register_post_flush_action(0, 5, move || Err(OperationError::service_error("boom")));

    // The flush surfaces the action's error.
    let err = holder.flush_all(FlushMode::Sync, true).unwrap_err();
    assert!(format!("{err}").contains("boom"));

    // The failed action is gone, so the next flush is clean and uncapped.
    let version = holder.flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(version, WATERLINE);
}

/// Test that CoW deletes the source point when the destination copy is NOT deferred.
///
/// This is the standard CoW behavior: after successfully moving a point to the appendable
/// segment, the old copy in the non-appendable segment is deleted.
#[test]
fn test_cow_deletes_source_when_destination_is_not_deferred() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let vec4 = segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]);

    // Regular appendable segment (no deferred threshold)
    let appendable = empty_segment(dir.path());

    // Non-appendable segment with point 100 at version 10
    let mut non_appendable = empty_segment(dir.path());
    non_appendable
        .upsert_point(10, 100.into(), vec4.clone())
        .unwrap();
    non_appendable.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let sid_non_app = holder.add_new(non_appendable);
    let sid_app = holder.add_new(appendable);

    holder
        .apply_points_with_conditional_move(
            20,
            &[100.into()],
            |_, _| unreachable!("point is in non-appendable, should take CoW path"),
            |_, _, _, _| {},
            None,
        )
        .unwrap();

    let non_app = holder.get(sid_non_app).unwrap().get();
    let non_app = non_app.read();
    let app = holder.get(sid_app).unwrap().get();
    let app = app.read();

    // Point 100 should exist in the appendable segment, not deferred
    assert!(
        app.has_point(100.into(), common::types::DeferredBehavior::WithDeferred),
        "Point 100 should exist in the destination"
    );

    // Source should be deleted (standard CoW behavior)
    assert!(
        non_app.point_version(100.into()).is_none(),
        "Point 100 should be deleted from the source"
    );
}

/// Segment size as seen by the size cap.
fn segment_size(holder: &SegmentHolder, segment_id: SegmentId) -> usize {
    holder
        .get(segment_id)
        .unwrap()
        .get()
        .read()
        .max_available_vectors_size_in_bytes()
        .unwrap()
}

#[test]
fn test_has_appendable_segment_with_capacity() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    assert!(
        !holder.has_appendable_segment_with_capacity(None),
        "Empty holder should have no capacity",
    );

    let segment_id = holder.add_new(build_segment_1(dir.path()));
    let size = segment_size(&holder, segment_id);
    assert!(size > 0, "Segment should have non-zero size");

    assert!(holder.has_appendable_segment_with_capacity(None));
    assert!(!holder.has_appendable_segment_with_capacity(NonZeroUsize::new(size)));
    assert!(holder.has_appendable_segment_with_capacity(NonZeroUsize::new(size + 1)));

    // A segment busy under a write lock cannot be measured and stays eligible
    let locked_segment = holder.get(segment_id).unwrap().get();
    let _write_guard = locked_segment.write();
    assert!(holder.has_appendable_segment_with_capacity(NonZeroUsize::new(1)));
}

#[test]
fn test_cow_move_prefers_appendable_segment_below_size_cap() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut source = build_segment_2(dir.path());
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    // The full segment is added first, `aloha_random_write` would pick it without the steering
    let full_id = holder.add_new(build_segment_1(dir.path()));
    let free_id = holder.add_new(empty_segment(dir.path()));
    holder.add_new(source);

    // Cap at the full segment's size, the strict comparison makes it ineligible
    let full_size = segment_size(&holder, full_id);
    assert!(full_size > 0, "Segment should have non-zero size");

    let _scope = ambient::test_guard();
    holder
        .apply_points_with_conditional_move(
            100,
            &[11.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            NonZeroUsize::new(full_size),
        )
        .unwrap();

    let free_segment = holder.get(free_id).unwrap().get();
    assert!(
        free_segment
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred),
        "Moved point should land in the segment below the cap",
    );

    let full_segment = holder.get(full_id).unwrap().get();
    assert!(
        !full_segment
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred),
        "Segment at the cap should not receive the point",
    );
}

/// A deferred staging segment at the cap still takes the move when it is the only appendable
/// segment, and the point stays visible through the retained source.
#[test]
fn test_cow_move_into_capped_deferred_staging_segment_keeps_point_visible() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let staging = build_segment_with_deferred_1(dir.path());

    let mut source = empty_segment(dir.path());
    source
        .upsert_point(
            10,
            100.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]),
        )
        .unwrap();
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let source_id = holder.add_new(source);
    let staging_id = holder.add_new(staging);

    assert!(
        holder
            .get(staging_id)
            .unwrap()
            .get()
            .read()
            .has_deferred_points(),
        "Staging segment should hold deferred points",
    );

    // The staging segment is the only appendable one and it is at the cap,
    // so the fallback picks it anyway
    let staging_size = segment_size(&holder, staging_id);
    assert!(staging_size > 0, "Segment should have non-zero size");

    holder
        .apply_points_with_conditional_move(
            20,
            &[100.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            NonZeroUsize::new(staging_size),
        )
        .expect("Staging segment at the cap should still accept the move");

    let staging_segment = holder.get(staging_id).unwrap().get();
    let staging_segment = staging_segment.read();
    let source_segment = holder.get(source_id).unwrap().get();
    let source_segment = source_segment.read();

    assert!(
        staging_segment.point_version(100.into()).is_some(),
        "Moved point should be in the staging segment",
    );
    assert!(
        staging_segment.point_is_deferred(100.into()),
        "Point past the deferred offset should land deferred",
    );
    assert!(
        source_segment.point_version(100.into()).is_some(),
        "Source should be kept while the destination copy is deferred",
    );
}

/// With a segment below the cap available, the move goes there instead of the full deferred
/// staging segment.
#[test]
fn test_cow_move_prefers_uncapped_segment_over_full_deferred_staging_segment() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    // The staging segment is added first, `aloha_random_write` would pick it without the steering
    let mut holder = SegmentHolder::default();
    let staging_id = holder.add_new(build_segment_with_deferred_1(dir.path()));
    let fresh_id = holder.add_new(empty_segment(dir.path()));

    let mut source = empty_segment(dir.path());
    source
        .upsert_point(
            10,
            100.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]),
        )
        .unwrap();
    source.appendable_flag = false;
    let source_id = holder.add_new(source);

    let staging_size = segment_size(&holder, staging_id);
    assert!(staging_size > 0, "Segment should have non-zero size");

    holder
        .apply_points_with_conditional_move(
            20,
            &[100.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            NonZeroUsize::new(staging_size),
        )
        .unwrap();

    let fresh_segment = holder.get(fresh_id).unwrap().get();
    let fresh_segment = fresh_segment.read();
    assert!(
        fresh_segment.point_version(100.into()).is_some(),
        "Moved point should land in the segment below the cap",
    );
    assert!(
        !fresh_segment.point_is_deferred(100.into()),
        "Point should be immediately visible, the fresh segment has no deferred offset",
    );

    let staging_segment = holder.get(staging_id).unwrap().get();
    let staging_segment = staging_segment.read();
    assert!(
        staging_segment.point_version(100.into()).is_none(),
        "Full staging segment should not receive the move",
    );
    assert!(
        staging_segment.has_deferred_points(),
        "Deferred backlog should be left intact",
    );

    let source_segment = holder.get(source_id).unwrap().get();
    let source_segment = source_segment.read();
    assert!(
        source_segment.point_version(100.into()).is_none(),
        "Source copy should be deleted, the destination copy is visible",
    );
}

/// A flush pass takes only the holder read lock, so it can start between the phases of one
/// update operation and capture a segment holding half of it. Neither that segment nor the
/// acknowledged version may claim the operation: the segment would look fully persisted at
/// `version == persisted_version`, every later pass would skip it, and the WAL entry that could
/// replay the rest would be acknowledged away (#10402).
#[test]
fn test_flush_all_does_not_claim_an_unfinished_operation() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    // First phase of operation 10.
    let mut segment = empty_segment(dir.path());
    segment
        .upsert_point(
            10,
            1.into(),
            segment::data_types::vectors::only_default_vector(&[1.0, 0.0, 0.0, 0.0]),
        )
        .unwrap();

    let mut holder = SegmentHolder::default();
    holder.add_new(segment);

    // Operation 10 has not finished applying, so the last finished operation is 9.
    assert_eq!(
        holder
            .flush_all_up_to(FlushMode::Sync, false, Some(9))
            .unwrap(),
        9,
        "the acknowledged version must leave the unfinished operation replayable",
    );

    // The segment stays unsaved, so the rest of the operation is flushed once it is applied.
    assert_eq!(holder.flush_all(FlushMode::Sync, false).unwrap(), 10);
}

/// A copy-on-write dependency is retired once the flush pass has persisted it. A clamped pass
/// persists only up to the last fully applied operation, so an edge registered past that bound
/// must survive it: dropping it would let the next pass flush the source before the destination,
/// and a crash in between leaves the move without a durable pre-image to replay.
#[test]
fn test_flush_up_to_keeps_cow_dependency_past_the_bound() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();

    let mut source = empty_segment(dir.path());
    source
        .upsert_point(
            10,
            100.into(),
            segment::data_types::vectors::only_default_vector(&[0.0, 0.0, 0.0, 0.0]),
        )
        .unwrap();
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let source_id = holder.add_new(source);
    holder.add_new(empty_segment(dir.path()));

    // Operation 20 moves the point out of the non-appendable segment, recording the dependency.
    holder
        .apply_points_with_conditional_move(
            20,
            &[100.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            None,
        )
        .unwrap();
    assert_eq!(
        holder
            .flush_dependency
            .lock()
            .dependencies_of(&source_id)
            .count(),
        1,
        "the move should record a copy-on-write dependency",
    );

    // Operation 20 has not finished applying, so the pass persists no further than 19.
    assert_eq!(
        holder
            .flush_all_up_to(FlushMode::Sync, false, Some(19))
            .unwrap(),
        19,
    );
    assert_eq!(
        holder
            .flush_dependency
            .lock()
            .dependencies_of(&source_id)
            .count(),
        1,
        "the dependency of an operation past the bound is not persisted yet, it must be kept",
    );

    // Once the operation is applied, an unclamped pass persists the move and retires the edge.
    assert_eq!(holder.flush_all(FlushMode::Sync, false).unwrap(), 20);
    assert_eq!(
        holder
            .flush_dependency
            .lock()
            .dependencies_of(&source_id)
            .count(),
        0,
        "the dependency is persisted, it must be retired",
    );
}

/// A proxy segment must not hold back acknowledging the WAL. Flushing persists its buffered
/// changes into the pending changes log, so the version returned by `flush_all` — which is what
/// gets acknowledged in the WAL — advances past operations that only live in the proxy.
#[test]
fn test_proxy_segment_does_not_hold_back_wal_ack() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();

    // Wrap a segment at version 6 in a proxy, as the optimizer and snapshots do
    let wrapped_segment = LockedSegment::new(build_segment_1(dir.path()));
    let proxy_segment = ProxySegment::new(wrapped_segment.clone());
    let proxy_id = holder.add_new_locked(LockedSegment::from(proxy_segment));

    // All segment state is persisted after a flush, the full version can be acknowledged
    let version = holder.flush_all(FlushMode::Sync, false).unwrap();
    assert_eq!(version, 6);

    // Buffer a point delete in the proxy; it is in memory only, so it caps the acknowledgeable
    // version until it is persisted
    holder
        .get(proxy_id)
        .unwrap()
        .get()
        .write()
        .delete_point(100, 2.into())
        .unwrap();

    // Flushing persists the buffered delete into the pending changes log of the wrapped
    // segment, so the WAL can be acknowledged up to and including the delete operation even
    // though the wrapped segment itself never saw it
    let version = holder.flush_all(FlushMode::Sync, false).unwrap();
    assert_eq!(
        version, 100,
        "flushed proxy segment must not hold back the WAL acknowledge",
    );

    // The wrapped segment on disk is still at its own version; the difference is covered by the
    // pending changes log
    assert_eq!(wrapped_segment.get().read().version(), 6);
}

/// Unwrapping a proxy puts the wrapped segment back into the holder, so everything the proxy
/// buffered must be propagated into it first — otherwise the changes are only visible again
/// after a restart replays the pending changes log.
#[test]
fn test_unwrap_proxy_propagates_pending_changes() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut holder = SegmentHolder::default();
    let wrapped_segment = LockedSegment::new(build_segment_1(dir.path()));
    let proxy_segment = ProxySegment::new(wrapped_segment.clone());
    let proxy_id = holder.add_new_locked(LockedSegment::from(proxy_segment));
    let holder = LockedSegmentHolder::new(holder);

    {
        let segments = holder.read();
        segments
            .get(proxy_id)
            .unwrap()
            .get()
            .write()
            .delete_point(100, 2.into())
            .unwrap();
    }
    assert!(
        wrapped_segment
            .get()
            .read()
            .has_point(2.into(), DeferredBehavior::VisibleOnly)
    );

    unwrap_proxy(&holder, &[proxy_id], None, TmpSegmentAbsorbLimits::DISABLED).unwrap();

    let segments = holder.read();
    assert!(matches!(
        segments.get(proxy_id).unwrap(),
        LockedSegment::Original(_),
    ));
    assert!(
        !wrapped_segment
            .get()
            .read()
            .has_point(2.into(), DeferredBehavior::VisibleOnly),
        "unwrapping must propagate the buffered delete into the wrapped segment",
    );
}

/// Unwrapping a proxy whose buffered changes cannot be propagated must not report success: the
/// WAL acknowledge already passed those operations, so the caller has to know they are only
/// recoverable from the pending changes log on the next restart.
#[test]
fn test_unwrap_proxy_reports_failed_propagation() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let wrapped_segment = LockedSegment::new(build_segment_1(dir.path()));
    let wrapped_segment_dir = wrapped_segment.get().read().data_path();

    let mut proxy_segment = ProxySegment::new(wrapped_segment.clone());
    proxy_segment
        .create_vector_name(
            100,
            "v2",
            &VectorNameConfig::dense(DenseVectorConfig {
                size: 8,
                distance: Distance::Dot,
                multivector_config: None,
                datatype: None,
            }),
        )
        .unwrap();
    proxy_segment.flush(false).unwrap();

    // A plain file where the new vector's storage directory has to go, so propagating the
    // buffered create into the wrapped segment fails
    fs_err::write(
        get_vector_storage_path(&wrapped_segment_dir, "v2"),
        b"not a directory",
    )
    .unwrap();

    let mut holder = SegmentHolder::default();
    let proxy_id = holder.add_new_locked(LockedSegment::from(proxy_segment));
    let holder = LockedSegmentHolder::new(holder);

    let result = unwrap_proxy(&holder, &[proxy_id], None, TmpSegmentAbsorbLimits::DISABLED);

    assert!(
        !wrapped_segment
            .get()
            .read()
            .vector_names()
            .iter()
            .any(|name| name == "v2"),
        "test setup must make the propagation fail",
    );
    assert!(
        result.is_err(),
        "unwrap_proxy must not report success when propagation failed",
    );
}

/// Like `test_flush_all_does_not_claim_an_unfinished_operation`, but the segment holding the first
/// phase of the operation is a proxy: its pending changes log must not claim the unfinished
/// operation either, or the WAL acknowledge moves past an operation another segment still holds
/// half of.
#[test]
fn test_flush_all_up_to_does_not_claim_unfinished_operation_through_proxy() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let wrapped_segment = LockedSegment::new(build_segment_1(dir.path()));
    let proxy_segment = ProxySegment::new(wrapped_segment.clone());

    let mut holder = SegmentHolder::default();
    let proxy_id = holder.add_new_locked(LockedSegment::from(proxy_segment));

    holder
        .get(proxy_id)
        .unwrap()
        .get()
        .write()
        .delete_point(10, 1.into())
        .unwrap();

    let acknowledged = holder
        .flush_all_up_to(FlushMode::Sync, false, Some(9))
        .unwrap();
    assert!(
        acknowledged <= 9,
        "acknowledged version {acknowledged} must leave the unfinished operation 10 replayable",
    );

    assert_eq!(holder.flush_all(FlushMode::Sync, false).unwrap(), 10);
}

/// What `proxy_all_segments_and_apply` does for a shard snapshot, with `operation` run on every
/// proxied segment's wrapped segment while the holder is still proxied.
fn snapshot_all_segments_with(
    holder: &LockedSegmentHolder,
    segments_dir: &Path,
    schema: Arc<SaveOnDisk<PayloadIndexSchema>>,
    absorb_limits: TmpSegmentAbsorbLimits,
    mut operation: impl FnMut(&SegmentHolder, &RwLock<dyn SegmentEntry>) -> OperationResult<()>,
) -> OperationResult<()> {
    let segments_lock = holder.upgradable_read();
    let (proxies, tmp_segment_id, segments_lock) =
        SegmentHolder::proxy_all_segments(segments_lock, segments_dir, None, schema, None)?;
    segments_lock.flush_all_up_to(FlushMode::Sync, true, None)?;
    for (_, proxy) in &proxies {
        let LockedSegment::Proxy(proxy) = proxy else {
            continue;
        };
        let wrapped = proxy.read().wrapped_segment.clone();
        operation(&segments_lock, wrapped.get())?;
    }
    let proxy_ids: Vec<_> = proxies.iter().map(|(segment_id, _)| *segment_id).collect();
    SegmentHolder::unproxy_all_segments(
        holder,
        segments_lock,
        &proxy_ids,
        tmp_segment_id,
        absorb_limits,
    )
}

/// Absorb limits that move up to `max_points` points, with no indexing threshold
fn absorb_up_to(max_points: usize) -> TmpSegmentAbsorbLimits {
    TmpSegmentAbsorbLimits {
        max_points,
        indexing_threshold_kb: usize::MAX,
    }
}

fn delete_through_proxies(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    point_id: PointIdType,
) -> OperationResult<()> {
    for (_, segment) in segments.iter() {
        if let LockedSegment::Proxy(proxy) = segment {
            proxy.write().delete_point(op_num, point_id)?;
        }
    }
    Ok(())
}

/// Snapshotting proxies every segment, and a proxy persists the changes buffered meanwhile into
/// its pending changes log. That log must not be visible from the wrapped segment, otherwise it is
/// packed and restoring replays e.g. CoW deletes whose upserts only live in the temp segment.
/// Once unproxied and flushed, that log must be removed, as `unwrap_proxy` does for optimizer
/// proxies; otherwise every snapshot leaves a log behind until the next restart. Until then it is
/// not listed either: a snapshot gets its changes from the wrapped segment, which it flushes first.
#[test]
fn test_snapshot_proxies_clean_up_pending_changes_logs() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let segment = build_segment_1(dir.path());
    let segment_path = segment.segment_path.clone();
    let segment_uuid = segment.segment_uuid();
    let mut holder = SegmentHolder::default();
    holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema.clone(),
        TmpSegmentAbsorbLimits::DISABLED,
        |segments, wrapped| {
            delete_through_proxies(segments, 100, 1.into())?;
            segments.flush_all(FlushMode::Sync, true)?;
            assert_eq!(list_pending_changes_log_files(&segment_path).len(), 1);
            assert!(
                wrapped
                    .read()
                    .visible_pending_changes_log_files()
                    .is_empty()
            );
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(list_pending_changes_log_files(&segment_path).len(), 1);
    let segment = holder.read().iter().next().unwrap().1.clone();
    assert!(
        segment
            .get()
            .read()
            .visible_pending_changes_log_files()
            .is_empty()
    );

    // Snapshot again while the log awaits removal, the delete it holds must survive a restore
    let snapshot_file = Builder::new().suffix(".snapshot.tar").tempfile().unwrap();
    let tar = tar_ext::BuilderExt::new_seekable_owned(
        fs_err::File::create(snapshot_file.path()).unwrap(),
    );
    let temp_dir = Builder::new().prefix("temp_dir").tempdir().unwrap();
    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        TmpSegmentAbsorbLimits::DISABLED,
        |_, wrapped| {
            wrapped
                .read()
                .take_snapshot(temp_dir.path(), &tar, SnapshotFormat::Streamable, None)
        },
    )
    .unwrap();
    tar.blocking_finish().unwrap();

    let unpacked = Builder::new().prefix("unpacked").tempdir().unwrap();
    tar_unpack_file(snapshot_file.path(), unpacked.path()).unwrap();
    let restored_path = unpacked.path().join(segment_uuid.to_string());
    Segment::restore_snapshot_in_place(&restored_path).unwrap();
    let mut restored = load_segment(
        &restored_path,
        uuid::Uuid::nil(),
        None,
        &AtomicBool::new(false),
        false,
    )
    .unwrap();
    recover_pending_changes(&mut restored, PersistedProxyChanges::Replay).unwrap();
    assert!(!restored.has_point(1.into(), DeferredBehavior::VisibleOnly));
    assert!(restored.has_point(2.into(), DeferredBehavior::VisibleOnly));

    holder.read().flush_all(FlushMode::Sync, true).unwrap();
    assert!(
        list_pending_changes_log_files(&segment_path).is_empty(),
        "pending changes logs of snapshot proxies must be removed once the wrapped segment flushed",
    );
}

/// With nested proxies, a proxy lists its own log and the logs of the layers below it, never the
/// logs of the layers wrapping it.
#[test]
fn test_nested_proxies_pending_changes_logs() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let segment = build_segment_1(dir.path());
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    let proxy_at = |segments: &SegmentHolder| match segments.get(segment_id) {
        Some(LockedSegment::Proxy(proxy)) => proxy.clone(),
        _ => panic!("segment {segment_id} must be proxied"),
    };

    // Inner proxy layer, persisting a delete into its log
    let (_, _, segments_lock) = SegmentHolder::proxy_all_segments(
        holder.upgradable_read(),
        segments_dir.path(),
        None,
        schema.clone(),
        None,
    )
    .unwrap();
    delete_through_proxies(&segments_lock, 100, 1.into()).unwrap();
    segments_lock.flush_all(FlushMode::Sync, true).unwrap();
    let inner = proxy_at(&segments_lock);
    let inner_log = inner.read().pending_changes_log_path().to_path_buf();

    // Outer proxy layer wrapping the inner one, persisting another delete into its own log
    let (_, _, segments_lock) =
        SegmentHolder::proxy_all_segments(segments_lock, segments_dir.path(), None, schema, None)
            .unwrap();
    delete_through_proxies(&segments_lock, 101, 2.into()).unwrap();
    segments_lock.flush_all(FlushMode::Sync, true).unwrap();
    let outer = proxy_at(&segments_lock);
    let outer_log = outer.read().pending_changes_log_path().to_path_buf();
    assert_ne!(inner_log, outer_log);
    assert!(inner_log.is_file() && outer_log.is_file());

    // Each layer lists its own log and the ones below, not the ones above
    assert_eq!(
        inner.read().visible_pending_changes_log_files(),
        vec![inner_log.clone()],
    );
    assert_eq!(
        outer.read().visible_pending_changes_log_files(),
        vec![inner_log.clone(), outer_log.clone()],
    );
}

thread_local! {
    #[allow(clippy::type_complexity)]
    pub(crate) static BETWEEN_UNPROXY_PHASES_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Test hook run by `SegmentHolder::unproxy_segments` between its two propagation phases, on the
/// calling thread only. Stands in for an update landing while phase 1 runs without the updates
/// lock.
pub(crate) fn between_unproxy_phases_hook() {
    BETWEEN_UNPROXY_PHASES_HOOK.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook();
        }
    });
}

/// Phase 1 of `unproxy_segments` runs without the updates lock, so changes keep landing on the
/// proxy and phase 2 has a delta of its own. That delta is held by the proxy alone: it never
/// reached the pending changes log, and the other segments make the operation durable, so the WAL
/// is acknowledged past it. Phase 2 must therefore fail closed like phase 1, see
/// `test_unwrap_proxy_reports_failed_propagation`, or the change is recoverable from nowhere.
#[test]
fn unproxy_phase_two_propagation_failure_keeps_change_recoverable() {
    let _scope = ambient::test_guard();
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let vector_config = VectorNameConfig::dense(DenseVectorConfig {
        size: 4,
        distance: Distance::Dot,
        multivector_config: None,
        datatype: None,
    });

    let wrapped = LockedSegment::new(build_segment_1(dir.path()));
    let wrapped_dir = wrapped.get().read().data_path();
    let other = LockedSegment::new(build_segment_2(dir.path()));

    let mut holder = SegmentHolder::default();
    let proxy_id = holder.add_new_locked(LockedSegment::from(ProxySegment::new(wrapped.clone())));
    let _other_id = holder.add_new_locked(other.clone());
    let holder = LockedSegmentHolder::new(holder);

    let LockedSegment::Proxy(proxy) = holder.read().get(proxy_id).unwrap().clone() else {
        panic!("segment must be a proxy");
    };

    // Operation 100 creates a new named vector on every segment. It lands while phase 1 already
    // ran, so only phase 2 sees it for the proxied segment — where it is made to fail.
    let hook_config = vector_config.clone();
    BETWEEN_UNPROXY_PHASES_HOOK.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            fs_err::write(
                get_vector_storage_path(&wrapped_dir, "v2"),
                b"not a directory",
            )
            .unwrap();
            proxy
                .write()
                .create_vector_name(100, "v2", &hook_config)
                .unwrap();
        }));
    });

    other
        .get()
        .write()
        .create_vector_name(100, "v2", &vector_config)
        .unwrap();

    let result = unwrap_proxy(&holder, &[proxy_id], None, TmpSegmentAbsorbLimits::DISABLED);
    BETWEEN_UNPROXY_PHASES_HOOK.with(|hook| *hook.borrow_mut() = None);

    assert!(
        result.is_err(),
        "a phase 2 propagation failure must be reported, like the same failure in phase 1",
    );

    let has_vector = wrapped
        .get()
        .read()
        .vector_names()
        .iter()
        .any(|name| name == "v2");
    assert!(
        !has_vector,
        "test setup must make the phase 2 propagation fail",
    );

    assert!(
        matches!(holder.read().get(proxy_id), Some(LockedSegment::Proxy(_))),
        "the proxy must stay installed, it is the only thing still holding the change",
    );

    // The other segment makes operation 100 durable, so a flush acknowledges the WAL past it. That
    // is safe only because the proxy is still here: flushing persists the change it kept into its
    // pending changes log, from where a restart replays it.
    let acknowledged = holder.read().flush_all(FlushMode::Sync, false).unwrap();
    assert!(
        !list_pending_changes_log_files(&wrapped.get().read().data_path()).is_empty(),
        "WAL acknowledged {acknowledged}, so operation 100 must be persisted in the pending \
         changes log",
    );
}

/// A copy-on-write move must not pick a destination that already depends on the
/// source in the flush topology: the new edge would close a cycle no flush order can
/// honor (#11184). The move goes to another appendable segment instead, and only when
/// every candidate would close a cycle does it fall back to the previous choice.
#[test]
fn test_cow_move_skips_destinations_that_would_form_a_flush_cycle() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut source = build_segment_2(dir.path());
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    // Added first, so `aloha_random_write` would pick it without the cycle check
    let looping_id = holder.add_new(build_segment_1(dir.path()));
    let free_id = holder.add_new(empty_segment(dir.path()));
    let source_id = holder.add_new(source);

    // `looping_id` still waits on `source_id`, e.g. an unflushed move out of it while it
    // was proxied.
    holder
        .flush_dependency
        .lock()
        .add_dependency(looping_id, source_id, 5);

    let _scope = ambient::test_guard();
    holder
        .apply_points_with_conditional_move(
            100,
            &[11.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            None,
        )
        .unwrap();

    let has_point = |id| {
        holder
            .get(id)
            .unwrap()
            .get()
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred)
    };
    assert!(
        has_point(free_id),
        "the move should avoid the looping segment"
    );
    assert!(!has_point(looping_id));
    let flush_dependency = holder.flush_dependency.lock();
    assert!(!flush_dependency.reaches(&source_id, &source_id));
    assert!(!flush_dependency.reaches(&looping_id, &looping_id));
    drop(flush_dependency);

    // With the looping segment as the only candidate, the move still happens.
    assert_eq!(
        holder
            .acyclic_cow_destinations(source_id, &[looping_id])
            .as_ref(),
        &[looping_id],
    );
}

/// When every destination would close a cycle, the move still goes through instead of
/// failing the update, keeping the behavior from before the cycle check.
#[test]
fn test_cow_move_falls_back_when_every_destination_would_form_a_cycle() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut source = build_segment_2(dir.path());
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let looping_id = holder.add_new(build_segment_1(dir.path()));
    let source_id = holder.add_new(source);
    holder
        .flush_dependency
        .lock()
        .add_dependency(looping_id, source_id, 5);

    let _scope = ambient::test_guard();
    holder
        .apply_points_with_conditional_move(
            100,
            &[11.into()],
            |_, _| unreachable!("the point's segment is non-appendable, it must be moved"),
            |_, _, _, _| {},
            None,
        )
        .unwrap();

    // Not flushed: the topology is cyclic on purpose, which a debug flush asserts against.
    assert!(
        holder
            .get(looping_id)
            .unwrap()
            .get()
            .read()
            .has_point(11.into(), common::types::DeferredBehavior::WithDeferred),
        "the move should land in the only destination",
    );
}

/// An appendable segment that still waits on a move out of it (left from a time it was
/// proxied) does not count as a usable destination, so a fresh one gets provisioned.
#[test]
fn test_appendable_segment_with_outgoing_moves_does_not_count() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();

    let mut source = build_segment_2(dir.path());
    source.appendable_flag = false;

    let mut holder = SegmentHolder::default();
    let appendable_id = holder.add_new(build_segment_1(dir.path()));
    let below_cap = NonZeroUsize::new(segment_size(&holder, appendable_id) + 1);
    let source_id = holder.add_new(source);
    assert!(holder.has_appendable_segment_with_capacity(None));
    assert!(holder.has_appendable_segment_with_capacity(below_cap));

    holder
        .flush_dependency
        .lock()
        .add_dependency(appendable_id, source_id, 5);
    assert!(!holder.has_appendable_segment_with_capacity(None));
    // Being below the size cap does not make up for the outgoing move.
    assert!(!holder.has_appendable_segment_with_capacity(below_cap));

    // Once a flush retires the edge, the segment counts again.
    holder.flush_dependency.lock().retain(|_, _, _| false);
    assert!(holder.has_appendable_segment_with_capacity(None));
}

/// Writes made while a snapshot runs, for the temp segment tests: insert point 100 and update
/// point 1, which lives in the snapshotted segment. Runs once, for the single proxied segment.
fn write_during_snapshot(segments: &SegmentHolder) -> OperationResult<()> {
    let inserted = PointStructPersisted {
        id: 100.into(),
        vector: VectorStructPersisted::Single(vec![0.0, 1.0, 0.0, 1.0]),
        payload: Some(payload_json! {"color": "green"}),
    };
    let updated = PointStructPersisted {
        id: 1.into(),
        vector: VectorStructPersisted::Single(vec![0.0, 0.0, 1.0, 1.0]),
        payload: Some(payload_json! {"color": "black"}),
    };

    upsert_points(segments, 100, [&inserted], None)?;
    upsert_points(segments, 101, [&updated], None)?;
    Ok(())
}

/// The segments of `holder` holding `point_id`, with the point's version in each
fn point_copies(holder: &SegmentHolder, point_id: PointIdType) -> Vec<(SegmentId, SeqNumberType)> {
    holder
        .iter()
        .filter_map(|(segment_id, segment)| {
            let version = segment.get().read().point_version(point_id)?;
            Some((segment_id, version))
        })
        .collect()
}

/// A snapshot under write load moves the points of its temp segment into the existing
/// appendable segment and removes the temp segment, so the shard keeps its segment count. Each
/// point keeps the version of the write, including point 1, which was deleted from that same
/// segment at that version when the proxy propagated its changes. With append-only mutations,
/// moving a point clones it to a fresh slot instead of writing in place.
#[rstest::rstest]
#[case::in_place(false)]
#[case::append_only(true)]
fn test_snapshot_absorbs_temp_segment(#[case] append_only_mutations: bool) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut segment = build_segment_1(dir.path());
    segment.append_only_mutations = append_only_mutations;
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    let holder = holder.read();
    let segment_ids: Vec<_> = holder.iter().map(|(segment_id, _)| segment_id).collect();
    assert_eq!(segment_ids, [segment_id], "temp segment must be removed");

    assert_eq!(point_copies(&holder, 100.into()), [(segment_id, 100)]);
    assert_eq!(point_copies(&holder, 1.into()), [(segment_id, 101)]);

    let segment = holder.get(segment_id).unwrap().get();
    let segment = segment.read();
    let payload = segment.payload(1.into()).unwrap();
    assert_eq!(payload, payload_json! {"color": "black"});
    let vector = segment.vector(DEFAULT_VECTOR_NAME, 1.into()).unwrap();
    assert_eq!(vector, Some(VectorInternal::from(vec![0.0, 0.0, 1.0, 1.0])),);
}

/// Regression test for a crash-test failure: points lost after a crash while a temp segment was
/// being absorbed into the segment its points came from.
///
/// A partial update (here `set_payload`) during the snapshot moves point 1 copy-on-write out of the
/// proxied appendable segment into the temp segment. Unproxying deletes the old copy from the
/// appendable segment, and the absorb upserts the point back into it under a new internal ID,
/// then flushes it. A segment flush persists the ID tracker mappings first and the point versions
/// last, see `Segment::flusher`. If the process dies between the two, the appendable segment holds
/// the new mapping without a version, which `check_consistency_and_repair` drops on load, and the
/// old copy is gone as well. The temp segment was never flushed, so it holds nothing either.
///
/// WAL replay can't bring the point back: the only operation on it after the acknowledged
/// version is the partial update, which is skipped for a missing point. The full upsert was
/// persisted (op 1) and acknowledged before the snapshot. So point 1 must survive on disk.
#[test]
fn test_absorb_into_source_segment_survives_crash_before_versions_flush() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(build_segment_1(dir.path()));
    let segment_path = holder.get(segment_id).unwrap().get().read().data_path();
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    let versions_path = segment_path.join("mutable_id_tracker.versions");
    let mut versions_before_absorb = None;

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| {
            // The snapshot flushed every segment before calling us: this is the versions file
            // on disk until the absorb flushes the appendable segment again
            versions_before_absorb = Some(fs_err::read(&versions_path).unwrap());
            crate::update::set_payload(
                segments,
                101,
                &payload_json! {"color": "black"},
                &[1.into()],
                &None,
                None,
            )?;
            Ok(())
        },
    )
    .unwrap();

    {
        let holder = holder.read();
        assert_eq!(holder.len(), 1, "temp segment must be absorbed");
        assert_eq!(point_copies(&holder, 1.into()), [(segment_id, 101)]);
    }

    // Crash after the absorb's flush of the appendable segment wrote the ID tracker mappings, the
    // vectors and the payloads, but before it wrote the point versions: rewind the versions file.
    // The temp segment's files are still on disk, they are only deleted after the next flush.
    fs_err::write(&versions_path, versions_before_absorb.unwrap()).unwrap();
    drop(holder);

    // Load every segment left on disk, as a shard load does
    let segment_dirs: Vec<_> = [dir.path(), segments_dir.path()]
        .into_iter()
        .flat_map(|path| fs_err::read_dir(path).unwrap())
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.is_dir())
        .collect();
    let mut versions_of_point_1 = Vec::new();
    for path in &segment_dirs {
        let mut segment = load_segment(
            path,
            uuid::Uuid::nil(),
            None,
            &AtomicBool::new(false),
            false,
        )
        .unwrap();
        segment.check_consistency_and_repair().unwrap();
        if let Some(version) = segment.point_version(1.into()) {
            versions_of_point_1.push(version);
        }
    }

    assert!(
        !versions_of_point_1.is_empty(),
        "point 1 is lost: no segment on disk holds it after a crash during the absorb flush \
         (loaded {segment_dirs:?})",
    );
}

/// The update during the snapshot moves point 1 copy-on-write out of the proxied appendable
/// segment into the temp segment, so the appendable segment depends on the temp segment for
/// flushing. Once the temp segment is absorbed, that dependency must go: left behind, it makes
/// the appendable segment count as full, and the next update creates a new appendable segment,
/// the extra segment the absorb is meant to avoid.
#[test]
fn test_snapshot_absorb_keeps_appendable_capacity() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(build_segment_1(dir.path()));
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| {
            write_during_snapshot(segments)?;
            let has_dependency = segments
                .flush_dependency
                .lock()
                .dependencies_of(&segment_id)
                .next()
                .is_some();
            assert!(
                has_dependency,
                "test setup must move a point out of the proxied segment"
            );
            Ok(())
        },
    )
    .unwrap();

    let holder = holder.read();
    assert_eq!(holder.len(), 1, "temp segment must be absorbed");
    assert!(
        holder.has_appendable_segment_with_capacity(None),
        "the absorbed temp segment must not leave the appendable segment counted as full",
    );
}

/// The files of an absorbed temp segment are deleted after the next flush, not while updates are
/// blocked, so the absorb never waits for readers that still use the segment.
#[test]
fn test_absorbed_temp_segment_is_dropped_after_flush() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut holder = SegmentHolder::default();
    holder.add_new(build_segment_1(dir.path()));
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    let segment_dirs = || {
        fs_err::read_dir(segments_dir.path())
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_dir())
            .count()
    };

    assert_eq!(holder.read().len(), 1, "temp segment must be absorbed");
    assert_eq!(
        segment_dirs(),
        1,
        "temp segment files must stay until a flush"
    );

    holder.read().flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(
        segment_dirs(),
        0,
        "temp segment files must be deleted by the flush"
    );
}

/// The snapshot lists its temp segment in the segment manifest. An absorbed temp segment must
/// leave the manifest before its files are deleted after the next flush.
#[test]
fn test_absorbed_temp_segment_leaves_segment_manifest() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let manifest = Arc::new(
        SaveOnDisk::<SegmentsManifest>::load_or_init_default(
            dir.path().join("segments_manifest.json"),
        )
        .unwrap(),
    );
    let mut holder = SegmentHolder::default();
    holder.set_segment_manifest(Some(manifest.clone()));
    let segment_id = holder.add_new(build_segment_1(dir.path()));
    holder.sync_segment_manifest(None).unwrap();
    let segment_uuid = holder.get(segment_id).unwrap().get().read().segment_uuid();
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    assert_eq!(holder.read().len(), 1, "temp segment must be absorbed");
    let listed: Vec<_> = manifest.read().iter().map(|(uuid, _)| *uuid).collect();
    assert_eq!(listed, [segment_uuid]);
}

/// An empty temp segment is removed like an absorbed one: it leaves the segment manifest right
/// away, and its files are deleted after the next flush, not while updates are blocked, so
/// removing it never waits for readers that still use it.
#[test]
fn test_empty_temp_segment_is_dropped_after_flush() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let manifest = Arc::new(
        SaveOnDisk::<SegmentsManifest>::load_or_init_default(
            dir.path().join("segments_manifest.json"),
        )
        .unwrap(),
    );
    let mut holder = SegmentHolder::default();
    holder.set_segment_manifest(Some(manifest.clone()));
    let segment_id = holder.add_new(build_segment_1(dir.path()));
    holder.sync_segment_manifest(None).unwrap();
    let segment_uuid = holder.get(segment_id).unwrap().get().read().segment_uuid();
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |_, _| Ok(()),
    )
    .unwrap();

    let segment_dirs = || {
        fs_err::read_dir(segments_dir.path())
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_dir())
            .count()
    };

    assert_eq!(holder.read().len(), 1, "empty temp segment must be removed");
    let listed: Vec<_> = manifest.read().iter().map(|(uuid, _)| *uuid).collect();
    assert_eq!(listed, [segment_uuid]);
    assert_eq!(
        segment_dirs(),
        1,
        "temp segment files must stay until a flush"
    );

    holder.read().flush_all(FlushMode::Sync, true).unwrap();
    assert_eq!(
        segment_dirs(),
        0,
        "temp segment files must be deleted by the flush"
    );
}

/// The update during the snapshot moves point 1 copy-on-write into the temp segment, and the
/// proxy logs the delete of the old copy at that version in its pending changes log. The absorb
/// moves point 1 back into the same segment at the same version, so a restart that replays that
/// log would delete it again, and the temp segment holding the other copy is gone by then. The
/// absorb must remove the log once it flushed the segment.
#[test]
fn test_absorb_removes_pending_changes_log_of_target() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let segment = build_segment_1(dir.path());
    let segment_path = segment.segment_path.clone();
    let mut holder = SegmentHolder::default();
    holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| {
            write_during_snapshot(segments)?;
            segments.flush_all(FlushMode::Sync, true)?;
            assert!(
                !list_pending_changes_log_files(&segment_path).is_empty(),
                "test setup must persist the proxy's pending changes log",
            );
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(holder.read().len(), 1, "temp segment must be absorbed");
    assert!(list_pending_changes_log_files(&segment_path).is_empty());

    // Restart before any flush, after the temp segment's files are gone
    drop(holder);
    let (path, uuid) = normalize_segment_dir(&segment_path).unwrap().unwrap();
    let mut segment = load_segment(&path, uuid, None, &AtomicBool::new(false), false).unwrap();
    recover_pending_changes(&mut segment, PersistedProxyChanges::Replay).unwrap();
    assert_eq!(segment.point_version(1.into()), Some(101));
}

/// A temp segment holding more points than the limit is kept as a regular segment, as before.
#[test]
fn test_snapshot_keeps_temp_segment_over_absorb_limit() {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(build_segment_1(dir.path()));
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(1),
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    let holder = holder.read();
    assert_eq!(holder.len(), 2, "temp segment must be kept");

    let [(tmp_segment_id, version)] = point_copies(&holder, 100.into())[..] else {
        panic!("point 100 must have exactly one copy");
    };
    assert_ne!(tmp_segment_id, segment_id);
    assert_eq!(version, 100);
}

/// An appendable segment that depends on another segment for flushing is not an absorb target:
/// it moved points into that segment, and their copies there may not be flushed yet. The absorb
/// flushes its target on its own, which would persist those points as gone before their copies.
/// Depending on the temp segment itself is fine, the absorb brings those points back.
#[rstest::rstest]
#[case::on_other_segment(false, false)]
#[case::on_temp_segment(true, true)]
fn test_absorb_skips_target_with_unflushed_moves_out(
    #[case] depends_on_temp_segment: bool,
    #[case] absorbed: bool,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(build_segment_1(dir.path()));

    let mut tmp_segment = empty_segment(dir.path());
    tmp_segment
        .upsert_point(100, 100.into(), only_default_vector(&[0.0, 1.0, 0.0, 1.0]))
        .unwrap();
    let tmp_segment_id = holder.add_new(tmp_segment);

    // Without the temp segment, stands in for a segment that received points from
    // `segment_id` and hasn't flushed them
    let depends_on = if depends_on_temp_segment {
        tmp_segment_id
    } else {
        tmp_segment_id + 1000
    };
    holder
        .flush_dependency
        .lock()
        .add_dependency(segment_id, depends_on, 1);

    holder.release_tmp_segment(tmp_segment_id, absorb_up_to(10));

    assert_eq!(holder.get(tmp_segment_id).is_none(), absorbed);
    let expected_segment_id = if absorbed { segment_id } else { tmp_segment_id };
    assert_eq!(
        point_copies(&holder, 100.into()),
        [(expected_segment_id, 100)],
    );
}

/// The temp segment is kept if moving its points would take the vector storage of the
/// appendable segment to the indexing threshold of 1 KB, 64 vectors of 4 dimensions. The
/// appendable segment counts the 5 vectors of `build_segment_1` plus `extra_points`, and the
/// temp segment 2.
#[rstest::rstest]
#[case::reaches_threshold(57, 2)]
#[case::below_threshold(56, 1)]
fn test_snapshot_absorb_respects_indexing_threshold(
    #[case] extra_points: u64,
    #[case] expected_segments: usize,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut segment = build_segment_1(dir.path());
    for point_id in 1000..1000 + extra_points {
        segment
            .upsert_point(
                10,
                point_id.into(),
                only_default_vector(&[1.0, 1.0, 1.0, 1.0]),
            )
            .unwrap();
    }
    let mut holder = SegmentHolder::default();
    holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    let limits = TmpSegmentAbsorbLimits {
        max_points: 10,
        indexing_threshold_kb: 1,
    };
    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        limits,
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    assert_eq!(holder.read().len(), expected_segments);
}

/// The temp segment is kept if its points would get internal IDs at or past the deferred
/// threshold of the appendable segment, where they would be hidden from search. The appendable
/// segment holds 5 points, internal IDs 0 to 4, and the 2 moved points take IDs 5 and 6.
#[rstest::rstest]
#[case::reaches_deferred(6, 2)]
#[case::below_deferred(7, 1)]
fn test_snapshot_absorb_respects_deferred_threshold(
    #[case] deferred_internal_id: u32,
    #[case] expected_segments: usize,
) {
    let dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let _scope = ambient::test_guard();
    let mut segment = empty_segment_with_deferred(dir.path(), deferred_internal_id);
    for point_id in 1..=5u64 {
        segment
            .upsert_point(
                point_id,
                point_id.into(),
                only_default_vector(&[1.0, 0.0, 1.0, 0.0]),
            )
            .unwrap();
    }
    let mut holder = SegmentHolder::default();
    let segment_id = holder.add_new(segment);
    let holder = LockedSegmentHolder::new(holder);
    let segments_dir = Builder::new().prefix("segments_dir").tempdir().unwrap();
    let schema =
        Arc::new(SaveOnDisk::load_or_init_default(dir.path().join("payload.schema")).unwrap());

    snapshot_all_segments_with(
        &holder,
        segments_dir.path(),
        schema,
        absorb_up_to(10),
        |segments, _| write_during_snapshot(segments),
    )
    .unwrap();

    let holder = holder.read();
    assert_eq!(holder.len(), expected_segments);
    let segment = holder.get(segment_id).unwrap().get();
    assert!(
        !segment.read().has_deferred_points(),
        "moved points must not become deferred",
    );
}
