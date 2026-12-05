//! End-to-end checks of the writer against a shard directory a leader
//! [`EdgeShard`] built.
//!
//! Every phase runs for real: the points are located and resolved through the
//! `LookupSegment`s, a writer resumes the write target from what that read
//! saw, and what it appends is verified through an ordinary follower opened
//! afterwards.

use common::universal_io::MmapFs;
use segment::types::{ExtendedPointId, SeqNumberType};
use shard::operations::CollectionUpdateOperations;
use shard::operations::CollectionUpdateOperations::PointOperation;
use tempfile::TempDir;

use crate::PointOperations::DeletePoints;
use crate::read_only::tests::{
    delete as leader_delete, exact_count, init_serverless_feature_flags, open_follower, point,
    scrolled_ids, test_config, upsert,
};
use crate::{
    CheckedApplyError, EdgeConfig, EdgeOptimizersConfig, EdgeShard, PointAction, PointApplyKind,
    UpdateOnlyEdgeShard,
};

/// A flushed shard directory holding points 1 to 10, with the leader that
/// wrote it closed — a writer opens a directory, not a running shard.
fn leader_with_ten_points(prefix: &str) -> TempDir {
    let dir = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();

    dir
}

fn delete_batch(
    ids: impl IntoIterator<Item = u64>,
) -> [(SeqNumberType, CollectionUpdateOperations); 1] {
    let ids = ids.into_iter().map(ExtendedPointId::NumId).collect();

    [(100, PointOperation(DeletePoints { ids }))]
}

/// A batch of deletes against the appendable segment: every phase runs for
/// real — the points are located and resolved through the `LookupSegment`s, a
/// writer resumes the write target from what that read saw, and the deletes
/// land in its mappings log.
#[test]
fn delete_batch_retires_points_and_leaves_the_rest() {
    let dir = leader_with_ten_points("edge-update-delete");

    let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
    let (_writer, outcome) = writer.apply_batch(delete_batch([3, 7])).unwrap();

    assert_eq!(outcome.deleted, 2);
    assert_eq!(outcome.stored, 0);
    assert_eq!(outcome.skipped, 0);
    assert_eq!(outcome.missing, 0);

    // Each record names the one slot its point vacated.
    assert_eq!(
        outcome
            .points
            .iter()
            .map(|record| record.id)
            .collect::<Vec<_>>(),
        [3, 7].map(ExtendedPointId::NumId).to_vec(),
    );
    for record in &outcome.points {
        assert_eq!(record.kind, PointApplyKind::Deleted);
        assert_eq!(record.tombstoned.len(), 1);
        assert_eq!(record.superseded, None);
    }

    // A reader opened afterwards must see the deletes, and nothing else: a
    // writer retiring the wrong slots would take neighbouring points with it.
    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 8);
    assert_eq!(
        scrolled_ids(&follower),
        [1, 2, 4, 5, 6, 8, 9, 10]
            .map(ExtendedPointId::NumId)
            .to_vec(),
    );
}

/// A retried batch replays harmlessly, through the same writer (whose lookups
/// were reloaded after the first batch) and through a fresh one over the same
/// directory alike: the points it deletes are already gone, so they resolve
/// to nothing.
#[test]
fn replayed_delete_batch_is_a_no_op() {
    let dir = leader_with_ten_points("edge-update-delete-replay");

    let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
    let (writer, outcome) = writer.apply_batch(delete_batch([3])).unwrap();
    assert_eq!(outcome.deleted, 1);

    let (_writer, replayed) = writer.apply_batch(delete_batch([3])).unwrap();
    assert_eq!(replayed.deleted, 0);
    assert_eq!(replayed.missing, 1);

    let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
    let (_writer, replayed) = writer.apply_batch(delete_batch([3])).unwrap();
    assert_eq!(replayed.deleted, 0);
    assert_eq!(replayed.missing, 1);

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 9);
}

/// A flushed shard directory whose points 301 to 1000 live in an immutable
/// segment: deleting 30% triggers a vacuum, and the lowered indexing
/// threshold makes the rebuild non-appendable.
fn vacuumed_leader(prefix: &str) -> TempDir {
    let dir = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();

    let config = EdgeConfig {
        optimizers: Some(EdgeOptimizersConfig {
            deleted_threshold: Some(0.2),
            vacuum_min_vector_number: Some(1),
            indexing_threshold: Some(1),
            ..EdgeOptimizersConfig::default()
        }),
        ..test_config()
    };
    let leader = EdgeShard::new(dir.path(), config).unwrap();
    upsert(&leader, 1..=1000);
    leader_delete(&leader, 1..=300);
    leader.flush().unwrap();
    assert!(leader.optimize().unwrap(), "expected a vacuum to run");
    leader.flush().unwrap();

    dir
}

/// A delete against an immutable segment rewrites its deleted-points bitmask,
/// visibly to a fresh writer and to an ordinary follower alike.
#[cfg_attr(
    windows,
    ignore = "the tombstone rewrite replaces id_tracker.deleted while the writer's own \
              LookupSegment holds it memory-mapped, which Windows refuses"
)]
#[test]
fn delete_batch_tombstones_points_in_immutable_segments() {
    let dir = vacuumed_leader("edge-update-delete-immutable");

    let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();

    // The segment holding point 500 must not be the write target, or the
    // test dodges the delete-only path.
    let preview = writer.preview_batch(delete_batch([500])).unwrap();
    let holder = preview.points[0].current.as_ref().unwrap().segment;
    assert!(
        !writer
            .segment_configs()
            .iter()
            .any(|info| info.uuid == holder && info.is_write_target),
        "point 500 should live in a non-appendable segment",
    );

    let (writer, outcome) = writer.apply_batch(delete_batch([500])).unwrap();
    assert_eq!(outcome.deleted, 1);
    // The record names the immutable segment the point was deleted from.
    assert_eq!(outcome.points[0].kind, PointApplyKind::Deleted);
    assert_eq!(outcome.points[0].tombstoned.len(), 1);
    assert_eq!(outcome.points[0].tombstoned[0].0, holder);

    // The same writer resolves against the rewritten mask through its
    // reloaded lookup, and a fresh writer through its own open.
    let (_writer, replayed) = writer.apply_batch(delete_batch([500])).unwrap();
    assert_eq!(replayed.deleted, 0);
    assert_eq!(replayed.missing, 1);

    let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
    let (_writer, replayed) = writer.apply_batch(delete_batch([500])).unwrap();
    assert_eq!(replayed.deleted, 0);
    assert_eq!(replayed.missing, 1);

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 699);
    let ids = scrolled_ids(&follower);
    assert_eq!(ids.len(), 699);
    assert!(!ids.contains(&ExtendedPointId::NumId(500)));
    assert!(ids.contains(&ExtendedPointId::NumId(499)));
    assert!(ids.contains(&ExtendedPointId::NumId(501)));
}

/// Same Windows caveat as [`store`]: the writer's stores rewrite files its own lookups map.
#[cfg(not(windows))]
mod delete_versions;

/// Same Windows caveat as [`store`].
#[cfg(not(windows))]
mod payload_index;

/// The store tests cannot run on Windows: the leader's writable storage
/// preallocates chunk files, the append-only writer cuts them back to end at
/// the data (its append offset is a compare-and-swap token), and Windows
/// refuses to replace a file while the writer's own `LookupSegment`s hold it
/// memory-mapped. The production target is object storage, where neither
/// preallocation nor mmap exists.
#[cfg(not(windows))]
mod store {
    use std::collections::HashMap;
    use std::path::Path;

    use common::universal_io::{MmapFile, MmapFs};
    use segment::data_types::vectors::{
        MultiDenseVectorInternal, NamedQuery, VectorInternal, VectorStructInternal,
    };
    use segment::payload_json;
    use segment::payload_storage::update_only::UpdateOnlyPayloadStorage;
    use segment::segment_constructor::get_vector_storage_path;
    use segment::types::{
        BinaryQuantization, BinaryQuantizationConfig, Distance, Filter, MultiVectorComparator,
        MultiVectorConfig, Payload, QuantizationConfig, QuantizationSearchParams, SearchParams,
        TurboQuantBitSize, TurboQuantQuantizationConfig, TurboQuantization, VectorStorageDatatype,
        WithPayloadInterface, WithVector,
    };
    use shard::files::{SEGMENTS_PATH, segment_manifest_path};
    use shard::operations::CollectionUpdateOperations::PayloadOperation;
    use shard::operations::payload_ops::{PayloadOps, SetPayloadOp};
    use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
    use shard::operations::point_ops::PointOperations::{UpsertPoints, UpsertPointsConditional};
    use shard::operations::point_ops::{
        ConditionalInsertOperationInternal, PointStructPersisted, UpdateMode, VectorStructPersisted,
    };
    use shard::optimizers::config::TEMP_SEGMENTS_PATH;
    use shard::query::ScoringQuery;
    use shard::query::query_enum::QueryEnum;

    use super::*;
    use crate::read_only::tests::{VECTOR_NAME, assert_follower_vectors, point};
    use crate::{
        EdgeScope, EdgeShardRead as _, ManifestSegmentEnumerator, QueryRequestBuilder,
        ReadOnlyEdgeShard, ReadOnlyOpenOptions, RetrieveRequestBuilder,
    };

    mod point_count;

    /// The leader writes its payload storage in mutable (Gridstore) mode, which an
    /// append-only writer refuses to append to. Recreate each segment's payload
    /// storage empty in append-only mode — the fixture points carry no payloads,
    /// so nothing is lost. Stands in for creating segments with append-only
    /// components from the start, which nothing does yet.
    pub(super) fn recreate_payload_storages_append_only(shard_dir: &Path) {
        for segment in fs_err::read_dir(shard_dir.join(SEGMENTS_PATH)).unwrap() {
            let segment_path = segment.unwrap().path();
            let payload_storage = segment_path.join("payload_storage");
            if payload_storage.is_dir() {
                fs_err::remove_dir_all(&payload_storage).unwrap();
                // Opening the writer creates the storage in append-only mode.
                UpdateOnlyPayloadStorage::<MmapFile>::open(&MmapFs, &segment_path).unwrap();
            }
        }
    }

    pub(super) fn store_batch(
        op_num: SeqNumberType,
        points: Vec<PointStructPersisted>,
    ) -> [(SeqNumberType, CollectionUpdateOperations); 1] {
        [(op_num, PointOperation(UpsertPoints(PointsList(points))))]
    }

    /// A batch of one conditional upsert with the empty condition — existence
    /// is the whole gate, which is what the writer accepts.
    fn conditional_batch(
        op_num: SeqNumberType,
        points: Vec<PointStructPersisted>,
        update_mode: UpdateMode,
    ) -> [(SeqNumberType, CollectionUpdateOperations); 1] {
        [(
            op_num,
            PointOperation(UpsertPointsConditional(
                ConditionalInsertOperationInternal {
                    points_op: PointsList(points),
                    condition: Filter::default(),
                    update_mode: Some(update_mode),
                },
            )),
        )]
    }

    /// A batch of stores against the appendable segment: a new point (with a
    /// payload) and a rewrite of an existing one, appended by the writer and read
    /// back through an ordinary follower.
    #[test]
    fn store_batch_appends_points_end_to_end() {
        let dir = leader_with_ten_points("edge-update-store");
        recreate_payload_storages_append_only(dir.path());

        let new_point = PointStructPersisted {
            payload: Some(payload_json! { "kind": "fresh" }),
            ..point(11)
        };
        // The rewrite must win over the old copy, so give it a vector the fixture
        // would never produce.
        let rewritten = PointStructPersisted {
            vector: point(50).vector,
            ..point(5)
        };

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, outcome) = writer
            .apply_batch(store_batch(100, vec![new_point, rewritten]))
            .unwrap();

        assert_eq!(outcome.stored, 2);
        assert_eq!(outcome.deleted, 0);
        assert_eq!(outcome.skipped, 0);
        assert_eq!(outcome.missing, 0);

        // The records tell a fresh insert from an overwrite: the new point
        // vacated nothing, the rewritten one superseded its old write-target
        // slot in place (no tombstone needed there).
        let [fresh, overwrite] = &outcome.points[..] else {
            panic!("expected one record per touched point");
        };
        assert_eq!(fresh.id, ExtendedPointId::NumId(11));
        assert_eq!(fresh.kind, PointApplyKind::Stored);
        assert!(fresh.tombstoned.is_empty());
        assert_eq!(fresh.superseded, None);
        assert_eq!(overwrite.id, ExtendedPointId::NumId(5));
        assert_eq!(overwrite.kind, PointApplyKind::Stored);
        assert!(overwrite.tombstoned.is_empty());
        assert!(overwrite.superseded.is_some());

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 11);
        assert_eq!(
            scrolled_ids(&follower),
            (1..=11).map(ExtendedPointId::NumId).collect::<Vec<_>>(),
        );

        // The untouched points read back unchanged...
        assert_follower_vectors(&follower, &[1, 2, 3, 4, 6, 7, 8, 9, 10]);

        // ...the rewritten one serves the batch's vector, not the old copy's, and
        // the new one carries its payload.
        let results = follower
            .retrieve(
                RetrieveRequestBuilder::new(vec![
                    ExtendedPointId::NumId(5),
                    ExtendedPointId::NumId(11),
                ])
                .with_payload(WithPayloadInterface::Bool(true))
                .with_vector(WithVector::Bool(true))
                .build(),
            )
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0].vector,
            Some(point(50).vector.try_into().unwrap())
        );
        assert_eq!(results[1].payload, Some(payload_json! { "kind": "fresh" }),);
    }

    /// A point moved out of an immutable segment loses its old copy while
    /// the write target is below the deferred-points threshold, and keeps it
    /// once the target is past it: the new copy is deferred, so a reader
    /// hiding deferred points still serves the old one.
    #[test]
    fn store_past_deferred_threshold_keeps_the_old_copy() {
        use crate::{LoadProfile, LocalSegmentEnumerator};

        let dir = vacuumed_leader("edge-update-store-deferred");
        recreate_payload_storages_append_only(dir.path());

        // 1 KB of 1-dim f32 vectors: slots from 256 on are deferred.
        let threshold_kb = 1;
        let writer = UpdateOnlyEdgeShard::open(
            MmapFs,
            dir.path(),
            LocalSegmentEnumerator::new(dir.path()),
            Some(threshold_kb),
        )
        .unwrap();

        let moved = PointStructPersisted {
            vector: point(7).vector,
            ..point(501)
        };
        let (writer, outcome) = writer.apply_batch(store_batch(2000, vec![moved])).unwrap();
        let record = &outcome.points[0];
        assert_eq!(record.tombstoned.len(), 1, "below the cutoff, moves retire");
        assert!(!record.deferred);
        assert!(record.shadowed.is_empty());

        let filler = (2001..=2256).map(point).collect();
        let (writer, _) = writer.apply_batch(store_batch(2001, filler)).unwrap();

        let rewritten = PointStructPersisted {
            vector: point(7).vector,
            ..point(500)
        };
        let (_writer, outcome) = writer
            .apply_batch(store_batch(2002, vec![rewritten]))
            .unwrap();
        let record = &outcome.points[0];
        assert_eq!(record.kind, PointApplyKind::Stored);
        assert!(record.deferred);
        assert!(record.tombstoned.is_empty());
        assert_eq!(record.superseded, None);
        assert_eq!(
            record.shadowed.len(),
            1,
            "past the cutoff, the old copy stays"
        );

        let retrieve_500 = |follower: &ReadOnlyEdgeShard<MmapFile>| {
            let results = follower
                .retrieve(
                    RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(500)])
                        .with_vector(WithVector::Bool(true))
                        .build(),
                )
                .unwrap();
            assert_eq!(results.len(), 1);
            results[0].vector.clone()
        };

        // Showing every point, the newest copy wins.
        let follower = open_follower(dir.path());
        assert_eq!(
            retrieve_500(&follower),
            Some(point(7).vector.try_into().unwrap()),
        );

        // Hiding deferred points, the kept copy still serves.
        let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
            MmapFs,
            dir.path(),
            LocalSegmentEnumerator::new(dir.path()),
            ReadOnlyOpenOptions {
                config: None,
                load_profile: Some(
                    LoadProfile::for_retrieve()
                        .with_deferred_points_threshold_kb(Some(threshold_kb)),
                ),
                pools: Default::default(),
                waterline: None,
            },
            &EdgeScope::new(),
        )
        .unwrap();
        assert_eq!(
            retrieve_500(&follower),
            Some(point(500).vector.try_into().unwrap()),
        );
    }

    #[test]
    fn store_batch_reports_deferred_points_across_the_cutoff() {
        for threshold_kb in [Some(1), None] {
            let dir = leader_with_ten_points("edge-update-deferred-records");
            recreate_payload_storages_append_only(dir.path());
            let writer = UpdateOnlyEdgeShard::open(
                MmapFs,
                dir.path(),
                crate::LocalSegmentEnumerator::new(dir.path()),
                threshold_kb,
            )
            .unwrap();
            let target = writer.write_target().unwrap();

            let (writer, outcome) = writer
                .apply_batch(store_batch(100, vec![point(11)]))
                .unwrap();
            assert_eq!(writer.write_target(), Some(target));
            assert_eq!(outcome.points.len(), 1);
            assert!(!outcome.points[0].deferred);
            assert!(outcome.points[0].shadowed.is_empty());

            let (writer, outcome) = writer
                .apply_batch(store_batch(101, (12..=258).map(point).collect()))
                .unwrap();
            assert_eq!(writer.write_target(), Some(target));
            assert_eq!(outcome.points.len(), 247);
            for (record, id) in outcome.points.iter().zip(12..=258) {
                assert_eq!(record.id, ExtendedPointId::NumId(id));
                assert_eq!(record.kind, PointApplyKind::Stored);
                assert_eq!(record.deferred, threshold_kb.is_some() && id >= 257);
                assert!(record.shadowed.is_empty());
            }

            let set_payload = PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload: payload_json! { "kind": "rewritten" },
                points: Some(vec![ExtendedPointId::NumId(11)]),
                filter: None,
                key: None,
            }));
            let (writer, outcome) = writer.apply_batch([(102, set_payload)]).unwrap();
            assert_eq!(writer.write_target(), Some(target));
            let [record] = &outcome.points[..] else {
                panic!("expected one payload rewrite");
            };
            assert_eq!(record.id, ExtendedPointId::NumId(11));
            assert_eq!(record.kind, PointApplyKind::Stored);
            assert_eq!(record.deferred, threshold_kb.is_some());
            assert!(record.shadowed.is_empty());
            assert_eq!(record.superseded, Some((target, 10)));

            let operations = store_batch(101, vec![point(258)])
                .into_iter()
                .chain(conditional_batch(
                    103,
                    vec![point(12)],
                    UpdateMode::InsertOnly,
                ))
                .chain(conditional_batch(
                    104,
                    vec![point(999)],
                    UpdateMode::UpdateOnly,
                ))
                .chain([(
                    105,
                    PointOperation(DeletePoints {
                        ids: vec![ExtendedPointId::NumId(13)],
                    }),
                )]);
            let (writer, outcome) = writer.apply_batch(operations).unwrap();
            assert_eq!(writer.write_target(), Some(target));
            assert_eq!(
                outcome
                    .points
                    .iter()
                    .map(|record| record.kind)
                    .collect::<Vec<_>>(),
                [
                    PointApplyKind::Skipped,
                    PointApplyKind::Rejected,
                    PointApplyKind::Missing,
                    PointApplyKind::Deleted,
                ],
            );
            assert!(outcome.points.iter().all(|record| !record.deferred));
        }
    }

    /// A refused check writes nothing and hands the writer back, which then
    /// applies the same batch, resolving it once, when the check passes.
    #[test]
    fn checked_apply_refusal_writes_nothing() {
        let dir = leader_with_ten_points("edge-update-checked");
        recreate_payload_storages_append_only(dir.path());
        let merged = payload_json! { "kind": "merged" };
        let batch = || {
            [(
                100,
                PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                    payload: merged.clone(),
                    points: Some(vec![ExtendedPointId::NumId(5)]),
                    filter: None,
                    key: None,
                })),
            )]
        };
        let retrieve_payload = || {
            open_follower(dir.path())
                .retrieve(
                    RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(5)])
                        .with_payload(WithPayloadInterface::Bool(true))
                        .build(),
                )
                .unwrap()
                .remove(0)
                .payload
        };

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (writer, refused) = writer
            .apply_batch_checked(batch(), None, |point| match &point.action {
                PointAction::Store(stored) => Err(stored.payload.clone()),
                PointAction::Delete
                | PointAction::Skip
                | PointAction::Rejected
                | PointAction::Missing => panic!("expected the merge to be stored"),
            })
            .unwrap();
        match refused.unwrap_err() {
            CheckedApplyError::Refused(payload) => {
                assert_eq!(payload, merged, "the check sees the merged payload");
            }
            CheckedApplyError::NotWritten(error) => panic!("expected a refusal, got {error}"),
        }
        assert_ne!(retrieve_payload(), Some(merged.clone()));

        let mut checked = 0;
        let (_writer, outcome) = writer
            .apply_batch_checked(batch(), None, |_| {
                checked += 1;
                Ok::<_, ()>(())
            })
            .unwrap();
        assert_eq!(checked, 1);
        let outcome = outcome.unwrap();
        assert_eq!(outcome.stored, 1);
        assert_eq!(outcome.points[0].kind, PointApplyKind::Stored);
        assert_eq!(retrieve_payload(), Some(merged));
    }

    /// An error before the first write hands back a usable writer.
    #[test]
    fn checked_apply_error_before_writing_keeps_the_writer() {
        let dir = leader_with_ten_points("edge-update-checked-unwritten");
        recreate_payload_storages_append_only(dir.path());
        let update_missing = shard::operations::CollectionUpdateOperations::VectorOperation(
            crate::VectorOperations::UpdateVectors(crate::UpdateVectorsOp {
                points: vec![shard::operations::vector_ops::PointVectorsPersisted {
                    id: ExtendedPointId::NumId(42),
                    vector: point(42).vector,
                }],
                update_filter: None,
            }),
        );

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let mut checked = 0;
        let (writer, unwritten) = writer
            .apply_batch_checked([(100, update_missing)], None, |_| {
                checked += 1;
                Ok::<_, ()>(())
            })
            .unwrap();
        match unwritten.unwrap_err() {
            CheckedApplyError::NotWritten(
                segment::common::operation_error::OperationError::PointIdError { missed_point_id },
            ) => {
                assert_eq!(missed_point_id, ExtendedPointId::NumId(42));
            }
            CheckedApplyError::NotWritten(error) => panic!("expected a missing point, got {error}"),
            CheckedApplyError::Refused(()) => panic!("the check never runs on a failed resolve"),
        }
        assert_eq!(checked, 0);

        let (_writer, outcome) = writer
            .apply_batch_checked(store_batch(101, vec![point(42)]), None, |_| Ok::<_, ()>(()))
            .unwrap();
        assert_eq!(outcome.unwrap().stored, 1);
        assert!(scrolled_ids(&open_follower(dir.path())).contains(&ExtendedPointId::NumId(42)));
    }

    /// A retried store batch is a no-op — through the same writer and through
    /// a fresh one over the same directory alike: every point already carries
    /// the batch's version, which only a published versions array can tell
    /// it. The same-writer replay is what the post-batch lookup reload buys:
    /// without it, the resolve would not see the version the first batch
    /// published and would store the point again.
    #[test]
    fn replayed_store_batch_is_a_no_op() {
        let dir = leader_with_ten_points("edge-update-store-replay");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let batch = || store_batch(100, vec![point(11)]);
        let (writer, outcome) = writer.apply_batch(batch()).unwrap();
        assert_eq!(outcome.stored, 1);

        let (_writer, replayed) = writer.apply_batch(batch()).unwrap();
        assert_eq!(replayed.stored, 0);
        assert_eq!(replayed.skipped, 1);

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, replayed) = writer.apply_batch(batch()).unwrap();
        assert_eq!(replayed.stored, 0);
        assert_eq!(replayed.skipped, 1);

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 11);
    }

    /// A second batch through a fresh writer resumes every component where the
    /// first ended: the mappings log, the vector chunks and the payload pages all
    /// carry on rather than starting over — and a store and a delete land in one
    /// batch through one writer.
    #[test]
    fn second_batch_resumes_where_the_first_ended() {
        let dir = leader_with_ten_points("edge-update-store-resume");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, outcome) = writer
            .apply_batch(store_batch(100, vec![point(11)]))
            .unwrap();
        assert_eq!(outcome.stored, 1);

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, second) = writer
            .apply_batch([
                (
                    101,
                    PointOperation(UpsertPoints(PointsList(vec![point(12)]))),
                ),
                (
                    102,
                    PointOperation(DeletePoints {
                        ids: vec![ExtendedPointId::NumId(2)],
                    }),
                ),
            ])
            .unwrap();
        assert_eq!(second.stored, 1);
        assert_eq!(second.deleted, 1);

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 11);
        assert_eq!(
            scrolled_ids(&follower),
            [1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
                .map(ExtendedPointId::NumId)
                .to_vec(),
        );
        assert_follower_vectors(&follower, &[11, 12]);
    }

    /// Sequential batches through one writer: the second batch stores and
    /// deletes through the same held writers the first one used, resolving
    /// against the lookups reloaded after it — no re-open in between.
    #[test]
    fn sequential_batches_through_one_writer() {
        let dir = leader_with_ten_points("edge-update-store-sequential");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (writer, outcome) = writer
            .apply_batch(store_batch(100, vec![point(11)]))
            .unwrap();
        assert_eq!(outcome.stored, 1);

        let (_writer, second) = writer
            .apply_batch([
                (
                    101,
                    PointOperation(UpsertPoints(PointsList(vec![point(12)]))),
                ),
                (
                    102,
                    PointOperation(DeletePoints {
                        ids: vec![ExtendedPointId::NumId(2)],
                    }),
                ),
            ])
            .unwrap();
        assert_eq!(second.stored, 1);
        assert_eq!(second.deleted, 1);

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 11);
        assert_eq!(
            scrolled_ids(&follower),
            [1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
                .map(ExtendedPointId::NumId)
                .to_vec(),
        );
        assert_follower_vectors(&follower, &[11, 12]);
    }

    /// Every quantized row stored in the shard's appendable segments, in slot
    /// order. The vectors are one-dimensional and Binary-quantized into `u128`
    /// words, so each row is 16 bytes and a positive vector sets its first bit.
    fn quantized_rows(shard_dir: &Path) -> Vec<[u8; 16]> {
        let mut rows = Vec::new();
        for segment in fs_err::read_dir(shard_dir.join(SEGMENTS_PATH)).unwrap() {
            let segment_path = segment.unwrap().path();
            let data_dir =
                get_vector_storage_path(&segment_path, VECTOR_NAME).join("quantized_data");
            if !data_dir.is_dir() {
                continue;
            }
            let status = fs_err::read(data_dir.join("status.dat")).unwrap();
            let len = usize::from_le_bytes(status[..size_of::<usize>()].try_into().unwrap());
            let data = fs_err::read(data_dir.join("chunk_0.mmap")).unwrap();
            let (stored, _) = data.as_chunks::<16>();
            rows.extend_from_slice(&stored[..len]);
        }
        rows
    }

    /// Sequential batches through one writer keep the quantized rows of the
    /// earlier ones: each batch must see the chunk files the previous one
    /// wrote, not the listing taken when the quantized writer was opened.
    #[test]
    #[expect(
        deprecated,
        reason = "always_ram is deprecated but still constructible"
    )]
    fn sequential_batches_keep_quantized_rows() {
        let dir = tempfile::Builder::new()
            .prefix("edge-update-quantized-sequential")
            .tempdir()
            .unwrap();
        fs_err::write(segment_manifest_path(dir.path()), "{}").unwrap();

        let writer = UpdateOnlyEdgeShard::open(
            MmapFs,
            dir.path(),
            ManifestSegmentEnumerator::new(MmapFs, dir.path()),
            None,
        )
        .unwrap();
        let config = EdgeConfig {
            quantization_config: Some(QuantizationConfig::Binary(BinaryQuantization {
                binary: BinaryQuantizationConfig {
                    always_ram: None,
                    memory: None,
                    encoding: None,
                    query_encoding: None,
                },
            })),
            ..test_config()
        }
        .plain_segment_config();
        let (mut writer, _) = writer
            .create_appendable(
                &config,
                &HashMap::new(),
                &dir.path().join(TEMP_SEGMENTS_PATH),
            )
            .unwrap();

        for (op_num, ids) in [(1, 1..=3), (2, 4..=6), (3, 7..=9)] {
            let (next, outcome) = writer
                .apply_batch(store_batch(op_num, ids.map(point).collect()))
                .unwrap();
            assert_eq!(outcome.stored, 3);
            writer = next;
        }

        let rows = quantized_rows(dir.path());
        assert_eq!(rows.len(), 9, "one quantized row per stored point");
        for (slot, row) in rows.iter().enumerate() {
            assert!(
                row.iter().any(|&byte| byte != 0),
                "quantized row {slot} was zeroed",
            );
        }

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 9);
    }

    #[test]
    #[expect(
        deprecated,
        reason = "always_ram is deprecated but still constructible"
    )]
    fn appended_multivectors_are_found_through_quantization() {
        let turbo = QuantizationConfig::Turbo(TurboQuantization {
            turbo: TurboQuantQuantizationConfig {
                always_ram: None,
                memory: None,
                bits: Some(TurboQuantBitSize::Bits8),
            },
        });
        let binary = QuantizationConfig::Binary(BinaryQuantization {
            binary: BinaryQuantizationConfig {
                always_ram: None,
                memory: None,
                encoding: None,
                query_encoding: None,
            },
        });

        for quantization in [turbo, binary] {
            let dir = tempfile::Builder::new()
                .prefix("edge-update-quantized-multivector")
                .tempdir()
                .unwrap();
            fs_err::write(segment_manifest_path(dir.path()), "{}").unwrap();

            let writer = UpdateOnlyEdgeShard::open(
                MmapFs,
                dir.path(),
                ManifestSegmentEnumerator::new(MmapFs, dir.path()),
                None,
            )
            .unwrap();
            let mut config = EdgeConfig {
                quantization_config: Some(quantization.clone()),
                ..test_config()
            };
            let params = config.vectors.get_mut(VECTOR_NAME).unwrap();
            params.size = 2;
            params.datatype = Some(VectorStorageDatatype::Float16);
            params.multivector_config = Some(MultiVectorConfig {
                comparator: MultiVectorComparator::MaxSim,
            });
            let (writer, _) = writer
                .create_appendable(
                    &config.plain_segment_config(),
                    &HashMap::new(),
                    &dir.path().join(TEMP_SEGMENTS_PATH),
                )
                .unwrap();

            let points = (1..=5).map(|id| multivector_point(id, id as f32)).collect();
            let (writer, outcome) = writer.apply_batch(store_batch(1, points)).unwrap();
            assert_eq!(outcome.stored, 5);
            assert_multivectors_found(dir.path(), &quantization);

            // Re-stores the points from their raw bytes.
            let set_payload = PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload: payload_json! { "kind": "moved" },
                points: Some((1..=5).map(ExtendedPointId::NumId).collect()),
                filter: None,
                key: None,
            }));
            let (_writer, outcome) = writer.apply_batch([(2, set_payload)]).unwrap();
            assert_eq!(outcome.stored, 5);
            assert_multivectors_found(dir.path(), &quantization);
        }
    }

    fn assert_multivectors_found(shard_dir: &Path, quantization: &QuantizationConfig) {
        let query = MultiDenseVectorInternal::new_unchecked(vec![vec![3.0, 1.0], vec![1.0, 3.0]]);
        assert_all_found(shard_dir, VectorInternal::from(query), quantization);
    }

    /// Points 1..=5 are found both exactly and through quantization.
    fn assert_all_found(shard_dir: &Path, query: VectorInternal, context: &impl std::fmt::Debug) {
        let follower = open_follower(shard_dir);
        let found = |params: SearchParams| {
            let request = QueryRequestBuilder::new(10)
                .query(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
                    query.clone(),
                    VECTOR_NAME.to_string(),
                ))))
                .params(params)
                .build();
            let mut ids: Vec<_> = follower
                .query(request)
                .unwrap()
                .into_iter()
                .map(|point| point.id)
                .collect();
            ids.sort_unstable();
            ids
        };

        let all: Vec<_> = (1..=5).map(ExtendedPointId::NumId).collect();
        let exact = SearchParams {
            exact: true,
            ..Default::default()
        };
        assert_eq!(found(exact), all, "{context:?}");
        assert_eq!(found(SearchParams::default()), all, "{context:?}");
    }

    #[test]
    #[expect(
        deprecated,
        reason = "always_ram is deprecated but still constructible"
    )]
    fn appended_turbo_datatype_vectors_are_found_through_quantization() {
        const DIM: usize = 8;
        let turbo = |bits| {
            QuantizationConfig::Turbo(TurboQuantization {
                turbo: TurboQuantQuantizationConfig {
                    always_ram: None,
                    memory: None,
                    bits: Some(bits),
                },
            })
        };
        let binary = QuantizationConfig::Binary(BinaryQuantization {
            binary: BinaryQuantizationConfig {
                always_ram: None,
                memory: None,
                encoding: None,
                query_encoding: None,
            },
        });
        let quantizations = [
            turbo(TurboQuantBitSize::Bits1),
            turbo(TurboQuantBitSize::Bits1_5),
            binary,
        ];
        let datatypes = [
            VectorStorageDatatype::Turbo4,
            VectorStorageDatatype::Turbo8,
            VectorStorageDatatype::Turbo16,
        ];

        for is_multi in [false, true] {
            for datatype in datatypes {
                for quantization in &quantizations {
                    let context = (is_multi, datatype, quantization);
                    let dir = tempfile::Builder::new()
                        .prefix("edge-update-quantized-turbo-datatype")
                        .tempdir()
                        .unwrap();
                    fs_err::write(segment_manifest_path(dir.path()), "{}").unwrap();

                    let writer = UpdateOnlyEdgeShard::open(
                        MmapFs,
                        dir.path(),
                        ManifestSegmentEnumerator::new(MmapFs, dir.path()),
                        None,
                    )
                    .unwrap();
                    let mut config = EdgeConfig {
                        quantization_config: Some(quantization.clone()),
                        ..test_config()
                    };
                    let params = config.vectors.get_mut(VECTOR_NAME).unwrap();
                    params.size = DIM;
                    params.datatype = Some(datatype);
                    params.multivector_config = is_multi.then_some(MultiVectorConfig {
                        comparator: MultiVectorComparator::MaxSim,
                    });
                    let (writer, _) = writer
                        .create_appendable(
                            &config.plain_segment_config(),
                            &HashMap::new(),
                            &dir.path().join(TEMP_SEGMENTS_PATH),
                        )
                        .unwrap();

                    let row = |id: u64| -> Vec<f32> {
                        (0..DIM)
                            .map(|i| ((id as usize + i) % 3) as f32 + 0.5)
                            .collect()
                    };
                    let vector = |id: u64| {
                        if is_multi {
                            VectorInternal::from(MultiDenseVectorInternal::new_unchecked(vec![
                                row(id),
                                row(id + 1),
                            ]))
                        } else {
                            VectorInternal::from(row(id))
                        }
                    };
                    let points: Vec<_> = (1..=5)
                        .map(|id| PointStructPersisted {
                            id: ExtendedPointId::NumId(id),
                            vector: VectorStructPersisted::from(VectorStructInternal::Named(
                                HashMap::from([(VECTOR_NAME.to_string(), vector(id))]),
                            )),
                            payload: None,
                        })
                        .collect();
                    // The reference: a regular appendable segment fed the same operations.
                    let leader_dir = tempfile::Builder::new()
                        .prefix("edge-leader-quantized-turbo-datatype")
                        .tempdir()
                        .unwrap();
                    let leader = EdgeShard::new(leader_dir.path(), config).unwrap();

                    let (writer, outcome) =
                        writer.apply_batch(store_batch(1, points.clone())).unwrap();
                    assert_eq!(outcome.stored, 5, "{context:?}");
                    leader
                        .update(PointOperation(UpsertPoints(PointsList(points))))
                        .unwrap();
                    leader.flush().unwrap();
                    assert_all_found(dir.path(), vector(0), &context);
                    assert_eq!(
                        quantized_scores(dir.path(), vector(0)),
                        quantized_scores(leader_dir.path(), vector(0)),
                        "{context:?}",
                    );

                    // Re-stores the points from their raw bytes.
                    let set_payload = PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                        payload: payload_json! { "kind": "moved" },
                        points: Some((1..=5).map(ExtendedPointId::NumId).collect()),
                        filter: None,
                        key: None,
                    }));
                    let (_writer, outcome) =
                        writer.apply_batch([(2, set_payload.clone())]).unwrap();
                    assert_eq!(outcome.stored, 5, "{context:?}");
                    leader.update(set_payload).unwrap();
                    leader.flush().unwrap();
                    assert_all_found(dir.path(), vector(0), &context);
                    assert_eq!(
                        quantized_scores(dir.path(), vector(0)),
                        quantized_scores(leader_dir.path(), vector(0)),
                        "{context:?}",
                    );
                }
            }
        }
    }

    /// Scores straight from the quantized vectors, with no rescoring, by point id.
    fn quantized_scores(shard_dir: &Path, query: VectorInternal) -> Vec<(ExtendedPointId, f32)> {
        let request = QueryRequestBuilder::new(10)
            .query(ScoringQuery::Vector(QueryEnum::Nearest(NamedQuery::new(
                query,
                VECTOR_NAME.to_string(),
            ))))
            .params(SearchParams {
                quantization: Some(QuantizationSearchParams {
                    ignore: false,
                    rescore: Some(false),
                    oversampling: None,
                }),
                ..Default::default()
            })
            .build();
        let mut scores: Vec<_> = open_follower(shard_dir)
            .query(request)
            .unwrap()
            .into_iter()
            .map(|point| (point.id, point.score))
            .collect();
        scores.sort_unstable_by_key(|(id, _)| *id);
        scores
    }

    fn multivector_point(id: u64, value: f32) -> PointStructPersisted {
        PointStructPersisted {
            id: ExtendedPointId::NumId(id),
            vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([(
                VECTOR_NAME.to_string(),
                VectorInternal::from(MultiDenseVectorInternal::new_unchecked(vec![
                    vec![value, 1.0],
                    vec![1.0, value],
                ])),
            )]))),
            payload: None,
        }
    }

    /// An `insert_only` batch over a mix of taken and free ids: the free ones
    /// are created, the taken ones keep the leader's point untouched — no
    /// rewrite, no tombstone, no version bump — and the run reports which was
    /// which.
    #[test]
    fn insert_only_batch_creates_only_the_free_ids() {
        let dir = leader_with_ten_points("edge-update-insert-only");
        recreate_payload_storages_append_only(dir.path());

        // Point 5 is taken; giving the rejected upsert a vector the fixture
        // would never produce makes an accidental overwrite visible.
        let taken = PointStructPersisted {
            vector: point(50).vector,
            payload: Some(payload_json! { "kind": "rejected" }),
            ..point(5)
        };
        let free = PointStructPersisted {
            payload: Some(payload_json! { "kind": "fresh" }),
            ..point(11)
        };

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (writer, outcome) = writer
            .apply_batch(conditional_batch(
                100,
                vec![taken.clone(), free],
                UpdateMode::InsertOnly,
            ))
            .unwrap();

        assert_eq!(outcome.stored, 1);
        assert_eq!(outcome.rejected, 1);
        assert_eq!(outcome.deleted, 0);
        assert_eq!(outcome.skipped, 0);
        assert_eq!(outcome.missing, 0);

        let [rejected, created] = &outcome.points[..] else {
            panic!("expected one record per touched point");
        };
        assert_eq!(rejected.id, ExtendedPointId::NumId(5));
        assert_eq!(rejected.kind, PointApplyKind::Rejected);
        // A rejected point keeps every slot it had: nothing was written that
        // could supersede them.
        assert!(rejected.tombstoned.is_empty());
        assert_eq!(rejected.superseded, None);
        assert_eq!(created.id, ExtendedPointId::NumId(11));
        assert_eq!(created.kind, PointApplyKind::Stored);

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 11);
        // Point 5 still reads as the leader wrote it, payload included.
        assert_follower_vectors(&follower, &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let results = follower
            .retrieve(
                RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(5)])
                    .with_payload(WithPayloadInterface::Bool(true))
                    .build(),
            )
            .unwrap();
        assert_eq!(results[0].payload, Some(Payload::default()));

        // The id it just created is now taken, so replaying the same batch
        // through the same writer rejects both.
        let (_writer, replayed) = writer
            .apply_batch(conditional_batch(
                101,
                vec![taken, point(11)],
                UpdateMode::InsertOnly,
            ))
            .unwrap();
        assert_eq!(replayed.stored, 0);
        assert_eq!(replayed.rejected, 2);
    }

    /// An `update_only` batch is the mirror image: ids no segment holds are
    /// reported missing rather than created.
    #[test]
    fn update_only_batch_does_not_create_missing_ids() {
        let dir = leader_with_ten_points("edge-update-update-only");
        recreate_payload_storages_append_only(dir.path());

        let existing = PointStructPersisted {
            payload: Some(payload_json! { "kind": "updated" }),
            ..point(5)
        };

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, outcome) = writer
            .apply_batch(conditional_batch(
                100,
                vec![existing, point(11)],
                UpdateMode::UpdateOnly,
            ))
            .unwrap();

        assert_eq!(outcome.stored, 1);
        assert_eq!(outcome.missing, 1);
        assert_eq!(outcome.rejected, 0);

        let follower = open_follower(dir.path());
        assert_eq!(exact_count(&follower), 10);
        assert_eq!(
            scrolled_ids(&follower),
            (1..=10).map(ExtendedPointId::NumId).collect::<Vec<_>>(),
        );
        let results = follower
            .retrieve(
                RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(5)])
                    .with_payload(WithPayloadInterface::Bool(true))
                    .build(),
            )
            .unwrap();
        assert_eq!(
            results[0].payload,
            Some(payload_json! { "kind": "updated" })
        );
    }

    /// The writer appends through its own path, which has to normalize cosine
    /// vectors just as the classic one does.
    #[test]
    fn appended_cosine_vectors_are_normalized() {
        // [3, 4] has length 5, so a normalizing store holds [0.6, 0.8].
        const RAW: [f32; 2] = [3.0, 4.0];
        const UNIT: [f32; 2] = [0.6, 0.8];

        let dir = cosine_leader("edge-update-cosine");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
        let (_writer, outcome) = writer
            .apply_batch(store_batch(100, vec![cosine_point(2, RAW)]))
            .unwrap();
        assert_eq!(outcome.stored, 1);

        let follower = open_follower(dir.path());
        // Point 1 went in through the classic path: that is the bar.
        assert_unit_vector(&follower, 1, UNIT);
        assert_unit_vector(&follower, 2, UNIT);
    }

    fn cosine_leader(prefix: &str) -> TempDir {
        let dir = tempfile::Builder::new().prefix(prefix).tempdir().unwrap();

        let mut config = test_config();
        let params = config.vectors.get_mut(VECTOR_NAME).unwrap();
        params.size = 2;
        params.distance = Distance::Cosine;

        let leader = EdgeShard::new(dir.path(), config).unwrap();
        leader
            .update(PointOperation(UpsertPoints(PointsList(vec![
                cosine_point(1, [3.0, 4.0]),
            ]))))
            .unwrap();
        leader.flush().unwrap();

        dir
    }

    fn cosine_point(id: u64, vector: [f32; 2]) -> PointStructPersisted {
        PointStructPersisted {
            id: ExtendedPointId::NumId(id),
            vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([(
                VECTOR_NAME.to_string(),
                VectorInternal::from(vector.to_vec()),
            )]))),
            payload: None,
        }
    }

    fn assert_unit_vector(follower: &ReadOnlyEdgeShard<MmapFile>, id: u64, expected: [f32; 2]) {
        let results = follower
            .retrieve(
                RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(id)])
                    .with_payload(WithPayloadInterface::Bool(false))
                    .with_vector(WithVector::Bool(true))
                    .build(),
            )
            .unwrap();
        let vector = results[0].vector.as_ref().expect("vector present");
        let VectorStructInternal::Named(vectors) = vector else {
            panic!("expected Named vectors, got {vector:?}");
        };
        let named = vectors.get(VECTOR_NAME).expect("vector name exists");
        let VectorInternal::Dense(stored) = named else {
            panic!("expected Dense vector, got {named:?}");
        };
        assert_eq!(stored.len(), expected.len(), "point {id}: {stored:?}");
        for (got, want) in stored.iter().zip(&expected) {
            assert!(
                (got - want).abs() < 1e-6,
                "point {id}: stored {stored:?}, expected the unit vector {expected:?}",
            );
        }
    }

    /// The deletes of a batch in an immutable segment, of a moved point's old copy and of a deleted
    /// point alike, land in the segment's delete log with the batch version, the highest operation
    /// number of the batch. Followers that apply deletes at once serve the batch as before.
    #[test]
    fn deletes_record_the_batch_version() {
        use segment::id_tracker::delete_versions::{
            DeleteLogEntry, DeleteLogReader, DeleteVersioning,
        };

        let dir = vacuumed_leader("edge-update-delete-versions");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path())
            .unwrap()
            .with_delete_versioning(DeleteVersioning::Versioned);
        let moved = PointStructPersisted {
            vector: point(7).vector,
            ..point(500)
        };
        let batch = [
            (200, PointOperation(UpsertPoints(PointsList(vec![moved])))),
            (
                203,
                PointOperation(DeletePoints {
                    ids: vec![ExtendedPointId::NumId(600)],
                }),
            ),
        ];
        let (_writer, outcome) = writer.apply_batch(batch).unwrap();
        assert_eq!((outcome.stored, outcome.deleted), (1, 1));
        let (source, moved_slot) = outcome.points[0].tombstoned[0];
        let (deleted_source, deleted_slot) = outcome.points[1].tombstoned[0];
        assert_eq!(
            source, deleted_source,
            "both lived in the immutable segment"
        );

        let segment_path = dir.path().join(SEGMENTS_PATH).join(source.to_string());
        let mut log = DeleteLogReader::<MmapFile>::new(&segment_path);
        let mut batch = log.read_new(&MmapFs).unwrap();
        batch.sort_by_key(|entry| entry.slot);
        let mut expected = vec![
            DeleteLogEntry {
                slot: moved_slot,
                version: 203,
            },
            DeleteLogEntry {
                slot: deleted_slot,
                version: 203,
            },
        ];
        expected.sort_by_key(|entry| entry.slot);
        assert_eq!(batch, expected);

        let follower = open_follower(dir.path());
        let ids = scrolled_ids(&follower);
        assert!(ids.contains(&ExtendedPointId::NumId(500)));
        assert!(!ids.contains(&ExtendedPointId::NumId(600)));
    }

    /// A writer that does not record versions starts no delete log.
    #[test]
    fn unversioned_deletes_start_no_log() {
        use segment::id_tracker::delete_versions::{DeleteVersioning, delete_log_path};

        let dir = vacuumed_leader("edge-update-delete-unversioned");
        recreate_payload_storages_append_only(dir.path());

        let writer = UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path())
            .unwrap()
            .with_delete_versioning(DeleteVersioning::Unversioned);
        let (_writer, outcome) = writer.apply_batch(delete_batch([600])).unwrap();
        let (segment, _) = outcome.points[0].tombstoned[0];
        let segment_path = dir.path().join(SEGMENTS_PATH).join(segment.to_string());
        assert!(!delete_log_path(&segment_path).exists());
    }
}

/// A claimed target opens non-writable; a created appendable takes the writes.
#[test]
fn optimizing_target_gets_a_created_appendable() {
    use std::collections::HashMap;

    use common::universal_io::MmapFs;
    use shard::files::segment_manifest_path;
    use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
    use shard::operations::point_ops::PointOperations::UpsertPoints;
    use shard::optimizers::config::TEMP_SEGMENTS_PATH;
    use shard::segment_manifest::{SegmentManifestState, SegmentsManifest};
    use uuid::Uuid;

    use crate::read_only::ManifestSegmentEnumerator;

    init_serverless_feature_flags();
    let dir = leader_with_ten_points("edge-update-roll");

    let manifest_path = segment_manifest_path(dir.path());
    let mut manifest: SegmentsManifest =
        serde_json::from_slice(&fs_err::read(&manifest_path).unwrap()).unwrap();
    let old: Uuid = *manifest.iter().next().unwrap().0;
    manifest.set(
        old,
        SegmentManifestState::Optimizing {
            holder: "idx".to_string(),
            lease_until: u64::MAX,
        },
    );
    fs_err::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

    let writer = UpdateOnlyEdgeShard::open(
        MmapFs,
        dir.path(),
        ManifestSegmentEnumerator::new(MmapFs, dir.path()),
        None,
    )
    .unwrap();
    assert_eq!(
        writer.write_target(),
        None,
        "a claimed target must not take appends",
    );

    let temp_path = dir.path().join(TEMP_SEGMENTS_PATH);
    let (writer, fresh) = writer
        .create_appendable_from(old, &HashMap::new(), &temp_path)
        .unwrap();
    assert_ne!(fresh, old);
    assert_eq!(writer.write_target(), Some(fresh));

    let batch = [(
        100,
        PointOperation(UpsertPoints(PointsList(vec![point(42)]))),
    )];
    let (_writer, outcome) = writer.apply_batch(batch).unwrap();
    assert_eq!(outcome.stored, 1);

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 11);
    assert!(scrolled_ids(&follower).contains(&ExtendedPointId::NumId(42)));
}

/// A segmentless shard (empty manifest) opens with no target; `create_appendable`
/// bootstraps the first one.
#[test]
fn empty_manifest_shard_bootstraps_an_appendable() {
    use std::collections::HashMap;

    use common::universal_io::MmapFs;
    use shard::files::segment_manifest_path;
    use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
    use shard::operations::point_ops::PointOperations::UpsertPoints;
    use shard::optimizers::config::TEMP_SEGMENTS_PATH;

    use crate::read_only::ManifestSegmentEnumerator;
    use crate::read_only::tests::{init_serverless_feature_flags, point, test_config};

    init_serverless_feature_flags();
    let dir = tempfile::Builder::new()
        .prefix("edge-update-bootstrap")
        .tempdir()
        .unwrap();
    fs_err::write(segment_manifest_path(dir.path()), "{}").unwrap();

    let writer = UpdateOnlyEdgeShard::open(
        MmapFs,
        dir.path(),
        ManifestSegmentEnumerator::new(MmapFs, dir.path()),
        None,
    )
    .unwrap();
    assert_eq!(writer.segments_count(), 0);
    assert_eq!(writer.write_target(), None);

    let config = test_config().plain_segment_config();
    let temp_path = dir.path().join(TEMP_SEGMENTS_PATH);
    let (writer, fresh) = writer
        .create_appendable(&config, &HashMap::new(), &temp_path)
        .unwrap();
    assert_eq!(writer.write_target(), Some(fresh));
    assert!(
        fs_err::read_dir(&temp_path).unwrap().next().is_none(),
        "scratch segment must not outlive the copy",
    );

    let batch = [(7, PointOperation(UpsertPoints(PointsList(vec![point(1)]))))];
    let (_writer, outcome) = writer.apply_batch(batch).unwrap();
    assert_eq!(outcome.stored, 1);

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 1);
}

mod copy_dir {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use common::universal_io::{MmapFs, UioResult, UniversalIoError, UniversalWriteFsAsync};

    use crate::update_only::lifecycle::{COPY_CONCURRENCY, copy_dir};

    /// Records every call and the peak number of saves in flight. Saves yield
    /// once before completing, so the wave is observable.
    #[derive(Default)]
    struct Log {
        dirs: Vec<PathBuf>,
        saves: Vec<(PathBuf, Vec<u8>)>,
        removed: Vec<PathBuf>,
        in_flight: usize,
        peak_in_flight: usize,
        attempts: usize,
        /// The n-th save attempt (1-based) fails instead of landing.
        fail_save_at: Option<usize>,
    }

    #[derive(Clone, Default)]
    struct RecordingFs(Arc<Mutex<Log>>);

    struct Save {
        fs: RecordingFs,
        target: Option<(PathBuf, Vec<u8>)>,
        attempt: usize,
    }

    impl Future for Save {
        type Output = UioResult<()>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.attempt == 0 {
                let mut log = self.fs.0.lock().unwrap();
                log.in_flight += 1;
                log.peak_in_flight = log.peak_in_flight.max(log.in_flight);
                log.attempts += 1;
                let attempt = log.attempts;
                drop(log);
                self.attempt = attempt;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let (path, bytes) = self.target.take().expect("polled after completion");
            let mut log = self.fs.0.lock().unwrap();
            log.in_flight -= 1;
            if log.fail_save_at == Some(self.attempt) {
                return Poll::Ready(Err(UniversalIoError::Io(std::io::Error::other(
                    "injected save failure",
                ))));
            }
            log.saves.push((path, bytes));
            Poll::Ready(Ok(()))
        }
    }

    impl UniversalWriteFsAsync for RecordingFs {
        fn create_dir_async(
            &self,
            path: PathBuf,
        ) -> impl Future<Output = UioResult<()>> + Send + '_ {
            self.0.lock().unwrap().dirs.push(path);
            std::future::ready(Ok(()))
        }

        fn atomic_save_async(
            &self,
            path: PathBuf,
            bytes: Vec<u8>,
        ) -> impl Future<Output = UioResult<()>> + Send + '_ {
            Save {
                fs: self.clone(),
                target: Some((path, bytes)),
                attempt: 0,
            }
        }

        fn remove_async(&self, path: PathBuf) -> impl Future<Output = UioResult<()>> + Send + '_ {
            self.0.lock().unwrap().removed.push(path);
            std::future::ready(Ok(()))
        }
    }

    fn segment_like_dir(files: usize) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs_err::create_dir_all(dir.path().join("vector_storage/dense")).unwrap();
        for i in 0..files {
            let rel = if i % 2 == 0 {
                format!("file_{i}.bin")
            } else {
                format!("vector_storage/dense/chunk_{i}.mmap")
            };
            fs_err::write(dir.path().join(rel), vec![i as u8; 16 + i]).unwrap();
        }
        dir
    }

    fn tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        walkdir::WalkDir::new(root)
            .into_iter()
            .map(|e| e.unwrap())
            .filter(|e| e.file_type().is_file())
            .map(|e| {
                let rel = e.path().strip_prefix(root).unwrap().to_path_buf();
                (rel, fs_err::read(e.path()).unwrap())
            })
            .collect()
    }

    #[test]
    fn saves_every_file_once_in_a_bounded_wave() {
        let local = segment_like_dir(12);
        let fs = RecordingFs::default();
        let remote = Path::new("shard/segments/uuid");

        futures::executor::block_on(copy_dir(&fs, local.path(), remote)).unwrap();

        let log = fs.0.lock().unwrap();
        let saved: BTreeMap<PathBuf, Vec<u8>> = log
            .saves
            .iter()
            .map(|(p, b)| (p.strip_prefix(remote).unwrap().to_path_buf(), b.clone()))
            .collect();
        assert_eq!(log.saves.len(), 12, "one save per file, no duplicates");
        assert_eq!(saved, tree(local.path()), "same tree, same bytes");
        assert_eq!(
            log.peak_in_flight, COPY_CONCURRENCY,
            "the wave fills the bound"
        );
        assert_eq!(
            log.dirs.first().map(PathBuf::as_path),
            Some(remote),
            "the root is created first"
        );
        assert!(
            log.dirs.contains(&remote.join("vector_storage/dense")),
            "nested directories are created: {:?}",
            log.dirs
        );
        assert!(log.removed.is_empty());
    }

    #[test]
    fn a_failed_save_removes_what_landed_and_stops_the_rest() {
        let local = segment_like_dir(COPY_CONCURRENCY * 5);
        let fs = RecordingFs::default();
        let failing_attempt = 5;
        fs.0.lock().unwrap().fail_save_at = Some(failing_attempt);
        let remote = Path::new("shard/segments/uuid");

        let err = futures::executor::block_on(copy_dir(&fs, local.path(), remote))
            .expect_err("the injected failure surfaces");

        assert!(err.to_string().contains("injected save failure"), "{err}");
        let log = fs.0.lock().unwrap();
        assert_eq!(log.in_flight, 0, "no save is left in flight");
        assert!(
            log.attempts <= failing_attempt + (COPY_CONCURRENCY - 1),
            "only the saves already in flight finish after the failure, got {} attempts",
            log.attempts
        );
        assert_eq!(
            log.saves.len(),
            log.attempts - 1,
            "every attempt but the failed one landed"
        );
        for (path, _) in &log.saves {
            assert!(
                log.removed.contains(path),
                "{path:?} landed and must be removed"
            );
        }
    }

    #[test]
    fn reproduces_the_tree_on_a_local_fs() {
        let local = segment_like_dir(5);
        let remote = tempfile::tempdir().unwrap();
        let target = remote.path().join("segments/uuid");

        futures::executor::block_on(copy_dir(&MmapFs, local.path(), &target)).unwrap();

        assert_eq!(tree(&target), tree(local.path()));
    }
}

#[cfg(unix)]
fn walkdir_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for entry in fs_err::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walkdir_files(&path));
        } else {
            out.push(path);
        }
    }
    out
}

#[cfg(unix)]
fn lock_files(paths: &[std::path::PathBuf], locked: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mode = if locked { 0o000 } else { 0o644 };
    for path in paths {
        fs_err::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

#[cfg(unix)]
fn segment_files(dir: &std::path::Path, segment: uuid::Uuid) -> Vec<std::path::PathBuf> {
    walkdir_files(
        &dir.join(shard::files::SEGMENTS_PATH)
            .join(segment.to_string()),
    )
}

/// Regression test: updating a point that already
/// sits in the write target claims a fresh slot there, and the store fails
/// after the id tracker recorded it. The writer that resumes the segment must
/// point the id back at its committed slot: the point keeps its last committed
/// state, and replaying the update applies it. Retiring the id instead lost
/// the point for good, and the replayed update found nothing to update.
#[cfg(unix)]
#[test]
fn an_update_whose_store_fails_keeps_the_point() {
    use shard::files::segment_manifest_path;

    use crate::{
        EdgeShardRead, ManifestSegmentEnumerator, Payload, PayloadOps, RetrieveRequestBuilder,
        SegmentsManifest, SetPayloadOp, WithPayloadInterface, WithVector,
    };

    init_serverless_feature_flags();
    let dir = leader_with_ten_points("edge-abandoned-update");
    let manifest: SegmentsManifest =
        serde_json::from_slice(&fs_err::read(segment_manifest_path(dir.path())).unwrap()).unwrap();
    let target = *manifest.iter().next().unwrap().0;
    let open = || {
        UpdateOnlyEdgeShard::open(
            MmapFs,
            dir.path(),
            ManifestSegmentEnumerator::new(MmapFs, dir.path()),
            None,
        )
        .unwrap()
    };
    let set_payload = |version: SeqNumberType| {
        let payload: Payload = serde_json::from_value(serde_json::json!({"v": 1})).unwrap();
        [(
            version,
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload,
                points: Some(vec![ExtendedPointId::NumId(3)]),
                filter: None,
                key: None,
            })),
        )]
    };

    // The writer resolves point 3 through what it opened, then cannot write the
    // payload storage: the new slot's mapping lands, its data does not.
    let writer = open();
    let payload_files: Vec<_> = segment_files(dir.path(), target)
        .into_iter()
        .filter(|path| path.to_string_lossy().contains("payload_storage"))
        .collect();
    assert!(!payload_files.is_empty());
    lock_files(&payload_files, true);
    let failed = writer.apply_batch(set_payload(100));
    lock_files(&payload_files, false);
    assert!(
        failed.is_err(),
        "the store must fail for this test to mean anything"
    );

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 10, "the point is still committed");

    let (_writer, outcome) = open().apply_batch(set_payload(100)).unwrap();
    assert_eq!(
        outcome.points[0].kind,
        PointApplyKind::Stored,
        "the replayed update finds the point: {outcome:?}",
    );

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 10);
    let records = follower
        .retrieve(
            RetrieveRequestBuilder::new(vec![ExtendedPointId::NumId(3)])
                .with_payload(WithPayloadInterface::Bool(true))
                .with_vector(WithVector::Bool(false))
                .build(),
        )
        .unwrap();
    assert_eq!(records.len(), 1);
    let payload = records[0].payload.as_ref().expect("payload requested");
    assert_eq!(serde_json::to_value(payload).unwrap()["v"], 1);
}

/// A relink after a failed store must keep a committed update searchable even when a follower's
/// previous reload staged that update but failed before publishing it.
#[cfg(unix)]
#[test]
fn recovery_after_a_failed_reload_keeps_the_committed_vector() {
    use std::sync::atomic::AtomicBool;

    use common::types::DeferredBehavior;
    use common::universal_io::MmapFile;
    use segment::data_types::query_context::QueryContext;
    use segment::data_types::vectors::{QueryVector, VectorInternal};
    use segment::entry::entry_point::ReadSegmentEntry as _;
    use segment::id_tracker::IdTrackerRead as _;
    use segment::segment::read_only::ReadOnlySegment;
    use segment::types::{Payload, WithPayload};
    use shard::files::segment_manifest_path;
    use shard::operations::payload_ops::{PayloadOps, SetPayloadOp};
    use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
    use shard::operations::point_ops::PointOperations;
    use shard::segment_manifest::SegmentsManifest;

    use crate::read_only::tests::VECTOR_NAME;

    init_serverless_feature_flags();
    let _scope = common::ambient::unmeasured_guard(common::reason::reason("Test code"));
    let dir = leader_with_ten_points("edge-relink-reload");
    let manifest: SegmentsManifest =
        serde_json::from_slice(&fs_err::read(segment_manifest_path(dir.path())).unwrap()).unwrap();
    let target = *manifest.iter().next().unwrap().0;
    let path = dir
        .path()
        .join(shard::files::SEGMENTS_PATH)
        .join(target.to_string());
    let mut reader = ReadOnlySegment::<MmapFile>::open(&MmapFs, &path, target, None, None).unwrap();
    let old_slot = reader
        .id_tracker
        .borrow()
        .internal_id_with_behavior(3.into(), DeferredBehavior::VisibleOnly)
        .unwrap();
    let open = || UpdateOnlyEdgeShard::<MmapFs>::open_mmap(dir.path()).unwrap();
    let set_payload = |version: SeqNumberType| {
        let payload: Payload = serde_json::from_value(serde_json::json!({"v": version})).unwrap();
        [(
            version,
            CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
                payload,
                points: Some(vec![ExtendedPointId::NumId(3)]),
                filter: None,
                key: None,
            })),
        )]
    };

    let (writer, _) = open().apply_batch(set_payload(100)).unwrap();
    drop(writer);
    // Run the tracker half as if a component then failed, retaining the delta without publishing.
    let delta = reader
        .id_tracker
        .borrow_mut()
        .live_reload(&MmapFs, None)
        .unwrap();
    assert_eq!(delta.inserted, vec![10]);
    assert_eq!(delta.deleted, vec![old_slot]);
    reader.pending_reload.borrow_mut().merge(delta);

    // A second update claims slot 11, then fails while storing its payload.
    let writer = open();
    let payload_files: Vec<_> = segment_files(dir.path(), target)
        .into_iter()
        .filter(|path| path.to_string_lossy().contains("payload_storage"))
        .collect();
    assert!(!payload_files.is_empty());
    lock_files(&payload_files, true);
    let failed = writer.apply_batch(set_payload(101));
    lock_files(&payload_files, false);
    assert!(
        failed.is_err(),
        "the store must fail after claiming its slot"
    );

    // Recovery relinks point 3 to slot 10. Committing point 11 at slot 12 also covers abandoned
    // slot 11, so the reload sees its insert as versioned before reading the relink.
    let (_writer, outcome) = open()
        .apply_batch([(
            102,
            PointOperation(PointOperations::UpsertPoints(PointsList(vec![point(11)]))),
        )])
        .unwrap();
    assert_eq!(outcome.stored, 1);
    let bound = futures::executor::block_on(reader.live_preload(&AtomicBool::new(false))).unwrap();
    reader.live_reload(bound).unwrap();

    let query = QueryVector::Nearest(VectorInternal::Dense(vec![1.0]));
    let context = QueryContext::new(0, common::ambient::current());
    let hits = reader
        .search_batch(
            VECTOR_NAME,
            &[&query],
            &WithPayload::default(),
            &false.into(),
            None,
            20,
            None,
            &context.get_segment_query_context(),
        )
        .unwrap();
    let mut ids: Vec<_> = hits[0].iter().map(|hit| hit.id).collect();
    ids.sort_unstable();
    assert_eq!(
        ids,
        (1..=11).map(ExtendedPointId::NumId).collect::<Vec<_>>()
    );
}
