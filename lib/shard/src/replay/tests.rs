use std::sync::atomic::AtomicBool;

use common::ambient;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use segment::data_types::vectors::VectorStructInternal;
use segment::payload_json;
use segment::segment_constructor::load_segment;
use segment::types::{Condition, FieldCondition, Match, Payload, ValueVariants};
use tempfile::{Builder, TempDir};
use uuid::Uuid;

use super::*;
use crate::fixtures::empty_segment;
use crate::locked_segment::LockedSegment;
use crate::operations::payload_ops::{PayloadOps, SetPayloadOp};
use crate::operations::point_ops::{
    PointInsertOperationsInternal, PointOperations, PointStructPersisted, PointSyncOperation,
};
use crate::update::{process_payload_operation, process_point_operation};

fn doc_filter(doc: u64) -> Filter {
    Filter::new_must(Condition::Field(FieldCondition::new_match(
        "doc".parse().unwrap(),
        Match::new_value(ValueVariants::Integer(doc as i64)),
    )))
}

fn upsert(ids: impl IntoIterator<Item = u64>, doc: u64) -> CollectionUpdateOperations {
    let points = ids
        .into_iter()
        .map(|id| PointStructPersisted {
            id: id.into(),
            vector: VectorStructInternal::from(vec![id as f32, 1.0, 0.0, 0.0]).into(),
            payload: Some(payload_json! {"doc": doc}),
        })
        .collect();
    CollectionUpdateOperations::PointOperation(PointOperations::UpsertPoints(
        PointInsertOperationsInternal::PointsList(points),
    ))
}

fn delete_doc(doc: u64) -> CollectionUpdateOperations {
    CollectionUpdateOperations::PointOperation(PointOperations::DeletePointsByFilter(doc_filter(
        doc,
    )))
}

fn move_doc(from: u64, to: u64) -> CollectionUpdateOperations {
    CollectionUpdateOperations::PayloadOperation(PayloadOps::SetPayload(SetPayloadOp {
        payload: payload_json! {"doc": to},
        points: None,
        filter: Some(doc_filter(from)),
        key: None,
    }))
}

fn apply(
    segments: &SegmentHolder,
    op_num: SeqNumberType,
    operation: CollectionUpdateOperations,
) -> OperationResult<usize> {
    match operation {
        CollectionUpdateOperations::PointOperation(operation) => {
            process_point_operation(segments, op_num, operation, None)
        }
        CollectionUpdateOperations::PayloadOperation(operation) => {
            process_payload_operation(segments, op_num, operation, None)
        }
        CollectionUpdateOperations::VectorOperation(_)
        | CollectionUpdateOperations::FieldIndexOperation(_)
        | CollectionUpdateOperations::VectorNameOperation(_) => {
            unreachable!("not used in these tests")
        }
    }
}

/// Two segments: writes go to the only appendable one, and move points there from the other.
struct Fixture {
    dir: TempDir,
    segments: SegmentHolder,
    immutable: SegmentId,
    appendable: SegmentId,
}

impl Fixture {
    /// The immutable segment holds `wal[..sealed]`.
    fn new(wal: &[CollectionUpdateOperations], sealed: usize) -> Self {
        let dir = Builder::new().prefix("wal_replay").tempdir().unwrap();

        let mut source = SegmentHolder::default();
        let source_id = source.add_new(empty_segment(dir.path()));
        apply_all(&source, 0, &wal[..sealed]);
        let immutable = source.remove(&[source_id]).pop().unwrap();
        let LockedSegment::Original(immutable) = immutable else {
            unreachable!("not a proxy");
        };
        immutable.write().appendable_flag = false;

        let mut segments = SegmentHolder::default();
        let immutable = segments.add_new_locked(LockedSegment::Original(immutable));
        let appendable = segments.add_new(empty_segment(dir.path()));
        Self {
            dir,
            segments,
            immutable,
            appendable,
        }
    }

    /// Persist one segment and not the other, as if a crash interrupted a flush.
    fn flush(&self, segment_id: SegmentId) {
        let segment = self.segments.get(segment_id).unwrap().get();
        if let Some(flusher) = segment.read().flusher(true, None) {
            flusher().unwrap();
        }
    }

    /// Lose everything that is not persisted.
    fn crash(self) -> Self {
        let Self {
            dir,
            segments,
            immutable,
            appendable,
        } = self;

        let [immutable, appendable] = [(immutable, false), (appendable, true)].map(|(id, flag)| {
            let path = segments.get(id).unwrap().get().read().data_path();
            (path, flag)
        });
        drop(segments);

        let mut segments = SegmentHolder::default();
        let [immutable, appendable] = [immutable, appendable].map(|(path, flag)| {
            let uuid = Uuid::parse_str(path.file_name().unwrap().to_str().unwrap()).unwrap();
            let mut segment =
                load_segment(&path, uuid, None, &AtomicBool::new(false), false).unwrap();
            segment.check_consistency_and_repair().unwrap();
            segment.appendable_flag = flag;
            segments.add_new(segment)
        });
        Self {
            dir,
            segments,
            immutable,
            appendable,
        }
    }

    fn replay(&self, wal: &[CollectionUpdateOperations]) {
        let mut replay = WalReplay::new(&self.segments);
        for (op_num, operation) in (1..).zip(wal) {
            let (operation, points) = replay
                .prepare(&self.segments, op_num, operation.clone())
                .unwrap();
            apply(&self.segments, op_num, operation).unwrap();
            replay.finish(&self.segments, points);
        }
    }

    /// All points with their version and payload.
    fn points(&self) -> Vec<(PointIdType, SeqNumberType, Payload)> {
        let mut points = Vec::new();
        for (_, segment) in self.segments.iter() {
            let segment = segment.get().read();
            let ids = segment.read_filtered(
                None,
                None,
                None,
                &AtomicBool::new(false),
                DeferredBehavior::WithDeferred,
            );
            for id in ids.unwrap() {
                let payload = segment.payload(id).unwrap();
                points.push((id, segment.point_version(id).unwrap(), payload));
            }
        }
        points.sort_by_key(|(id, version, _)| (*id, *version));
        points
    }
}

/// Apply operations as updates do, the first one of the WAL is number 1.
fn apply_all(segments: &SegmentHolder, first: usize, wal: &[CollectionUpdateOperations]) {
    for (op_num, operation) in (first as SeqNumberType + 1..).zip(wal) {
        apply(segments, op_num, operation.clone()).unwrap();
    }
}

/// The replay inserts points 1 and 2 again, into a segment that is newer than the delete. Skipping
/// that segment altogether would keep them.
#[test]
fn replay_does_not_bring_back_points_deleted_by_filter() {
    let _scope = ambient::test_guard();
    let wal = [upsert([1, 2], 7), delete_doc(7), upsert([3], 8)];
    let fixture = Fixture::new(&wal, 0);
    apply_all(&fixture.segments, 0, &wal);

    let expected = fixture.points();
    assert_eq!(expected.len(), 1);

    fixture.replay(&wal);
    assert_eq!(fixture.points(), expected);
}

/// Filters are not evaluated in segments that hold the operation, and are evaluated in others.
#[test]
fn filter_is_evaluated_only_where_the_operation_can_be_missing() {
    let _scope = ambient::test_guard();
    let wal: Vec<_> = (1..=9).map(|id| upsert([id], id)).collect();
    let fixture = Fixture::new(&wal, 5);
    apply_all(&fixture.segments, 5, &wal[5..]);

    let mut replay = WalReplay::new(&fixture.segments);
    let filter = doc_filter(1);
    let evaluated = |replay: &WalReplay, segment_id, op_num| {
        replay
            .segment_filter(segment_id, op_num, &filter)
            .map(Cow::into_owned)
    };

    assert_eq!(evaluated(&replay, fixture.immutable, 4), None);
    // The segment can be persisted in the middle of operation 5
    for op_num in [5, 6] {
        assert_eq!(
            evaluated(&replay, fixture.immutable, op_num),
            Some(filter.clone()),
        );
    }
    assert_eq!(evaluated(&replay, fixture.appendable, 8), None);

    replay.written_points.insert(3.into());
    assert_eq!(
        evaluated(&replay, fixture.appendable, 8),
        Some(filter.clone().with_point_ids([3.into()])),
    );

    // Listing many points costs more than evaluating the filter
    let many = 0..=MAX_POINTS_IN_FILTER as u64;
    replay.written_points.extend(many.map(PointIdType::from));
    assert_eq!(
        evaluated(&replay, fixture.appendable, 8),
        Some(filter.clone()),
    );
}

/// A sync deletes points that it doesn't list. They must not be tracked forever.
#[test]
fn points_deleted_by_sync_are_forgotten() {
    let _scope = ambient::test_guard();
    let sync = |id: u64| {
        CollectionUpdateOperations::PointOperation(PointOperations::SyncPoints(
            PointSyncOperation {
                from_id: Some(10.into()),
                to_id: Some(20.into()),
                points: vec![PointStructPersisted {
                    id: id.into(),
                    vector: VectorStructInternal::from(vec![1.0, 1.0, 0.0, 0.0]).into(),
                    payload: None,
                }],
            },
        ))
    };
    let wal = [upsert([1, 11, 12], 7), sync(13), sync(14)];
    let fixture = Fixture::new(&wal, 0);

    let mut replay = WalReplay::new(&fixture.segments);
    for (op_num, operation) in (1..).zip(&wal) {
        let (operation, points) = replay
            .prepare(&fixture.segments, op_num, operation.clone())
            .unwrap();
        apply(&fixture.segments, op_num, operation).unwrap();
        replay.finish(&fixture.segments, points);
    }

    // Point 1 is out of the range
    let expected: BTreeSet<PointIdType> = [1.into(), 14.into()].into_iter().collect();
    assert_eq!(replay.written_points, expected);

    // An inverted range holds no points
    let inverted = CollectionUpdateOperations::PointOperation(PointOperations::SyncPoints(
        PointSyncOperation {
            from_id: Some(20.into()),
            to_id: Some(10.into()),
            points: vec![],
        },
    ));
    assert!(replay.written_points_in_synced_range(&inverted).is_empty());
    assert_eq!(fixture.points().len(), 2);
}

/// Replaying a WAL after a crash between the flushes of two segments, which leaves them holding
/// different parts of it, gives the same points as applying it once.
#[test]
fn replay_after_crash_matches_applying_once() {
    let _scope = ambient::test_guard();
    for seed in 0..24 {
        let mut rng = StdRng::seed_from_u64(seed);
        let wal: Vec<_> = (0..30)
            .map(|_| {
                let doc = rng.random_range(0..4);
                match rng.random_range(0..4) {
                    0 | 1 => {
                        let first = rng.random_range(0..12);
                        upsert(first..first + 3, doc)
                    }
                    2 => delete_doc(doc),
                    _ => move_doc(doc, rng.random_range(0..4)),
                }
            })
            .collect();
        let sealed = rng.random_range(0..10);
        let flushed = rng.random_range(sealed..=wal.len());
        let flushed_appendable = rng.random_range(flushed..=wal.len());

        let once = Fixture::new(&wal, sealed);
        apply_all(&once.segments, sealed, &wal[sealed..]);
        let expected = once.points();

        // Points move to the appendable segment, so it is always flushed first
        let crashed = Fixture::new(&wal, sealed);
        apply_all(&crashed.segments, sealed, &wal[sealed..flushed]);
        crashed.flush(crashed.appendable);
        crashed.flush(crashed.immutable);
        apply_all(
            &crashed.segments,
            flushed,
            &wal[flushed..flushed_appendable],
        );
        crashed.flush(crashed.appendable);
        let crashed = crashed.crash();

        let case = format!("seed {seed}, {sealed}, {flushed}, {flushed_appendable}");
        crashed.replay(&wal);
        assert_eq!(crashed.points(), expected, "{case}");

        // Replaying everything again changes nothing
        crashed.replay(&wal);
        assert_eq!(crashed.points(), expected, "{case}, replayed twice");
    }
}
