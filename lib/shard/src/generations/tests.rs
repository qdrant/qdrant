use fs_err as fs;
use serde_json::json;

use super::*;

fn generation(id: u128, start: SeqNumberType) -> Generation {
    Generation {
        id: GenerationId(Uuid::from_u128(id)),
        start,
    }
}

fn list(generations: &[(u128, SeqNumberType)]) -> ShardGenerations {
    ShardGenerations {
        generations: generations
            .iter()
            .map(|&(id, start)| generation(id, start))
            .collect(),
    }
}

const A: u128 = 0xa;
const B: u128 = 0xb;
const C: u128 = 0xc;
const R: u128 = 0xf;
const W: u128 = 0xe;

#[test]
fn test_new_shard() {
    let generations = ShardGenerations::new_shard();
    assert_eq!(generations.generations().len(), 1);
    assert_eq!(generations.generations()[0].start, 0);

    // A new shard gets a new id
    assert_ne!(generations, ShardGenerations::new_shard());
}

#[test]
fn test_visible() {
    // The last generation has versions: keep it
    assert_eq!(
        list(&[(A, 0), (B, 100)]).visible(130),
        list(&[(A, 0), (B, 100)])
    );

    // The last generation is empty: drop it
    assert_eq!(list(&[(A, 0), (B, 100)]).visible(100), list(&[(A, 0)]));

    // Only the last generation is dropped
    assert_eq!(
        list(&[(A, 0), (B, 100), (C, 100)]).visible(100),
        list(&[(A, 0), (B, 100)])
    );

    // A new shard without updates has no visible generation
    assert_eq!(list(&[(A, 0)]).visible(0), list(&[]));
    assert_eq!(list(&[(A, 0)]).visible(1), list(&[(A, 0)]));

    assert_eq!(list(&[]).visible(10), list(&[]));
}

#[test]
fn test_recovered() {
    let recovered = ShardGenerations::recovered(Some(&list(&[(A, 0), (B, 100)])), 130);
    assert_eq!(
        &recovered.generations()[..2],
        list(&[(A, 0), (B, 100)]).generations()
    );
    assert_eq!(recovered.generations().len(), 3);
    assert_eq!(recovered.generations()[2].start, 130);

    // Each recovery gets a new id
    let again = ShardGenerations::recovered(Some(&list(&[(A, 0), (B, 100)])), 130);
    assert_ne!(recovered.last().unwrap().id, again.last().unwrap().id);
}

#[test]
fn test_recovered_drops_empty_source_generation() {
    // The source recovered at 100 and has no updates of its own yet. The recovered shard must not
    // write under the source's id.
    let recovered = ShardGenerations::recovered(Some(&list(&[(A, 0), (B, 100)])), 100);
    assert_eq!(recovered.generations().len(), 2);
    assert_eq!(recovered.generations()[0], generation(A, 0));
    assert_ne!(
        recovered.generations()[1].id,
        GenerationId(Uuid::from_u128(B))
    );
    assert_eq!(recovered.generations()[1].start, 100);
}

#[test]
fn test_recovered_without_source_list() {
    let recovered = ShardGenerations::recovered(None, 42);
    assert_eq!(recovered.generations().len(), 1);
    assert_eq!(recovered.generations()[0].start, 42);
}

#[test]
fn test_recovered_keeps_last_generations() {
    let source = ShardGenerations {
        generations: (0..MAX_GENERATIONS as u128)
            .map(|i| generation(i, i as SeqNumberType * 10))
            .collect(),
    };

    let version = MAX_GENERATIONS as SeqNumberType * 10;
    let recovered = ShardGenerations::recovered(Some(&source), version);

    assert_eq!(recovered.generations().len(), MAX_GENERATIONS);
    assert_eq!(
        &recovered.generations()[..MAX_GENERATIONS - 1],
        &source.generations()[1..]
    );
    assert_eq!(recovered.last().unwrap().start, version);
}

/// W2 is created from a full snapshot of W1 at version 100, and both then apply updates up to 130.
#[test]
fn test_sync_kind_example() {
    let w1 = list(&[(A, 0)]);
    let w2 = list(&[(A, 0), (W, 100)]);

    // A reader that synced from W1 up to 120
    let reader = list(&[(A, 0), (R, 120)]);

    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &w1, 130),
        SyncKind::Forward { fork_point: 120 },
    );
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &w2, 130),
        SyncKind::Rewind { fork_point: 100 },
    );

    // A reader that synced from W1 only up to 90 is still before the fork
    let reader = list(&[(A, 0), (R, 90)]);
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 90, &w2, 130),
        SyncKind::Forward { fork_point: 90 },
    );
}

#[test]
fn test_sync_kind_follows_the_same_writer() {
    let w2 = list(&[(A, 0), (W, 100)]);

    // A reader that synced from W2 up to 120
    let reader = list(&[(A, 0), (W, 100), (R, 120)]);
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &w2, 130),
        SyncKind::Forward { fork_point: 120 },
    );

    // and switches back to W1
    let w1 = list(&[(A, 0)]);
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &w1, 130),
        SyncKind::Rewind { fork_point: 100 },
    );
}

#[test]
fn test_sync_kind_reader_with_own_updates() {
    // The reader applied updates of its own after syncing up to 120
    let reader = list(&[(A, 0), (R, 120)]);
    let w1 = list(&[(A, 0)]);

    assert_eq!(
        ShardGenerations::sync_kind(&reader, 125, &w1, 130),
        SyncKind::Rewind { fork_point: 120 },
    );
}

#[test]
fn test_sync_kind_reader_ahead_of_source() {
    // The source lost updates the reader already has, for example after a restore
    let reader = list(&[(A, 0), (R, 120)]);
    let source = list(&[(A, 0)]);

    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &source, 110),
        SyncKind::Rewind { fork_point: 110 },
    );
}

#[test]
fn test_sync_kind_full() {
    let reader = list(&[(A, 0), (R, 120)]);
    let source = list(&[(B, 0)]);
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 120, &source, 130),
        SyncKind::Full,
    );

    // A new reader shares nothing
    assert_eq!(
        ShardGenerations::sync_kind(&list(&[(R, 0)]), 0, &source, 130),
        SyncKind::Full,
    );

    // The source's empty last generation doesn't count as shared history
    let source = list(&[(B, 0), (C, 130)]);
    let reader = list(&[(C, 130), (R, 130)]);
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 135, &source, 130),
        SyncKind::Full,
    );
}

#[test]
fn test_fork_point_with_dropped_generations() {
    // The reader's list lost its oldest generations, the shared one is still there
    let source = list(&[(A, 0), (B, 10), (C, 20)]);
    let reader = list(&[(B, 10), (C, 20), (R, 50)]);

    assert_eq!(
        ShardGenerations::fork_point(&reader, 50, &source, 60),
        Some(50)
    );
    assert_eq!(
        ShardGenerations::sync_kind(&reader, 50, &source, 60),
        SyncKind::Forward { fork_point: 50 },
    );
}

#[test]
fn test_fork_point_uses_latest_shared_generation() {
    let source = list(&[(A, 0), (B, 10), (W, 40)]);
    let reader = list(&[(A, 0), (B, 10), (C, 30)]);

    // B is the latest shared generation. It ends at 30 on the reader and at 40 on the source.
    assert_eq!(
        ShardGenerations::fork_point(&reader, 35, &source, 50),
        Some(30)
    );
}

#[test]
fn test_load_or_start() {
    let dir = tempfile::Builder::new().tempdir().unwrap();

    let started = ShardGenerations::load_or_start(dir.path(), 42).unwrap();
    assert_eq!(started.generations().len(), 1);
    assert_eq!(started.generations()[0].start, 42);
    assert!(generations_path(dir.path()).exists());

    // Loads the saved generations, ignoring the version
    let loaded = ShardGenerations::load_or_start(dir.path(), 100).unwrap();
    assert_eq!(loaded, started);

    let recovered = ShardGenerations::recovered(Some(&loaded), 100);
    recovered.save(dir.path()).unwrap();
    let loaded = ShardGenerations::load_or_start(dir.path(), 100).unwrap();
    assert_eq!(loaded, recovered);
}

#[test]
fn test_load_or_start_replaces_unreadable() {
    let dir = tempfile::Builder::new().tempdir().unwrap();

    for content in ["not json", "[]"] {
        fs::write(generations_path(dir.path()), content).unwrap();

        let generations = ShardGenerations::load_or_start(dir.path(), 7).unwrap();
        assert_eq!(generations.generations().len(), 1);
        assert_eq!(generations.generations()[0].start, 7);

        let loaded = ShardGenerations::load_or_start(dir.path(), 8).unwrap();
        assert_eq!(loaded, generations);
    }
}

#[test]
fn test_json_format() {
    let generations = list(&[(A, 0), (B, 100)]);
    let json = serde_json::to_value(&generations).unwrap();

    assert_eq!(
        json,
        json!([
            { "id": "00000000-0000-0000-0000-00000000000a", "start": 0 },
            { "id": "00000000-0000-0000-0000-00000000000b", "start": 100 },
        ]),
    );

    let parsed: ShardGenerations = serde_json::from_value(json).unwrap();
    assert_eq!(parsed, generations);
}

mod snapshot {
    use super::*;
    use crate::files::snapshot_generations_path;
    use crate::generations::snapshot::SnapshotGenerations;

    #[test]
    fn test_snapshot_generations_are_visible() {
        let generations = list(&[(A, 0), (B, 100)]);

        let snapshot = SnapshotGenerations::new(&generations, 130);
        assert_eq!(snapshot.version, 130);
        assert_eq!(snapshot.generations, generations);

        // Taken before the shard's first update after its recovery
        let snapshot = SnapshotGenerations::new(&generations, 100);
        assert_eq!(snapshot.generations, list(&[(A, 0)]));
    }

    #[test]
    fn test_restore() {
        let dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot = SnapshotGenerations::new(&list(&[(A, 0), (B, 100)]), 130);
        common::fs::atomic_save_json(&snapshot_generations_path(dir.path()), &snapshot).unwrap();

        SnapshotGenerations::restore(dir.path()).unwrap();

        assert!(!snapshot_generations_path(dir.path()).exists());
        let restored: ShardGenerations =
            common::fs::read_json(&generations_path(dir.path())).unwrap();
        let (last, previous) = restored.generations().split_last().unwrap();
        assert_eq!(previous, list(&[(A, 0), (B, 100)]).generations());
        assert_eq!(last.start, 130);
        assert!(
            ![A, B]
                .map(|id| GenerationId(Uuid::from_u128(id)))
                .contains(&last.id)
        );
    }

    #[test]
    fn test_restore_never_keeps_shard_generations_of_snapshot() {
        let dir = tempfile::Builder::new().tempdir().unwrap();
        list(&[(A, 0)]).save(dir.path()).unwrap();

        // Without snapshot generations, from an older version
        SnapshotGenerations::restore(dir.path()).unwrap();
        assert!(!generations_path(dir.path()).exists());

        // With snapshot generations that can't be read
        list(&[(A, 0)]).save(dir.path()).unwrap();
        fs::write(snapshot_generations_path(dir.path()), "not json").unwrap();
        SnapshotGenerations::restore(dir.path()).unwrap();
        assert!(!generations_path(dir.path()).exists());
        assert!(!snapshot_generations_path(dir.path()).exists());
    }
}

#[test]
fn test_parse_rejects_impossible_lists() {
    let too_many: Vec<_> = (0..=MAX_GENERATIONS as u128)
        .map(|i| json!({ "id": Uuid::from_u128(i), "start": i }))
        .collect();
    assert!(serde_json::from_value::<ShardGenerations>(json!(too_many)).is_err());

    let decreasing = json!([
        { "id": Uuid::from_u128(A), "start": 10 },
        { "id": Uuid::from_u128(B), "start": 5 },
    ]);
    assert!(serde_json::from_value::<ShardGenerations>(decreasing).is_err());
}

mod text {
    use std::str::FromStr;

    use super::*;

    #[test]
    fn test_roundtrip() {
        for generations in [
            list(&[]),
            list(&[(A, 0)]),
            list(&[(A, 0), (B, 100), (C, 100)]),
        ] {
            let text = generations.to_string();
            assert_eq!(
                ShardGenerations::from_str(&text).unwrap(),
                generations,
                "{text}"
            );
        }
    }

    #[test]
    fn test_format() {
        assert_eq!(list(&[]).to_string(), "");
        assert_eq!(
            list(&[(A, 0), (B, 100)]).to_string(),
            "00000000-0000-0000-0000-00000000000a:0,00000000-0000-0000-0000-00000000000b:100",
        );
    }

    #[test]
    fn test_parse_rejects_invalid() {
        let id = Uuid::from_u128(A);
        for text in [
            ",".to_string(),
            format!("{id}"),
            format!("{id}:"),
            format!("{id}:-1"),
            "not-a-uuid:0".to_string(),
            format!("{id}:0,"),
            // Decreasing starts
            format!("{id}:10,{}:5", Uuid::from_u128(B)),
            // Too many
            vec![format!("{id}:0"); MAX_GENERATIONS + 1].join(","),
        ] {
            assert!(ShardGenerations::from_str(&text).is_err(), "{text}");
        }
    }
}

#[test]
fn test_info_drops_empty_generation() {
    let generations = list(&[(A, 0), (R, 100)]);

    // The shard hasn't applied an update since its recovery at 100
    let info = ShardGenerationsInfo::new(&generations, 100);
    assert_eq!(info.version, 100);
    assert_eq!(info.generations, list(&[(A, 0)]));

    let info = ShardGenerationsInfo::new(&generations, 120);
    assert_eq!(info.version, 120);
    assert_eq!(info.generations, generations);
}

#[test]
fn test_info_json_format() {
    let info = ShardGenerationsInfo::new(&list(&[(A, 0), (B, 100)]), 120);
    assert_eq!(
        serde_json::to_value(&info).unwrap(),
        json!({
            "version": 120,
            "generations": [
                { "id": Uuid::from_u128(A), "start": 0 },
                { "id": Uuid::from_u128(B), "start": 100 },
            ],
        }),
    );
}

#[cfg(feature = "api")]
mod grpc {
    use api::grpc::qdrant as grpc;

    use super::*;

    #[test]
    fn test_roundtrip() {
        for info in [
            ShardGenerationsInfo::new(&list(&[(A, 0)]), 0),
            ShardGenerationsInfo::new(&list(&[(A, 0), (B, 100), (C, 100)]), 130),
        ] {
            let grpc_info = grpc::ShardGenerationsInfo::from(info.clone());
            assert_eq!(ShardGenerationsInfo::try_from(grpc_info).unwrap(), info);
        }
    }

    #[test]
    fn test_rejects_invalid() {
        let generation = |id: String, start| grpc::ShardGeneration { id, start };
        let id = Uuid::from_u128(A).to_string();

        for generations in [
            vec![generation("not a uuid".to_string(), 0)],
            // Decreasing starts
            vec![generation(id.clone(), 10), generation(id.clone(), 5)],
            // Too many
            vec![generation(id, 0); MAX_GENERATIONS + 1],
        ] {
            let info = grpc::ShardGenerationsInfo {
                version: 10,
                generations,
            };
            assert!(ShardGenerationsInfo::try_from(info).is_err());
        }
    }
}
