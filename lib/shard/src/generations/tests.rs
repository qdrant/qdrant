use fs_err as fs;
use serde_json::json;

use super::*;

fn generation(id: u128, start: SeqNumberType) -> Generation {
    Generation {
        id: Uuid::from_u128(id),
        start,
    }
}

fn list(generations: &[(u128, SeqNumberType)]) -> ShardGenerations {
    ShardGenerations(
        generations
            .iter()
            .map(|&(id, start)| generation(id, start))
            .collect(),
    )
}

/// The generations of a shard at `version`
fn at(generations: &ShardGenerations, version: SeqNumberType) -> ShardHistory {
    ShardHistory::new(version, generations)
}

const A: u128 = 0xa;
const B: u128 = 0xb;
const C: u128 = 0xc;
const R: u128 = 0xf;
const W: u128 = 0xe;

#[test]
fn test_new_at() {
    let generations = ShardGenerations::new_at(0);
    assert_eq!(generations.as_slice().len(), 1);
    assert_eq!(generations.as_slice()[0].start, 0);

    // A new shard gets a new id
    assert_ne!(generations, ShardGenerations::new_at(0));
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

    // Every generation that starts at or after the version is dropped, and only those
    assert_eq!(
        list(&[(A, 0), (B, 100), (C, 100)]).visible(100),
        list(&[(A, 0)])
    );
    assert_eq!(
        list(&[(A, 0), (B, 120), (C, 150)]).visible(100),
        list(&[(A, 0)])
    );
    assert_eq!(
        list(&[(A, 0), (B, 99), (C, 100)]).visible(100),
        list(&[(A, 0), (B, 99)])
    );

    // A new shard without updates has no visible generation
    assert_eq!(list(&[(A, 0)]).visible(0), list(&[]));
    assert_eq!(list(&[(A, 0)]).visible(1), list(&[(A, 0)]));

    assert_eq!(list(&[]).visible(10), list(&[]));
}

#[test]
fn test_recovered() {
    let recovered = ShardGenerations::recovered(&list(&[(A, 0), (B, 100)]), 130);
    assert_eq!(
        &recovered.as_slice()[..2],
        list(&[(A, 0), (B, 100)]).as_slice()
    );
    assert_eq!(recovered.as_slice().len(), 3);
    assert_eq!(recovered.as_slice()[2].start, 130);

    // Each recovery gets a new id
    let again = ShardGenerations::recovered(&list(&[(A, 0), (B, 100)]), 130);
    assert_ne!(
        recovered.as_slice().last().unwrap().id,
        again.as_slice().last().unwrap().id,
    );
}

/// Source generations that start at or after the recovered version hold none of the snapshot's
/// data, so they are dropped, an empty one in particular: the recovered shard must not write
/// under the source's id
#[test]
fn test_recovered_drops_source_generations_from_version() {
    for (source, kept) in [
        (list(&[(A, 0), (B, 100)]), list(&[(A, 0)])),
        (list(&[(A, 0), (B, 120), (C, 150)]), list(&[(A, 0)])),
        (list(&[(A, 100), (B, 100)]), list(&[])),
    ] {
        let recovered = ShardGenerations::recovered(&source, 100);
        let (last, previous) = recovered.as_slice().split_last().unwrap();
        assert_eq!(previous, kept.as_slice());
        assert_eq!(last.start, 100);
        assert!(![A, B, C].map(Uuid::from_u128).contains(&last.id));
    }
}

#[test]
fn test_recovered_keeps_last_generations() {
    let source = ShardGenerations(
        (0..MAX_GENERATIONS as u128)
            .map(|i| generation(i, i as SeqNumberType * 10))
            .collect(),
    );

    let version = MAX_GENERATIONS as SeqNumberType * 10;
    let recovered = ShardGenerations::recovered(&source, version);

    assert_eq!(recovered.as_slice().len(), MAX_GENERATIONS);
    assert_eq!(
        &recovered.as_slice()[..MAX_GENERATIONS - 1],
        &source.as_slice()[1..]
    );
    assert_eq!(recovered.as_slice().last().unwrap().start, version);
}

/// W2 is created from a full snapshot of W1 at version 100, and both then apply updates up to 130.
#[test]
fn test_sync_kind_example() {
    let w1 = list(&[(A, 0)]);
    let w2 = list(&[(A, 0), (W, 100)]);

    // A reader that synced from W1 up to 120
    let reader = list(&[(A, 0), (R, 120)]);

    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&w1, 130)),
        SyncKind::Forward { fork_point: 120 },
    );
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&w2, 130)),
        SyncKind::Rewind { fork_point: 100 },
    );

    // A reader that synced from W1 only up to 90 is still before the fork
    let reader = list(&[(A, 0), (R, 90)]);
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 90), &at(&w2, 130)),
        SyncKind::Forward { fork_point: 90 },
    );
}

#[test]
fn test_sync_kind_follows_the_same_writer() {
    let w2 = list(&[(A, 0), (W, 100)]);

    // A reader that synced from W2 up to 120
    let reader = list(&[(A, 0), (W, 100), (R, 120)]);
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&w2, 130)),
        SyncKind::Forward { fork_point: 120 },
    );

    // and switches back to W1
    let w1 = list(&[(A, 0)]);
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&w1, 130)),
        SyncKind::Rewind { fork_point: 100 },
    );
}

#[test]
fn test_sync_kind_reader_with_own_updates() {
    // The reader applied updates of its own after syncing up to 120
    let reader = list(&[(A, 0), (R, 120)]);
    let w1 = list(&[(A, 0)]);

    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 125), &at(&w1, 130)),
        SyncKind::Rewind { fork_point: 120 },
    );
}

#[test]
fn test_sync_kind_reader_ahead_of_source() {
    // The source lost updates the reader already has, for example after a restore
    let reader = list(&[(A, 0), (R, 120)]);
    let source = list(&[(A, 0)]);

    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&source, 110)),
        SyncKind::Rewind { fork_point: 110 },
    );
}

#[test]
fn test_sync_kind_full() {
    let reader = list(&[(A, 0), (R, 120)]);
    let source = list(&[(B, 0)]);
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 120), &at(&source, 130)),
        SyncKind::Full,
    );

    // A new reader shares nothing
    assert_eq!(
        ShardHistory::sync_kind(&at(&list(&[(R, 0)]), 0), &at(&source, 130)),
        SyncKind::Full,
    );

    // The source's empty last generation doesn't count as shared history
    let source = list(&[(B, 0), (C, 130)]);
    let reader = list(&[(C, 130), (R, 130)]);
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 135), &at(&source, 130)),
        SyncKind::Full,
    );
}

#[test]
fn test_fork_point_with_dropped_generations() {
    // The reader's list lost its oldest generations, the shared one is still there
    let source = list(&[(A, 0), (B, 10), (C, 20)]);
    let reader = list(&[(B, 10), (C, 20), (R, 50)]);

    assert_eq!(
        ShardHistory::fork_point(&at(&reader, 50), &at(&source, 60)),
        Some(50)
    );
    assert_eq!(
        ShardHistory::sync_kind(&at(&reader, 50), &at(&source, 60)),
        SyncKind::Forward { fork_point: 50 },
    );
}

#[test]
fn test_fork_point_uses_latest_shared_generation() {
    let source = list(&[(A, 0), (B, 10), (W, 40)]);
    let reader = list(&[(A, 0), (B, 10), (C, 30)]);

    // B is the latest shared generation. It ends at 30 on the reader and at 40 on the source.
    assert_eq!(
        ShardHistory::fork_point(&at(&reader, 35), &at(&source, 50)),
        Some(30)
    );
}

#[test]
fn test_fork_point_capped_at_reader_version() {
    // The reader's list has generations that start above its version, so the shared generation A
    // ends at the reader's version, not at B's start. `ShardHistory::new` drops those generations,
    // and a history built from its fields keeps them, so `end_of` caps A's end itself.
    let generations = list(&[(A, 0), (B, 10), (C, 20)]);
    let source = at(&list(&[(A, 0)]), 30);

    let built = ShardHistory {
        version: 5,
        generations: generations.clone(),
    };

    for reader in [at(&generations, 5), built] {
        assert_eq!(
            ShardHistory::fork_point(&reader, &source),
            Some(5),
            "{reader:?}",
        );
        assert_eq!(
            ShardHistory::sync_kind(&reader, &source),
            SyncKind::Forward { fork_point: 5 },
            "{reader:?}",
        );
    }
}

#[test]
fn test_load_or_create() {
    let dir = tempfile::Builder::new().tempdir().unwrap();

    let started = ShardGenerations::load_or_create(dir.path());
    assert_eq!(started.as_slice().len(), 1);
    assert_eq!(started.as_slice()[0].start, 0);
    assert!(generations_path(dir.path()).exists());

    // Loads the saved generations
    let loaded = ShardGenerations::load_or_create(dir.path());
    assert_eq!(loaded, started);

    let recovered = ShardGenerations::recovered(&loaded, 100);
    recovered.save(dir.path()).unwrap();
    let loaded = ShardGenerations::load_or_create(dir.path());
    assert_eq!(loaded, recovered);
}

/// A shard with an empty list: its new history starts at 0
#[test]
fn test_load_or_create_replaces_empty() {
    let dir = tempfile::Builder::new().tempdir().unwrap();
    fs::write(generations_path(dir.path()), "[]").unwrap();

    let generations = ShardGenerations::load_or_create(dir.path());
    assert_eq!(generations.as_slice().len(), 1);
    assert_eq!(generations.as_slice()[0].start, 0);

    let loaded = ShardGenerations::load_or_create(dir.path());
    assert_eq!(loaded, generations);
}

/// A shard whose list is lost: its new history starts at 0
#[test]
fn test_load_or_create_replaces_unreadable() {
    let dir = tempfile::Builder::new().tempdir().unwrap();

    // Not JSON, and a list a shard can't have
    let decreasing = json!([
        { "id": Uuid::from_u128(A), "start": 10 },
        { "id": Uuid::from_u128(B), "start": 5 },
    ])
    .to_string();

    for content in ["not json", decreasing.as_str()] {
        fs::write(generations_path(dir.path()), content).unwrap();

        let generations = ShardGenerations::load_or_create(dir.path());
        assert_eq!(generations.as_slice().len(), 1, "{content}");
        assert_eq!(generations.as_slice()[0].start, 0, "{content}");

        let loaded = ShardGenerations::load_or_create(dir.path());
        assert_eq!(loaded, generations, "{content}");
    }
}

/// A shard whose list was lost, or that was created before generations existed, shares no history
/// with any other shard, so it syncs in full, both as a reader and as a source
#[test]
fn test_load_or_create_sync_kind() {
    let other = at(&list(&[(A, 0), (B, 100)]), 130);

    let lost = tempfile::Builder::new().tempdir().unwrap();
    fs::write(generations_path(lost.path()), "not json").unwrap();

    let missing = tempfile::Builder::new().tempdir().unwrap();

    for dir in [lost, missing] {
        let generations = ShardGenerations::load_or_create(dir.path());

        // The shard has a history before its next update
        assert_eq!(generations.visible(120), generations);

        let shard = at(&generations, 120);
        assert_eq!(ShardHistory::sync_kind(&shard, &other), SyncKind::Full);
        assert_eq!(ShardHistory::sync_kind(&other, &shard), SyncKind::Full);
    }
}

/// A shard whose list can't be saved still loads
#[test]
fn test_load_or_create_without_saving() {
    let dir = tempfile::Builder::new().tempdir().unwrap();
    let missing = dir.path().join("missing");

    let generations = ShardGenerations::load_or_create(&missing);
    assert_eq!(generations.as_slice().len(), 1);
    assert_eq!(generations.as_slice()[0].start, 0);
    assert!(!generations_path(&missing).exists());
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

    #[test]
    fn test_snapshot_generations_are_visible() {
        let generations = list(&[(A, 0), (B, 100)]);

        let snapshot = ShardHistory::new(130, &generations);
        assert_eq!(snapshot.version, 130);
        assert_eq!(snapshot.generations, generations);

        // Taken before the shard's first update after its recovery
        let snapshot = ShardHistory::new(100, &generations);
        assert_eq!(snapshot.generations, list(&[(A, 0)]));
    }

    #[test]
    fn test_restore() {
        let dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot = ShardHistory::new(130, &list(&[(A, 0), (B, 100)]));
        common::fs::atomic_save_json(&snapshot_generations_path(dir.path()), &snapshot).unwrap();

        ShardHistory::restore(dir.path()).unwrap();

        assert!(!snapshot_generations_path(dir.path()).exists());
        let restored: ShardGenerations =
            common::fs::read_json(&generations_path(dir.path())).unwrap();
        let (last, previous) = restored.as_slice().split_last().unwrap();
        assert_eq!(previous, list(&[(A, 0), (B, 100)]).as_slice());
        assert_eq!(last.start, 130);
        assert!(![A, B].map(Uuid::from_u128).contains(&last.id));
    }

    #[test]
    fn test_restore_never_keeps_shard_generations_of_snapshot() {
        let dir = tempfile::Builder::new().tempdir().unwrap();
        list(&[(A, 0)]).save(dir.path()).unwrap();

        // Without snapshot generations, from an older version
        ShardHistory::restore(dir.path()).unwrap();
        assert!(!generations_path(dir.path()).exists());

        // With snapshot generations that can't be read
        list(&[(A, 0)]).save(dir.path()).unwrap();
        fs::write(snapshot_generations_path(dir.path()), "not json").unwrap();
        ShardHistory::restore(dir.path()).unwrap();
        assert!(!generations_path(dir.path()).exists());
        assert!(!snapshot_generations_path(dir.path()).exists());
    }

    /// Snapshot generations that start after the snapshot's version are dropped, the rest of
    /// the list is kept
    #[test]
    fn test_restore_drops_generations_after_version() {
        let dir = tempfile::Builder::new().tempdir().unwrap();
        let snapshot = ShardHistory {
            version: 100,
            generations: list(&[(A, 0), (B, 120), (C, 150)]),
        };
        common::fs::atomic_save_json(&snapshot_generations_path(dir.path()), &snapshot).unwrap();

        ShardHistory::restore(dir.path()).unwrap();

        assert!(!snapshot_generations_path(dir.path()).exists());
        let restored: ShardGenerations =
            common::fs::read_json(&generations_path(dir.path())).unwrap();
        let (last, previous) = restored.as_slice().split_last().unwrap();
        assert_eq!(previous, list(&[(A, 0)]).as_slice());
        assert_eq!(last.start, 100);
    }
}

/// A list longer than [`MAX_GENERATIONS`] keeps every generation: a shard drops its oldest
/// generations only when it adds a new one
#[test]
fn test_parse_keeps_all_generations() {
    let generations: Vec<_> = (0..=MAX_GENERATIONS as u128)
        .map(|i| generation(i, i as SeqNumberType))
        .collect();

    let parsed: ShardGenerations =
        serde_json::from_value(serde_json::to_value(&generations).unwrap()).unwrap();
    assert_eq!(parsed.as_slice(), &generations[..]);
}

/// The order of generations is the history, so a list whose starts decrease can't be repaired
#[test]
fn test_parse_rejects_decreasing_starts() {
    let decreasing = json!([
        { "id": Uuid::from_u128(A), "start": 10 },
        { "id": Uuid::from_u128(B), "start": 5 },
    ]);
    assert!(serde_json::from_value::<ShardGenerations>(decreasing).is_err());

    // Equal starts are fine
    let equal = json!([
        { "id": Uuid::from_u128(A), "start": 10 },
        { "id": Uuid::from_u128(B), "start": 10 },
    ]);
    assert!(serde_json::from_value::<ShardGenerations>(equal).is_ok());
}

#[test]
fn test_history_drops_empty_generation() {
    let generations = list(&[(A, 0), (R, 100)]);

    // The shard hasn't applied an update since its recovery at 100
    let history = ShardHistory::new(100, &generations);
    assert_eq!(history.version, 100);
    assert_eq!(history.generations, list(&[(A, 0)]));

    let history = ShardHistory::new(120, &generations);
    assert_eq!(history.version, 120);
    assert_eq!(history.generations, generations);
}

#[test]
fn test_history_json_format() {
    let history = ShardHistory::new(120, &list(&[(A, 0), (B, 100)]));
    assert_eq!(
        serde_json::to_value(&history).unwrap(),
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
        for history in [
            ShardHistory::new(0, &list(&[(A, 0)])),
            ShardHistory::new(130, &list(&[(A, 0), (B, 100), (C, 100)])),
        ] {
            let grpc_history = grpc::ShardHistory::from(history.clone());
            assert_eq!(ShardHistory::try_from(grpc_history).unwrap(), history);
        }
    }

    #[test]
    fn test_rejects_invalid() {
        let generation = |id: String, start| grpc::ShardGeneration { id, start };
        let id = Uuid::from_u128(A).to_string();

        for generations in [
            vec![generation("not a uuid".to_string(), 0)],
            // Decreasing starts
            vec![generation(id.clone(), 10), generation(id, 5)],
        ] {
            let history = grpc::ShardHistory {
                version: 10,
                generations,
            };
            assert!(ShardHistory::try_from(history).is_err());
        }
    }

    /// A peer's list longer than [`MAX_GENERATIONS`] keeps every generation
    #[test]
    fn test_keeps_all_generations() {
        let generations: Vec<_> = (0..=MAX_GENERATIONS as u128)
            .map(|i| grpc::ShardGeneration {
                id: Uuid::from_u128(i).to_string(),
                start: i as SeqNumberType,
            })
            .collect();
        let history = grpc::ShardHistory {
            version: 100,
            generations,
        };

        let history = ShardHistory::try_from(history).unwrap();
        assert_eq!(history.generations.as_slice().len(), MAX_GENERATIONS + 1);
        assert_eq!(history.generations.as_slice()[0], generation(0, 0));
    }
}
