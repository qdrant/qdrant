use std::io::ErrorKind;
use std::num::NonZeroUsize;

use fs_err as fs;
use tempfile::Builder;

use crate::segment::test::{WAIT, release_later};
use crate::test_utils::EntryGenerator;
use crate::{Wal, WalOptions};

#[test]
fn test_handling_missing_empty_segment() {
    let entry_count = 5;

    let dir = Builder::new().prefix("wal").tempdir().unwrap();
    let options = WalOptions {
        segment_capacity: 1024,
        segment_queue_len: 0,
        retain_closed: NonZeroUsize::new(1).unwrap(),
    };

    let mut wal = Wal::with_options(dir.path(), &options).unwrap();
    let entries = EntryGenerator::new().take(entry_count).collect::<Vec<_>>();

    for entry in &entries {
        wal.append(entry).unwrap();
    }

    wal.flush_open_segment().unwrap();

    drop(wal);

    eprintln!("------------ first WAL created ------------");

    let wal = Wal::open(dir.path()).unwrap();

    let num = wal.num_entries();

    assert_eq!(num, entry_count as u64);

    drop(wal);

    eprintln!("------------ WAL opened and closed ------------");

    // List directory contents

    let entries: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|res| res.map(|e| e.file_name()))
        .collect::<Result<_, std::io::Error>>()
        .unwrap();

    for entry in &entries {
        eprintln!("{entry:?}");
    }

    // Remove the last segment file (which is empty)
    assert!(
        !dir.path().join("open-3").exists(),
        "open-3 should not exist",
    );
    let last_segment_file = dir.path().join("open-2");
    fs::remove_file(last_segment_file).unwrap();

    eprintln!("------------ removed last segment ------------");

    let wal = Wal::open(dir.path()).unwrap();

    let num = wal.num_entries();

    assert_eq!(num, entry_count as u64);

    // sleep, to account for background process creating more segments
    std::thread::sleep(std::time::Duration::from_millis(100));

    drop(wal);

    eprintln!("------------ WAL opened and closed again ------------");

    let wal = Wal::open(dir.path()).unwrap();

    let num = wal.num_entries();

    assert_eq!(num, entry_count as u64);
}

/// Overlapping closed segments (e.g. from a partially-completed manual segment
/// truncation or a copying accident) must not panic via `unimplemented!()`.
/// They should surface as `InvalidData` so the storage layer can handle the
/// corrupt-segment case instead of crashing the process.
#[test]
fn test_overlapping_closed_segments_return_invalid_data() {
    let dir = Builder::new().prefix("wal").tempdir().unwrap();
    // 2 entries per segment for predictable layout.
    let options = WalOptions {
        segment_capacity: 4096,
        segment_queue_len: 0,
        retain_closed: NonZeroUsize::new(4).unwrap(),
    };

    let mut wal = Wal::with_options(dir.path(), &options).unwrap();
    // Write 10 entries of 2 kB each to fill 4 closed segments (entries 0-1,
    // 2-3, 4-5, 6-7) plus one open segment (entries 8-9).
    let entry: [u8; 2000] = [0u8; 2000];
    for _ in 0..10 {
        wal.append(&&entry[..]).unwrap();
    }
    assert_eq!(wal.closed_segments.len(), 4);
    drop(wal);

    // closed-2 covers entries [2, 4).  Copying it as closed-3 creates an
    // overlap: a segment claiming to start at 3 falls inside [2, 4).
    let src = dir.path().join("closed-2");
    let dst = dir.path().join("closed-3");
    fs::copy(&src, &dst).unwrap();

    let err = Wal::with_options(dir.path(), &options)
        .expect_err("overlapping segments must not open successfully");
    assert_eq!(
        err.kind(),
        ErrorKind::InvalidData,
        "expected InvalidData, got: {err}"
    );
}

#[test]
fn test_wal_flush_error_poisons_and_coordinates_async() {
    let (e, bp) = (&[0x11u8; 2000][..], ErrorKind::BrokenPipe);
    let open_wal = |segment_capacity, n| {
        let dir = Builder::new().prefix("wal").tempdir().unwrap();
        let o = WalOptions {
            segment_capacity,
            ..Default::default()
        };
        let mut wal = Wal::with_options(dir.path(), &o).unwrap();
        (0..n).try_for_each(|_| wal.append(&e).map(|_| ())).unwrap();
        (wal, dir)
    };
    let fail_now = |s: &crate::Segment| s.pause_flush(true).1.send(()).unwrap();
    // Sync open-segment and ensure_capacity() flush errors poison WAL and block rotation.
    let (mut wal, _d) = open_wal(4096, 2);
    fail_now(&wal.open_segment.segment);
    assert_eq!(wal.flush_open_segment().unwrap_err().kind(), bp);
    assert!(wal.append(&e).is_err() && wal.closed_segments.is_empty());
    assert!(wal.flush_open_segment().is_err() && wal.truncate(1).is_err());
    let (mut wal, _d) = open_wal(128, 0);
    fail_now(&wal.open_segment.segment);
    assert_eq!(wal.append(&e).unwrap_err().kind(), bp);
    assert!(wal.append(&&[1u8; 8][..]).is_err() && wal.flush_open_segment().is_err());
    // Retired-segment async flush error blocks concurrent flushes & truncate(0), skips open msync.
    let (mut wal, _d) = open_wal(4096, 2);
    let (entered, release) = wal.open_segment.segment.pause_flush(true);
    assert_eq!(wal.append(&e).unwrap(), 2);
    entered.recv_timeout(WAIT).unwrap();
    let panic_hook = Box::new(|_, _| panic!("open msync"));
    wal.open_segment.segment.set_flush_hook(panic_hook);
    let a1 = wal.flush_open_segment_async();
    let a2 = wal.flush_open_segment_async();
    release_later(release);
    assert!(wal.truncate(0).unwrap_err().kind() == bp && wal.closed_segments.len() == 1);
    assert_eq!(a1.join().unwrap().unwrap_err().kind(), bp);
    assert_eq!(a2.join().unwrap().unwrap_err().kind(), bp);
    let err = wal.flush_open_segment().unwrap_err();
    assert!(err.kind() == bp && err.to_string().matches("poisoned").count() == 1);
    assert!(wal.append(&e).is_err() && wal.flush_open_segment_async().join().unwrap().is_err());
    // Cross-segment truncate(0) waits for in-flight open-segment async flush error and poisons WAL.
    let (mut wal, _d) = open_wal(4096, 3);
    let (entered, release) = wal.open_segment.segment.pause_flush(true);
    let open_async = wal.flush_open_segment_async();
    entered.recv_timeout(WAIT).unwrap();
    release_later(release);
    assert!(wal.truncate(0).unwrap_err().kind() == bp && wal.closed_segments.len() == 1);
    assert_eq!(open_async.join().unwrap().unwrap_err().kind(), bp);
    assert!(wal.append(&e).is_err() && wal.truncate(2).is_err());
}
