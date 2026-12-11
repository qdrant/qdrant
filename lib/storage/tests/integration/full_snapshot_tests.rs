use std::path::Path;

use fs_err as fs;
use storage::content_manager::snapshots::do_create_full_snapshot;

use super::alias_tests::{FULL_ACCESS, create_collection, new_dispatcher};

/// Collection snapshots are only made to build the full snapshot. Neither they nor their
/// checksum files may stay in the snapshots directory afterwards.
#[test]
fn full_snapshot_leaves_no_collection_snapshots() {
    let (storage_dir, handle, dispatcher) = new_dispatcher();
    create_collection(&handle, &dispatcher, "first");
    create_collection(&handle, &dispatcher, "second");

    let snapshot = handle
        .block_on(do_create_full_snapshot(&dispatcher, FULL_ACCESS))
        .unwrap();

    let snapshots_path = storage_dir.path().join("snapshots");
    let mut files = vec![];
    list_files(&snapshots_path, &snapshots_path, &mut files);
    files.sort();

    assert_eq!(
        files,
        vec![snapshot.name.clone(), format!("{}.checksum", snapshot.name)],
    );
}

fn list_files(root: &Path, dir: &Path, files: &mut Vec<String>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            list_files(root, &path, files);
        } else {
            let relative = path.strip_prefix(root).unwrap();
            files.push(relative.to_string_lossy().into_owned());
        }
    }
}
