use common::ambient;
use futures::executor::block_on;
use io_bridge::{BlobFile, BlobFs, BridgeRuntime, LocalSource};
use tempfile::Builder;

use super::{ReadOnlyAppendableIdTracker, TrackerProbe};
use crate::id_tracker::mutable_id_tracker::MutableIdTracker;
use crate::id_tracker::{IdTracker, IdTrackerRead};

#[test]
fn test_probe_treats_lazily_opened_absent_files_as_empty() {
    let _scope = ambient::test_guard();
    let segment_dir = Builder::new().prefix("segment_dir").tempdir().unwrap();
    let blob_fs = BlobFs::new(LocalSource, BridgeRuntime::global());

    // An empty appendable segment has no tracker files, yet the open keeps a handle to each.
    let mut read_only = ReadOnlyAppendableIdTracker::<BlobFile<LocalSource>>::open(
        &blob_fs,
        segment_dir.path(),
        None,
    )
    .unwrap();

    for _ in 0..2 {
        let probe = block_on(read_only.probe_committed(&blob_fs)).unwrap();
        assert_eq!(
            probe,
            TrackerProbe::Unchanged {
                max_committed_id: 0
            },
        );
    }

    let mut mutable = MutableIdTracker::open(segment_dir.path(), None).unwrap();
    mutable.set_link(100.into(), 0).unwrap();
    mutable.set_internal_version(0, 10).unwrap();
    mutable.mapping_flusher()().unwrap();
    mutable.versions_flusher()().unwrap();

    let probe = block_on(read_only.probe_committed(&blob_fs)).unwrap();
    assert_eq!(
        probe,
        TrackerProbe::Changed {
            max_committed_id: 1
        },
    );

    read_only
        .live_reload(&blob_fs, probe.max_committed_id())
        .unwrap();
    read_only.publish_staged();
    assert_eq!(read_only.available_point_count(), 1);
}
