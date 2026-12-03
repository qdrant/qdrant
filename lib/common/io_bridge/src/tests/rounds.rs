//! [`HwMetric::RemoteIoRounds`] of disk cache reads over a windowed remote.

use std::path::Path;
use std::sync::Arc;

use common::ambient::hw::HwMetric;
use common::ambient::trace::Op;
use common::ambient::{self, AmbientContext};
use common::generic_consts::Random;
use common::universal_io::{
    DiskCache, DiskCacheConfig, DiskCacheFs, OpenOptions, Populate, ReadPipeline as _, ReadRange,
    UioResult, UniversalRead, UniversalReadFs as _,
};
use fs_err as fs;

use crate::pipeline::BLOB_PIPELINE_CAPACITY;
use crate::{BlobFile, BlobFs, BridgeRuntime, LocalSource, RemoteIoStats};

const BLOCK: u64 = 16 * 1024;

type File = DiskCache<BlobFile<LocalSource>>;

/// A cold `blocks`-block remote file and its request stats.
fn open_cold(dir: &Path, blocks: u64) -> (File, RemoteIoStats) {
    let (remote, local) = (dir.join("remote"), dir.join("local"));
    fs::create_dir_all(&remote).unwrap();
    fs::create_dir_all(&local).unwrap();
    fs::write(
        remote.join("data.bin"),
        vec![7u8; (blocks * BLOCK) as usize],
    )
    .unwrap();

    let stats = RemoteIoStats::default();
    let blob_fs = BlobFs::new(LocalSource, BridgeRuntime::global()).with_stats(stats.clone());
    let cache_fs = DiskCacheFs::<BlobFile<LocalSource>>::new(
        Arc::new(DiskCacheConfig::new(remote.clone(), local).unwrap()),
        blob_fs,
    );
    let options = OpenOptions {
        writeable: false,
        populate: Populate::No,
        ..OpenOptions::new_for_test()
    };
    let file = cache_fs
        .open(remote.join("data.bin"), options, Default::default())
        .unwrap();
    (file, stats)
}

/// Rounds and remote GETs of reading one byte at each of `offsets` in one batch.
fn batch_cost(
    file: &File,
    stats: &RemoteIoStats,
    offsets: impl IntoIterator<Item = u64>,
) -> (usize, u64) {
    let before = stats.snapshot();
    let ctx = AmbientContext::new();
    ctx.measure(|| {
        let ranges = offsets
            .into_iter()
            .map(|offset| ((), ReadRange::one(offset)));
        file.read_batch(ranges, Random, |(), _: &[u8]| UioResult::Ok(()))
            .unwrap();
    });
    let gets = stats.snapshot().delta_since(&before).op(Op::Read).completed;
    (ctx.hw_data()[HwMetric::RemoteIoRounds], gets)
}

#[test]
fn blocking_miss_is_one_round() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 2);
    let rounds = |range| {
        let ctx = AmbientContext::new();
        ctx.measure(|| file.read_bytes(range, Random, 1).unwrap());
        ctx.hw_data()[HwMetric::RemoteIoRounds]
    };
    assert_eq!(rounds(0..10), 1);
    assert_eq!(rounds(0..10), 0, "local hit");
    assert_eq!(
        batch_cost(&file, &stats, [BLOCK, BLOCK + 10]),
        (1, 1),
        "same block"
    );
}

#[test]
fn batch_within_window_is_one_round() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 600);
    // Every third block, so that no two misses share a GET.
    let blocks = (0..200).map(|block| 3 * block * BLOCK);
    assert_eq!(batch_cost(&file, &stats, blocks.clone()), (1, 200));
    assert_eq!(batch_cost(&file, &stats, blocks), (0, 0), "local hits");
}

#[test]
fn batch_through_window_is_a_round_per_window() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 3000);
    let rounds = 1000usize.div_ceil(BLOB_PIPELINE_CAPACITY);
    let blocks = (0..1000).map(|block| 3 * block * BLOCK);
    assert_eq!(batch_cost(&file, &stats, blocks), (rounds, 1000));
}

#[test]
fn follower_of_in_flight_fetch_shares_its_round() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 4);
    let ctx = AmbientContext::new();
    ctx.measure(|| {
        let mut pipeline = <File as UniversalRead>::ReadPipeline::<'_, u64>::new().unwrap();
        pipeline.schedule::<Random>(0, &file, 0..1, 1).unwrap();
        // Every third block, so that the first two misses do not share a GET.
        pipeline
            .schedule::<Random>(3 * BLOCK, &file, 3 * BLOCK..3 * BLOCK + 1, 1)
            .unwrap();
        let (first, _) = pipeline.wait().unwrap().unwrap();
        let other = 3 * BLOCK - first;
        pipeline
            .schedule::<Random>(other + 10, &file, other + 10..other + 11, 1)
            .unwrap();
        while pipeline.wait().unwrap().is_some() {}
    });
    assert_eq!(ctx.hw_data()[HwMetric::RemoteIoRounds], 1);
    assert_eq!(stats.snapshot().op(Op::Read).completed, 2);
}

#[test]
fn adjacent_misses_share_a_get() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 1000);
    let blocks = (0..1000).map(|block| block * BLOCK);
    assert_eq!(batch_cost(&file, &stats, blocks), (1, 1000u64.div_ceil(64)));
}

#[test]
fn cached_edge_is_not_fetched_again() {
    let _scope = ambient::test_guard();
    let tmp = tempfile::tempdir().unwrap();
    let (file, stats) = open_cold(tmp.path(), 6);
    assert_eq!(batch_cost(&file, &stats, [BLOCK, 4 * BLOCK]), (1, 2));
    let cost = |ranges: [ReadRange; 2]| -> (u64 /* GETs */, u64 /* bytes */) {
        let before = stats.snapshot();
        file.read_batch(ranges.map(|range| ((), range)), Random, |(), _: &[u8]| {
            UioResult::Ok(())
        })
        .unwrap();
        let delta = stats.snapshot().delta_since(&before);
        let read = delta.op(Op::Read);
        (read.completed, read.bytes)
    };
    let spanning = |block: u64| ReadRange::new(block * BLOCK + BLOCK - 1, 2);
    assert_eq!(cost([spanning(1), ReadRange::one(2 * BLOCK)]), (1, BLOCK));
    assert_eq!(
        cost([ReadRange::one(3 * BLOCK), spanning(4)]),
        (1, 3 * BLOCK)
    );
}
