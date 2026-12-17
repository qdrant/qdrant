#![allow(deprecated)]
//! Leader + follower tests: a read-write [`EdgeShard`] (leader) writes to a directory and a
//! [`ReadOnlyEdgeShard`] (follower) opened over the same directory serves reads, converging on the
//! leader's flushed state after a [`live_reload`](ReadOnlyEdgeShard::live_reload).
#![expect(clippy::wildcard_enum_match_arm, reason = "test code")]

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::ambient;
use common::flags::{FeatureFlags, init_feature_flags};
use common::universal_io::{MmapFile, MmapFs};
use segment::types::{ExtendedPointId, SeqNumberType};
use shard::files::{SEGMENTS_PATH, segment_manifest_path};
use shard::operations::CollectionUpdateOperations::PointOperation;
use shard::operations::point_ops::PointInsertOperationsInternal::PointsList;
use uuid::Uuid;

use crate::PointOperations::{DeletePoints, UpsertPoints};
use crate::edge_shard::scan_segment_dirs;
use crate::{
    CountRequest, Distance, EdgeConfig, EdgeScope, EdgeShard, EdgeShardRead, EdgeVectorParams,
    ListedSegment, LiveReloadOptions, LiveReloadOutcome, LoadProfile, LocalSegmentEnumerator,
    ManifestSegmentEnumerator, OperationResult, PointStructPersisted, ReadOnlyEdgeShard,
    ReadOnlyOpenOptions, RetrieveRequestBuilder, ScrollRequestBuilder, SegmentEnumerator,
    VectorInternal, VectorStructInternal, VectorStructPersisted, WithPayloadInterface, WithVector,
};

pub(crate) const VECTOR_NAME: &str = "edge-ro-test-vector";

/// Initialize the process-global feature flags the way a serverless
/// deployment runs, which is what every edge shard serves in production.
///
/// Feature flags are first-init-wins for the whole process, so every fixture
/// in this binary initializes the same set to stay deterministic regardless
/// of test order. The field is private, set through the same route a config
/// file takes.
pub(crate) fn init_serverless_feature_flags() {
    let flags: FeatureFlags = serde_json::from_str(r#"{ "serverless_compatible": true }"#).unwrap();
    init_feature_flags(flags);
}

pub(crate) fn test_config() -> EdgeConfig {
    init_serverless_feature_flags();
    EdgeConfig {
        on_disk_payload: Some(false),
        payload_memory: None,
        id_tracker_memory: None,
        vectors: HashMap::from([(
            VECTOR_NAME.to_string(),
            EdgeVectorParams {
                size: 1,
                distance: Distance::Dot,
                quantization_config: None,
                multivector_config: None,
                datatype: None,
                on_disk: None,
                memory: None,
                hnsw_config: None,
            },
        )]),
        sparse_vectors: HashMap::new(),
        hnsw_config: None,
        quantization_config: None,
        optimizers: None,
        wal_options: None,
        wal_enabled: None,
        max_search_threads: None,
        search_pool_core: None,
    }
}

pub(crate) fn point(id: u64) -> PointStructPersisted {
    PointStructPersisted {
        id: ExtendedPointId::NumId(id),
        vector: VectorStructPersisted::from(VectorStructInternal::Named(HashMap::from([(
            VECTOR_NAME.to_string(),
            VectorInternal::from(vec![id as f32]),
        )]))),
        payload: None,
    }
}

pub(crate) fn upsert(shard: &EdgeShard, ids: impl IntoIterator<Item = u64>) {
    let points = ids.into_iter().map(point).collect::<Vec<_>>();
    shard
        .update(PointOperation(UpsertPoints(PointsList(points))))
        .unwrap();
}

pub(crate) fn delete(shard: &EdgeShard, ids: impl IntoIterator<Item = u64>) {
    let ids = ids.into_iter().map(ExtendedPointId::NumId).collect();
    shard.update(PointOperation(DeletePoints { ids })).unwrap();
}

/// Open a follower that discovers segments by scanning the directory (no manifest required) — used
/// by the read/live_reload tests, whose leaders don't write a manifest.
pub(crate) fn open_follower(path: &std::path::Path) -> ReadOnlyEdgeShard<MmapFile> {
    ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        path,
        LocalSegmentEnumerator::new(path),
        ReadOnlyOpenOptions::default(),
        &EdgeScope::new(),
    )
    .unwrap()
}

pub(crate) fn exact_count(follower: &ReadOnlyEdgeShard<MmapFile>) -> usize {
    follower.count(CountRequest::new()).unwrap()
}

/// Live-reload `follower`, raising its delete-gating waterline to `waterline`.
pub(crate) fn live_reload_up_to(follower: &ReadOnlyEdgeShard<MmapFile>, waterline: SeqNumberType) {
    follower
        .live_reload(LiveReloadOptions {
            waterline: Some(waterline),
            upgrade_load_profile: None,
        })
        .unwrap();
}

fn leader_exact_count(leader: &EdgeShard) -> usize {
    leader.count(CountRequest::new()).unwrap()
}

/// Scrolled point ids (sorted) visible to the follower.
pub(crate) fn scrolled_ids(follower: &ReadOnlyEdgeShard<MmapFile>) -> Vec<ExtendedPointId> {
    let (records, _) = follower
        .scroll(
            ScrollRequestBuilder::new()
                .limit(10_000)
                .with_payload(WithPayloadInterface::Bool(false))
                .build(),
        )
        .unwrap();
    let mut ids = records.into_iter().map(|r| r.id).collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

/// Assert each id is retrievable from the follower with its expected vector `[id as f32]`.
pub(crate) fn assert_follower_vectors(follower: &ReadOnlyEdgeShard<MmapFile>, ids: &[u64]) {
    let point_ids = ids
        .iter()
        .map(|id| ExtendedPointId::NumId(*id))
        .collect::<Vec<_>>();
    let results = follower
        .retrieve(
            RetrieveRequestBuilder::new(point_ids)
                .with_payload(WithPayloadInterface::Bool(false))
                .with_vector(WithVector::Bool(true))
                .build(),
        )
        .unwrap();
    assert_eq!(results.len(), ids.len(), "expected all ids retrievable");
    for (result, &expected_id) in results.iter().zip(ids) {
        assert_eq!(result.id, ExtendedPointId::NumId(expected_id));
        let vectors = match result.vector.as_ref().expect("vector present") {
            VectorStructInternal::Named(named) => named,
            other => panic!("expected Named vectors, got {other:?}"),
        };
        let vec = match vectors.get(VECTOR_NAME).expect("vector name exists") {
            VectorInternal::Dense(v) => v,
            other => panic!("expected Dense vector, got {other:?}"),
        };
        assert_eq!(
            vec,
            &vec![expected_id as f32],
            "vector mismatch for {expected_id}"
        );
    }
}

#[test]
fn follower_sees_flushed_data() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-visibility")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    follower.live_reload(LiveReloadOptions::default()).unwrap();

    assert_eq!(exact_count(&follower), 100);
    assert_eq!(exact_count(&follower), leader_exact_count(&leader));
    assert_eq!(scrolled_ids(&follower).len(), 100);
    assert_follower_vectors(&follower, &[1, 50, 100]);
}

/// A follower opened with the request-derived load profile — the serverless
/// cold-start path — must serve that request (and any other read) exactly like
/// a follower opened without one; the profile only demotes placement.
#[test]
fn follower_with_load_profile_serves_reads() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-load-profile")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let scroll_request = ScrollRequestBuilder::new()
        .limit(10_000)
        .with_payload(WithPayloadInterface::Bool(false))
        .build();

    let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        LocalSegmentEnumerator::new(dir.path()),
        ReadOnlyOpenOptions {
            config: None,
            load_profile: Some(scroll_request.load_profile()),
            pools: Default::default(),
            waterline: None,
        },
        &EdgeScope::new(),
    )
    .unwrap();

    let (records, _) = follower.scroll(scroll_request).unwrap();
    assert_eq!(records.len(), 100);
    assert_eq!(exact_count(&follower), leader_exact_count(&leader));
    // Reads outside the profile (vectors are parked cold for a scroll) still work.
    assert_follower_vectors(&follower, &[1, 50, 100]);

    // Segments discovered by a live_reload load under the same profile.
    upsert(&leader, 101..=150);
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 150);
}

/// Upgrading the profile of a follower raises the profile its live_reloads apply, keeps serving
/// every read, and leaves later upgrades it already covers a plain live_reload.
#[test]
fn follower_upgrades_its_load_profile() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-upgrade-profile")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let scroll = LoadProfile::for_scroll(None, None);
    let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        LocalSegmentEnumerator::new(dir.path()),
        ReadOnlyOpenOptions {
            config: None,
            load_profile: Some(scroll.clone()),
            pools: Default::default(),
            waterline: None,
        },
        &EdgeScope::new(),
    )
    .unwrap();

    let search = LoadProfile::for_search(VECTOR_NAME, None);
    let mut upgraded = scroll;
    upgraded.merge(search.clone());

    assert_eq!(
        follower
            .live_reload(LiveReloadOptions {
                waterline: None,
                upgrade_load_profile: Some(search.clone()),
            })
            .unwrap(),
        LiveReloadOutcome::Complete,
    );
    assert_eq!(follower.load_profile.lock().as_ref(), Some(&upgraded));
    assert_eq!(exact_count(&follower), 100);
    assert_follower_vectors(&follower, &[1, 50, 100]);

    upsert(&leader, 101..=150);
    leader.flush().unwrap();
    follower
        .live_reload(LiveReloadOptions {
            waterline: None,
            upgrade_load_profile: Some(search),
        })
        .unwrap();
    assert_eq!(follower.load_profile.lock().as_ref(), Some(&upgraded));
    assert_eq!(exact_count(&follower), 150);
    assert_follower_vectors(&follower, &[1, 125, 150]);
}

#[test]
fn live_reload_picks_up_incremental_writes() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-incremental")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=50);
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 50);

    // Second batch: appended in place to the same (appendable) segment.
    upsert(&leader, 51..=100);
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();

    assert_eq!(exact_count(&follower), 100);
    assert_eq!(exact_count(&follower), leader_exact_count(&leader));
    assert_follower_vectors(&follower, &[1, 50, 51, 100]);
}

#[test]
fn follower_reflects_deletes() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-deletes")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 100);

    delete(&leader, 1..=40);
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();

    assert_eq!(exact_count(&follower), 60);
    assert_eq!(exact_count(&follower), leader_exact_count(&leader));
    let ids = scrolled_ids(&follower);
    assert_eq!(ids.len(), 60);
    assert!(!ids.contains(&ExtendedPointId::NumId(1)));
    assert!(ids.contains(&ExtendedPointId::NumId(100)));
}

// On Windows a file/directory cannot be renamed or removed while another handle has it open, so the
// leader's optimization (which deletes the vacuumed segment dir) fails with "Access is denied" while
// the follower holds that segment mmap'd. On Linux/macOS unlinking open files is fine. This is an OS
// characteristic, not a logic difference, so the swap mechanics are exercised on the other platforms.
#[cfg_attr(
    target_os = "windows",
    ignore = "leader can't delete a segment dir held open (mmap) by the follower"
)]
#[test]
fn follower_tracks_optimization_swap() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-optimize")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=1000);
    // Delete enough to make the segment a vacuum candidate (>20%).
    delete(&leader, 1..=300);
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 700);

    // Vacuum rebuilds the segment under a new UUID and removes the old one.
    let optimized = leader.optimize().unwrap();
    assert!(optimized, "expected a vacuum optimization to run");
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();

    // Follower drops the old UUID, opens the new one, and serves the same data.
    assert_eq!(exact_count(&follower), 700);
    assert_eq!(exact_count(&follower), leader_exact_count(&leader));
    assert_follower_vectors(&follower, &[301, 500, 1000]);
}

#[test]
fn live_reload_on_unchanged_dir_is_noop() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-noop")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    let before = exact_count(&follower);

    // Repeated live_reloads without leader changes must be stable.
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), before);
    assert_eq!(before, 10);
}

/// A read-only follower has no `edge_config.json`: it derives its config from the segments. Opening
/// after deleting the config the leader happened to write must still succeed and read the data.
#[test]
fn open_without_config_derives_from_segments() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-noconfig")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();
    let expected = leader_exact_count(&leader);
    drop(leader);

    // Remove the config the leader wrote: a follower must not depend on it.
    fs_err::remove_file(dir.path().join("edge_config.json")).unwrap();

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), expected);
    assert_eq!(expected, 10);
}

/// A caller-provided config overrides tunables at open only: `vectors` still derive from the
/// segments (so reads work with a vectors-less provided config), while [`live_reload`] re-derives the
/// config from the segments alone.
///
/// [`live_reload`]: ReadOnlyEdgeShard::live_reload
#[test]
fn provided_config_overrides_tunables_at_open() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-provided-config")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();

    // Tunables only — no vector params. Those must come from the segments.
    let provided = EdgeConfig {
        on_disk_payload: None,
        payload_memory: None,
        id_tracker_memory: None,
        vectors: HashMap::new(),
        sparse_vectors: HashMap::new(),
        hnsw_config: None,
        quantization_config: None,
        optimizers: None,
        wal_options: None,
        wal_enabled: None,
        max_search_threads: Some(2),
        search_pool_core: None,
    };

    let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        LocalSegmentEnumerator::new(dir.path()),
        ReadOnlyOpenOptions {
            config: Some(provided),
            load_profile: None,
            pools: Default::default(),
            waterline: None,
        },
        &EdgeScope::new(),
    )
    .unwrap();

    let config = follower.config_snapshot();
    assert!(config.vectors.contains_key(VECTOR_NAME));
    // Unspecified tunable: falls back to the segment-derived value.
    assert_eq!(config.on_disk_payload, Some(false));
    // Explicitly provided tunable: wins over the derived config.
    assert_eq!(config.max_search_threads, Some(2));
    assert_eq!(exact_count(&follower), 10);

    // live_reload re-derives the config from the segments alone: the provided tunables are dropped
    // (segments never carry `max_search_threads`), the segment-derived values remain.
    upsert(&leader, 11..=15);
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();

    let config = follower.config_snapshot();
    assert!(config.vectors.contains_key(VECTOR_NAME));
    assert_eq!(config.on_disk_payload, Some(false));
    assert_eq!(config.max_search_threads, None);
    assert_eq!(exact_count(&follower), 15);
}

/// A [`SegmentEnumerator`] that scans the local `segments/` directory but hides a chosen UUID,
/// standing in for a non-local enumerator (e.g. S3 / a future manifest) to exercise the injection
/// seam: the follower must track exactly what the enumerator reports.
struct ExcludingEnumerator {
    segments_path: PathBuf,
    exclude: Uuid,
}

impl SegmentEnumerator for ExcludingEnumerator {
    fn list_segments(&self) -> OperationResult<HashMap<Uuid, ListedSegment>> {
        let mut segments = scan_segment_dirs(&self.segments_path)?;
        segments.remove(&self.exclude);
        Ok(segments
            .into_iter()
            .map(|(uuid, path)| {
                (
                    uuid,
                    ListedSegment {
                        path,
                        writable: true,
                    },
                )
            })
            .collect())
    }
}

#[test]
fn follower_uses_injected_enumerator() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-enumerator")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let segments_path = dir.path().join(SEGMENTS_PATH);
    let all_segments = scan_segment_dirs(&segments_path).unwrap();
    assert!(!all_segments.is_empty());
    let hidden = *all_segments.keys().next().unwrap();

    // Baseline: the default (local) enumerator discovers every segment on disk.
    let baseline = open_follower(dir.path());
    assert_eq!(baseline.segments_count(), all_segments.len());

    // Injected enumerator hides one segment: the follower must track exactly what it reports, not
    // whatever happens to be on disk — proving discovery goes through the enumerator.
    let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        ExcludingEnumerator {
            segments_path,
            exclude: hidden,
        },
        ReadOnlyOpenOptions::default(),
        &EdgeScope::new(),
    )
    .unwrap();
    assert_eq!(follower.segments_count(), all_segments.len() - 1);

    // A live_reload still goes through the same enumerator, so the hidden segment stays hidden.
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(follower.segments_count(), all_segments.len() - 1);
}

/// `ManifestSegmentEnumerator` requires a manifest (it errors without one, rather than scanning) and
/// returns only the manifest's `active` segments.
#[test]
fn manifest_enumerator_requires_manifest() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-manifest")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    let segments_path = dir.path().join(SEGMENTS_PATH);
    let on_disk: HashSet<Uuid> = scan_segment_dirs(&segments_path)
        .unwrap()
        .into_keys()
        .collect();
    assert!(!on_disk.is_empty());

    let enumerator = ManifestSegmentEnumerator::new(MmapFs, dir.path());
    let manifest_path = segment_manifest_path(dir.path());

    // No manifest → error, not a directory scan.
    let _ = fs_err::remove_file(&manifest_path);
    assert!(enumerator.list_segments().is_err());

    // With a manifest, only its `active` segments are returned — here just one of the on-disk dirs.
    let active = *on_disk.iter().next().unwrap();
    fs_err::write(&manifest_path, format!(r#"{{"{active}":"active"}}"#)).unwrap();
    let from_manifest: HashSet<Uuid> = enumerator.list_segments().unwrap().into_keys().collect();
    assert_eq!(from_manifest, HashSet::from([active]));
}

/// With the `write_segment_manifest` flag enabled, the leader `EdgeShard` writes a manifest listing
/// its segments, and a follower opened over the same directory loads through it.
#[test]
fn leader_writes_manifest_and_follower_loads_it() {
    // Serverless mode implies `write_segment_manifest`, which the assertions
    // below rely on.
    init_serverless_feature_flags();
    assert!(common::flags::feature_flags().write_segment_manifest);

    let dir = tempfile::Builder::new()
        .prefix("edge-ro-manifest-write")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=100);
    leader.flush().unwrap();

    // The leader wrote a manifest listing every live segment.
    let manifest_path = segment_manifest_path(dir.path());
    assert!(
        manifest_path.exists(),
        "leader should write the segment manifest"
    );
    let on_disk: HashSet<Uuid> = scan_segment_dirs(&dir.path().join(SEGMENTS_PATH))
        .unwrap()
        .into_keys()
        .collect();
    let from_manifest: HashSet<Uuid> = ManifestSegmentEnumerator::new(MmapFs, dir.path())
        .list_segments()
        .unwrap()
        .into_keys()
        .collect();
    assert_eq!(from_manifest, on_disk);

    // The follower discovers and serves the data through the manifest.
    let follower = ReadOnlyEdgeShard::<MmapFile>::open_mmap(dir.path(), &EdgeScope::new()).unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 100);
}

fn assert_cancelled<T>(result: OperationResult<T>) {
    assert!(matches!(
        result,
        Err(segment::common::operation_error::OperationError::Cancelled { .. })
    ));
}

/// A directory-scanning [`SegmentEnumerator`] that, once armed, sets the shared stop flag from
/// inside `list_segments`: a deterministic way to cancel a live_reload right after discovery, once
/// it is under way but before any segment is loaded or swapped in.
struct CancelOnList {
    inner: LocalSegmentEnumerator,
    stopped: Arc<AtomicBool>,
    armed: Arc<AtomicBool>,
}

impl SegmentEnumerator for CancelOnList {
    fn list_segments(&self) -> OperationResult<HashMap<Uuid, ListedSegment>> {
        if self.armed.load(Ordering::Relaxed) {
            self.stopped.store(true, Ordering::Relaxed);
        }
        self.inner.list_segments()
    }
}

#[test]
fn open_rejects_a_cancelled_flag() {
    init_serverless_feature_flags();
    let dir = tempfile::tempdir().unwrap();
    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();

    let stopped = Arc::new(AtomicBool::new(true));
    let scope = EdgeScope::new().with_cancellation(stopped.clone());
    assert_cancelled(ReadOnlyEdgeShard::<MmapFile>::open(
        MmapFs,
        dir.path(),
        ReadOnlyOpenOptions::default(),
        &scope,
    ));
    assert_cancelled(ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        LocalSegmentEnumerator::new(dir.path()),
        ReadOnlyOpenOptions::default(),
        &scope,
    ));
    assert!(stopped.load(Ordering::Relaxed));

    // An unset flag opens exactly like the plain open and is left unset.
    let stopped = Arc::new(AtomicBool::new(false));
    let follower = ReadOnlyEdgeShard::<MmapFile>::open(
        MmapFs,
        dir.path(),
        ReadOnlyOpenOptions::default(),
        &EdgeScope::new().with_cancellation(stopped.clone()),
    )
    .unwrap();
    assert_eq!(exact_count(&follower), 10);
    assert_eq!(
        follower.segments_count(),
        ReadOnlyEdgeShard::<MmapFile>::open_mmap(dir.path(), &EdgeScope::new())
            .unwrap()
            .segments_count()
    );
    assert!(!stopped.load(Ordering::Relaxed));
}

#[test]
fn live_reload_rejects_a_cancelled_flag_and_keeps_serving() {
    let dir = tempfile::tempdir().unwrap();
    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();
    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 10);

    upsert(&leader, 11..=20);
    leader.flush().unwrap();

    let stopped = Arc::new(AtomicBool::new(true));
    let scope = EdgeScope::new().with_cancellation(stopped.clone());
    assert_cancelled(
        follower
            .with(&scope)
            .live_reload(LiveReloadOptions::default()),
    );
    assert!(stopped.load(Ordering::Relaxed));
    // Nothing was picked up, and the previous state is still served.
    assert_eq!(exact_count(&follower), 10);

    // A cancellation is scoped to its flag, not stored on the shard.
    let stopped = Arc::new(AtomicBool::new(false));
    let scope = EdgeScope::new().with_cancellation(stopped.clone());
    follower
        .with(&scope)
        .live_reload(LiveReloadOptions::default())
        .unwrap();
    assert!(!stopped.load(Ordering::Relaxed));
    assert_eq!(exact_count(&follower), 20);
    assert_eq!(scrolled_ids(&follower).len(), 20);
}

#[test]
fn cancellation_after_discovery_leaves_the_shard_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();

    let stopped = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(AtomicBool::new(false));
    let scope = EdgeScope::new().with_cancellation(stopped.clone());
    let follower = ReadOnlyEdgeShard::<MmapFile>::open_with_enumerator(
        MmapFs,
        dir.path(),
        CancelOnList {
            inner: LocalSegmentEnumerator::new(dir.path()),
            stopped: stopped.clone(),
            armed: armed.clone(),
        },
        ReadOnlyOpenOptions::default(),
        &scope,
    )
    .unwrap();
    assert_eq!(exact_count(&follower), 10);
    let segments_before = follower.segments_count();

    // New leader segments appear; the follower discovers them and is cancelled right after.
    upsert(&leader, 11..=30);
    leader.flush().unwrap();
    armed.store(true, Ordering::Relaxed);
    assert_cancelled(
        follower
            .with(&scope)
            .live_reload(LiveReloadOptions::default()),
    );
    assert!(stopped.load(Ordering::Relaxed));

    // The discovered segments were neither loaded nor swapped in.
    assert_eq!(follower.segments_count(), segments_before);
    assert_eq!(exact_count(&follower), 10);

    // The plain live_reload is unaffected by the earlier cancellation.
    armed.store(false, Ordering::Relaxed);
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 30);
}

/// A segment whose reload failed is reopened in place: it serves the leader's
/// current state, and later reloads continue from the reopened segment.
#[test]
fn failed_reload_reopens_segment() {
    let _scope = ambient::test_guard();
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-reopen")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    upsert(&leader, 1..=10);
    leader.flush().unwrap();
    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 10);

    upsert(&leader, 11..=20);
    leader.flush().unwrap();
    let segments: Vec<_> = {
        let holder = follower.segments.read();
        holder
            .uuids()
            .into_iter()
            .filter_map(|uuid| holder.segment_arc(&uuid))
            .collect()
    };
    for segment in segments {
        let injected = segment::common::operation_error::OperationError::service_error("injected");
        crate::read_only::load::reopen_after_failed_reload(
            &mut segment.write(),
            injected,
            &MmapFs,
            None,
            segment::id_tracker::delete_versions::DeleteGating::Immediate,
        )
        .unwrap();
    }
    assert_eq!(exact_count(&follower), 20);
    assert_follower_vectors(&follower, &[1, 20]);

    upsert(&leader, 21..=30);
    leader.flush().unwrap();
    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 30);
    assert_follower_vectors(&follower, &[30]);
}

pub(crate) fn tagged_points(ids: impl IntoIterator<Item = u64>) -> Vec<PointStructPersisted> {
    use segment::types::Payload;

    ids.into_iter()
        .map(|id| {
            let mut p = point(id);
            let payload = serde_json::json!({ "tag": format!("t{}", id % 3) });
            p.payload = Some(Payload::from(payload.as_object().unwrap().clone()));
            p
        })
        .collect()
}

fn tag_index_operation(create: bool) -> shard::operations::CollectionUpdateOperations {
    use segment::types::{PayloadFieldSchema, PayloadSchemaType};
    use shard::operations::{CollectionUpdateOperations, CreateIndex, FieldIndexOperations};

    let operation = if create {
        FieldIndexOperations::CreateIndex(CreateIndex {
            field_name: "tag".parse().unwrap(),
            field_schema: Some(PayloadFieldSchema::FieldType(PayloadSchemaType::Keyword)),
        })
    } else {
        FieldIndexOperations::DeleteIndex("tag".parse().unwrap())
    };
    CollectionUpdateOperations::FieldIndexOperation(operation)
}

/// DropIndex wipes a payload index's files in place while its segment stays listed. A
/// follower that loaded the index must drop it from memory before the point-delta reload,
/// or every later reload fails on the wiped files. CreateIndex on a surviving segment
/// must be picked up the same way.
#[test]
fn live_reload_follows_create_and_drop_of_a_loaded_index() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-payload-index")
        .tempdir()
        .unwrap();

    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    leader
        .update(PointOperation(UpsertPoints(PointsList(tagged_points(
            1..=20,
        )))))
        .unwrap();
    leader.update(tag_index_operation(true)).unwrap();
    leader.flush().unwrap();

    // The follower opens with the `tag` index loaded.
    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 20);

    for round in 0..3_u64 {
        // Drop, then write: the point-delta reload has new data to stage.
        leader.update(tag_index_operation(false)).unwrap();
        let ids = (21 + round * 10)..=(30 + round * 10);
        leader
            .update(PointOperation(UpsertPoints(PointsList(tagged_points(ids)))))
            .unwrap();
        leader.flush().unwrap();
        follower.live_reload(LiveReloadOptions::default()).unwrap();
        assert_eq!(exact_count(&follower), 30 + round as usize * 10);

        leader.update(tag_index_operation(true)).unwrap();
        leader.flush().unwrap();
        follower.live_reload(LiveReloadOptions::default()).unwrap();
    }
    assert_follower_vectors(&follower, &[1, 25, 50]);
}

/// Total number of points the follower's `tag` index reports, through an exact facet (served
/// from the field index, not from payload).
pub(crate) fn tag_facet_total(follower: &ReadOnlyEdgeShard<MmapFile>) -> usize {
    let mut request = crate::FacetRequest::new("tag".parse().unwrap());
    request.exact = true;
    follower
        .facet(request)
        .unwrap()
        .hits
        .iter()
        .map(|hit| hit.count)
        .sum()
}

/// DropIndex + CreateIndex of the same field with the same schema, with no follower reload in
/// between (e.g. both replayed from the WAL when the leader restarts), recreates the index files
/// at the same path. The follower's config diff sees an unchanged index, so it must notice the
/// replaced files on its own: reading them through the mapping of the old, deleted file would
/// fault past that file's end (SIGBUS) or serve its stale contents.
#[test]
fn live_reload_follows_an_index_recreated_with_the_same_schema() {
    let dir = tempfile::Builder::new()
        .prefix("edge-ro-recreated-index")
        .tempdir()
        .unwrap();

    // The index is created before any point carries the field: its value files are empty.
    let leader = EdgeShard::new(dir.path(), test_config()).unwrap();
    leader
        .update(PointOperation(UpsertPoints(PointsList(
            (1..=10).map(point).collect(),
        ))))
        .unwrap();
    leader.update(tag_index_operation(true)).unwrap();
    leader.flush().unwrap();

    let follower = open_follower(dir.path());
    assert_eq!(exact_count(&follower), 10);
    assert_eq!(tag_facet_total(&follower), 0);

    // Drop and recreate the index around a write, and flush once: the follower only ever sees
    // the same index config, backed by new files.
    leader.update(tag_index_operation(false)).unwrap();
    leader
        .update(PointOperation(UpsertPoints(PointsList(tagged_points(
            11..=40,
        )))))
        .unwrap();
    leader.update(tag_index_operation(true)).unwrap();
    leader.flush().unwrap();

    follower.live_reload(LiveReloadOptions::default()).unwrap();
    assert_eq!(exact_count(&follower), 40);
    assert_eq!(tag_facet_total(&follower), 30);
}

mod fully_indexed;
mod optimize_payload_schema;
