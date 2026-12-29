import concurrent.futures
import pathlib
import requests
from typing import Any

from .assertions import *
from .fixtures import *
from .utils import *

COLLECTION = "test_collection"

@pytest.mark.parametrize(
    # bootstrap_points - upsert points when creating collection on write peer
    #                    (useful when used with `recove_read = True`)
    #
    # recover_read     - bootstrap read peer by recovering collection snapshot from write peer
    #                    (ensures segment IDs and points on both peers are *exactly* the same)
    #
    # append_points    - append *new* points to write peer
    #                    (this should modify appendable segments on write peer)
    #
    # update_points    - update (if > 0) or delete (if < 0) *existing* points on write peer
    #                    (this should modify indexed segments on write peer)

    "bootstrap_points, recover_read, append_points, update_points",
    [
        # Test "full" recovery:
        #
        # - new collection is created on read peer (`recover_read = False`)
        #   - collection exists on both peers, but it's empty on read peer and segment IDs are different
        # - partial snapshot recovered on read peer
        #   - because segments are different between peers, partial snapshot should act as regular shard snapshot
        #   - e.g., include every segment and every file from write peer, and replace all segments on read peer
        # - `append_points`/`update_points` are meaningless in this test case
        (0,   False, 0,  0),
        (100, False, 0,  0),

        # Test "empty" recovery:
        #
        # - read peer bootstrapped from write peer (`recover_read = True`)
        #   - collection is *exactly* the same on both peers: same points and segment IDs
        # - no changes on write peer (`append_points = 0` and `update_points = 0`)
        # - partial snapshot recovered on read peer
        #   - because there were no changes on write peer, the snapshot should be "empty"
        #   - e.g., all segments should only include `segment_manifest.json`, but no data files,
        #     no segments should be removed or changed on read peer
        (0,   True,  0,  0),
        (100, True,  0,  0),

        # Test appendable segments recovery:
        #
        # - read peer bootstrapped from write peer (`recover_read = True`)
        #   - collection is *exactly* the same on both peers: same points and segment IDs
        # - new points appended on write peer (`append_points = 5`)
        # - partial snapshot recovered on read peer
        #   - only appendable segments should be included in partial snapshot, immutable segments
        #     should be empty (e.g., only contain `segment_manifest.json`, but no data files)
        (0,   True,  5,  0),
        (100, True,  5,  0),

        # Test immutable segments recovery:
        #
        # - read peer bootstrapped from write peer (`recover_read = True`)
        #   - collection is *exactly* the same on both peers: same points and segment IDs
        # - indexed points updated/deleted on write peer (`update_points != 0`)
        # - partial snapshot recovered on read peer
        #   - only immutable segments should be included in partial snapshot, appendable segments
        #     should be empty (e.g., only contain `segment_manifest.json`, but no data files)
        (100, True,  0,  5),
        (100, True,  0, -5),
    ]
)
def test_partial_snapshot(
    tmp_path: pathlib.Path,
    bootstrap_points: int,
    recover_read: bool,
    append_points: int,
    update_points: int,
):
    assert_project_root()

    # Wait for the write peer to finish indexing before the recover_read
    # collection snapshot is taken. Otherwise the snapshot can capture a
    # mid-optimization appendable segment that the write peer later drops;
    # partial recovery merges into the read peer and preserves that leftover,
    # so assert_files_consistency fails (see test_partial_snapshot[100-True-0--5]).
    write_peer, read_peer = bootstrap_peers(
        tmp_path,
        bootstrap_points = bootstrap_points,
        recover_read = recover_read,
        wait_for_green = True,
    )

    if recover_read:
        # Same race as test_partial_snapshot_empty: after collection-snapshot
        # recovery, async optimization on the read peer can reshape segments
        # before we take the partial snapshot.
        wait_collection_green(read_peer, COLLECTION)

    if append_points > 0:
        upsert(write_peer, append_points, offset = bootstrap_points)

    if update_points > 0:
        upsert(write_peer, update_points)

    if update_points < 0:
        delete(write_peer, -update_points)

    if append_points > 0 or update_points != 0:
        # Mutations (especially appends with indexing_threshold=1) can start
        # another optimization; wait so the partial snapshot is not mid-opt.
        wait_collection_green(write_peer, COLLECTION)

    before = partial_snapshot_telemetry(read_peer)
    recovered = recover_partial_snapshot_from(read_peer, write_peer)
    assert_consistency(read_peer, write_peer)

    # Every applied partial snapshot is counted, with the bytes downloaded from the write peer.
    # An empty one (nothing changed on the write peer) is not.
    after = partial_snapshot_telemetry(read_peer)
    if recovered:
        assert after['recoveries_count'] == before['recoveries_count'] + 1
        assert after['recoveries_received_bytes'] > before['recoveries_received_bytes']
    else:
        assert after['recoveries_count'] == before['recoveries_count']
        assert after['recoveries_received_bytes'] == before['recoveries_received_bytes']

@pytest.mark.parametrize("wait", [True, False])
def test_partial_snapshot_recovery_lock(tmp_path: pathlib.Path, wait: bool):
    assert_project_root()

    # The write peer sleeps while creating the partial snapshot, so the read peer holds its recovery
    # lock at least that long and the concurrent requests below are rejected deterministically
    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 1_000, write_env = {
        "QDRANT__STAGING__SNAPSHOT_SHARD_CLOCKS_DELAY": "3",
    })

    executor = concurrent.futures.ThreadPoolExecutor(max_workers = 3)
    futures = [executor.submit(try_recover_partial_snapshot_from, read_peer, write_peer, wait = wait) for _ in range(3)]
    responses = [future.result() for future in concurrent.futures.as_completed(futures)]

    # Single partial snapshot recovery request allowed at the same time
    assert any(response.status_code == 503 for response in responses), "Subsequent partial snapshot recovery requests have to be rejected during partial snapshot recovery"

def test_partial_snapshot_read_lock(tmp_path: pathlib.Path):
    assert_project_root()

    # The read peer holds the search lock at least this long while applying the partial snapshot,
    # so the searches below are rejected deterministically
    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 1_000, read_env = {
        "QDRANT__STAGING__PARTIAL_SNAPSHOT_RECOVERY_DELAY": "3",
    })

    executor = concurrent.futures.ThreadPoolExecutor(max_workers = 1)
    recover_future = executor.submit(recover_partial_snapshot_from, read_peer, write_peer)

    is_search_rejected = False
    while not recover_future.done():
        response = try_search_random(read_peer)

        # Shard is unavailable during partial snapshot recovery
        if response.status_code == 500:
            is_search_rejected = True
            break

    assert is_search_rejected, "Search requests have to be rejected during partial snapshot recovery"

def test_partial_snapshot_empty(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 1000, recover_read= True, wait_for_green = True)

    # Wait for the read peer to settle too: an async optimization reshaping its
    # segments after recovery would make its manifest diverge from the write
    # peer's files, turning the expected empty (304) partial snapshot into a 200.
    wait_collection_green(read_peer, COLLECTION)

    # Collection snapshot doesn't affect partial snapshot recovery timestamp
    recovery_ts = get_telemetry_collections(read_peer)[0]['shards'][0]['partial_snapshot']['recovery_timestamp']
    assert recovery_ts == 0

    # The read peer was recovered from a collection snapshot of the write peer, and applied no
    # updates of its own since: it shares the write peer's visible generations
    read_manifest = get_snapshot_manifest(read_peer)
    write_manifest = get_snapshot_manifest(write_peer)
    assert len(read_manifest["generations"]) == 1
    assert read_manifest["generations"] == write_manifest["generations"]

    # Ensure that both replicas are in sync (because of collection snapshot) and new partial snapshots are empty
    resp = create_partial_snapshot(write_peer, shard = 0, manifest = read_manifest)
    assert_http_not_modified(resp)

    # The manifest format before generations, a bare map of segments, isn't accepted
    resp = create_partial_snapshot(write_peer, shard = 0, manifest = read_manifest["segments"])
    assert resp.status_code == 400

    recovered = recover_partial_snapshot_from(read_peer, write_peer, shard = 0)
    assert not recovered

    # recovery ts should be updated despite empty partial snapshot
    recovery_ts = get_telemetry_collections(read_peer)[0]['shards'][0]['partial_snapshot']['recovery_timestamp']
    assert recovery_ts > 0

    # but nothing was received and applied, so it isn't counted
    telemetry = partial_snapshot_telemetry(read_peer)
    assert telemetry['recoveries_count'] == 0
    assert telemetry['recoveries_received_bytes'] == 0

def test_partial_snapshot_upload_counted(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 100, recover_read = True, wait_for_green = True)
    wait_collection_green(read_peer, COLLECTION)

    upsert(write_peer, 100, offset = 100)
    wait_collection_green(write_peer, COLLECTION)

    resp = create_partial_snapshot(write_peer, shard = 0, manifest = get_snapshot_manifest(read_peer))
    assert_http_ok(resp)
    snapshot = resp.content
    assert len(snapshot) > 0

    resp = requests.post(
        f"{read_peer}/collections/{COLLECTION}/shards/0/snapshot/partial/recover",
        params = { "wait": "true" },
        files = { "snapshot": ("partial.snapshot", snapshot, "application/octet-stream") },
    )
    assert_http_ok(resp)
    assert_consistency(read_peer, write_peer)

    # An uploaded partial snapshot counts with its size as received
    telemetry = partial_snapshot_telemetry(read_peer)
    assert telemetry['recoveries_count'] == 1
    assert telemetry['recoveries_received_bytes'] == len(snapshot)

def test_partial_snapshot_update_payload_index_schema(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer, read_peer = bootstrap_peers(tmp_path, shards = 2, bootstrap_points = 1_000)

    # Enable strict mode on read peer
    update_collection_parameters(read_peer, {
        "strict_mode_config": {
            "enabled": True,
            "unindexed_filtering_retrieve": False,
        }
    })

    # Crete field index on write peer
    create_field_index(write_peer, "city", "keyword")

    # Recover shard 0 on read peer
    # Expect filtered query to fail, because field index does not exist on shard 1 yet
    recover_partial_snapshot_from(read_peer, write_peer, shard = 0)
    resp = try_query_by_field(read_peer, "city", "London")
    assert resp.status_code == 400

    # Recover shard 1 on read peer
    # Expect filtered query to succeed, because field index exists on both shards
    recover_partial_snapshot_from(read_peer, write_peer, shard = 1)
    resp = try_query_by_field(read_peer, "city", "London")
    assert_http_ok(resp)

def test_partial_snapshot_recreate_payload_field_index(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 1_000, wait_for_green=True)

    # Enable strict mode on read peer
    update_collection_parameters(read_peer, {
        "strict_mode_config": {
            "enabled": True,
            "unindexed_filtering_retrieve": False,
        }
    })

    # Create field index *with range filters disabled* on write peer
    create_field_index(write_peer, "magic", {
        "type": "integer",
        "range": False,
    })

    # Recover read peer
    # Expect filtered query to fail, because range index does not exist yet
    recover_partial_snapshot_from(read_peer, write_peer)
    resp = try_query_by_range(read_peer, "magic", 42, 69)
    assert resp.status_code == 400

    # Recreate field index *with range filters enabled* on write peer
    create_field_index(write_peer, "magic", "integer")

    # Recover read peer
    # Expect filtered query to succeed, because range index exists now
    recover_partial_snapshot_from(read_peer, write_peer)
    resp = try_query_by_range(read_peer, "magic", 42, 69)
    assert_http_ok(resp)


def test_partial_snapshot_from_diverged_writer(tmp_path: pathlib.Path):
    assert_project_root()

    # W1 and W2 are separate write clusters. W2 is created from a shard snapshot of W1, and the
    # reader starts from a collection snapshot of W1.
    w1 = bootstrap_write_peer(tmp_path, bootstrap_points = 100, wait_for_green = True)

    w2 = bootstrap_peer(tmp_path / "write2", 36331, "write2_")
    bootstrap_collection(w2)
    recover_shard_snapshot(w2, create_shard_snapshot(w1))
    wait_collection_green(w2, COLLECTION)
    assert_point_consistency(w1, w2)

    read_peer = bootstrap_read_peer(tmp_path, recover_from_url = w1)
    wait_collection_green(read_peer, COLLECTION)

    # Keep the indexed segment from before the fork on every peer, so that a rewind has files to
    # keep: optimizations would rewrite all segments after the fork
    for peer in [w1, w2, read_peer]:
        update_collection_parameters(peer, { "optimizers_config": { "max_optimization_threads": 0 } })

    # The writers diverge: both add different points to the appendable segment they share. W1
    # applies more updates, so a plain version comparison would treat the reader's files from W1
    # as newer than W2's.
    upsert(w2, 10, offset = 1000)
    upsert(w1, 30, offset = 2000)
    assert scroll_points(w1) != scroll_points(w2)

    # The reader follows W1, past the point where W2 was created
    recover_partial_snapshot_from(read_peer, w1)
    assert_consistency(w1, read_peer)

    # Then it switches to W2. It rewinds to where W2 was created, which is still less than a full
    # copy.
    manifest = get_snapshot_manifest(read_peer)
    partial_size = partial_snapshot_size(w2, manifest)
    full_size = partial_snapshot_size(w2, EMPTY_MANIFEST)
    assert 0 < partial_size < full_size

    recover_partial_snapshot_from(read_peer, w2)
    assert_consistency(w2, read_peer)

    # The reader now shares W2's history
    assert get_snapshot_manifest(read_peer)["generations"] == get_snapshot_manifest(w2)["generations"]

def test_partial_snapshot_after_full_snapshot(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer = bootstrap_write_peer(tmp_path, bootstrap_points = 100, wait_for_green = True)

    # The reader is restored from a full shard snapshot of the writer, so it shares the writer's
    # history up to the snapshot
    read_peer = bootstrap_peer(tmp_path / "read", 63331, "read_")
    bootstrap_collection(read_peer)
    recover_shard_snapshot(read_peer, create_shard_snapshot(write_peer))
    wait_collection_green(read_peer, COLLECTION)
    assert get_snapshot_manifest(read_peer)["generations"] == get_snapshot_manifest(write_peer)["generations"]

    # Its next sync is forward: only the changes since the snapshot are sent
    upsert(write_peer, 5, offset = 100)
    wait_collection_green(write_peer, COLLECTION)

    manifest = get_snapshot_manifest(read_peer)
    assert 0 < partial_snapshot_size(write_peer, manifest) < partial_snapshot_size(write_peer, EMPTY_MANIFEST)

    recover_partial_snapshot_from(read_peer, write_peer)
    assert_consistency(write_peer, read_peer)


def bootstrap_peers(tmp: pathlib.Path, shards = 1, bootstrap_points = 0, recover_read = False, wait_for_green = False, write_env = None, read_env = None):
    write_peer = bootstrap_write_peer(tmp, shards, bootstrap_points, wait_for_green=wait_for_green, env=write_env)
    read_peer = bootstrap_read_peer(tmp, shards, write_peer if recover_read else None, env=read_env)
    return write_peer, read_peer

def bootstrap_write_peer(tmp: pathlib.Path, shards = 1, bootstrap_points = 0, wait_for_green = False, env = None):
    write_peer = bootstrap_peer(tmp / "write", 6331, "write_", env)
    bootstrap_collection(write_peer, shards, bootstrap_points)
    if wait_for_green:
        wait_collection_green(write_peer, collection_name=COLLECTION)
    return write_peer

def bootstrap_read_peer(tmp: pathlib.Path, shards = 1, recover_from_url: str | None = None, env = None):
    read_peer = bootstrap_peer(tmp / "read", 63331, "read_", env)

    if recover_from_url is None:
        bootstrap_collection(read_peer, shards)
    else:
        recover_collection(read_peer, recover_from_url)

    return read_peer

def bootstrap_peer(path: pathlib.Path, port: int, log_file_prefix = "", extra_env = None):
    path.mkdir(exist_ok = True)

    config = {
        "QDRANT__LOG_LEVEL": "debug,collection::common::file_utils=trace",
        **(extra_env or {}),
    }

    uris, _, _ = start_cluster(path, 1, port_seed = port, extra_env = config, log_file_prefix = log_file_prefix)

    return uris[0]

def bootstrap_collection(peer_url, shards = 1, bootstrap_points = 0):
    create_collection(
        peer_url,
        shard_number = shards,
        replication_factor = 1,
        default_segment_number = 1,
        indexing_threshold = 1,
        sparse_vectors = False,
    )

    wait_collection_exists_and_active_on_all_peers(COLLECTION, [peer_url])

    if bootstrap_points > 0:
        upsert(peer_url, bootstrap_points)

def recover_collection(peer_url: str, recover_from_url: str):
    snapshot_url = create_collection_snapshot(recover_from_url)
    recover_collection_snapshot(peer_url, snapshot_url)

    assert_point_consistency(peer_url, recover_from_url)

def create_collection_snapshot(peer_url: str):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/snapshots")
    assert_http_ok(resp)

    snapshot_name = resp.json()["result"]["name"]
    snapshot_url = f"{peer_url}/collections/{COLLECTION}/snapshots/{snapshot_name}"
    return snapshot_url

def recover_collection_snapshot(peer_url: str, snapshot_url: str):
    resp = requests.put(
        f"{peer_url}/collections/{COLLECTION}/snapshots/recover",
        json = { "location": snapshot_url },
    )
    assert_http_ok(resp)

    return resp.json()["result"]

def recover_partial_snapshot_from(peer_url: str, recover_peer_url: str, shard = 0, wait = True):
    resp = try_recover_partial_snapshot_from(peer_url, recover_peer_url, shard, wait)
    assert_http_ok(resp)

    return resp.json()["result"]

def try_recover_partial_snapshot_from(peer_url: str, recover_peer_url: str, shard = 0, wait = True):
    resp = requests.post(
        f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshot/partial/recover_from?wait={'true' if wait else 'false'}",
        json = { "peer_url": recover_peer_url },
    )

    return resp

def test_partial_snapshot_metrics(tmp_path: pathlib.Path):
    assert_project_root()

    flag = { "QDRANT__FEATURE_FLAGS__CROSS_REGION_READ_WRITE_SEGREGATION": "true" }
    # The development config enables all feature flags, this one included
    no_flags = { "QDRANT__FEATURE_FLAGS__ALL": "false" }
    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 100, recover_read = True, wait_for_green = True, write_env = no_flags, read_env = flag)
    wait_collection_green(read_peer, COLLECTION)

    upsert(write_peer, 100, offset = 100)
    wait_collection_green(write_peer, COLLECTION)
    assert recover_partial_snapshot_from(read_peer, write_peer)

    telemetry = partial_snapshot_telemetry(read_peer)
    labels = f'{{id="{COLLECTION}",shard="0"}}'
    metrics = get_metrics_lines(read_peer)
    assert f"collection_partial_snapshot_recoveries_total{labels} 1" in metrics
    assert f"collection_partial_snapshot_recovered_bytes_total{labels} {telemetry['recoveries_received_bytes']}" in metrics
    assert f"collection_partial_snapshot_last_recovery_timestamp_seconds{labels} {telemetry['recovery_timestamp']}" in metrics

    # Without the flag, the write peer reports none of them
    assert not any("collection_partial_snapshot_" in line for line in get_metrics_lines(write_peer))

    # Recovery attempts are only in telemetry with the flag
    assert "consecutive_failed_recoveries" in partial_snapshot_telemetry(read_peer)
    assert "last_recovery_attempt" in partial_snapshot_telemetry(read_peer)
    assert "consecutive_failed_recoveries" not in partial_snapshot_telemetry(write_peer)
    assert "last_recovery_attempt" not in partial_snapshot_telemetry(write_peer)

    # Peers don't send them to each other, so cluster telemetry leaves them out
    resp = requests.get(f"{read_peer}/cluster/telemetry", params = { "details_level": 6 })
    assert_http_ok(resp)
    replicas = resp.json()['result']['collections'][COLLECTION]['shards'][0]['replicas']
    partial_snapshot = next(r['partial_snapshot'] for r in replicas if 'partial_snapshot' in r)
    assert partial_snapshot['recoveries_count'] > 0
    assert "consecutive_failed_recoveries" not in partial_snapshot
    assert "last_recovery_attempt" not in partial_snapshot

def test_partial_snapshot_consecutive_failed_recoveries(tmp_path: pathlib.Path):
    assert_project_root()

    write_peer, read_peer = bootstrap_peers(tmp_path, bootstrap_points = 100, recover_read = True, wait_for_green = True)
    wait_collection_green(read_peer, COLLECTION)

    # Every failed recovery counts and updates the time of the last attempt,
    # but not the time of the last successful recovery
    for failed in range(1, 3):
        # Nothing listens on this port
        resp = try_recover_partial_snapshot_from(read_peer, "http://127.0.0.1:1")
        assert not resp.ok

        telemetry = partial_snapshot_telemetry(read_peer)
        assert telemetry['consecutive_failed_recoveries'] == failed
        assert telemetry['last_recovery_attempt'] > 0
        assert telemetry['recovery_timestamp'] == 0

    # The replica is up to date, so the snapshot is empty, which is still a success
    assert not recover_partial_snapshot_from(read_peer, write_peer)
    telemetry = partial_snapshot_telemetry(read_peer)
    assert telemetry['consecutive_failed_recoveries'] == 0
    assert telemetry['recovery_timestamp'] >= telemetry['last_recovery_attempt']

    resp = try_recover_partial_snapshot_from(read_peer, "http://127.0.0.1:1")
    assert not resp.ok
    assert partial_snapshot_telemetry(read_peer)['consecutive_failed_recoveries'] == 1

    # Applying a snapshot resets the count too
    upsert(write_peer, 100, offset = 100)
    wait_collection_green(write_peer, COLLECTION)
    assert recover_partial_snapshot_from(read_peer, write_peer)
    assert partial_snapshot_telemetry(read_peer)['consecutive_failed_recoveries'] == 0

def get_metrics_lines(peer_url: str) -> list[str]:
    resp = requests.get(f"{peer_url}/metrics")
    assert_http_ok(resp)
    return resp.text.splitlines()

def partial_snapshot_telemetry(peer_url: str, shard = 0) -> dict:
    shards = get_telemetry_collections(peer_url)[0]['shards']
    return next(s for s in shards if s['id'] == shard)['partial_snapshot']

def create_partial_snapshot(peer_url: str, shard = 0, manifest = Any):
    resp = requests.post(
        f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshot/partial/create",
        json = manifest,
    )

    return resp

# Manifest of a reader without segments: the writer sends everything
EMPTY_MANIFEST = { "segments": {} }

def partial_snapshot_size(peer_url: str, manifest: Any, shard = 0) -> int:
    """Size of the partial snapshot `peer_url` creates for `manifest`. An empty manifest gets everything."""
    resp = create_partial_snapshot(peer_url, shard = shard, manifest = manifest)
    assert_http_ok(resp)

    return len(resp.content)

def create_shard_snapshot(peer_url: str, shard = 0):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshots")
    assert_http_ok(resp)

    snapshot_name = resp.json()["result"]["name"]
    return f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshots/{snapshot_name}"

def recover_shard_snapshot(peer_url: str, snapshot_url: str, shard = 0):
    resp = requests.put(
        f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshots/recover",
        json = { "location": snapshot_url },
    )
    assert_http_ok(resp)

def get_snapshot_manifest(peer_url: str, shard = 0):
    resp = requests.get(f"{peer_url}/collections/{COLLECTION}/shards/{shard}/snapshot/partial/manifest")
    assert_http_ok(resp)

    return resp.json()["result"]

def update_collection_parameters(peer_url: str, parameters: Any):
    resp = requests.patch(f"{peer_url}/collections/{COLLECTION}", json = parameters)
    assert_http_ok(resp)

def create_field_index(peer_url: str, key: str, schema: Any):
    resp = requests.put(f"{peer_url}/collections/{COLLECTION}/index?wait=true", json = {
        "field_name": key,
        "field_schema": schema,
    })
    assert_http_ok(resp)


def assert_consistency(write_peer: str, read_peer: str):
    assert_files_consistency(write_peer, read_peer)
    assert_point_consistency(write_peer, read_peer)

def assert_files_consistency(write_peer: str, read_peer: str):
    assert discard_file_versions(get_snapshot_manifest(write_peer)) == discard_file_versions(get_snapshot_manifest(read_peer))

def discard_file_versions(snapshot_manifest: Any):
    # Generations may differ between the replicas: compare segments only
    segments = snapshot_manifest['segments']

    for _, segment_manifest in segments.items():
        segment_manifest['files'] = set(segment_manifest.pop('file_versions').keys())

    return segments

def assert_point_consistency(write_peer: str, read_peer: str):
    assert scroll_points(write_peer) == scroll_points(read_peer)

def scroll_points(peer_url: str):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/points/scroll", json = {
        "limit": 1000000,
        "with_vectors": True,
        "with_payload": True,
    })
    assert_http_ok(resp)

    points = resp.json()["result"]["points"]
    points = { point["id"]: point for point in points }

    return points


def upsert(peer_url: str, points: int, offset = 0):
    upsert_random_points(peer_url, points, offset = offset, batch_size = 10, with_sparse_vector = False)

def delete(peer_url: str, until_id: int, from_id = 0):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/points/delete?wait=true", json = {
        "points": list(range(from_id, until_id)),
    })
    assert_http_ok(resp)

def try_search_random(peer_url: str):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/points/search", json = {
        "vector": random_dense_vector(),
        "limit": 10,
        "with_vectors": True,
        "with_payload": True,
    })

    return resp

def try_query_by_field(peer_url: str, key: str, value: Any):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/points/query", json = {
        "filter": {
            "must": {
                "key": key,
                "match": {
                    "value": value,
                }
            }
        }
    })

    return resp

def try_query_by_range(peer_url: str, key: str, min: int, max: int):
    resp = requests.post(f"{peer_url}/collections/{COLLECTION}/points/query", json = {
        "filter": {
            "must": {
                "key": key,
                "range": {
                    "gte": min,
                    "lte": max,
                }
            }
        }
    })

    return resp
