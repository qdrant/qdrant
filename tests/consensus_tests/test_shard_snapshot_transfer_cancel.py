import multiprocessing
import pathlib
from time import sleep

from .fixtures import upsert_random_points, create_collection
from .utils import *

N_PEERS = 3
N_SHARDS = 3
N_REPLICA = 1
COLLECTION_NAME = "test_collection"

# Upper bound for an abort to take effect on the receiver, measured from the abort request
CANCEL_TIMEOUT_SEC = 3


def update_points_in_loop(peer_url, collection_name, offset=0, throttle=False, duration=None):
    start = time.time()
    limit = 3

    while True:
        upsert_random_points(peer_url, limit, collection_name, offset=offset)
        offset += limit

        if throttle:
            sleep(0.1)
        if duration is not None and (time.time() - start) > duration:
            break


def run_update_points_in_background(peer_url, collection_name, init_offset=0, throttle=False, duration=None):
    p = multiprocessing.Process(target=update_points_in_loop, args=(peer_url, collection_name, init_offset, throttle, duration))
    p.start()
    return p


def stop_processes(processes):
    for p in processes:
        p.kill()
    for p in processes:
        p.join()


def get_commit(peer_api_uri: str) -> int:
    return get_cluster_info(peer_api_uri)["raft_info"]["commit"]


def has_applied_commit(peer_api_uri: str, commit: int) -> bool:
    raft_info = get_cluster_info(peer_api_uri)["raft_info"]
    return raft_info["commit"] >= commit and raft_info["pending_operations"] == 0


def get_local_shard_state(peer_api_uri: str, shard_id: int) -> Optional[str]:
    """State of the local replica of `shard_id` on the peer, `None` if the peer has none"""
    local_shards = get_collection_cluster_info(peer_api_uri, COLLECTION_NAME)["local_shards"]
    states = [shard["state"] for shard in local_shards if shard["shard_id"] == shard_id]
    assert len(states) <= 1, local_shards
    return states[0] if states else None


def get_transfer_peers(peer_api_uris: [str]) -> Tuple[int, int, int]:
    """Pick a shard on the first peer and the last peer as a receiver that has no replica of it"""
    sender_info = get_collection_cluster_info(peer_api_uris[0], COLLECTION_NAME)
    receiver_info = get_collection_cluster_info(peer_api_uris[-1], COLLECTION_NAME)

    shard_id = sender_info['local_shards'][0]['shard_id']
    assert get_local_shard_state(peer_api_uris[-1], shard_id) is None, receiver_info

    return sender_info['peer_id'], receiver_info['peer_id'], shard_id


def request_transfer(peer_api_uri: str, operation: str, shard_id: int, from_peer_id: int, to_peer_id: int):
    transfer = {
        "shard_id": shard_id,
        "from_peer_id": from_peer_id,
        "to_peer_id": to_peer_id,
    }
    if operation != "abort_transfer":
        transfer["method"] = "snapshot"

    r = requests.post(f"{peer_api_uri}/collections/{COLLECTION_NAME}/cluster", json={operation: transfer})
    assert_http_ok(r)


def get_point_counts(peer_api_uris: [str]) -> List[int]:
    counts = []
    for uri in peer_api_uris:
        r = requests.post(
            f"{uri}/collections/{COLLECTION_NAME}/points/count", json={
                "exact": True
            }
        )
        assert_http_ok(r)
        counts.append(r.json()["result"]['count'])
    return counts


def point_counts_match(peer_api_uris: [str]) -> bool:
    # A failed count request must not end the wait early, retry it instead
    try:
        return len(set(get_point_counts(peer_api_uris))) == 1
    except Exception as e:
        print(f"Failed to get point counts, retrying: {e}")
        return False


def assert_consistent_point_counts(peer_api_uris: [str], expected_count: Optional[int] = None):
    # Upserts sent before the upload processes stopped can still be applying
    try:
        wait_for(point_counts_match, peer_api_uris)
    except Exception:
        # Timed out, the assert below reports the counts
        print_clusters_info(peer_api_uris)

    counts = get_point_counts(peer_api_uris)
    assert len(set(counts)) == 1, counts
    if expected_count is not None:
        assert counts[0] == expected_count, counts


# Replicate a shard, abort the transfer right away and replicate it again
# Test that the second transfer completes and data on all nodes is consistent
def test_shard_snapshot_transfer_cancel(tmp_path: pathlib.Path):
    assert_project_root()

    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_api_uris[0], shard_number=N_SHARDS, replication_factor=N_REPLICA)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME,
        peer_api_uris=peer_api_uris
    )

    # Insert some initial number of points
    upsert_random_points(peer_api_uris[0], 100)

    from_peer_id, to_peer_id, shard_id = get_transfer_peers(peer_api_uris)

    request_transfer(peer_api_uris[0], "replicate_shard", shard_id, from_peer_id, to_peer_id)
    request_transfer(peer_api_uris[0], "abort_transfer", shard_id, from_peer_id, to_peer_id)
    request_transfer(peer_api_uris[0], "replicate_shard", shard_id, from_peer_id, to_peer_id)

    # Wait for end of shard transfer, then for all peers to apply its result
    wait_for_collection_shard_transfers_count(peer_api_uris[0], COLLECTION_NAME, 0)
    wait_for_same_applied_commit(peer_api_uris)

    # The receiver now has an active replica of the shard, next to its own shard
    assert get_local_shard_state(peer_api_uris[-1], shard_id) == "Active"
    assert get_collection_local_shards_count(peer_api_uris[-1], COLLECTION_NAME) == 2
    for uri in peer_api_uris:
        assert check_all_replicas_active(uri, COLLECTION_NAME)

    assert_consistent_point_counts(peer_api_uris, expected_count=100)


# Move a shard while a fast stream of updates is sent to the cluster and abort the transfer
#
# The queue proxy cannot keep up with forwarding all updates to the receiving
# node. Aborting the transfer must still take effect on the receiver within
# `CANCEL_TIMEOUT_SEC`.
#
# Test that the sender keeps its shard, the receiver drops its partial one, and
# data on all nodes is consistent
def test_shard_snapshot_transfer_cancel_during_updates(tmp_path: pathlib.Path):
    assert_project_root()

    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_api_uris[0], shard_number=N_SHARDS, replication_factor=N_REPLICA)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME,
        peer_api_uris=peer_api_uris
    )

    # Batch the insert to avoid flaky healthcheck timeouts under CI load (#9261).
    upsert_random_points(peer_api_uris[0], 10000, batch_size=1000)

    from_peer_id, to_peer_id, shard_id = get_transfer_peers(peer_api_uris)

    # Start pushing points to the cluster
    upload_processes = [
        run_update_points_in_background(peer_api_uris[0], COLLECTION_NAME, init_offset=100),
        run_update_points_in_background(peer_api_uris[1], COLLECTION_NAME, init_offset=10000),
        run_update_points_in_background(peer_api_uris[2], COLLECTION_NAME, init_offset=20000),
    ]

    try:
        request_transfer(peer_api_uris[0], "move_shard", shard_id, from_peer_id, to_peer_id)
    finally:
        # Stop right away: with a longer stream of updates the snapshot transfer would
        # never get through, and the processes must not outlive a failed request
        stop_processes(upload_processes)

    cancel_at = time.monotonic()
    request_transfer(peer_api_uris[0], "abort_transfer", shard_id, from_peer_id, to_peer_id)

    # The abort request returns once peer 0 applied it, the receiver can lag behind. It may
    # still be applying the transfer start, which creates the local shard before registering
    # the transfer. Wait for the receiver to apply everything peer 0 committed, the abort included.
    abort_commit = get_commit(peer_api_uris[0])
    wait_for(has_applied_commit, peer_api_uris[-1], abort_commit)
    wait_for_collection_shard_transfers_count(peer_api_uris[-1], COLLECTION_NAME, 0)

    # Cancellation must take effect on the receiver within the time limit
    cancel_duration = time.monotonic() - cancel_at
    assert cancel_duration <= CANCEL_TIMEOUT_SEC, f"cancellation took {cancel_duration:.2f}s"

    # The sender keeps its shard, the receiver dropped the partial one
    assert get_local_shard_state(peer_api_uris[0], shard_id) == "Active"
    assert get_local_shard_state(peer_api_uris[-1], shard_id) is None
    assert get_collection_local_shards_count(peer_api_uris[-1], COLLECTION_NAME) == 1

    # Point counts must be consistent across nodes once all of them applied the abort
    wait_for_same_applied_commit(peer_api_uris)
    for uri in peer_api_uris:
        assert check_all_replicas_active(uri, COLLECTION_NAME)
    assert_consistent_point_counts(peer_api_uris)
