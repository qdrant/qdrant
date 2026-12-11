"""An aborted resharding-down marks the receiver shards, a background cleaner removes the copies."""

import pathlib

from .fixtures import create_collection, upsert_random_points
from .test_resharding import abort_resharding, count_local_points, start_resharding
from .utils import *

COLLECTION = "test_resharding_down_abort_cleanup"
RECEIVER, REMOVED = 0, 1
POINTS, COPIES = 100, 200


def start_resharding_with_copies(peer_uris: list[str]):
    create_collection(peer_uris[0], collection=COLLECTION, shard_number=2, replication_factor=3)
    wait_collection_exists_and_active_on_all_peers(COLLECTION, peer_uris)
    upsert_random_points(peer_uris[0], POINTS, collection_name=COLLECTION, offset=COPIES)

    assert_http_ok(start_resharding(peer_uris[0], COLLECTION, direction="down"))
    for uri in peer_uris:
        wait_for_collection_resharding_operations_count(uri, COLLECTION, 1)
    info = get_collection_cluster_info(peer_uris[0], COLLECTION)
    assert info["resharding_operations"][0]["shard_id"] == REMOVED

    # Writes during the scale-down also land in the receiver
    upsert_random_points(peer_uris[0], COPIES, collection_name=COLLECTION)
    for uri in peer_uris:
        assert count_copies(uri) > 0


def count_copies(uri: str) -> int:
    return count_local_points(uri, RECEIVER, REMOVED, collection=COLLECTION)


def clean_status(uri: str):
    r = requests.get(f"{uri}/telemetry", params={"details_level": 3})
    assert_http_ok(r)
    for collection in r.json()["result"]["collections"]["collections"]:
        if collection["id"] == COLLECTION:
            return (collection.get("shard_clean_tasks") or {}).get(str(RECEIVER))
    return None


def assert_cleaned(peer_uris: list[str], timeout: int = 60):
    def cleaned(uri: str) -> bool:
        return count_copies(uri) == 0 and clean_status(uri) == "done"

    try:
        wait_for(lambda: all(cleaned(uri) for uri in peer_uris), wait_for_timeout=timeout)
    except Exception:
        state = {uri: (count_copies(uri), clean_status(uri)) for uri in peer_uris}
        raise AssertionError(f"not cleaned, (copies, clean status) per peer: {state}")

    # The cleaner only drops copies, every point is still there once
    for uri in peer_uris:
        resp = requests.post(f"{uri}/collections/{COLLECTION}/points/count", json={"exact": True})
        assert_http_ok(resp)
        assert resp.json()["result"]["count"] == POINTS + COPIES


def test_resharding_down_abort_cleans_receivers(tmp_path: pathlib.Path):
    peer_uris, _, _ = start_cluster(tmp_path, 3)
    wait_for(all_peers_are_voters, peer_uris)
    start_resharding_with_copies(peer_uris)

    assert_http_ok(abort_resharding(peer_uris[0], COLLECTION))
    for uri in peer_uris:
        wait_for_collection_resharding_operations_count(uri, COLLECTION, 0)

    assert_cleaned(peer_uris)


def test_resharding_down_abort_cleans_receiver_that_missed_it(tmp_path: pathlib.Path):
    # Compact the consensus WAL, so the restarted peer catches up by snapshot and skips the abort
    env = {"QDRANT__CLUSTER__CONSENSUS__COMPACT_WAL_ENTRIES": "1"}
    peer_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, 3, extra_env=env)
    wait_for(all_peers_are_voters, peer_uris)
    start_resharding_with_copies(peer_uris)

    # The receiver on the last peer is down during the abort
    victim = processes[-1]
    victim_port = victim.p2p_port
    processes.remove(victim)
    victim.kill()

    assert_http_ok(abort_resharding(peer_uris[0], COLLECTION))
    for uri in peer_uris[:-1]:
        wait_for_collection_resharding_operations_count(uri, COLLECTION, 0)

    peer_uris[-1] = start_peer(
        peer_dirs[-1], "peer_restart.log", bootstrap_uri, port=victim_port, extra_env=env
    )
    wait_for_peer_online(peer_uris[-1])
    wait_for_collection_resharding_operations_count(peer_uris[-1], COLLECTION, 0)

    restart_log = pathlib.Path(init_pytest_log_folder()) / "peer_restart.log"
    assert "while this peer was behind" in restart_log.read_text()

    assert_cleaned(peer_uris)
