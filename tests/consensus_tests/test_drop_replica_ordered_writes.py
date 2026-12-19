import pathlib
import threading

import requests

from .assertions import assert_http_ok
from .fixtures import create_collection
from .utils import *

COLLECTION = "test_collection"

# The peer that leads `medium` and `strong` writes is the one with the highest ID. The first peer
# also starts as the Raft leader, so it applies the removal of its own replica before the others.
WRITE_LEADER_ID = 3


def start_cluster_with_write_leader(tmp_path, extra_env=None):
    assert_project_root()
    extra_env = extra_env or {}
    dirs = make_peer_folders(tmp_path, 3)

    def env(peer_id):
        return {**extra_env, "QDRANT__CLUSTER__PEER_ID": str(peer_id)}

    first_uri, bootstrap_uri = start_first_peer(
        dirs[0], "peer_0.log", extra_env=env(WRITE_LEADER_ID)
    )
    wait_for_peer_online(first_uri)
    peer_uris = [first_uri]
    for i in (1, 2):
        peer_uris.append(
            start_peer(dirs[i], f"peer_{i}.log", bootstrap_uri, extra_env=env(i))
        )
    wait_for_uniform_cluster_status(peer_uris, WRITE_LEADER_ID)

    create_collection(peer_uris[0], COLLECTION, shard_number=1, replication_factor=3)
    wait_collection_exists_and_active_on_all_peers(COLLECTION, peer_uris)
    return peer_uris


def shard_replicas(peer_uri):
    info = get_collection_cluster_info(peer_uri, COLLECTION)
    local = [info["peer_id"] for _ in info["local_shards"]]
    return sorted(local + [s["peer_id"] for s in info["remote_shards"]])


def upsert(peer_uri, ordering, timeout=None):
    return requests.put(
        f"{peer_uri}/collections/{COLLECTION}/points?wait=true&ordering={ordering}",
        json={"points": [{"id": 1, "vector": [0.1, 0.2, 0.3, 0.4], "payload": {}}]},
        timeout=timeout,
    )


def drop_write_leader_replica(peer_uri):
    resp = requests.post(
        f"{peer_uri}/collections/{COLLECTION}/cluster?timeout=20",
        json={"drop_replica": {"shard_id": 0, "peer_id": WRITE_LEADER_ID}},
    )
    assert_http_ok(resp)


# Removing the replica that leads ordered writes must not block consensus while such writes are
# being forwarded to it.
@pytest.mark.parametrize("ordering", ["medium", "strong"])
def test_drop_replica_during_ordered_writes(tmp_path: pathlib.Path, ordering):
    peer_uris = start_cluster_with_write_leader(tmp_path)

    stop = threading.Event()

    def write(peer_uri):
        while not stop.is_set():
            try:
                upsert(peer_uri, ordering, timeout=5)
            except requests.exceptions.RequestException:
                pass

    writers = [
        threading.Thread(target=write, args=(uri,), daemon=True)
        for uri in peer_uris[1:]
        for _ in range(5)
    ]
    for writer in writers:
        writer.start()

    try:
        time.sleep(1)
        drop_write_leader_replica(peer_uris[0])
        wait_for_same_applied_commit(peer_uris)
    finally:
        stop.set()
        for writer in writers:
            writer.join()

    for uri in peer_uris:
        assert shard_replicas(uri) == [1, 2]
        assert_http_ok(upsert(uri, ordering, timeout=5))


# A forwarded write that fails after the replica was removed must not add the replica back.
def test_failed_ordered_write_does_not_restore_dropped_replica(tmp_path: pathlib.Path):
    peer_uris = start_cluster_with_write_leader(
        tmp_path, extra_env={"QDRANT__CLUSTER__GRPC_TIMEOUT_MS": "10000"}
    )

    # The write leader stops responding, so the write below waits for it until the request times out
    leader_process = processes[0].proc
    leader_process.send_signal(signal.SIGSTOP)

    failed = []
    write = threading.Thread(
        target=lambda: failed.append(upsert(peer_uris[1], "strong")), daemon=True
    )
    write.start()

    try:
        wait_for(lambda: get_leader(peer_uris[2]) in (1, 2))
        drop_write_leader_replica(peer_uris[2])
        assert shard_replicas(peer_uris[2]) == [1, 2]
        assert write.is_alive(), "the replica must be removed while the write is in flight"

        write.join()
        assert failed[0].status_code == 500, failed[0].text
    finally:
        leader_process.send_signal(signal.SIGCONT)

    wait_for_same_applied_commit(peer_uris)
    time.sleep(2)
    for uri in peer_uris:
        assert shard_replicas(uri) == [1, 2]
