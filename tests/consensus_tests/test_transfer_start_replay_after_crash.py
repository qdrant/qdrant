"""A transfer start into a ManualRecovery replica completes on replay after a crash.

A collection snapshot recovery interrupted by a crash leaves the local replica in ManualRecovery,
which an operator recovers with `replicate_shard`. A third peer crashes applying the start, after
it persisted the receiver's replica state and before it registered the transfer. Its replay must
complete the start, so it agrees with the other peers while the transfer runs.
"""

import json
import pathlib
import time

from .fixtures import create_collection, upsert_random_points
from .utils import *

COLLECTION = "test_collection"
N_POINTS = 1_000

ENV = {
    "QDRANT_STAGING_CRASH_BEFORE_TRANSFER_REGISTER": "1",
    # Hold the recovering replica in ManualRecovery long enough to kill its peer
    "QDRANT__STAGING__SNAPSHOT_RECOVERY_DELAY": "30",
    # Hold the transfer on the sender while the third peer restarts
    "QDRANT_STAGING_SHARD_TRANSFER_START_DELAY_SEC": "30",
}


def _replica_state(uri, peer_id):
    info = get_collection_cluster_info(uri, COLLECTION)
    if info["peer_id"] == peer_id:
        return next((shard["state"] for shard in info["local_shards"]), None)
    return next(
        (
            shard["state"]
            for shard in info["remote_shards"]
            if shard["peer_id"] == peer_id
        ),
        None,
    )


def _restart(peer_uris, peer_dirs, peer_procs, idx, bootstrap_uri):
    peer_uris[idx] = start_peer(
        peer_dirs[idx],
        f"peer_restart_{idx}.log",
        bootstrap_uri,
        port=peer_procs[idx].p2p_port,
        extra_env=ENV,
    )
    wait_for_peer_online(peer_uris[idx], path="/healthz", wait_for_timeout=60)


def test_transfer_start_into_manual_recovery_replays_after_crash(
    tmp_path: pathlib.Path,
):
    assert_project_root()

    peer_uris, peer_dirs, _ = start_cluster(tmp_path, 3, extra_env=ENV)
    skip_if_no_feature(peer_uris[0], "staging")
    peer_ids = [get_cluster_info(uri)["peer_id"] for uri in peer_uris]
    peer_procs = list(processes)  # indexed like peers; `processes` is mutated below

    create_collection(peer_uris[0], shard_number=1, replication_factor=3)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION, peer_api_uris=peer_uris
    )
    upsert_random_points(peer_uris[0], N_POINTS)
    # Recovery picks ManualRecovery only once it knows every peer's version, else Partial
    wait_for_all_peers_versions(peer_uris)

    # Kill the receiver during a snapshot recovery to leave its replica in ManualRecovery
    receiver_idx = 2
    receiver_uri = peer_uris[receiver_idx]
    receiver_id = peer_ids[receiver_idx]
    r = requests.post(f"{peer_uris[0]}/collections/{COLLECTION}/snapshots")
    assert_http_ok(r)
    snapshot_name = r.json()["result"]["name"]
    r = requests.put(
        f"{receiver_uri}/collections/{COLLECTION}/snapshots/recover?wait=false",
        json={
            "location": f"{peer_uris[0]}/collections/{COLLECTION}/snapshots/{snapshot_name}"
        },
    )
    assert r.status_code == 202, r.text
    wait_for(lambda: _replica_state(receiver_uri, receiver_id) == "ManualRecovery")

    processes.remove(peer_procs[receiver_idx])
    peer_procs[receiver_idx].kill()
    time.sleep(1)  # let the killed peer release its WAL lock
    _restart(peer_uris, peer_dirs, peer_procs, receiver_idx, peer_uris[0])
    receiver_uri = peer_uris[receiver_idx]
    wait_for_uniform_cluster_status(peer_uris)
    assert _replica_state(peer_uris[0], receiver_id) == "ManualRecovery"

    # Crash a third peer that is a follower, so the others keep their leader
    leader_id = get_leader(peer_uris[0])
    crash_idx = next(i for i in (0, 1) if peer_ids[i] != leader_id)
    sender_idx = 1 - crash_idx
    (peer_dirs[crash_idx] / "crash_before_transfer_register").write_text("")

    r = requests.post(
        f"{receiver_uri}/collections/{COLLECTION}/cluster",
        json={
            "replicate_shard": {
                "from_peer_id": peer_ids[sender_idx],
                "to_peer_id": receiver_id,
                "shard_id": 0,
                "method": "snapshot",
            }
        },
    )
    assert_http_ok(r)

    crash_proc = peer_procs[crash_idx]
    wait_for(lambda: crash_proc.proc.poll() is not None)
    assert crash_proc.proc.returncode == 1
    processes.remove(crash_proc)
    crash_proc.kill()  # already exited; frees its ports for the restart

    # The peer crashed between persisting the replica state and the transfer
    collection_dir = peer_dirs[crash_idx] / "storage" / "collections" / COLLECTION
    replica_state = json.loads(
        (collection_dir / "0" / "replica_state.json").read_text()
    )
    assert replica_state["peers"][str(receiver_id)] == "Recovery"
    transfers_file = collection_dir / "shard_transfers"
    assert not transfers_file.exists() or json.loads(transfers_file.read_text()) == []

    # Replay completes the start while the sender still holds the transfer
    _restart(peer_uris, peer_dirs, peer_procs, crash_idx, receiver_uri)
    crash_uri = peer_uris[crash_idx]

    def crash_peer_transfers():
        info = get_collection_cluster_info(crash_uri, COLLECTION)
        return [(t["from"], t["to"]) for t in info["shard_transfers"]]

    # `/healthz` may answer before the peer replays the entry
    wait_for(lambda: crash_peer_transfers() == [(peer_ids[sender_idx], receiver_id)])
    assert _replica_state(crash_uri, receiver_id) == "Recovery"

    # The paused sender shows no transfer until it registers it, so wait on the crash peer
    wait_for_collection_shard_transfers_count(
        crash_uri, COLLECTION, 0, wait_for_timeout=60
    )
    for uri in peer_uris:
        wait_for_collection_shard_transfers_count(uri, COLLECTION, 0)
        wait_for_all_replicas_active(uri, COLLECTION)

    local_shards = get_collection_cluster_info(receiver_uri, COLLECTION)["local_shards"]
    assert local_shards[0]["points_count"] == N_POINTS
