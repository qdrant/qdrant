"""Rotate the API key of a cluster through `service.api_key_dir`, without restarting.

Every peer reads its keys from its own directory, updated the way Kubernetes updates a mounted
secret. The update is rolled out one peer at a time, so peers disagree on their keys halfway
through every step, while consensus and snapshot shard transfers must keep working.
"""

import os
import pathlib
import uuid

import requests
from consensus_tests.fixtures import create_collection, upsert_random_points
from consensus_tests.utils import (
    assert_http_ok,
    get_collection_cluster_info,
    kill_all_processes,
    make_peer_folders,
    start_first_peer,
    start_peer,
    wait_for,
    wait_for_uniform_cluster_status,
    wait_peer_added,
)

N_PEERS = 3
COLLECTION_NAME = "test_collection"
# Relative to the working directory of a peer, which is its own folder
KEY_DIR = "api-keys"


def mount_secret(peer_dir: pathlib.Path, keys: dict):
    """Replace the keys of a peer atomically, the way Kubernetes updates a mounted secret."""
    key_dir = peer_dir / KEY_DIR
    key_dir.mkdir(exist_ok=True)

    version = f"..{uuid.uuid4().hex}"
    (key_dir / version).mkdir()
    for name, key in keys.items():
        (key_dir / version / name).write_text(key)

    old_version = os.readlink(key_dir / "..data") if (key_dir / "..data").is_symlink() else None
    os.symlink(version, key_dir / "..data_tmp")
    os.replace(key_dir / "..data_tmp", key_dir / "..data")

    for entry in key_dir.iterdir():
        if not entry.name.startswith(".") and entry.name not in keys:
            entry.unlink()
    for name in keys:
        if not (key_dir / name).is_symlink():
            os.symlink(f"..data/{name}", key_dir / name)

    if old_version is not None:
        for entry in (key_dir / old_version).iterdir():
            entry.unlink()
        (key_dir / old_version).rmdir()


def headers(key: str) -> dict:
    return {"api-key": key}


def loaded_key_names(peer_uri: str, key: str) -> list:
    r = requests.get(f"{peer_uri}/telemetry", headers=headers(key), timeout=10)
    assert_http_ok(r)
    return sorted(r.json()["result"]["auth"]["read_write_keys"])


def wait_for_keys(peer_uri: str, key: str, names: list):
    wait_for(lambda: loaded_key_names(peer_uri, key) == sorted(names))


def status_code(peer_uri: str, key: str) -> int:
    return requests.get(f"{peer_uri}/collections", headers=headers(key), timeout=10).status_code


def rotate_step(peer_dirs, peer_uris, keys: dict, check_with_key: str, between=None):
    """Mount `keys` on every peer, one at a time, waiting for each to load them.

    Calls `between` after the first peer, while the peers disagree on their keys.
    """
    for i, (peer_dir, peer_uri) in enumerate(zip(peer_dirs, peer_uris)):
        mount_secret(peer_dir, keys)
        wait_for_keys(peer_uri, check_with_key, list(keys))
        if i == 0 and between is not None:
            between()


def local_shard_ids(peer_uri: str, key: str) -> set:
    info = get_collection_cluster_info(peer_uri, COLLECTION_NAME, headers=headers(key))
    return {shard["shard_id"] for shard in info["local_shards"]}


def replicate_by_snapshot(peer_uris, from_index: int, to_index: int, key: str):
    """Copy a shard with a snapshot transfer: the receiver downloads it from the sender."""
    from_uri, to_uri = peer_uris[from_index], peer_uris[to_index]
    from_peer_id = get_collection_cluster_info(from_uri, COLLECTION_NAME, headers=headers(key))["peer_id"]
    to_peer_id = get_collection_cluster_info(to_uri, COLLECTION_NAME, headers=headers(key))["peer_id"]
    shard_id = min(local_shard_ids(from_uri, key) - local_shard_ids(to_uri, key))

    r = requests.post(
        f"{from_uri}/collections/{COLLECTION_NAME}/cluster",
        json={
            "replicate_shard": {
                "shard_id": shard_id,
                "from_peer_id": from_peer_id,
                "to_peer_id": to_peer_id,
                "method": "snapshot",
            }
        },
        headers=headers(key),
    )
    assert_http_ok(r)

    def transfer_done() -> bool:
        info = get_collection_cluster_info(from_uri, COLLECTION_NAME, headers=headers(key))
        return len(info["shard_transfers"]) == 0 and shard_id in local_shard_ids(to_uri, key)

    wait_for(transfer_done)
    info = get_collection_cluster_info(to_uri, COLLECTION_NAME, headers=headers(key))
    states = {shard["shard_id"]: shard["state"] for shard in info["local_shards"]}
    assert states[shard_id] == "Active", info


def test_rotate_api_key_without_restart(tmp_path: pathlib.Path):
    old_key, new_key = str(uuid.uuid4()), str(uuid.uuid4())
    env = {"QDRANT__SERVICE__API_KEY_DIR": KEY_DIR}

    peer_dirs = make_peer_folders(tmp_path, N_PEERS)
    for peer_dir in peer_dirs:
        mount_secret(peer_dir, {"primary": old_key})

    try:
        peer_uri, bootstrap_uri = start_first_peer(peer_dirs[0], "peer_0_0.log", extra_env=env)
        leader = wait_peer_added(peer_uri, headers=headers(old_key))
        peer_uris = [peer_uri] + [
            start_peer(peer_dir, f"peer_0_{i}.log", bootstrap_uri, extra_env=env)
            for i, peer_dir in enumerate(peer_dirs[1:], start=1)
        ]
        wait_for_uniform_cluster_status(peer_uris, leader, headers=headers(old_key))

        create_collection(
            peer_uris[0],
            shard_number=N_PEERS,
            replication_factor=1,
            headers=headers(old_key),
        )
        upsert_random_points(peer_uris[0], 100, headers=headers(old_key))

        for peer_uri in peer_uris:
            assert status_code(peer_uri, old_key) == 200
            assert status_code(peer_uri, new_key) == 401

        # 1. Add the new key on every peer, nobody sends it yet
        rotate_step(peer_dirs, peer_uris, {"primary": old_key, "next": new_key}, old_key)
        for peer_uri in peer_uris:
            assert status_code(peer_uri, new_key) == 200

        # 2. Send the new key. Halfway, peer 0 sends the new key and the others the old one.
        def transfer_both_ways():
            replicate_by_snapshot(peer_uris, 0, 1, new_key)
            replicate_by_snapshot(peer_uris, 1, 0, new_key)

        rotate_step(
            peer_dirs,
            peer_uris,
            {"primary": new_key, "previous": old_key},
            new_key,
            between=transfer_both_ways,
        )

        # 3. Remove the old key
        rotate_step(peer_dirs, peer_uris, {"primary": new_key}, new_key)
        for peer_uri in peer_uris:
            assert status_code(peer_uri, old_key) == 401
            assert status_code(peer_uri, new_key) == 200

        # Peers authenticate with the new key only now
        replicate_by_snapshot(peer_uris, 2, 0, new_key)
        upsert_random_points(peer_uris[0], 100, headers=headers(new_key))

        # A directory without keys rejects everything
        mount_secret(peer_dirs[2], {})
        wait_for(lambda: status_code(peer_uris[2], new_key) == 401)
    finally:
        kill_all_processes()
