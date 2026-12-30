import pathlib
import shutil
import tempfile

import pytest
import requests

from .assertions import assert_http_ok
from .fixtures import create_collection
from .test_global_quota import get_quotas, set_quotas
from .utils import (
    assert_project_root,
    get_cluster_info,
    get_collection_cluster_info,
    kill_all_processes,
    make_peer_folder,
    replicate_shard,
    skip_if_no_feature,
    start_cluster,
    start_peer,
    wait_collection_exists_and_active_on_all_peers,
    wait_for,
    wait_for_collection_shard_transfers_count,
    wait_for_uniform_cluster_status,
    wait_for_uniform_collection_existence,
)

COLLECTION = "test_collection"
POINTS = 1000
UPDATED_IDS = list(range(20))


@pytest.fixture
def tmpfs_dir():
    # Peers on one filesystem have the same disk usage, so a quota can't tell them apart
    if not pathlib.Path("/dev/shm").is_dir():
        pytest.skip("needs /dev/shm for a second filesystem")
    path = tempfile.mkdtemp(prefix="qdrant-quota-", dir="/dev/shm")
    yield path
    kill_all_processes()
    shutil.rmtree(path, ignore_errors=True)


def local_replica(uri: str) -> dict:
    shards = get_collection_cluster_info(uri, COLLECTION)["local_shards"]
    return shards[0] if shards else {"state": None, "points_count": 0}


def disk_usage(uri: str) -> int:
    return get_quotas(uri)["peers"][str(get_cluster_info(uri)["peer_id"])]["disk_usage_percent"]


def set_mark(uri: str, mark: str) -> requests.Response:
    return requests.post(
        f"{uri}/collections/{COLLECTION}/points/payload?wait=true",
        json={"payload": {mark: True}, "points": UPDATED_IDS},
    )


def count_marked(uri: str, mark: str) -> int:
    resp = requests.post(
        f"{uri}/collections/{COLLECTION}/shards/0/points",
        json={"ids": UPDATED_IDS, "with_payload": True},
    )
    assert_http_ok(resp)
    points = resp.json()["result"]
    assert len(points) == len(UPDATED_IDS)
    return sum(mark in point["payload"] for point in points)


def test_quota_refused_update_during_transfer(tmp_path: pathlib.Path, tmpfs_dir: str):
    """
    An update refused by the only active replica, because its node is over the quota, must not stay
    on a replica that is being recovered. The transfer doesn't send points again, so both replicas
    would end up active with different data. Updates within the quota must reach both replicas.
    """
    assert_project_root()

    # Slow down the transfer, so that updates arrive in the middle of it
    env = {"QDRANT_STAGING_SHARD_TRANSFER_DELAY_SEC": "2"}
    [source], _dirs, bootstrap = start_cluster(tmp_path, 1, extra_env=env)
    skip_if_no_feature(source, "staging")

    # The source is the only peer yet, so it gets the only replica
    create_collection(source, collection=COLLECTION, shard_number=1, replication_factor=1)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION, peer_api_uris=[source]
    )

    no_replica = start_peer(
        make_peer_folder(tmp_path, 1), "peer_0_1.log", bootstrap, extra_env=env
    )
    target_env = {
        **env,
        "QDRANT__STORAGE__STORAGE_PATH": tmpfs_dir,
        "QDRANT__STORAGE__WAL__WAL_CAPACITY_MB": "1",
    }
    target = start_peer(
        make_peer_folder(tmp_path, 2), "peer_0_2.log", bootstrap, extra_env=target_env
    )
    coordinators = {"source": source, "target": target, "no_replica": no_replica}
    uris = list(coordinators.values())
    wait_for_uniform_cluster_status(uris)
    wait_for_uniform_collection_existence(COLLECTION, uris)

    source_disk, target_disk = disk_usage(source), disk_usage(target)
    if source_disk - target_disk < 2:
        pytest.skip(f"no quota fits between disk usages {source_disk}% and {target_disk}%")

    # Write through every peer, because replicas always reject the first clock tick of a peer
    points = [{"id": i, "vector": {}, "payload": {}} for i in range(POINTS)]
    for uri in uris:
        resp = requests.put(
            f"{uri}/collections/{COLLECTION}/points?wait=true", json={"points": points}
        )
        assert_http_ok(resp)

    source_id, target_id = (get_cluster_info(uri)["peer_id"] for uri in (source, target))
    replicate_shard(source, COLLECTION, 0, source_id, target_id, method="stream_records")

    # Points are transferred by id, so all updated points are on the target already
    def updated_points_are_transferred():
        replica = local_replica(target)
        return replica["state"] == "Partial" and replica["points_count"] >= 100

    wait_for(updated_points_are_transferred)

    def set_quota(max_disk_usage_percent: int, is_source_exceeded: bool):
        config = {
            "enabled": True,
            "max_disk_usage_percent": max_disk_usage_percent,
            "release_margin_percent": 0,
        }
        set_quotas(source, config)

        # Every peer enforces the quota on its own, and applies the change at its own pace
        def is_enforced():
            quotas = {name: get_quotas(uri) for name, uri in coordinators.items()}
            return (
                all(quota["config"] == config for quota in quotas.values())
                and quotas["source"]["peers"][str(source_id)]["exceeded"] is is_source_exceeded
                and quotas["target"]["peers"][str(target_id)]["exceeded"] is False
            )

        wait_for(is_enforced)

    set_quota((source_disk + target_disk + 1) // 2, is_source_exceeded=True)
    for name, uri in coordinators.items():
        resp = set_mark(uri, f"refused_{name}")
        assert resp.status_code == 507, resp.text
        assert "Disk usage is at" in resp.text

    set_quota(100, is_source_exceeded=False)
    for name, uri in coordinators.items():
        assert_http_ok(set_mark(uri, f"accepted_{name}"))

    assert local_replica(target)["state"] == "Partial", "updates must run during the transfer"

    wait_for_collection_shard_transfers_count(source, COLLECTION, 0)
    wait_for(lambda: local_replica(target)["state"] == "Active")
    assert local_replica(source)["state"] == "Active"

    marked = {
        (mark, replica): count_marked(uri, mark)
        for replica, uri in (("source", source), ("target", target))
        for mark in (f"{kind}_{name}" for kind in ("refused", "accepted") for name in coordinators)
    }
    expected = {
        key: len(UPDATED_IDS) if key[0].startswith("accepted") else 0 for key in marked
    }
    assert marked == expected
