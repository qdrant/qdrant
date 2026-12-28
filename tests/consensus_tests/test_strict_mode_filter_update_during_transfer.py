import pathlib

import requests

from .assertions import assert_http_ok
from .fixtures import create_collection
from .utils import (
    assert_project_root,
    get_cluster_info,
    get_collection_cluster_info,
    replicate_shard,
    skip_if_no_feature,
    start_cluster,
    wait_collection_exists_and_active_on_all_peers,
    wait_for,
    wait_for_collection_shard_transfers_count,
)

COLLECTION = "test_collection"
POINTS = 3000
LARGE_GROUP = 1000
SMALL_GROUP = 100
LIMIT = 500


def local_replica(uri: str) -> dict:
    shards = get_collection_cluster_info(uri, COLLECTION)["local_shards"]
    return shards[0] if shards else {"state": None, "points_count": 0}


def count_marked(uri: str, mark: str) -> int:
    # Scroll reads the local replica, if it is active
    resp = requests.post(
        f"{uri}/collections/{COLLECTION}/points/scroll",
        json={"limit": POINTS, "with_payload": True},
    )
    assert_http_ok(resp)
    points = resp.json()["result"]["points"]
    assert len(points) == POINTS
    return sum(mark in point["payload"] for point in points)


def set_mark(uri: str, mark: str, group: str) -> requests.Response:
    return requests.post(
        f"{uri}/collections/{COLLECTION}/points/payload?wait=true",
        json={
            "payload": {mark: True},
            "filter": {"must": [{"key": group, "match": {"value": True}}]},
        },
    )


def test_strict_mode_filter_update_during_transfer(tmp_path: pathlib.Path):
    """
    An update refused by `max_filter_update_points` must not stay on a replica that is being
    recovered. That replica doesn't check the limit, and the transfer doesn't send points again.
    Updates within the limit must be applied to both replicas.
    """
    assert_project_root()

    # Slow down the transfer, so that updates arrive in the middle of it
    env = {"QDRANT_STAGING_SHARD_TRANSFER_DELAY_SEC": "1"}
    uris, _dirs, _bootstrap = start_cluster(tmp_path, 3, extra_env=env)
    skip_if_no_feature(uris[0], "staging")

    create_collection(
        uris[0],
        collection=COLLECTION,
        shard_number=1,
        replication_factor=1,
        strict_mode={"enabled": True, "max_filter_update_points": LIMIT},
    )
    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION, peer_api_uris=uris)

    source, target, no_replica = sorted(uris, key=lambda uri: local_replica(uri)["state"] is None)

    # Write through every peer, because replicas always reject the first clock tick of a peer
    points = [
        {
            "id": i,
            "vector": {},
            "payload": {"large": i < LARGE_GROUP, "small": i < SMALL_GROUP},
        }
        for i in range(POINTS)
    ]
    for uri in uris:
        resp = requests.put(
            f"{uri}/collections/{COLLECTION}/points?wait=true", json={"points": points}
        )
        assert_http_ok(resp)

    source_id, target_id = (get_cluster_info(uri)["peer_id"] for uri in (source, target))
    replicate_shard(source, COLLECTION, 0, source_id, target_id, method="stream_records")

    # Points are transferred by id, so all points of both groups are on the target already
    def groups_are_transferred():
        replica = local_replica(target)
        return replica["state"] == "Partial" and replica["points_count"] >= LARGE_GROUP + 200

    wait_for(groups_are_transferred)

    coordinators = {"source": source, "target": target, "no_replica": no_replica}
    for name, uri in coordinators.items():
        resp = set_mark(uri, f"refused_{name}", "large")
        assert resp.status_code == 400, resp.text
        assert "affects too many points" in resp.text

        assert_http_ok(set_mark(uri, f"accepted_{name}", "small"))

    assert local_replica(target)["state"] == "Partial", "updates must run during the transfer"

    wait_for_collection_shard_transfers_count(source, COLLECTION, 0)
    wait_for(lambda: local_replica(target)["state"] == "Active")

    marked = {
        (mark, replica): count_marked(uri, mark)
        for replica, uri in (("source", source), ("target", target))
        for mark in (f"{kind}_{name}" for kind in ("refused", "accepted") for name in coordinators)
    }
    expected = {key: SMALL_GROUP if key[0].startswith("accepted") else 0 for key in marked}
    assert marked == expected
