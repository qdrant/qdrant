"""Resharding-down abort during a transfer must not leave copies on its source or target."""

import pathlib

from .fixtures import create_collection, upsert_random_points
from .test_resharding import abort_resharding, all_replicas, count_local_points, start_resharding
from .utils import *

COLLECTION = "test_resharding_down_abort_during_transfer"
RECEIVER, REMOVED = 0, 1
COPIES = 200


def test_resharding_down_abort_during_transfer(tmp_path: pathlib.Path):
    # The first batch, with copies, is read before the abort and sent after it
    env = {"QDRANT_STAGING_SHARD_TRANSFER_DELAY_SEC": "2"}
    peer_uris, _, _ = start_cluster(tmp_path, 3, extra_env=env)
    skip_if_no_feature(peer_uris[0], "staging")
    wait_for(all_peers_are_voters, peer_uris)
    uri_of = {get_cluster_info(uri)["peer_id"]: uri for uri in peer_uris}

    create_collection(peer_uris[0], collection=COLLECTION, shard_number=2, replication_factor=1)
    wait_collection_exists_and_active_on_all_peers(COLLECTION, peer_uris)
    upsert_random_points(peer_uris[0], 100, collection_name=COLLECTION, offset=COPIES)

    assert_http_ok(start_resharding(peer_uris[0], COLLECTION, direction="down"))
    for uri in peer_uris:
        wait_for_collection_resharding_operations_count(uri, COLLECTION, 1)
    info = get_collection_cluster_info(peer_uris[0], COLLECTION)
    assert info["resharding_operations"][0]["shard_id"] == REMOVED

    upsert_random_points(peer_uris[0], COPIES, collection_name=COLLECTION)
    receiver_peers = {r["peer_id"] for r in all_replicas(info) if r["shard_id"] == RECEIVER}
    source = next(iter(receiver_peers))
    target = next(peer for peer in uri_of if peer not in receiver_peers)
    assert count_local_points(uri_of[source], RECEIVER, REMOVED, collection=COLLECTION) > 0

    assert_http_ok(requests.post(f"{peer_uris[0]}/collections/{COLLECTION}/cluster", json={
        "replicate_shard": {
            "shard_id": RECEIVER, "from_peer_id": source, "to_peer_id": target,
            "method": "stream_records",
        }
    }))
    for uri in peer_uris:
        wait_for_collection_shard_transfers_count(uri, COLLECTION, 1, wait_for_interval=0.1)

    assert_http_ok(abort_resharding(peer_uris[0], COLLECTION))
    for uri in peer_uris:
        wait_for_collection_resharding_operations_count(uri, COLLECTION, 0)
    wait_for(
        lambda: count_local_points(uri_of[target], RECEIVER, REMOVED, collection=COLLECTION) > 0,
        wait_for_timeout=10, wait_for_interval=0.1,
    )

    for uri in peer_uris:
        wait_for_collection_shard_transfers_count(uri, COLLECTION, 0)
    # Both peers clean in the background once the transfer ended
    for peer in (source, target):
        wait_for(
            lambda: count_local_points(uri_of[peer], RECEIVER, REMOVED, collection=COLLECTION) == 0,
            wait_for_timeout=60,
        )

    ids = list(range(COPIES))
    assert_http_ok(requests.post(
        f"{peer_uris[0]}/collections/{COLLECTION}/points/delete?wait=true", json={"points": ids},
    ))
    for uri in peer_uris:
        resp = requests.post(f"{uri}/collections/{COLLECTION}/points", json={"ids": ids})
        assert_http_ok(resp)
        assert resp.json()["result"] == [], f"{uri} serves deleted points"
