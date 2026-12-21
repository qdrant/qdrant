"""An ordered update of points not yet on every receiver replica must not kill a replica."""

import pathlib

from .test_resharding import COLLECTION_NAME, all_replicas, bootstrap_resharding, scroll_local_points
from .utils import *

RECEIVER, REMOVED = 0, 1


def test_resharding_ordered_update_during_migration(tmp_path: pathlib.Path):
    peer_uris, peer_ids = bootstrap_resharding(tmp_path, shard_number=2, upsert_points=100, direction="down")
    uri_of = dict(zip(peer_ids, peer_uris))
    info = get_collection_cluster_info(peer_uris[0], COLLECTION_NAME)
    migrated, lagging = sorted(r["peer_id"] for r in all_replicas(info) if r["shard_id"] == RECEIVER)
    source = next(r["peer_id"] for r in all_replicas(info) if r["shard_id"] == REMOVED)

    # Migrate into the lower receiver replica only
    assert_http_ok(requests.post(f"{peer_uris[0]}/collections/{COLLECTION_NAME}/cluster", json={
        "replicate_shard": {
            "shard_id": REMOVED, "to_shard_id": RECEIVER, "from_peer_id": source, "to_peer_id": migrated,
            "method": "resharding_stream_records",
        }
    }))
    wait_for_collection_shard_transfers_count(peer_uris[0], COLLECTION_NAME, 0, wait_for_interval=0.1)

    has = {p["id"] for p in scroll_local_points(uri_of[migrated], RECEIVER, limit=1000)["points"]}
    lacks = {p["id"] for p in scroll_local_points(uri_of[lagging], RECEIVER, limit=1000)["points"]}
    ids = sorted(has - lacks)
    assert ids, "no point is on one receiver replica only"

    # The leader for medium ordering is the highest receiver replica, so send through another peer
    client = next(uri for peer, uri in uri_of.items() if peer != lagging)
    assert_http_ok(requests.post(
        f"{client}/collections/{COLLECTION_NAME}/points/payload?wait=true&ordering=medium",
        json={"points": ids, "payload": {"touched": True}},
    ))

    # A deactivated replica recovers within a second, so poll
    deadline = time.time() + 1
    while time.time() < deadline:
        info = get_collection_cluster_info(uri_of[source], COLLECTION_NAME)
        states = {r["state"] for r in all_replicas(info) if r["shard_id"] == RECEIVER}
        assert states <= {"Active", "ReshardingScaleDown"}, f"receiver replica deactivated: {states}"
        time.sleep(0.05)
