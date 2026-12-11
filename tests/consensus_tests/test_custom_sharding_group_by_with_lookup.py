import pathlib

from .custom_sharding import create_collection_with_custom_sharding, create_shard
from .fixtures import *
from .utils import *

N_PEERS = 2

MAIN_COLLECTION = "docs"
LOOKUP_COLLECTION = "authors"

MAIN_SHARD_KEY = "tenant_a"
OTHER_LOOKUP_SHARD_KEY = "authors_eu"


def setup_collections(peer_api_uris):
    for collection in (MAIN_COLLECTION, LOOKUP_COLLECTION):
        create_collection_with_custom_sharding(peer_api_uris[0], collection=collection)
        wait_collection_exists_and_active_on_all_peers(collection_name=collection, peer_api_uris=peer_api_uris)

    # Wait until all peers submit their metadata to consensus
    time.sleep(2)

    create_shard(peer_api_uris[0], MAIN_COLLECTION, shard_key=MAIN_SHARD_KEY)

    # The lookup collection has a shard key with the same name as the main one,
    # plus one more. The same point IDs exist in both, with different payloads,
    # so we can tell from the payload which shard the lookup was served from.
    create_shard(peer_api_uris[0], LOOKUP_COLLECTION, shard_key=MAIN_SHARD_KEY)
    create_shard(peer_api_uris[0], LOOKUP_COLLECTION, shard_key=OTHER_LOOKUP_SHARD_KEY)

    r = requests.put(
        f"{peer_api_uris[0]}/collections/{MAIN_COLLECTION}/points?wait=true", json={
            "shard_key": MAIN_SHARD_KEY,
            "points": [
                {"id": 1, "vector": [0.29, 0.81, 0.75, 0.11], "payload": {"author_id": 1}},
                {"id": 2, "vector": [0.19, 0.11, 0.15, 0.21], "payload": {"author_id": 1}},
                {"id": 3, "vector": [0.99, 0.81, 0.75, 0.31], "payload": {"author_id": 2}},
                {"id": 4, "vector": [0.29, 0.01, 0.05, 0.91], "payload": {"author_id": 2}},
            ]
        })
    assert_http_ok(r)

    for shard_key in (MAIN_SHARD_KEY, OTHER_LOOKUP_SHARD_KEY):
        r = requests.put(
            f"{peer_api_uris[0]}/collections/{LOOKUP_COLLECTION}/points?wait=true", json={
                "shard_key": shard_key,
                "points": [
                    {"id": 1, "vector": [0.1, 0.2, 0.3, 0.4], "payload": {"shard": shard_key}},
                    {"id": 2, "vector": [0.4, 0.3, 0.2, 0.1], "payload": {"shard": shard_key}},
                ]
            })
        assert_http_ok(r)


def query_groups(peer_api_uri, with_lookup):
    r = requests.post(
        f"{peer_api_uri}/collections/{MAIN_COLLECTION}/points/query/groups", json={
            "query": [0.2, 0.1, 0.9, 0.7],
            "shard_key": MAIN_SHARD_KEY,
            "group_by": "author_id",
            "group_size": 2,
            "limit": 10,
            "with_lookup": with_lookup,
        })
    assert_http_ok(r)
    groups = r.json()["result"]["groups"]
    assert len(groups) == 2
    return groups


def assert_lookups_from_shard(groups, shard_key):
    for group in groups:
        lookup = group.get("lookup")
        assert lookup is not None, f"group {group['id']} has no lookup"
        assert lookup["id"] == group["id"]
        assert lookup["payload"] == {"shard": shard_key}


def test_group_by_with_lookup_shard_key(tmp_path: pathlib.Path):
    assert_project_root()

    peer_api_uris, _peer_dirs, _bootstrap_uri = start_cluster(tmp_path, N_PEERS)
    setup_collections(peer_api_uris)

    for peer_api_uri in peer_api_uris:
        # No shard key in `with_lookup`: inherit the main request's shard key (unchanged behavior)
        groups = query_groups(peer_api_uri, {"collection": LOOKUP_COLLECTION})
        assert_lookups_from_shard(groups, MAIN_SHARD_KEY)

        groups = query_groups(peer_api_uri, LOOKUP_COLLECTION)
        assert_lookups_from_shard(groups, MAIN_SHARD_KEY)

        # Explicit shard key in `with_lookup`: look up in that shard of the lookup collection
        groups = query_groups(peer_api_uri, {
            "collection": LOOKUP_COLLECTION,
            "shard_key": OTHER_LOOKUP_SHARD_KEY,
        })
        assert_lookups_from_shard(groups, OTHER_LOOKUP_SHARD_KEY)
