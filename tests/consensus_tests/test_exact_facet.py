import pathlib

import requests

from .assertions import assert_http_ok
from .fixtures import DENSE_VECTOR_SIZE, create_collection, create_field_index
from .utils import *

N_PEERS = 3
COLLECTION_NAME = "test_collection"


def upsert_cities(peer_url, cities: dict, shard_key=None):
    body = {
        "points": [
            {"id": point_id, "vector": [0.1] * DENSE_VECTOR_SIZE, "payload": {"city": city}}
            for point_id, city in cities.items()
        ]
    }
    if shard_key is not None:
        body["shard_key"] = shard_key
    res = requests.put(
        f"{peer_url}/collections/{COLLECTION_NAME}/points",
        params={"wait": "true", "ordering": "strong"},
        json=body,
    )
    assert_http_ok(res)


def exact_facet(peer_url, consistency=None, limit=None):
    body = {"key": "city", "exact": True}
    if limit is not None:
        body["limit"] = limit
    params = {} if consistency is None else {"consistency": consistency}
    res = requests.post(f"{peer_url}/collections/{COLLECTION_NAME}/facet", params=params, json=body)
    assert_http_ok(res)
    return [(hit["value"], hit["count"]) for hit in res.json()["result"]["hits"]]


def test_exact_facet_across_shards(tmp_path: pathlib.Path):
    """A value spread over shards must keep its full count when another value tops each shard."""
    peer_api_uris, _, _ = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_api_uris[0], shard_number=1, replication_factor=1, sharding_method="custom", sparse_vectors=False)
    for i, uri in enumerate(peer_api_uris):
        peer_id = get_cluster_info(uri)["peer_id"]
        create_shard_key(f"key{i}", peer_api_uris[0], collection=COLLECTION_NAME, shard_number=1, replication_factor=1, placement=[peer_id])
    wait_collection_exists_and_active_on_all_peers(COLLECTION_NAME, peer_api_uris)
    create_field_index(peer_api_uris[0], COLLECTION_NAME, "city", "keyword")

    # Every shard: 2 points in "Paris" (6 in all) and 3 points in a city of its own.
    for i, city in enumerate(("Amsterdam", "Berlin", "Copenhagen")):
        upsert_cities(peer_api_uris[0], {10 * i: "Paris", 10 * i + 1: "Paris", **{10 * i + j: city for j in range(2, 5)}}, shard_key=f"key{i}")

    for uri in peer_api_uris:
        assert exact_facet(uri, limit=1) == [("Paris", 6)], uri
        assert exact_facet(uri, limit=2) == [("Paris", 6), ("Amsterdam", 3)], uri
        assert exact_facet(uri) == [("Paris", 6), ("Amsterdam", 3), ("Berlin", 3), ("Copenhagen", 3)], uri
