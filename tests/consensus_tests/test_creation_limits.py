import pathlib

import requests

from .assertions import assert_http_ok
from .utils import *

MAX_SHARD_NUMBER = 4
MAX_NAMED_VECTORS = 2
LIMITS_ENV = {
    "QDRANT__STORAGE__LIMITS__MAX_SHARD_NUMBER": str(MAX_SHARD_NUMBER),
    "QDRANT__STORAGE__LIMITS__MAX_NAMED_VECTORS": str(MAX_NAMED_VECTORS),
}
DENSE = {"size": 4, "distance": "Dot"}


def create_collection(peer_url, collection_name, body):
    return requests.put(f"{peer_url}/collections/{collection_name}?timeout=10", json=body)


def create_shard_key(peer_url, collection_name, shard_key, shards_number):
    return requests.put(
        f"{peer_url}/collections/{collection_name}/shards?timeout=10",
        json={"shard_key": shard_key, "shards_number": shards_number},
    )


def create_vector(peer_url, collection_name, vector_name, config):
    return requests.put(
        f"{peer_url}/collections/{collection_name}/vectors/{vector_name}?timeout=10&wait=true",
        json=config,
    )


def assert_rejected(response, setting):
    assert response.status_code == 400, response.text
    assert setting in response.json()["status"]["error"]


def test_shard_number_limit(tmp_path: pathlib.Path):
    assert_project_root()
    peer_urls, _, _ = start_cluster(tmp_path, 1, extra_env=LIMITS_ENV)
    peer_url = peer_urls[0]

    response = create_collection(
        peer_url, "too_many_shards", {"vectors": DENSE, "shard_number": MAX_SHARD_NUMBER + 1}
    )
    assert_rejected(response, "max_shard_number")
    assert_http_ok(
        create_collection(peer_url, "max_shards", {"vectors": DENSE, "shard_number": MAX_SHARD_NUMBER})
    )

    # With custom sharding, the limit applies to the shards of each shard key, not to their total
    assert_http_ok(create_collection(peer_url, "custom", {"vectors": DENSE, "sharding_method": "custom"}))
    assert_rejected(create_shard_key(peer_url, "custom", "a", MAX_SHARD_NUMBER + 1), "max_shard_number")
    assert_http_ok(create_shard_key(peer_url, "custom", "b", MAX_SHARD_NUMBER))
    assert_http_ok(create_shard_key(peer_url, "custom", "c", MAX_SHARD_NUMBER))

    collections = requests.get(f"{peer_url}/collections").json()["result"]["collections"]
    assert sorted(c["name"] for c in collections) == ["custom", "max_shards"]


def test_named_vector_limit(tmp_path: pathlib.Path):
    assert_project_root()
    peer_urls, _, _ = start_cluster(tmp_path, 1, extra_env=LIMITS_ENV)
    peer_url = peer_urls[0]

    # Dense and sparse vectors count together
    response = create_collection(
        peer_url,
        "too_many_vectors",
        {"vectors": {"a": DENSE, "b": DENSE}, "sparse_vectors": {"c": {}}},
    )
    assert_rejected(response, "max_named_vectors")

    assert_http_ok(create_collection(peer_url, "vectors", {"vectors": {"a": DENSE}}))
    assert_http_ok(create_vector(peer_url, "vectors", "b", {"sparse": {}}))
    assert_rejected(create_vector(peer_url, "vectors", "c", {"dense": DENSE}), "max_named_vectors")

    # Creating an existing vector again is a no-op, also at the limit
    assert_http_ok(create_vector(peer_url, "vectors", "a", {"dense": DENSE}))

    info = requests.get(f"{peer_url}/collections/vectors").json()["result"]["config"]["params"]
    assert sorted(info["vectors"]) == ["a"]
    assert sorted(info["sparse_vectors"]) == ["b"]
