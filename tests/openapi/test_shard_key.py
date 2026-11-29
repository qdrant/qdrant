import os
import pytest

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True)
def setup(on_disk_vectors, collection_name):
    basic_collection_setup(collection_name=collection_name, on_disk_vectors=on_disk_vectors, wal_capacity=1,
                           sharding_method="custom")
    yield
    drop_collection(collection_name=collection_name)


def create_shard_key(key, collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}/shards',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "shard_key": key,
        },
    )
    assert response.ok


def get_shard_keys(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}/shards',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    return response


@pytest.mark.skipif(
    not os.getenv("QDRANT__CLUSTER__ENABLED"),
    reason="only works in distributed mode"
)
def test_shard_keys_list(collection_name):
    # no shard keys on collection
    response = get_shard_keys(collection_name)
    assert len(response.json()["result"]["shard_keys"]) == 0

    create_shard_key("test_key", collection_name)
    create_shard_key(100, collection_name)

    response = get_shard_keys(collection_name)
    shard_keys = response.json()["result"].get("shard_keys", [])
    assert len(shard_keys) == 2
    assert any("test_key" in item.values() for item in shard_keys)
    assert any(100 in item.values() for item in shard_keys)


@pytest.mark.skipif(
    not os.getenv("QDRANT__CLUSTER__ENABLED"),
    reason="only works in distributed mode"
)
@pytest.mark.parametrize("y_score", [2.0, 1.0], ids=["distinct_scores", "equal_scores"])
def test_rrf_with_overlapping_point_ids(collection_name, y_score):
    for key in ("x", "y"):
        create_shard_key(key, collection_name)

    path_params = {"collection_name": collection_name}

    def upsert(shard_key, points):
        response = request_with_validation(
            api="/collections/{collection_name}/points",
            method="PUT",
            path_params=path_params,
            query_params={"wait": "true"},
            body={"shard_key": shard_key, "points": points},
        )
        assert response.ok, response.text

    def query():
        prefetch = {"query": [1.0, 0.0, 0.0, 0.0], "limit": 4, "params": {"exact": True}}
        response = request_with_validation(
            api="/collections/{collection_name}/points/query",
            method="POST",
            path_params=path_params,
            body={"prefetch": [prefetch, prefetch], "query": {"fusion": "rrf"}, "limit": 4},
        )
        assert response.ok, response.text
        return response.json()["result"]["points"]

    def assert_ranks(points):
        assert [point["score"] for point in points] == pytest.approx([1.0, 2 / 3, 0.5, 0.4])
        assert [(point["shard_key"], point["id"]) for point in points[2:]] == [("x", 2), ("y", 3)]

    upsert("x", [
        {"id": 1, "vector": [1.0, 0.0, 0.0, 0.0]},
        {"id": 2, "vector": [0.9, 0.1, 0.0, 0.0]},
    ])
    upsert("y", [
        {"id": 3, "vector": [-1.0, 0.0, 0.0, 0.0]},
        {"id": 4, "vector": [y_score, 0.0, 0.0, 0.0]},
    ])

    control = query()
    assert_ranks(control)
    assert [(point["shard_key"], point["id"]) for point in control[:2]] == [("y", 4), ("x", 1)]

    response = request_with_validation(
        api="/collections/{collection_name}/points/delete",
        method="POST",
        path_params=path_params,
        query_params={"wait": "true"},
        body={"shard_key": "y", "points": [4]},
    )
    assert response.ok, response.text
    upsert("y", [{"id": 1, "vector": [y_score, 0.0, 0.0, 0.0]}])

    overlapping = query()
    identities = [(point["shard_key"], point["id"]) for point in overlapping]
    if y_score == 1.0:
        # The first two positions have equal vector scores across the shards.
        assert set(identities[:2]) == {("x", 1), ("y", 1)}, overlapping
    else:
        assert identities[:2] == [("y", 1), ("x", 1)], overlapping
    assert_ranks(overlapping)
