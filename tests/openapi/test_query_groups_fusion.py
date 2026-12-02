import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation

BIG_GROUP = 50
SMALL_GROUPS = 10


@pytest.fixture(autouse=True)
def setup(collection_name):
    drop_collection(collection_name)
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={
            "vectors": {"dense": {"size": 4, "distance": "Cosine"}},
            "sparse_vectors": {"sparse": {}},
        },
    )
    assert response.ok, response.text

    # One group outranks all others in both prefetches, so grouping needs more than one round.
    points = [
        {"id": i, "vector": {"dense": [1.0, 0.01 * i, 0.0, 0.0],
                             "sparse": {"indices": [0], "values": [1.0 - 0.001 * i]}},
         "payload": {"group": "big"}}
        for i in range(BIG_GROUP)
    ] + [
        {"id": 100 + k, "vector": {"dense": [0.5, 1.0, 0.1 * k, 0.0],
                                   "sparse": {"indices": [0], "values": [0.2 - 0.01 * k]}},
         "payload": {"group": f"g{k}"}}
        for k in range(SMALL_GROUPS)
    ]
    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={"points": points},
    )
    assert response.ok, response.text
    yield
    drop_collection(collection_name)


def test_query_groups_keep_dbsf_order(collection_name):
    """With one result per group, grouped hybrid search must order groups as plain search orders their best points."""
    hybrid = {
        "prefetch": [
            {"query": [1.0, 0.0, 0.0, 0.0], "using": "dense", "limit": 100},
            {"query": {"indices": [0], "values": [1.0]}, "using": "sparse", "limit": 100},
        ],
        "query": {"fusion": "dbsf"},
        "with_payload": True,
    }

    response = request_with_validation(
        api="/collections/{collection_name}/points/query",
        method="POST",
        path_params={"collection_name": collection_name},
        body={**hybrid, "limit": BIG_GROUP + SMALL_GROUPS},
    )
    assert response.ok, response.text
    expected = []
    for point in response.json()["result"]["points"]:
        if point["payload"]["group"] not in expected:
            expected.append(point["payload"]["group"])

    response = request_with_validation(
        api="/collections/{collection_name}/points/query/groups",
        method="POST",
        path_params={"collection_name": collection_name},
        body={**hybrid, "limit": 5, "group_by": "group", "group_size": 1},
    )
    assert response.ok, response.text
    groups = [group["id"] for group in response.json()["result"]["groups"]]

    assert groups == expected[:5]
