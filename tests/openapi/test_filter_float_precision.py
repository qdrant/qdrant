import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True, scope="module")
def setup(collection_name):
    drop_collection(collection_name)
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={
            "vectors": {
                "size": 2,
                "distance": "Dot",
            },
        },
    )
    assert response.ok

    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={
            "points": [
                {"id": 0, "vector": [1.0, 0.0], "payload": {"x": 0.9999999999999996}},
                {"id": 1, "vector": [1.0, 0.0], "payload": {"x": 0.9999999999999998}},
                {"id": 2, "vector": [1.0, 0.0], "payload": {"x": 0.9999999999999999}},
                {"id": 3, "vector": [1.0, 0.0], "payload": {"x": 1.0}},
                {"id": 4, "vector": [1.0, 0.0], "payload": {"x": 1.0000000000000002}},
            ]
        },
    )
    assert response.ok
    yield
    drop_collection(collection_name=collection_name)


def test_float_payload_precision_and_strict_range(collection_name):
    scroll_all = request_with_validation(
        api="/collections/{collection_name}/points/scroll",
        method="POST",
        path_params={"collection_name": collection_name},
        body={"limit": 5, "with_payload": True, "with_vector": False},
    )
    assert scroll_all.ok
    points = sorted(scroll_all.json()["result"]["points"], key=lambda p: p["id"])
    assert [p["payload"]["x"] for p in points] == [
        0.9999999999999996,
        0.9999999999999998,
        0.9999999999999999,
        1.0,
        1.0000000000000002,
    ]

    filtered = request_with_validation(
        api="/collections/{collection_name}/points/scroll",
        method="POST",
        path_params={"collection_name": collection_name},
        body={
            "limit": 5,
            "with_payload": False,
            "with_vector": False,
            "filter": {"must": [{"key": "x", "range": {"lt": 1.0}}]},
        },
    )
    assert filtered.ok
    assert sorted(p["id"] for p in filtered.json()["result"]["points"]) == [0, 1, 2]
