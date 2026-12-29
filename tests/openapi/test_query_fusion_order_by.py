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
        body={"vectors": {"size": 1, "distance": "Dot"}},
    )
    assert response.ok, response.text

    # Nearest to [1.0] are the points 10, 9, 8, while the latest are 1, 2, 3
    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={
            "points": [
                {"id": i, "vector": [float(i)], "payload": {"time": 100 - i, "group": i}}
                for i in range(1, 11)
            ]
        },
    )
    assert response.ok, response.text

    response = request_with_validation(
        api="/collections/{collection_name}/index",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={"field_name": "time", "field_schema": "integer"},
    )
    assert response.ok, response.text

    yield
    drop_collection(collection_name)


def query(collection_name, body, endpoint="query"):
    response = request_with_validation(
        api="/collections/{collection_name}/points/" + endpoint,
        method="POST",
        path_params={"collection_name": collection_name},
        body={
            "prefetch": [
                {"query": [1.0], "limit": 3},
                {"query": {"order_by": {"key": "time", "direction": "desc"}}, "limit": 3},
            ],
            **body,
        },
    )
    assert response.ok, response.text
    return response.json()["result"]


# With these weights, the 3 nearest points have the best fused scores, all above 0.6,
# and the points from the order_by prefetch have at most 0.5.
@pytest.mark.parametrize("fusion", ["dbsf", "rrf"])
def test_fusion_ranks_order_by_prefetch_by_fused_score(collection_name, fusion):
    fusion_query = {fusion: {"weights": [5.0, 1.0]}}

    points = query(collection_name, {"query": fusion_query, "limit": 3})["points"]
    assert [point["id"] for point in points] == [10, 9, 8]

    points = query(collection_name, {"query": fusion_query, "score_threshold": 0.6})["points"]
    assert [point["id"] for point in points] == [10, 9, 8]

    # 5 groups of 1 point, so that points from both prefetches get grouped
    groups = query(
        collection_name,
        {"query": fusion_query, "limit": 5, "group_by": "group", "group_size": 1},
        endpoint="query/groups",
    )["groups"]
    assert [group["id"] for group in groups[:3]] == [10, 9, 8]
