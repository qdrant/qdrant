from math import isclose

import pytest

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True, scope="module")
def setup(collection_name):
    basic_collection_setup(collection_name=collection_name)
    yield
    drop_collection(collection_name=collection_name)


def query(collection_name, body):
    response = request_with_validation(
        api="/collections/{collection_name}/points/query",
        method="POST",
        path_params={"collection_name": collection_name},
        body=body,
    )
    assert response.ok, response.text
    return response.json()["result"]["points"]


def scores(collection_name, body):
    """Scores of a standalone query, by point id"""
    return {p["id"]: p["score"] for p in query(collection_name, body)}


FULL = {"query": [0.1, 0.9, 0.2, 0.3], "limit": 3}
INNER = {"query": [0.2, 0.1, 0.9, 0.1], "limit": 5}
OTHER = {"query": [0.9, 0.1, 0.1, 0.1], "limit": 3}


def test_query_with_prefetch_scores_fusion(collection_name):
    request = {
        "prefetch": [
            {**FULL, "prefetch": INNER},  # prefetch[0], single object inner prefetch
            OTHER,  # prefetch[1]
        ],
        "query": {"fusion": "dbsf"},
        "limit": 10,
        "with_prefetch_scores": True,
    }
    points = query(collection_name, request)
    assert len(points) > 0

    inner_scores = scores(collection_name, INNER)
    # A nested prefetch is a rescore of its inner prefetch
    full_scores = scores(
        collection_name,
        {
            "prefetch": INNER,
            "query": FULL["query"],
            "limit": FULL["limit"],
        },
    )
    other_scores = scores(collection_name, OTHER)

    for point in points:
        prefetch = point["prefetch_scores"]
        assert len(prefetch) == 2

        full = prefetch[0]
        if point["id"] in full_scores:
            # raw score, not the normalized one of DBSF
            assert isclose(full["score"], full_scores[point["id"]], abs_tol=1e-5)
            # single object prefetch still gets an array of one
            assert len(full["prefetch"]) == 1
            assert isclose(full["prefetch"][0]["score"], inner_scores[point["id"]], abs_tol=1e-5)
            assert "prefetch" not in full["prefetch"][0]
        else:
            assert full is None

        other = prefetch[1]
        if point["id"] in other_scores:
            assert isclose(other["score"], other_scores[point["id"]], abs_tol=1e-5)
            assert "prefetch" not in other
        else:
            assert other is None

        assert full is not None or other is not None


def test_query_with_prefetch_scores_rescore(collection_name):
    request = {
        "prefetch": [FULL, OTHER],
        "query": [0.5, 0.5, 0.5, 0.5],
        "limit": 10,
        "with_prefetch_scores": True,
        "with_payload": True,
    }
    points = query(collection_name, request)
    assert len(points) > 0

    full_scores = scores(collection_name, FULL)
    other_scores = scores(collection_name, OTHER)

    for point in points:
        assert "payload" in point
        full, other = point["prefetch_scores"]
        assert (full is None) == (point["id"] not in full_scores)
        assert (other is None) == (point["id"] not in other_scores)
        if full is not None:
            assert isclose(full["score"], full_scores[point["id"]], abs_tol=1e-5)
        if other is not None:
            assert isclose(other["score"], other_scores[point["id"]], abs_tol=1e-5)


def test_query_with_prefetch_scores_unscored(collection_name):
    request = {
        "prefetch": [
            FULL,
            {"query": {"sample": "random"}, "limit": 100},
        ],
        "query": {"fusion": "rrf"},
        "limit": 100,
        "with_prefetch_scores": True,
    }
    points = query(collection_name, request)
    assert len(points) > 0
    for point in points:
        # every point is in the sample, which has no score
        assert point["prefetch_scores"][1] == {"score": None}


def test_query_without_prefetch_scores(collection_name):
    # Disabled by default
    points = query(
        collection_name,
        {"prefetch": [FULL, OTHER], "query": {"fusion": "rrf"}, "limit": 10},
    )
    assert len(points) > 0
    assert all("prefetch_scores" not in p for p in points)

    # No prefetches
    points = query(collection_name, {"query": FULL["query"], "with_prefetch_scores": True})
    assert len(points) > 0
    assert all("prefetch_scores" not in p for p in points)


def test_query_batch_with_prefetch_scores(collection_name):
    response = request_with_validation(
        api="/collections/{collection_name}/points/query/batch",
        method="POST",
        path_params={"collection_name": collection_name},
        body={
            "searches": [
                {"prefetch": [FULL, OTHER], "query": {"fusion": "rrf"}, "with_prefetch_scores": True},
                {"prefetch": [FULL, OTHER], "query": {"fusion": "rrf"}},
            ]
        },
    )
    assert response.ok, response.text
    with_results, without_results = response.json()["result"]
    assert all(len(p["prefetch_scores"]) == 2 for p in with_results["points"])
    assert all("prefetch_scores" not in p for p in without_results["points"])
