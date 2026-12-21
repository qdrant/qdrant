"""Searches that rescore quantized results, end to end: with `rescoring_strategy: by_shard`
(and `auto`), the shard rescores its best candidates after merging the segments. Scores must be
the original ones, and with every point as a candidate the result is the exact top."""

import random
import time

import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation

DIM = 32
POINTS = 2000
SEGMENTS = 4
LIMIT = 10


def create_collection(collection_name, indexed):
    drop_collection(collection_name)
    if indexed:
        # HNSW segments search a graph for candidates; small ones, to keep several
        optimizers_config = {
            "default_segment_number": SEGMENTS,
            "indexing_threshold": 10,
            "max_segment_size": 64,
        }
    else:
        # No optimization: the appendable segments search their quantized vectors
        optimizers_config = {
            "default_segment_number": SEGMENTS,
            "indexing_threshold": 1_000_000,
        }
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "vectors": {"size": DIM, "distance": "Dot"},
            "quantization_config": {"binary": {"always_ram": True}},
            "optimizers_config": optimizers_config,
            "rescoring_strategy": "by_shard",
        },
    )
    assert response.ok, response.text


def upsert_points(collection_name):
    rng = random.Random(42)
    points = [
        {
            "id": i,
            "vector": [rng.uniform(-1.0, 1.0) for _ in range(DIM)],
            "payload": {"n": i},
        }
        for i in range(POINTS)
    ]
    for start in range(0, POINTS, 500):
        response = request_with_validation(
            api='/collections/{collection_name}/points',
            method="PUT",
            path_params={'collection_name': collection_name},
            query_params={'wait': 'true'},
            body={"points": points[start:start + 500]},
        )
        assert response.ok, response.text
    return {point["id"]: point["vector"] for point in points}


def collection_info(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    return response.json()["result"]


def wait_for_optimizations(collection_name, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        info = collection_info(collection_name)
        if info["status"] == "green":
            return info
        time.sleep(0.5)
    raise TimeoutError(f"collection still {info['status']}")


def set_strategy(collection_name, strategy):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PATCH",
        path_params={'collection_name': collection_name},
        body={"rescoring_strategy": strategy},
    )
    assert response.ok, response.text


def search(collection_name, query, params, limit=LIMIT, with_vector=False):
    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "query": query,
            "limit": limit,
            "params": params,
            "with_payload": True,
            "with_vector": with_vector,
        },
    )
    assert response.ok, response.text
    return response.json()["result"]["points"]


def search_batch(collection_name, query, params, limit=LIMIT):
    """The same search in a batch, next to an exact one"""
    response = request_with_validation(
        api='/collections/{collection_name}/points/query/batch',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "searches": [
                {"query": query, "limit": limit, "params": EXACT},
                {"query": query, "limit": limit, "params": params, "with_payload": True},
            ]
        },
    )
    assert response.ok, response.text
    return response.json()["result"][1]["points"]


def rescoring(oversampling=None):
    quantization = {"rescore": True}
    if oversampling is not None:
        quantization["oversampling"] = oversampling
    return {"quantization": quantization}


EXACT = {"exact": True}


def dot(a, b):
    return sum(x * y for x, y in zip(a, b))


def queries(count=10):
    rng = random.Random(7)
    return [[rng.uniform(-1.0, 1.0) for _ in range(DIM)] for _ in range(count)]


@pytest.fixture(params=[False, True], ids=["plain", "indexed"])
def collection(request, collection_name):
    indexed = request.param
    create_collection(collection_name, indexed)
    vectors = upsert_points(collection_name)
    info = wait_for_optimizations(collection_name)
    assert info["points_count"] == POINTS
    # Several segments, so that candidates of different segments are cut together
    assert info["segments_count"] > 1, info
    yield collection_name, vectors
    drop_collection(collection_name)


def test_all_candidates_give_the_exact_top(collection):
    """With every point a candidate, the shard rescores them all: the exact top, with exact
    scores, payload and vectors."""
    collection_name, vectors = collection
    everything = rescoring(oversampling=POINTS / LIMIT)
    for query in queries():
        exact = search(collection_name, query, EXACT, with_vector=True)
        by_shard = search(collection_name, query, everything, with_vector=True)
        assert [p["id"] for p in by_shard] == [p["id"] for p in exact]
        for rescored, expected in zip(by_shard, exact):
            assert rescored["score"] == pytest.approx(expected["score"], rel=1e-4, abs=1e-4)
            assert rescored["payload"] == {"n": rescored["id"]}
            assert rescored["vector"] == pytest.approx(vectors[rescored["id"]], abs=1e-5)


@pytest.mark.parametrize("strategy", ["by_shard", "auto"])
@pytest.mark.parametrize("oversampling", [None, 2.0])
def test_scores_are_original_scores(collection, strategy, oversampling):
    """Whatever the cut, every returned score is the point's original score, best first, and
    the limit is filled."""
    collection_name, vectors = collection
    set_strategy(collection_name, strategy)
    for query in queries():
        for result in [
            search(collection_name, query, rescoring(oversampling)),
            search_batch(collection_name, query, rescoring(oversampling)),
        ]:
            assert len(result) == LIMIT
            scores = [p["score"] for p in result]
            assert scores == sorted(scores, reverse=True)
            for point in result:
                exact = dot(query, vectors[point["id"]])
                assert point["score"] == pytest.approx(exact, rel=1e-4, abs=1e-4)
                assert point["payload"] == {"n": point["id"]}


def test_searches_without_rescoring_are_unchanged(collection):
    """A search that does not rescore returns the same under every strategy."""
    collection_name, _ = collection
    no_rescore = {"quantization": {"rescore": False}}
    for params in [no_rescore, EXACT]:
        for query in queries(5):
            results = []
            for strategy in ["by_segment", "by_shard", "auto"]:
                set_strategy(collection_name, strategy)
                results.append(search(collection_name, query, params))
            assert results[1] == results[0]
            assert results[2] == results[0]


def test_same_points_every_time(collection):
    """Repeated searches return the same points in the same order."""
    collection_name, _ = collection
    query = queries(1)[0]
    first = search(collection_name, query, rescoring(4.0))
    for _ in range(20):
        assert search(collection_name, query, rescoring(4.0)) == first
