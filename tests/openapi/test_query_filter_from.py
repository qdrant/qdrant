import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation


UUID = "2d026a48-6b2a-4865-b421-5833948b05a7"


def request(collection, path, body, method="POST", **params):
    return request_with_validation(
        api="/collections/{collection_name}" + path,
        method=method,
        path_params={"collection_name": collection},
        query_params=params,
        body=body,
    )


@pytest.fixture(scope="module")
def videos(collection_name):
    source = collection_name + "_videos"
    for name in [collection_name, source]:
        drop_collection(name)
        response = request(name, "", {"vectors": {"size": 2, "distance": "Dot"}}, "PUT")
        assert response.ok, response.text

    videos = [
        {"id": 1, "vector": {}, "payload": {"active": True, "keys": [1, "a", "a"]}},
        {"id": 2, "vector": {}, "payload": {"active": False, "keys": [2]}},
        {"id": UUID, "vector": {}, "payload": {"active": True, "keys": ["a", None]}},
    ]
    chunks = [
        {"id": 10, "vector": [1, 0], "payload": {"video": 1, "language": "en"}},
        {"id": 11, "vector": [2, 0], "payload": {"video": 1, "language": "de"}},
        {"id": 12, "vector": [3, 0], "payload": {"video": 2, "language": "en"}},
        {"id": 13, "vector": [4, 0], "payload": {"video": "a", "language": "de"}},
        {"id": 14, "vector": [5, 0], "payload": {"video": UUID, "language": "de"}},
    ]
    for name, points in [(source, videos), (collection_name, chunks)]:
        response = request(name, "/points", {"points": points}, "PUT", wait="true")
        assert response.ok, response.text

    yield {
        "collection": source,
        "key": "video",
        "filter": {"must": [{"key": "active", "match": {"value": True}}]},
        "limit": 2,
    }
    drop_collection(source)
    drop_collection(collection_name)


def test_filter_before_ranking(collection_name, videos):
    # The highest scoring English chunk belongs to an inactive video.
    response = request(collection_name, "/points/query", {
        "query": [1, 0],
        "filter_from": videos,
        "filter": {"should": [{"key": "language", "match": {"value": "en"}}]},
        "limit": 1,
    })
    assert response.ok, response.text
    assert [p["id"] for p in response.json()["result"]["points"]] == [10]


def test_filter_from_batch(collection_name, videos):
    response = request(collection_name, "/points/query/batch", {"searches": [
        {"filter_from": videos},
        {"filter_from": {**videos, "source_key": "keys"}},
        {"filter_from": {**videos, "source_key": "missing"}},
        {"filter_from": {**videos, "filter": {"must": [{"has_id": [404]}]}}},
        {"limit": 1},
    ]})
    assert response.ok, response.text
    assert [[p["id"] for p in r["points"]] for r in response.json()["result"]] == [
        [10, 11, 14], [10, 11, 13], [], [], [10],
    ]


def test_filter_from_reads_current_source_payload(collection_name, videos):
    lookup = {**videos, "filter": {"must": [{"key": "featured", "match": {"value": True}}]}}
    for featured, expected in [(True, [12]), (False, [])]:
        response = request(videos["collection"], "/points/payload", {
            "points": [2],
            "payload": {"featured": featured},
        }, wait="true")
        assert response.ok, response.text
        response = request(collection_name, "/points/query", {"filter_from": lookup})
        assert response.ok, response.text
        assert [p["id"] for p in response.json()["result"]["points"]] == expected


def test_filter_from_array_limit(collection_name, videos):
    response = request(videos["collection"], "/points/payload", {
        "points": [1],
        "payload": {"many": [1] * 10001},
    }, wait="true")
    assert response.ok, response.text
    response = request(collection_name, "/points/query", {"filter_from": {**videos, "source_key": "many"}})
    assert response.status_code == 400, response.text
    assert "batch key count" in response.json()["status"]["error"]


def test_filter_from_large_keyword_set(collection_name, videos):
    response = request(collection_name, "/index", {
        "field_name": "language", "field_schema": "keyword",
    }, "PUT", wait="true")
    assert response.ok, response.text
    keys = [str(i) for i in range(10_000)] + ["en", "en"]
    response = request(videos["collection"], "/points/payload", {
        "points": [1], "payload": {"languages": keys},
    }, wait="true")
    assert response.ok, response.text
    lookup = {**videos, "source_key": "languages", "key": "language", "limit": len(keys)}
    query = {"query": [1, 0], "filter_from": lookup}
    response = request(collection_name, "/points/query", query)
    assert response.ok, response.text
    assert [p["id"] for p in response.json()["result"]["points"]] == [12, 10]

    # Duplicates still consume the raw value budget.
    lookup["limit"] -= 1
    response = request(collection_name, "/points/query", query)
    assert response.status_code == 400, response.text
    assert "batch key count" in response.json()["status"]["error"]


def test_filter_from_overflow(collection_name, videos):
    response = request(collection_name, "/points/query", {"filter_from": {**videos, "limit": 1}})
    assert response.status_code == 400
    assert "filter_from" in response.json()["status"]["error"]


def test_filter_from_fail_query(collection_name, videos):
    response = request(collection_name, "/points/query/batch", {
        "on_error": "fail_query",
        "searches": [
            {"filter_from": {**videos, "limit": 1}},
            {"filter_from": videos},
            {"filter_from": {**videos, "source_key": "active"}},
            {"limit": 1},
        ],
    })
    assert response.ok, response.text
    result = response.json()["result"]
    assert [result[i]["error"]["code"] for i in [0, 2]] == ["bad_request", "bad_request"]
    assert [[p["id"] for p in item["points"]] for item in result] == [[], [10, 11, 14], [], [10]]


def test_filter_from_batch_limit(collection_name, videos):
    lookup = {"filter_from": {**videos, "limit": 500_001}}
    response = request(collection_name, "/points/query/batch", {"searches": [lookup, lookup]})
    assert response.status_code == 400, response.text
    assert "Combined filter_from limits" in response.json()["status"]["error"]


def test_filter_from_prefetch(collection_name, videos):
    # Point 14 wins globally. Restricting the prefetch to the first video must return 11.
    response = request(collection_name, "/points/query", {
        "prefetch": {"query": [1, 0], "limit": 1},
        "query": [1, 0],
        "filter_from": {**videos, "filter": {"must": [{"has_id": [1]}]}},
        "limit": 1,
    })
    assert response.ok, response.text
    assert [p["id"] for p in response.json()["result"]["points"]] == [11]


@pytest.mark.parametrize("source", [True, False])
def test_filter_from_strict_mode(collection_name, videos, source):
    name = videos["collection"] if source else collection_name
    config = {"max_query_limit": 1} if source else {"unindexed_filtering_retrieve": False}
    response = request(name, "", {"strict_mode_config": {"enabled": True, **config}}, "PATCH")
    assert response.ok, response.text
    try:
        response = request(collection_name, "/points/query", {"filter_from": videos})
        assert response.status_code == 400, response.text
        assert ("limit" if source else "video") in response.json()["status"]["error"]
    finally:
        response = request(name, "", {"strict_mode_config": {"enabled": False}}, "PATCH")
        assert response.ok, response.text


def test_filter_from_multiple_pages(collection_name, videos):
    source = collection_name + "_paged"
    drop_collection(source)
    response = request(source, "", {"vectors": {}, "shard_number": 2}, "PUT")
    assert response.ok, response.text
    try:
        # Only the first and last source keys occur in the target. A skipped
        # first point on page two would remove the highest-scoring result.
        count = 10_001
        response = request(source, "/points", {"batch": {
            "ids": list(range(count)),
            "vectors": {},
            "payloads": [{"join_key": 1}] + [{"join_key": i} for i in range(3, count + 1)]
                        + [{"join_key": 2}],
        }}, "PUT", wait="true")
        assert response.ok, response.text
        lookup = {"collection": source, "source_key": "join_key", "key": "video", "limit": count}
        query = {
            "query": [1, 0],
            "filter_from": lookup,
            "filter": {"must": [{"key": "language", "match": {"value": "en"}}]},
        }
        response = request(collection_name, "/points/query", query)
        assert response.ok, response.text
        assert [p["id"] for p in response.json()["result"]["points"]] == [12, 10]

        lookup["limit"] = count - 1
        response = request(collection_name, "/points/query", query)
        assert response.status_code == 400, response.text
        assert "more points than its limit" in response.json()["status"]["error"]

        # Strict mode applies to the full requested count, even though each page fits.
        response = request(source, "", {
            "strict_mode_config": {"enabled": True, "max_query_limit": count - 1},
        }, "PATCH")
        assert response.ok, response.text
        lookup["limit"] = count
        response = request(collection_name, "/points/query", query)
        assert response.status_code == 400, response.text
        assert "limit" in response.json()["status"]["error"]
        assert "more points" not in response.json()["status"]["error"]
    finally:
        drop_collection(source)
