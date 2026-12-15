import pathlib

from .custom_sharding import create_collection_with_custom_sharding, create_shard
from .fixtures import random_dense_vector
from .utils import *

N_PEERS = 3
COLLECTION_NAME = "test_collection"

COMMON = "paris"
# Points with the `COMMON` value on the shard placed on each peer
COMMON_PER_SHARD = [50, 2, 2]
# Distinct values (sorted before `COMMON`, so they also win ties) on the shards placed on peers 1 and 2. More than the
# per-shard oversampling (128 for small limits), each one more frequent than
# `COMMON` on that shard, so these shards leave `COMMON` out of their top values.
FILLER_VALUES = 150
FILLER_POINTS_PER_VALUE = 3

# `HIDDEN` (key `tag`) has `HIDDEN_PER_SHARD` points on every shard, and every
# shard also has `FILLER_VALUES` values with `FILLER_POINTS_PER_VALUE` points
# each. So `HIDDEN` is outside the top of every shard, but first in total.
HIDDEN = "hidden"
HIDDEN_PER_SHARD = 2

# Key `near`: `CANDIDATE` has `CANDIDATE_PER_SHARD` points on the shards. On the
# shards where it has 1 point, it ties with `NEAR_FILLERS` values of 1 point and
# sorts after them, so those shards leave it out of their top. `NEAR_TOP` has
# more points than `CANDIDATE` on the first shard, but fewer in total.
CANDIDATE = "zz-candidate"
CANDIDATE_PER_SHARD = [3, 1, 1]
NEAR_TOP = "m-top"
NEAR_TOP_POINTS = 4
NEAR_FILLERS = 300


def upsert(peer_url, shard_key, points):
    for start in range(0, len(points), 500):
        r = requests.put(
            f"{peer_url}/collections/{COLLECTION_NAME}/points?wait=true",
            json={"shard_key": shard_key, "points": points[start:start + 500]},
        )
        assert_http_ok(r)


def facet(peer_url, limit, exact, filter=None, key="city"):
    r = requests.post(
        f"{peer_url}/collections/{COLLECTION_NAME}/facet",
        json={"key": key, "limit": limit, "exact": exact, "filter": filter},
    )
    assert_http_ok(r)
    return r.json()["result"]["hits"]


def count(peer_url, value, filter=None, key="city"):
    must = [{"key": key, "match": {"value": value}}]
    if filter is not None:
        must.append(filter)
    r = requests.post(
        f"{peer_url}/collections/{COLLECTION_NAME}/points/count",
        json={"exact": True, "filter": {"must": must}},
    )
    assert_http_ok(r)
    return r.json()["result"]["count"]


def test_exact_facet_counts_values_truncated_by_remote_shards(tmp_path: pathlib.Path):
    """
    A value which is in the top of one shard, but not in the top of the remote
    shards, must still get the counts of the remote shards in an exact facet.
    A value which is in the top of no shard, but in the top in total, must be
    returned by an exact facet.

    See https://github.com/qdrant/qdrant/issues/12128
    """
    assert_project_root()

    peer_api_uris, _peer_dirs, _bootstrap_uri = start_cluster(tmp_path, N_PEERS)

    create_collection_with_custom_sharding(peer_api_uris[0])
    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_api_uris)

    # One shard key on each peer, so each node has one local and two remote shards
    shard_keys = []
    for i, peer_url in enumerate(peer_api_uris):
        peer_id = get_cluster_info(peer_url)["peer_id"]
        shard_key = f"k{i}"
        create_shard(peer_api_uris[0], COLLECTION_NAME, shard_key=shard_key, placement=[peer_id])
        shard_keys.append(shard_key)

    r = requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/index?wait=true",
        json={"field_name": "city", "field_schema": "keyword"},
    )
    assert_http_ok(r)
    r = requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/index?wait=true",
        json={"field_name": "parity", "field_schema": "integer"},
    )
    assert_http_ok(r)
    r = requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/index?wait=true",
        json={"field_name": "tag", "field_schema": "keyword"},
    )
    assert_http_ok(r)
    r = requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/index?wait=true",
        json={"field_name": "uid", "field_schema": "keyword"},
    )
    assert_http_ok(r)
    r = requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/index?wait=true",
        json={"field_name": "near", "field_schema": "keyword"},
    )
    assert_http_ok(r)

    point_id = 0

    def make_point(value, key="city"):
        nonlocal point_id
        point_id += 1
        return {
            "id": point_id,
            "vector": random_dense_vector(),
            # `uid` is unique per point: no value can be proven to be in the top
            # without more than the oversampled values of every shard.
            "payload": {key: value, "parity": point_id % 2, "uid": f"u{point_id:06}"},
        }

    for i, shard_key in enumerate(shard_keys):
        points = [make_point(COMMON) for _ in range(COMMON_PER_SHARD[i])]
        if i > 0:
            points += [
                make_point(f"city-{i}-{value}")
                for value in range(FILLER_VALUES)
                for _ in range(FILLER_POINTS_PER_VALUE)
            ]
        points += [make_point(HIDDEN, key="tag") for _ in range(HIDDEN_PER_SHARD)]
        points += [make_point(CANDIDATE, key="near") for _ in range(CANDIDATE_PER_SHARD[i])]
        points += [make_point(f"n-{i}-{value:03}", key="near") for value in range(NEAR_FILLERS)]
        if i == 0:
            points += [make_point(NEAR_TOP, key="near") for _ in range(NEAR_TOP_POINTS)]
        points += [
            make_point(f"tag-{i}-{value}", key="tag")
            for value in range(FILLER_VALUES)
            for _ in range(FILLER_POINTS_PER_VALUE)
        ]
        upsert(peer_api_uris[0], shard_key, points)

    expected_common = sum(COMMON_PER_SHARD)
    assert count(peer_api_uris[0], COMMON) == expected_common

    expected_hidden = HIDDEN_PER_SHARD * len(shard_keys)
    assert count(peer_api_uris[0], HIDDEN, key="tag") == expected_hidden
    assert expected_hidden > FILLER_POINTS_PER_VALUE
    assert sum(CANDIDATE_PER_SHARD) > NEAR_TOP_POINTS > CANDIDATE_PER_SHARD[0]

    # A user filter with a single `should` condition
    parity_filter = {"should": [{"key": "parity", "match": {"value": 0}}]}
    expected_common_even = count(peer_api_uris[0], COMMON, parity_filter)
    assert 0 < expected_common_even < expected_common

    for peer_url in peer_api_uris:
        for limit in [1, 5]:
            hits = facet(peer_url, limit=limit, exact=True)
            assert len(hits) == limit
            assert hits[0] == {"value": COMMON, "count": expected_common}, hits
            # All returned counts are exact
            for hit in hits:
                assert hit["count"] == count(peer_url, hit["value"]), hit
            # Sorted by count, descending
            assert [hit["count"] for hit in hits] == sorted((hit["count"] for hit in hits), reverse=True)

        hits = facet(peer_url, limit=3, exact=True, filter=parity_filter)
        assert hits[0] == {"value": COMMON, "count": expected_common_even}, hits
        for hit in hits:
            assert hit["count"] == count(peer_url, hit["value"], parity_filter), hit

        # `CANDIDATE` is left out of the top of the remote shards where it has
        # 1 point, but it is returned by the first shard, so its exact count is
        # fetched as a candidate.
        hits = facet(peer_url, limit=1, exact=True, key="near")
        assert hits == [{"value": CANDIDATE, "count": sum(CANDIDATE_PER_SHARD)}], hits

        hits = facet(peer_url, limit=1, exact=True, key="tag")
        assert hits == [{"value": HIDDEN, "count": expected_hidden}], hits

        hits = facet(peer_url, limit=5, exact=True, key="uid")
        # Ties are broken by value, the same as on a single node
        assert hits == [{"value": f"u{i:06}", "count": 1} for i in range(1, 6)], hits
