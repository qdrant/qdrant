import logging
import pathlib

from .fixtures import create_collection, upsert_random_points, upsert_points, random_dense_vector, set_strict_mode
from .utils import *

logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger()

N_PEERS = 2
N_SHARDS = 1
N_REPLICAS = 1
COLLECTION_NAME = "test_collection_strict_mode"


def test_vector_storage_strict_mode_upsert(tmp_path: pathlib.Path):
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, 4)

    strict_mode = {
        "enabled": True,
        "max_collection_vector_size_bytes": 11600,
    }
    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=4, replication_factor=N_REPLICAS, strict_mode=strict_mode)

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    # Insert points into leader
    for i in range(10):
        upsert_random_points(peer_urls[0], 100, collection_name=COLLECTION_NAME, offset=i*100)

    # Check that each node blocks new points now
    for peer_url in peer_urls:
        for _ in range(32):
            point = {"id": 1001, "payload": {}, "vector": random_dense_vector()}
            res = upsert_points(peer_url, [point], collection_name=COLLECTION_NAME)
            if not res.ok:
                assert "Max vector storage size" in res.json()['status']['error']
                return

    raise AssertionError("Should have blocked upsert but didn't")


def test_vector_storage_strict_mode_upsert_no_local_shard(tmp_path: pathlib.Path):
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=1, replication_factor=N_REPLICAS, sharding_method="custom")

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    collection_info = get_cluster_info(peer_urls[0])
    non_leader = 0
    for peer_id, peer_info in collection_info['peers'].items():
        peer_id = int(peer_id)
        if peer_id != int(collection_info['peer_id']):
            non_leader = peer_id
            break

    create_shard_key("non_leader", peer_urls[0], collection=COLLECTION_NAME, placement=[non_leader])

    for _ in range(32):
        point = {"id": 1, "payload": {}, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader").raise_for_status()

    set_strict_mode(peer_urls[0], COLLECTION_NAME, {
        "enabled": True,
        "max_collection_vector_size_bytes": 33,
    })

    wait_for_strict_mode_enabled(peer_urls[1], COLLECTION_NAME)

    for _ in range(32):
        point = {"id": 2, "payload": {}, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader").raise_for_status()

    for _ in range(32):
        point = {"id": 3, "payload": {}, "vector": random_dense_vector()}
        res = upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader")
        if not res.ok:
            assert "Max vector storage size" in res.json()['status']['error']
            assert not res.ok
            return

    raise AssertionError("Should have blocked upsert but didn't")


def test_vector_storage_strict_mode_upsert_local_shard(tmp_path: pathlib.Path):
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=N_SHARDS, replication_factor=N_REPLICAS)

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    for _ in range(32):
        point = {"id": 1, "payload": {}, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME).raise_for_status()

    set_strict_mode(peer_urls[0], COLLECTION_NAME, {
        "enabled": True,
        "max_collection_vector_size_bytes": 33,
    })

    wait_for_strict_mode_enabled(peer_urls[1], COLLECTION_NAME)

    for _ in range(32):
        point = {"id": 2, "payload": {}, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME).raise_for_status()

    for _ in range(32):
        point = {"id": 3, "payload": {}, "vector": random_dense_vector()}
        res = upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME)
        if not res.ok:
            assert "Max vector storage size" in res.json()['status']['error']
            assert not res.ok
            return

    raise AssertionError("Should have blocked upsert but didn't")



def test_payload_strict_mode_upsert(tmp_path: pathlib.Path):
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, 4)

    strict_mode = {
        "enabled": True,
        "max_collection_payload_size_bytes": 8000,
    }
    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=4, replication_factor=N_REPLICAS, strict_mode=strict_mode)

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    # Insert points into leader
    for i in range(10):
        upsert_random_points(peer_urls[0], 100, collection_name=COLLECTION_NAME, offset=i*100)

    # Check that each node blocks new points now
    for peer_url in peer_urls:
        for _ in range(32):
            point = {"id": 1001, "payload": {"city": "Berlin"}, "vector": random_dense_vector()}
            res = upsert_points(peer_url, [point], collection_name=COLLECTION_NAME)
            if not res.ok:
                assert "Max payload storage size" in res.json()['status']['error']
                return

    raise AssertionError("Should have blocked upsert but didn't")



def test_payload_strict_mode_upsert_no_local_shard(tmp_path: pathlib.Path):
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=1, replication_factor=N_REPLICAS, sharding_method="custom")

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    collection_info = get_cluster_info(peer_urls[0])
    non_leader = 0
    for peer_id, peer_info in collection_info['peers'].items():
        peer_id = int(peer_id)
        if peer_id != int(collection_info['peer_id']):
            non_leader = peer_id
            break

    create_shard_key("non_leader", peer_urls[0], collection=COLLECTION_NAME, placement=[non_leader])

    payload = {"country": "Germany", "city": "Berlin"}

    # Use unique point IDs across all phases. The mmap (gridstore) payload
    # storage size estimate is bitmask-based: overwriting the same id keeps
    # old blocks allocated until a periodic flush reclaims them, which makes
    # a same-id test race the flush worker. Unique ids keep every block live,
    # so the post-flush size still reflects all inserted points.
    for i in range(32):
        point = {"id": i, "payload": payload, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader").raise_for_status()

    set_strict_mode(peer_urls[0], COLLECTION_NAME, {
        "enabled": True,
        "max_collection_payload_size_bytes": 10_000,
    })

    wait_for_strict_mode_enabled(peer_urls[1], COLLECTION_NAME)

    for i in range(32, 64):
        point = {"id": i, "payload": payload, "vector": random_dense_vector()}
        upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader").raise_for_status()

    for i in range(64, 96):
        point = {"id": i, "payload": payload, "vector": random_dense_vector()}
        res = upsert_points(peer_urls[0], [point], collection_name=COLLECTION_NAME, shard_key="non_leader")
        if not res.ok:
            assert "Max payload storage size" in res.json()['status']['error']
            assert not res.ok
            return

    raise AssertionError("Should have blocked upsert but didn't")



def test_write_rate_limiting_across_node(tmp_path: pathlib.Path):
    # 2 peers with a single shard without replica to make sure that one of the node is empty
    n_peers = 2
    n_shard = 1
    n_replica = 1
    peer_urls, peer_dirs, bootstrap_url = start_cluster(tmp_path, n_peers)

    create_collection(peer_urls[0], collection=COLLECTION_NAME, shard_number=n_shard, replication_factor=n_replica)

    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_urls)

    empty_peer = None
    for peer_url in peer_urls:
        if 0 == get_collection_local_shards_count(peer_url, COLLECTION_NAME):
            empty_peer = peer_url
            break

    # Make sure that one of the node is empty
    assert empty_peer is not None

    # No rate limiting until we enable it
    for _ in range(32):
        point = {"id": 1, "vector": random_dense_vector()}
        upsert_points(empty_peer, [point], collection_name=COLLECTION_NAME).raise_for_status()

    # Enable rate limiting
    set_strict_mode(peer_urls[0], COLLECTION_NAME, {
        "enabled": True,
        "write_rate_limit": 60,
    })

    wait_for_strict_mode_enabled(peer_urls[1], COLLECTION_NAME)

    # Rate limiting should be triggered, although we are sending requests to the empty node.
    # This proves that the rate limiting error's `retry-after` field is propagated across the cluster from the node that triggered it.
    for _ in range(120):
        point = {"id": 1, "vector": random_dense_vector()}
        response = upsert_points(empty_peer, [point], collection_name=COLLECTION_NAME)

        if not response.ok:
            print(response.json())
            assert response.status_code == 429
            assert "Rate limiting exceeded: Write rate limit exceeded" in response.json()['status']['error']
            assert response.headers['Retry-After'] is not None
            # need to wait about a second for one out of 100 tokens to be replenished
            assert 1 <= int(response.headers['Retry-After']) <= 5
            return

    raise AssertionError("rate limiter was never triggered")


def test_strict_mode_max_filter_update_points_per_shard(tmp_path: pathlib.Path):
    """
    Every replica checks the points that match in its shard. A refusal must reach the client from
    any peer, also if the peer has no replica of the shard, and must not deactivate replicas.
    """
    assert_project_root()

    peer_api_uris, _peer_dirs, _bootstrap_uri = start_cluster(tmp_path, 3)

    create_collection(
        peer_api_uris[0],
        collection=COLLECTION_NAME,
        shard_number=1,
        replication_factor=2,
        sharding_method="custom",
        strict_mode={"enabled": True, "max_filter_update_points_per_shard": 100},
    )
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME, peer_api_uris=peer_api_uris
    )
    # Each shard of `small` is within the limit, but `large` is not
    for shard_key, first_id, count in (("small", 0, 60), ("large", 1000, 300)):
        create_shard_key(
            shard_key, peer_api_uris[0], collection=COLLECTION_NAME, shard_number=1, replication_factor=2
        )
        wait_for_same_commit(peer_api_uris)
        assert_http_ok(requests.put(
            f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/points?wait=true",
            json={
                "points": [
                    {"id": first_id + i, "vector": {}, "payload": {"color": "red"}}
                    for i in range(count)
                ],
                "shard_key": shard_key,
            },
        ))

    red = {"key": "color", "match": {"value": "red"}}

    def update(peer_api_uri, method, path, shard_key, must, params="wait=true"):
        return requests.request(
            method,
            f"{peer_api_uri}/collections/{COLLECTION_NAME}/points{path}?{params}",
            json={"payload": {"color": "red"}, "filter": {"must": must}, "shard_key": shard_key},
        )

    def assert_active():
        for peer_api_uri in peer_api_uris:
            assert check_all_replicas_active(peer_api_uri, COLLECTION_NAME)

    operations = [("POST", "/payload"), ("PUT", "/payload"), ("POST", "/delete")]

    # Also without `wait`, because the check is done before the update is acknowledged
    for peer_api_uri in peer_api_uris:
        for method, path in operations:
            for params in ("wait=true", "wait=false", "wait=true&ordering=strong"):
                resp = update(peer_api_uri, method, path, "large", [red], params)
                assert resp.status_code == 400, resp.text
                assert "too many points in one shard (300 > 100)" in resp.text, resp.text
                assert '\\"total\\": 6,' in resp.text, resp.text
    assert_active()

    for peer_api_uri in peer_api_uris:
        for method, path in operations[:2]:
            assert_http_ok(update(peer_api_uri, method, path, "small", [red]))
        assert get_collection_point_count(peer_api_uri, COLLECTION_NAME, exact=True) == 360

    # Complete the update as suggested by the error
    for index in range(6):
        slice_condition = {"slice": {"total": 6, "index": index}}
        peer_api_uri = peer_api_uris[index % 3]
        assert_http_ok(update(peer_api_uri, "POST", "/delete", "large", [red, slice_condition]))

    for peer_api_uri in peer_api_uris:
        assert get_collection_point_count(peer_api_uri, COLLECTION_NAME, exact=True) == 60
    assert_active()


def test_strict_mode_max_filter_update_points_partially_applied(tmp_path: pathlib.Path):
    """
    If only some of the shards refuse, the error says so and sending all slices completes the update.
    """
    assert_project_root()

    peer_api_uris, _peer_dirs, _bootstrap_uri = start_cluster(tmp_path, 2)
    create_collection(
        peer_api_uris[0],
        collection=COLLECTION_NAME,
        shard_number=2,
        replication_factor=1,
        strict_mode={"enabled": True, "max_filter_update_points_per_shard": 1000},
    )
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME, peer_api_uris=peer_api_uris
    )
    assert_http_ok(requests.put(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/points?wait=true",
        json={"points": [{"id": i, "vector": {}, "payload": {"color": "red"}} for i in range(500)]},
    ))

    # Put the limit between the sizes of both shards
    info = get_collection_cluster_info(peer_api_uris[0], COLLECTION_NAME)
    local = info["local_shards"][0]["points_count"]
    small, large = sorted((local, 500 - local))
    assert small < large
    assert_http_ok(requests.patch(
        f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}",
        json={"strict_mode_config": {"max_filter_update_points_per_shard": small}},
    ))
    wait_for_same_commit(peer_api_uris)

    def delete(*conditions):
        red = {"key": "color", "match": {"value": "red"}}
        return requests.post(
            f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}/points/delete?wait=true",
            json={"filter": {"must": [red, *conditions]}},
        )

    resp = delete()
    assert resp.status_code == 400, resp.text
    assert "1 out of 2 shards" in resp.text, resp.text
    assert f"too many points in one shard ({large} > {small})" in resp.text, resp.text
    assert get_collection_point_count(peer_api_uris[0], COLLECTION_NAME, exact=True) == large

    for index in range(3):
        assert_http_ok(delete({"slice": {"total": 3, "index": index}}))
    assert get_collection_point_count(peer_api_uris[0], COLLECTION_NAME, exact=True) == 0
