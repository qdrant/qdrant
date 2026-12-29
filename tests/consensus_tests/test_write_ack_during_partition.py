from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import pathlib

from .fixtures import create_collection, upsert_points
from .raft_messages import decode_raft_message
from .utils import *

N_PEERS = 3
COLLECTION_NAME = "test_collection"
RAFT_SEND = "/qdrant.Raft/Send"
UPSERT = "/qdrant.PointsInternal/Upsert"


def upsert(peer_uri, point_id):
    return upsert_points(peer_uri, [{"id": point_id, "vector": [1.0, 0.0, 0.0, 0.0]}])


def point_ids(peer_uri):
    response = requests.post(
        f"{peer_uri}/collections/{COLLECTION_NAME}/points/scroll", json={"limit": 100}, timeout=10,
    )
    assert_http_ok(response)
    return {point["id"] for point in response.json()["result"]["points"]}


def replica_state(peer_uri, peer_id):
    info = get_collection_cluster_info(peer_uri, COLLECTION_NAME)
    shards = info["remote_shards"] + [{"peer_id": info["peer_id"], **shard} for shard in info["local_shards"]]
    return next(shard["state"] for shard in shards if shard["peer_id"] == peer_id)


# A peer that is cut off from the majority must not acknowledge writes that only its own replica
# applied. The majority deactivates that replica, and recovery overwrites it after the peers
# reconnect, so such writes would be lost.
def test_write_ack_during_partition(tmp_path: pathlib.Path):
    assert_project_root()

    peer_uris, _, _ = start_cluster(tmp_path, N_PEERS, use_peer_proxy=True)
    proxies = [peer.proxy for peer in processes]
    peer_ids = [get_cluster_info(uri)["peer_id"] for uri in peer_uris]

    create_collection(peer_uris[0], shard_number=1, replication_factor=2)
    wait_collection_exists_and_active_on_all_peers(COLLECTION_NAME, peer_uris)

    holders = [
        index for index, uri in enumerate(peer_uris)
        if get_collection_cluster_info(uri, COLLECTION_NAME)["local_shards"]
    ]
    isolated, connected = holders

    acknowledged = set()

    def write(index, point_id):
        if upsert(peer_uris[index], point_id).ok:
            acknowledged.add(point_id)

    write(isolated, 1)
    assert acknowledged == {1}

    with ThreadPoolExecutor() as executor:
        with ExitStack() as partition:
            for index, proxy in enumerate(proxies):
                from_isolated = lambda request: decode_raft_message(request).from_peer == peer_ids[isolated]
                blocks_all = index == isolated
                partition.enter_context(
                    proxy.block_rpc(RAFT_SEND, (lambda _: True) if blocks_all else from_isolated)
                )
                partition.enter_context(proxy.block_rpc(UPSERT))

            # The first write fails on the other replica, and waits for consensus to deactivate it.
            # The next ones skip that replica.
            writes = [executor.submit(write, isolated, 2)]
            time.sleep(2)
            writes += [executor.submit(write, isolated, point_id) for point_id in (3, 4)]
            time.sleep(2)

            # The majority deactivates the replica of the isolated peer
            write(connected, 5)
            assert replica_state(peer_uris[connected], peer_ids[isolated]) == "Dead"
            assert replica_state(peer_uris[isolated], peer_ids[isolated]) == "Active"

            # The writes time out waiting for consensus to deactivate the other replica
            for result in writes:
                result.result()

            # Once one did, the next ones fail right away
            started = time.monotonic()
            write(isolated, 7)
            assert time.monotonic() - started < 5
            assert 7 not in acknowledged

    for uri in peer_uris:
        wait_for_all_replicas_active(uri, COLLECTION_NAME, min_local_replicas=0)

    # Writes work again, also through the peer that was cut off
    write(isolated, 6)
    assert {1, 5, 6} <= acknowledged

    for index in holders:
        missing = acknowledged - point_ids(peer_uris[index])
        assert not missing, f"peer {index} lost acknowledged points {missing}"


# With two peers there is no majority without this one, so nobody can deactivate its replica. It must
# keep taking writes while the other peer is down, although consensus can't confirm anything.
def test_write_with_one_of_two_peers_down(tmp_path: pathlib.Path):
    assert_project_root()

    peer_uris, _, _ = start_cluster(tmp_path, 2)
    create_collection(peer_uris[0], shard_number=1, replication_factor=2)
    wait_collection_exists_and_active_on_all_peers(COLLECTION_NAME, peer_uris)

    processes.pop().kill()

    # The first write fails on the other replica, and waits in vain for consensus to deactivate it
    with ThreadPoolExecutor() as executor:
        first_write = executor.submit(upsert, peer_uris[0], 1)
        time.sleep(2)

        # The next ones skip that replica
        assert_http_ok(upsert(peer_uris[0], 2))
        assert not first_write.done()

        assert not first_write.result().ok

    assert 2 in point_ids(peer_uris[0])
