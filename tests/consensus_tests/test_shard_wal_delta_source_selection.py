"""
Test how a Dead replica picks the source of its automatic WAL delta transfer.

The recovering replica asks the active replicas for their recovery points and WAL delta bounds,
ranks them, and requests the transfer from the best one:
- a replica that has every operation of the recovering replica ranks above one that has to repair
  its orphan operations
- a replica whose WAL has an untagged record among the records the recovering replica misses ranks
  below one whose WAL doesn't

The second test uses the `untagged_update` staging operation, and is skipped without the staging
feature.
"""

import pathlib
from threading import Thread

from .fixtures import create_collection, upsert_random_points
from .test_shard_wal_delta_orphan_operation import (
    AHEAD_ON_OWN_CLOCKS_LOG,
    COLLECTION_NAME,
    FALLBACK_LOG,
    check_replica_state,
    has_point,
    scroll_all_points,
)
from .utils import *

# RPC that sends an upsert to a remote replica
POINTS_UPSERT_RPC = "/qdrant.PointsInternal/Upsert"

# Point that R's last update upserts, which reaches C but not A
PARTIAL_POINT_ID = 1_000_000

# Right after a restart, a peer may not know the versions of all peers yet, and then picks the
# default transfer method instead of WAL delta for automatic recovery
WAL_DELTA_TRANSFER_ENV = {
    "QDRANT__STORAGE__SHARD_TRANSFER_METHOD": "wal_delta",
}


def upsert_point_ignoring_errors(peer_uri: str, point_id: int):
    try:
        upsert_random_points(peer_uri, 1, offset=point_id, fail_on_error=False)
    except requests.exceptions.RequestException:
        pass


def submit_untagged_update(peer_uri: str):
    r = requests.post(
        f"{peer_uri}/collections/{COLLECTION_NAME}/debug?wait=true",
        json={"untagged_update": {}},
    )
    assert_http_ok(r)


def restart_and_wait_recovered(
    peer_dir: pathlib.Path, bootstrap_uri: str, port: int, peer_id: int, other_uri: str,
) -> str:
    """Restart R, and wait until it recovers its replica automatically.

    Waits for R's own view too: until R sees its replica as Active, it reads from other replicas.
    """
    uri = start_peer(peer_dir, "peer_0_2_restarted.log", bootstrap_uri, port=port, extra_env=WAL_DELTA_TRANSFER_ENV)
    wait_for_peer_online(uri, "/")
    for view_uri in (other_uri, uri):
        wait_for(check_replica_state, view_uri, peer_id, "Active")
        wait_for_collection_shard_transfers_count(view_uri, COLLECTION_NAME, 0)
        wait_for_all_replicas_active(view_uri, COLLECTION_NAME)
    return uri


def read_log(log_file: str) -> str:
    return (pathlib.Path(init_pytest_log_folder()) / log_file).read_text()


def test_wal_delta_source_with_partial_update(tmp_path: pathlib.Path):
    """R's last update reached C but not A, when R died.

    For R, A misses an operation on R's own clock, so A would repair it as an orphan operation and
    erase it. C has it. R must recover from C with a WAL delta, and keep the update. A still misses
    it.
    """
    assert_project_root()

    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, 3, use_peer_proxy=True)
    a_uri, c_uri, r_uri = peer_api_uris
    a_process = processes[0]

    c_peer_id = get_cluster_info(c_uri)["peer_id"]
    r_peer_id = get_cluster_info(r_uri)["peer_id"]

    create_collection(a_uri, shard_number=1, replication_factor=3)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME,
        peer_api_uris=peer_api_uris,
    )

    # Upsert through R, so every replica knows R's clock
    upsert_random_points(r_uri, 100)

    # Upsert a point through R, and hold its update to A at A's proxy
    with a_process.proxy.hold_rpc(POINTS_UPSERT_RPC) as gate:
        upsert = Thread(target=upsert_point_ignoring_errors, args=(r_uri, PARTIAL_POINT_ID), daemon=True)
        upsert.start()

        gate.wait_for_request()
        wait_for(has_point, c_uri, PARTIAL_POINT_ID)

        # Kill R. Its held update to A is cancelled, so A never receives it
        r_process = processes.pop()
        r_port = r_process.p2p_port
        r_process.kill()

        wait_for(gate.cancelled.is_set)

    upsert.join()

    # Upsert through A. A fails to reach R and marks it as Dead
    upsert_random_points(a_uri, 10, offset=1000)
    wait_for(check_replica_state, a_uri, r_peer_id, "Dead")

    assert not has_point(a_uri, PARTIAL_POINT_ID)

    r_uri = restart_and_wait_recovered(peer_dirs[-1], bootstrap_uri, r_port, r_peer_id, a_uri)

    # R ranked C first and requested a WAL delta from it, which C resolved without falling back
    r_log_text = read_log("peer_0_2_restarted.log")
    assert f"by requesting it from {c_peer_id}, ranked SourceRank {{ has_all_operations: true" in r_log_text

    c_log_text = read_log("peer_0_1.log")
    assert f"transfer to peer {r_peer_id} using diff transfer" in c_log_text
    assert FALLBACK_LOG not in c_log_text

    # A didn't treat R's update as an orphan operation
    assert AHEAD_ON_OWN_CLOCKS_LOG not in read_log("peer_0_0.log")

    # R kept its update, A still misses it. Each peer reads from its own replica here, because all
    # of them are Active
    assert has_point(r_uri, PARTIAL_POINT_ID)
    assert has_point(c_uri, PARTIAL_POINT_ID)
    assert not has_point(a_uri, PARTIAL_POINT_ID)


def test_wal_delta_source_with_untagged_record(tmp_path: pathlib.Path):
    """A's WAL has an untagged record among the records R misses, C's WAL doesn't.

    A WAL delta from A would fail on the untagged record. The clocks of A and C look the same to R,
    only the number of tagged records at the end of their WALs tells them apart. R must recover
    from C with a WAL delta, without a fallback.
    """
    assert_project_root()

    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, 3)

    # The untagged update is only available with the staging feature
    skip_if_no_feature(peer_api_uris[0], "staging")

    a_uri, c_uri, r_uri = peer_api_uris

    a_peer_id = get_cluster_info(a_uri)["peer_id"]
    c_peer_id = get_cluster_info(c_uri)["peer_id"]
    r_peer_id = get_cluster_info(r_uri)["peer_id"]

    create_collection(a_uri, shard_number=1, replication_factor=3)
    wait_collection_exists_and_active_on_all_peers(
        collection_name=COLLECTION_NAME,
        peer_api_uris=peer_api_uris,
    )

    upsert_random_points(a_uri, 100)

    # Kill R
    r_process = processes.pop()
    r_port = r_process.p2p_port
    r_process.kill()

    # Upsert through A. A fails to reach R and marks it as Dead
    upsert_random_points(a_uri, 10, offset=1000)
    wait_for(check_replica_state, a_uri, r_peer_id, "Dead")

    # A writes an untagged record to its WAL, C skips it. Then another upsert, so the untagged
    # record is between two records R misses
    submit_untagged_update(a_uri)
    upsert_random_points(a_uri, 10, offset=2000)

    r_uri = restart_and_wait_recovered(peer_dirs[-1], bootstrap_uri, r_port, r_peer_id, a_uri)
    peer_api_uris[-1] = r_uri

    # A and C both have every operation R has, but A's WAL delta scan can read only the last
    # upsert. R ranked C first, and requested a WAL delta from C, which C resolved without falling
    # back
    r_log_text = read_log("peer_0_2_restarted.log")
    assert f"peer_id: {a_peer_id}, rank: Some(SourceRank {{ has_all_operations: true, tagged_records: 1 }})" in r_log_text
    assert f"by requesting it from {c_peer_id}, ranked SourceRank {{ has_all_operations: true" in r_log_text

    c_log_text = read_log("peer_0_1.log")
    assert f"transfer to peer {r_peer_id} using diff transfer" in c_log_text
    assert FALLBACK_LOG not in c_log_text

    # Each peer reads from its own replica here, because all of them are Active
    check_data_consistency(scroll_all_points(peer_api_uris))
