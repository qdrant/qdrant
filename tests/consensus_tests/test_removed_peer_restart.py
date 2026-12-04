import pathlib
import time

from .assertions import assert_http_ok
from .utils import *

N_PEERS = 3
# About 7 election timeouts (20 ticks of 100 ms) of the removed peer.
OBSERVE_SEC = 15


def test_force_removed_peer_restart_keeps_raft_stable(tmp_path: pathlib.Path):
    """A peer force-removed while down and then restarted on its old storage must not disturb the cluster:
    the remaining peers keep their leader and Raft term."""
    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, N_PEERS)
    # Raft drops a conf change proposed while the promotion to voter is still unapplied.
    wait_for(all_peers_are_voters, peer_api_uris)
    wait_for_same_applied_commit(peer_api_uris)
    removed_id = get_cluster_info(peer_api_uris[-1])["peer_id"]

    down = processes.pop()
    down.kill()
    r = requests.delete(f"{peer_api_uris[0]}/cluster/peer/{removed_id}", params={"force": "true"})
    assert_http_ok(r)
    wait_for(lambda: str(removed_id) not in get_cluster_info(peer_api_uris[0])["peers"])

    before = get_cluster_info(peer_api_uris[0])["raft_info"]
    start_peer(peer_dirs[-1], "peer_removed_restarted.log", bootstrap_uri, port=down.p2p_port)
    time.sleep(OBSERVE_SEC)
    after = get_cluster_info(peer_api_uris[0])["raft_info"]

    assert (after["leader"], after["term"]) == (before["leader"], before["term"])
