import pathlib
import shutil

from .fixtures import create_collection, upsert_random_points
from .utils import *

N_PEERS = 3
COLLECTION_NAME = "test_collection"


def test_peer_starts_with_missing_shard_dir(tmp_path: pathlib.Path):
    """A peer whose shard folder is missing on disk must start and recover the replica, not panic on startup."""
    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_api_uris[0], replication_factor=N_PEERS, sparse_vectors=False)
    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_api_uris)
    upsert_random_points(peer_api_uris[0], 100, with_sparse_vector=False)

    down = processes.pop()
    down.kill()
    shutil.rmtree(peer_dirs[-1] / "storage" / "collections" / COLLECTION_NAME / "0")

    restarted = start_peer(peer_dirs[-1], "peer_restarted.log", bootstrap_uri, port=down.p2p_port)
    wait_for_peer_online(restarted)
    wait_for_all_replicas_active(restarted, COLLECTION_NAME)
