import pathlib
import shutil

from .assertions import assert_http_ok
from .fixtures import create_collection
from .utils import *

N_PEERS = 3
COLLECTION_NAME = "test_collection"


def collection_absent(peer_api_uri: str) -> bool:
    r = requests.get(f"{peer_api_uri}/collections")
    assert_http_ok(r)
    return COLLECTION_NAME not in [c["name"] for c in r.json()["result"]["collections"]]


def test_delete_collection_while_peer_down(tmp_path: pathlib.Path):
    """A peer that was down when a collection was deleted must leave no data of it on disk,
    including what an interrupted background removal left in `.deleted`."""
    peer_api_uris, peer_dirs, bootstrap_uri = start_cluster(tmp_path, N_PEERS)

    create_collection(peer_api_uris[0], replication_factor=N_PEERS, sparse_vectors=False)
    wait_collection_exists_and_active_on_all_peers(collection_name=COLLECTION_NAME, peer_api_uris=peer_api_uris)

    storage = peer_dirs[-1] / "storage"
    assert (storage / "collections" / COLLECTION_NAME).exists()

    down = processes.pop()
    down.kill()

    r = requests.delete(f"{peer_api_uris[0]}/collections/{COLLECTION_NAME}")
    assert_http_ok(r)

    # Leftover of a removal a crash interrupted, as a delete moves the collection here first.
    deleted = storage / ".deleted"
    shutil.copytree(storage / "collections" / COLLECTION_NAME, deleted / "interrupted-removal")

    restarted = start_peer(peer_dirs[-1], "peer_restarted.log", bootstrap_uri, port=down.p2p_port)
    wait_for_peer_online(restarted)
    wait_for(collection_absent, restarted)

    # Also covers the copy the replayed delete moves into `.deleted` and removes in the background.
    collection_dir = storage / "collections" / COLLECTION_NAME
    wait_for(lambda: not collection_dir.exists() and not any(deleted.glob("*")), wait_for_timeout=10)
