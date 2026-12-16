from time import sleep
import hashlib
import io
import tarfile
import pytest
import requests

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import qdrant_host_headers, request_with_validation, skip_if_distributed_mode
from .helpers.settings import QDRANT_HOST
from .helpers.snapshot import edit_snapshot_file, rewrite_snapshot


@pytest.fixture(autouse=True)
def setup(on_disk_vectors, collection_name):
    basic_collection_setup(collection_name=collection_name, on_disk_vectors=on_disk_vectors, wal_capacity=1)
    yield
    drop_collection(collection_name=collection_name)


def assert_malformed_checksum_rejected_before_upload(endpoint):
    response = requests.post(
        f"{QDRANT_HOST}{endpoint}",
        params={'checksum': 'abc'},
        files={'snapshot': ('snapshot.tar', b'not a snapshot', 'application/octet-stream')},
        headers=qdrant_host_headers(),
    )
    assert response.status_code == 422
    assert 'invalid_sha256_hash' in response.text


def test_upload_shard_snapshot_rejects_malformed_checksum(collection_name):
    assert_malformed_checksum_rejected_before_upload(
        f"/collections/{collection_name}/shards/0/snapshots/upload",
    )


def test_recover_partial_snapshot_rejects_malformed_checksum(collection_name):
    assert_malformed_checksum_rejected_before_upload(
        f"/collections/{collection_name}/shards/0/snapshot/partial/recover",
    )


def test_delete_vector_advances_partial_snapshot_manifest(collection_name):
    # Pin the vector storage tracker to a known version with a vector update.
    response = request_with_validation(
        api='/collections/{collection_name}/points/vectors',
        method="PUT",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={"points": [{"id": 1, "vector": [1.0, 2.0, 3.0, 4.0]}]},
    )
    assert response.ok

    # Delete the default named vector of another point; this mutates the
    # vector storage's deleted-flags file.
    response = request_with_validation(
        api='/collections/{collection_name}/points/vectors/delete',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={"points": [1], "vector": [""]},
    )
    assert response.ok
    delete_op = response.json()['result']['operation_id']

    # Sanity: the vector is gone locally.
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 1},
    )
    assert response.ok
    assert '' not in (response.json()['result']['vector'] or {})

    # The manifest must stamp the mutated vector storage files with the delete
    # op version; a stale version makes partial snapshot recovery skip the
    # changed deleted-flags file and resurrect the vector on the replica.
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshot/partial/manifest",
        headers=qdrant_host_headers(),
    )
    assert response.ok
    manifest = response.json()['result']
    # The manifest of a local shard carries its visible generations
    assert len(manifest['generations']) == 1
    assert manifest['generations'][0]['start'] == 0
    vector_file_versions = [
        version
        for segment in manifest['segments'].values()
        for path, version in segment['file_versions'].items()
        if path.startswith('vector_storage/') and version is not None
    ]
    assert max(vector_file_versions) >= delete_op


def get_generations(collection_name, shard_id=0):
    """Generations of a local shard, checking that cluster info, telemetry and the snapshot manifest agree"""
    response = request_with_validation(
        api='/collections/{collection_name}/cluster',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    local_shard = next(s for s in response.json()['result']['local_shards'] if s['shard_id'] == shard_id)
    info = local_shard['generations']
    assert isinstance(info['version'], int)
    assert len(info['generations']) >= 1

    response = request_with_validation(
        api='/telemetry',
        method="GET",
        query_params={'details_level': 3},
    )
    assert response.ok
    collections = response.json()['result']['collections']['collections']
    collection = next(c for c in collections if c['id'] == collection_name)
    replica_set = next(s for s in collection['shards'] if s['id'] == shard_id)
    assert replica_set['local']['generations'] == info

    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/{shard_id}/snapshot/partial/manifest",
        headers=qdrant_host_headers(),
    )
    assert response.ok
    assert response.json()['result'].get('generations', []) == info['generations']

    return info


def test_shard_snapshot_operations(http_server, collection_name):
    (srv_dir, srv_url) = http_server

    generations = get_generations(collection_name)

    # no snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="GET",
        path_params={'shard_id': 0, 'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="POST",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        query_params={'wait': 'true'},
    )
    assert response.ok
    snapshot_name = response.json()['result']['name']
    snapshot_checksum = response.json()['result']['checksum']

    # validate it exists
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="GET",
        path_params={'shard_id': 0, 'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 1
    assert response.json()['result'][0]['name'] == snapshot_name
    assert response.json()['result'][0]['checksum'] == snapshot_checksum

    # download it, save, and validate checksum
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/{snapshot_name}',
        method="GET",
        path_params={'shard_id': 0, 'collection_name': collection_name,
                     'snapshot_name': snapshot_name},
    )
    assert response.ok
    with open(srv_dir / "snapshot.tar", 'wb') as f:
        f.write(response.content)
    assert snapshot_checksum == hashlib.sha256(response.content).hexdigest()

    # delete it
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/{snapshot_name}',
        method="DELETE",
        path_params={'shard_id': 0, 'collection_name': collection_name,
                     'snapshot_name': snapshot_name},
        query_params={'wait': 'true'},
    )
    assert response.ok

    # validate it is gone
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="GET",
        path_params={'shard_id': 0, 'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # try to recover shard from snapshot with wrong checksum
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/recover',
        method="PUT",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        body={
            "location": f"{srv_url}/snapshot.tar",
            "checksum": "3" * len(snapshot_checksum),
            "wait": "true",
        },
    )
    assert response.status_code == 400

    # recover shard from snapshot with correct checksum
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/recover',
        method="PUT",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        body={
            "location": f"{srv_url}/snapshot.tar",
            "checksum": snapshot_checksum,
            "wait": "true",
        },
    )
    assert response.ok

    # The recovered shard adds a generation of its own, but it stays empty until the shard
    # applies an update, so the reported history is the same
    assert get_generations(collection_name) == generations


@pytest.mark.timeout(20)
def test_shard_snapshot_operations_non_wait(collection_name):
    # there no snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="GET",
        path_params={'shard_id': 0, 'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots',
        method="POST",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    # validate it exists
    snapshot_name = None
    while True:
        try:
            response = request_with_validation(
                api='/collections/{collection_name}/shards/{shard_id}/snapshots',
                method="GET",
                path_params={'shard_id': 0, 'collection_name': collection_name},
            )
            assert response.ok
            assert len(response.json()['result']) == 1
            snapshot_name = response.json()['result'][0]['name']
            break
        except AssertionError:
            # wait for snapshot to be created
            sleep(0.1)
            continue

    # delete it
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/{snapshot_name}',
        method="DELETE",
        path_params={'shard_id': 0, 'collection_name': collection_name,
                     'snapshot_name': snapshot_name},
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    # validate it is gone
    while True:
        try:
            response = request_with_validation(
                api='/collections/{collection_name}/shards/{shard_id}/snapshots',
                method="GET",
                path_params={'shard_id': 0, 'collection_name': collection_name},
            )
            assert response.ok
            assert len(response.json()['result']) == 0
            break
        except AssertionError:
            # wait for snapshot to be deleted
            sleep(0.1)
            continue


def test_shard_snapshot_recovery_errors(collection_name):

    # Invalid collection name
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/recover',
        method="PUT",
        path_params={'shard_id': 0, 'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "whatever",
        }
    )
    assert response.status_code == 404

    # Invalid file url
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/recover',
        method="PUT",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        body={
            "location": "file:///whatever.snapshot",
        }
    )
    assert response.status_code == 400

    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/recover',
        method="PUT",
        path_params={'shard_id': 0, 'collection_name': collection_name},
        body={
            "location": "http://localhost:6333/snapshots/whatever.snapshot",
        }
    )
    assert response.status_code == 400


def test_shard_snapshot_security(collection_name):
    # ensure we cannot do simple arbitrary path traversal
    snapshot_name = "/etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    snapshot_name = "../../../../../../../etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    # ensure we cannot do arbitrary path traversal with encoded slashes
    response = request_with_validation(
        api='/collections/{collection_name}/shards/{shard_id}/snapshots/{snapshot_name}',
        path_params={
            'collection_name': collection_name,
            'shard_id': 0,
            'snapshot_name': '..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2Fetc%2Fpasswd',
        },
        method="GET",
    )
    assert not response.ok
    assert response.status_code == 404


def _upload_with_invalid_replica_state(snapshot, endpoint):
    snapshot = edit_snapshot_file(snapshot, 'replica_state.json', lambda _: b'{"is_local": 1}')
    response = requests.post(
        f"{QDRANT_HOST}{endpoint}",
        params={'wait': 'true'},
        files={'snapshot': ('bad.snapshot', snapshot, 'application/octet-stream')},
        headers=qdrant_host_headers(),
    )
    assert response.status_code == 400
    assert 'Snapshot replica state is invalid' in response.text


def test_upload_shard_snapshot_with_invalid_replica_state_is_bad_request(collection_name):
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshot",
        headers=qdrant_host_headers(),
    )
    assert response.ok
    _upload_with_invalid_replica_state(
        response.content,
        f"/collections/{collection_name}/shards/0/snapshots/upload",
    )


def test_recover_partial_snapshot_with_invalid_replica_state_is_bad_request(collection_name):
    response = requests.post(
        f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshot/partial/create",
        json={'segments': {}},
        headers=qdrant_host_headers(),
    )
    assert response.ok
    _upload_with_invalid_replica_state(
        response.content,
        f"/collections/{collection_name}/shards/0/snapshot/partial/recover",
    )


def _shard_snapshot(collection_name, kind):
    # A full or partial snapshot of shard 0, and the endpoint to recover it with
    if kind == 'shard':
        response = requests.get(
            f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshot",
            headers=qdrant_host_headers(),
        )
        endpoint = f"/collections/{collection_name}/shards/0/snapshots/upload"
    else:
        response = requests.post(
            f"{QDRANT_HOST}/collections/{collection_name}/shards/0/snapshot/partial/create",
            json={'segments': {}},
            headers=qdrant_host_headers(),
        )
        endpoint = f"/collections/{collection_name}/shards/0/snapshot/partial/recover"
    assert response.ok
    return response.content, endpoint


def _recover_shard_snapshot(snapshot, endpoint):
    return requests.post(
        f"{QDRANT_HOST}{endpoint}",
        params={'wait': 'true'},
        files={'snapshot': ('bad.snapshot', snapshot, 'application/octet-stream')},
        headers=qdrant_host_headers(),
    )


@pytest.mark.parametrize('kind', ['shard', 'partial'])
def test_recover_shard_snapshot_without_local_data_in_local_mode_is_bad_request(collection_name, kind):
    import json

    skip_if_distributed_mode()

    def drop_local_data(raw):
        state = json.loads(raw)
        state['is_local'] = False
        return json.dumps(state).encode()

    snapshot, endpoint = _shard_snapshot(collection_name, kind)
    snapshot = edit_snapshot_file(snapshot, 'replica_state.json', drop_local_data)
    response = _recover_shard_snapshot(snapshot, endpoint)
    assert response.status_code == 400
    assert 'snapshot has a shard without local data' in response.text
    assert '-shard-0' not in response.text


@pytest.mark.parametrize('kind', ['shard', 'partial'])
def test_recover_shard_snapshot_without_segments_is_bad_request(collection_name, kind):
    snapshot, endpoint = _shard_snapshot(collection_name, kind)
    snapshot = rewrite_snapshot(snapshot, drop=lambda name: name.startswith('segments'))
    response = _recover_shard_snapshot(snapshot, endpoint)
    assert response.status_code == 400
    assert 'Snapshot shard has local data, but no segments' in response.text
    assert '-shard-0' not in response.text


@pytest.mark.parametrize('kind', ['shard', 'partial'])
def test_recover_shard_snapshot_with_corrupt_segment_hides_path(collection_name, kind):
    def corrupt_segments(name, data):
        return b'corrupt' if name.startswith('segments/') else data

    snapshot, endpoint = _shard_snapshot(collection_name, kind)
    snapshot = rewrite_snapshot(snapshot, edit=corrupt_segments)
    response = _recover_shard_snapshot(snapshot, endpoint)
    assert response.status_code == 500
    assert 'from snapshot, see server logs' in response.text
    assert '-shard-0' not in response.text


@pytest.mark.parametrize('kind', ['shard', 'partial'])
def test_recover_shard_snapshot_with_directories_as_generations_files(collection_name, kind):
    files = ['generations.json', 'snapshot_generations.json']
    snapshot, endpoint = _shard_snapshot(collection_name, kind)
    snapshot = rewrite_snapshot(snapshot, drop=lambda name: name in files, add_dirs=files)
    response = _recover_shard_snapshot(snapshot, endpoint)
    assert response.ok, response.text


def test_recover_partial_snapshot_with_directory_as_segment_manifest_is_bad_request(collection_name):
    snapshot, endpoint = _shard_snapshot(collection_name, 'partial')
    with tarfile.open(fileobj=io.BytesIO(snapshot)) as tar:
        manifests = [
            name for name in (info.name.removeprefix('./') for info in tar.getmembers())
            if name.endswith('/segment_manifest.json')
        ]
    assert manifests
    snapshot = rewrite_snapshot(snapshot, drop=lambda name: name in manifests, add_dirs=manifests)
    response = _recover_shard_snapshot(snapshot, endpoint)
    assert response.status_code == 400
    assert 'manifest is not a file' in response.text
    assert '-shard-0' not in response.text
