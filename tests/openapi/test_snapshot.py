import time
from time import sleep
import hashlib
import os
import pytest
import requests

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import qdrant_host_headers, request_with_validation
from .helpers.settings import QDRANT_HOST
from .helpers.snapshot import edit_snapshot_file


@pytest.fixture(autouse=True)
def setup(on_disk_vectors, collection_name):
    basic_collection_setup(collection_name=collection_name, on_disk_vectors=on_disk_vectors, wal_capacity=1)
    yield
    drop_snapshots(collection_name)
    drop_collection(collection_name=collection_name)


def drop_snapshots(collection_name: str) -> None:
    """Delete all snapshots on the collection."""
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    for snapshot in response.json()['result']:
        response = request_with_validation(
            api='/collections/{collection_name}/snapshots/{snapshot_name}',
            method="DELETE",
            path_params={'collection_name': collection_name,
                         'snapshot_name': snapshot['name']},
            query_params={'wait': 'true'},
        )
        assert response.ok


def test_collection_snapshot_operations(http_server, collection_name):
    (srv_dir, srv_url) = http_server

    # no snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
    )
    assert response.ok
    snapshot_name = response.json()['result']['name']
    snapshot_checksum = response.json()['result']['checksum']

    # validate it exists
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 1
    assert response.json()['result'][0]['name'] == snapshot_name
    assert response.json()['result'][0]['checksum'] == snapshot_checksum

    # download it, save, and validate checksum
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/{snapshot_name}',
        method="GET",
        path_params={'collection_name': collection_name, 'snapshot_name': snapshot_name},
    )
    assert response.ok
    with open(srv_dir / "snapshot.tar", 'wb') as f:
        f.write(response.content)
    assert snapshot_checksum == hashlib.sha256(response.content).hexdigest()

    # delete it
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/{snapshot_name}',
        method="DELETE",
        path_params={'collection_name': collection_name,
                     'snapshot_name': snapshot_name},
        query_params={'wait': 'true'},
    )
    assert response.ok

    # validate it is gone
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # delete collection
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="DELETE",
        path_params={'collection_name': collection_name},
    )
    assert response.ok

    # validate that the collection is deleted
    response = request_with_validation(
        api='/collections/{collection_name}/points/scroll',
        method="POST",
        path_params={'collection_name': collection_name},
        body={},
    )
    assert response.status_code == 404

    # try to recover collection from snapshot with wrong checksum
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "location": f"{srv_url}/snapshot.tar",
            "checksum": "3" * len(snapshot_checksum),
            "wait": "true",
        },
    )
    assert response.status_code == 400

    # validate that the collection is not recovered
    response = request_with_validation(
        api='/collections/{collection_name}/points/scroll',
        method="POST",
        path_params={'collection_name': collection_name},
        body={},
    )
    assert response.status_code == 404

    # recover collection from snapshot with correct checksum
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "location": f"{srv_url}/snapshot.tar",
            "checksum": snapshot_checksum,
            "wait": "true",
        },
    )
    assert response.ok

    # validate that the collection is recovered
    response = request_with_validation(
        api='/collections/{collection_name}/points/scroll',
        method="POST",
        path_params={'collection_name': collection_name},
        body={},
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 10


def test_full_snapshot_operations():
    # no full snapshot
    response = request_with_validation(
        api='/snapshots',
        method="GET",
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create full snapshot
    response = request_with_validation(
        api='/snapshots',
        method="POST",
    )
    assert response.ok
    snapshot_name = response.json()['result']['name']

    # validate it exists
    response = request_with_validation(
        api='/snapshots',
        method="GET",
    )
    assert response.ok
    assert len(response.json()['result']) == 1
    assert response.json()['result'][0]['name'] == snapshot_name

    # delete it
    response = request_with_validation(
        api='/snapshots/{snapshot_name}',
        path_params={'snapshot_name': snapshot_name},
        method="DELETE",
        query_params={'wait': 'true'},
    )
    assert response.ok

    response = request_with_validation(
        api='/snapshots',
        method="GET",
    )
    assert response.ok
    assert len(response.json()['result']) == 0


@pytest.mark.timeout(30)
def test_snapshot_operations_non_wait(collection_name):
    # there no snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create snapshot on collection
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    # validate it exists
    snapshot_name = None
    while True:
        try:
            response = request_with_validation(
                api='/collections/{collection_name}/snapshots',
                method="GET",
                path_params={'collection_name': collection_name},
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
        api='/collections/{collection_name}/snapshots/{snapshot_name}',
        method="DELETE",
        path_params={'collection_name': collection_name,
                     'snapshot_name': snapshot_name},
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    # validate it is gone
    while True:
        try:
            response = request_with_validation(
                api='/collections/{collection_name}/snapshots',
                method="GET",
                path_params={'collection_name': collection_name},
            )
            assert response.ok
            assert len(response.json()['result']) == 0
            break
        except AssertionError:
            # wait for snapshot to be deleted
            sleep(0.1)
            continue

    # do full snapshot
    response = request_with_validation(
        api='/snapshots',
        method="GET",
    )
    assert response.ok
    assert len(response.json()['result']) == 0

    # create full snapshot
    response = request_with_validation(
        api='/snapshots',
        method="POST",
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    # validate it exists
    while True:
        try:
            response = request_with_validation(
                api='/snapshots',
                method="GET",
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
        api='/snapshots/{snapshot_name}',
        path_params={'snapshot_name': snapshot_name},
        method="DELETE",
        query_params={'wait': 'false'},
    )
    assert response.status_code == 202

    while True:
        try:
            response = request_with_validation(
                api='/snapshots',
                method="GET",
            )
            assert response.ok
            assert len(response.json()['result']) == 0
            break
        except AssertionError:
            # wait for snapshot to be deleted
            sleep(0.1)
            continue


def test_snapshot_invalid_file_uri(collection_name):
    # Invalid file:// host
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "file://whatever.snapshot",
        }
    )
    assert response.status_code == 400
    assert response.json()["status"]["error"] == "Bad request: Invalid snapshot URI, file path must be absolute or on localhost"

    # Absolute path that does not exist
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "file:///whatever.snapshot",
        }
    )
    assert response.status_code == 400
    assert response.json()["status"]["error"] == "Bad request: Snapshot file \"/whatever.snapshot\" does not exist"

    # Path that does not exist
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "file://localhost/whatever.snapshot",
        }
    )
    assert response.status_code == 400
    assert response.json()["status"]["error"] == "Bad request: Snapshot file \"/whatever.snapshot\" does not exist"


def test_full_snapshot_security():
    # ensure we cannot do simple arbitrary path traversal
    snapshot_name = "/etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    snapshot_name = "../../../../../../../etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    # ensure we cannot do arbitrary path traversal with encoded slashes
    response = request_with_validation(
        api='/snapshots/{snapshot_name}',
        path_params={'snapshot_name': '..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2Fetc%2Fpasswd'},
        method="GET",
    )
    assert not response.ok
    assert response.status_code == 404


def test_collection_snapshot_security(collection_name):
    # ensure we cannot do simple arbitrary path traversal
    snapshot_name = "/etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    snapshot_name = "../../../../../../../etc/passwd"
    response = requests.get(
        f"{QDRANT_HOST}/collections/{collection_name}/snapshots/{snapshot_name}",
        headers={**qdrant_host_headers(), "Content-Type": "application/json"},
    )
    assert not response.ok
    assert response.status_code == 404

    # ensure we cannot do arbitrary path traversal with encoded slashes
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/{snapshot_name}',
        path_params={
            'collection_name': collection_name,
            'snapshot_name': '..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2F..%2Fetc%2Fpasswd',
        },
        method="GET",
    )
    assert not response.ok
    assert response.status_code == 404

    # Path must be inside snapshots directory
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "file:///etc/passwd",
        }
    )
    assert response.status_code == 403
    assert response.json()["status"]["error"].startswith("Forbidden: Snapshot file path must be inside the snapshots directory")

    # Absolute paths must not be accessible through relative interface
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/recover',
        method="PUT",
        path_params={'collection_name': "somethingthatdoesnotexist"},
        body={
            "location": "file://./etc/passwd",
        }
    )
    assert response.status_code == 400
    assert response.json()["status"]["error"] == "Bad request: Invalid snapshot URI, file path must be absolute or on localhost"


def _assert_snapshot_upload_rejected_without_path_leak(collection_name, snapshot_bytes, filename):
    # Rejected as bad input, and the error must not expose the server-side temporary directory.
    response = requests.post(
        f"{QDRANT_HOST}/collections/{collection_name}/snapshots/upload",
        files={'snapshot': (filename, snapshot_bytes, 'application/octet-stream')},
        headers=qdrant_host_headers(),
    )
    assert response.status_code == 400
    assert 'does not contain a collection config' in response.text
    assert 'recovery-' not in response.text
    assert 'config.json' not in response.text


def test_upload_snapshot_without_config_is_rejected_without_path_leak(collection_name):
    # A valid empty TAR (no entries) has no collection config.
    import io
    import tarfile

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w'):
        pass
    _assert_snapshot_upload_rejected_without_path_leak(
        collection_name, buf.getvalue(), 'empty.snapshot'
    )


def test_upload_snapshot_with_config_directory_is_rejected_without_path_leak(collection_name):
    # A tar whose config.json entry is a directory must be rejected the same way:
    # exists() alone is not enough, and File::open on a directory would leak the path.
    import io
    import tarfile

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w') as tar:
        info = tarfile.TarInfo(name='config.json')
        info.type = tarfile.DIRTYPE
        info.mode = 0o755
        tar.addfile(info)
    _assert_snapshot_upload_rejected_without_path_leak(
        collection_name, buf.getvalue(), 'config-dir.snapshot'
    )


def _empty_tar():
    import io
    import tarfile

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w'):
        pass
    return buf.getvalue()


def _upload_snapshot(collection_name, snapshot_bytes, filename, priority=None):
    params = {'wait': 'true'}
    if priority is not None:
        params['priority'] = priority
    return requests.post(
        f"{QDRANT_HOST}/collections/{collection_name}/snapshots/upload",
        params=params,
        files={'snapshot': (filename, snapshot_bytes, 'application/octet-stream')},
        headers=qdrant_host_headers(),
    )


def _list_snapshots(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    return {snapshot['name']: snapshot.get('checksum') for snapshot in response.json()['result']}


def _create_snapshot(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
    )
    assert response.ok
    return response.json()['result']['name']


def _download_snapshot(collection_name, snapshot_name):
    response = request_with_validation(
        api='/collections/{collection_name}/snapshots/{snapshot_name}',
        method="GET",
        path_params={'collection_name': collection_name, 'snapshot_name': snapshot_name},
    )
    assert response.ok
    return response.content


def test_failed_snapshot_upload_is_not_stored(collection_name):
    snapshot_name = _create_snapshot(collection_name)
    snapshots = _list_snapshots(collection_name)

    # Neither under a new name, nor under the name of an existing snapshot
    for filename in ['failed-upload.snapshot', snapshot_name]:
        response = _upload_snapshot(collection_name, _empty_tar(), filename)
        assert response.status_code == 400

    # The existing snapshot is still there and unchanged
    assert _list_snapshots(collection_name) == snapshots
    snapshot = _download_snapshot(collection_name, snapshot_name)
    assert hashlib.sha256(snapshot).hexdigest() == snapshots[snapshot_name]


def test_failed_snapshot_upload_to_missing_collection_is_not_stored(collection_name):
    missing_collection_name = f"{collection_name}_missing"

    response = _upload_snapshot(missing_collection_name, _empty_tar(), 'failed-upload.snapshot')
    assert response.status_code == 400

    # A collection created later under that name does not get the failed upload
    basic_collection_setup(collection_name=missing_collection_name)
    try:
        assert _list_snapshots(missing_collection_name) == {}
    finally:
        drop_collection(collection_name=missing_collection_name)


def test_snapshot_upload_is_stored(collection_name):
    snapshot = _download_snapshot(collection_name, _create_snapshot(collection_name))

    response = _upload_snapshot(collection_name, snapshot, 'uploaded.snapshot', priority='snapshot')
    assert response.ok

    # A successful upload is kept as a snapshot of the collection
    snapshots = _list_snapshots(collection_name)
    assert 'uploaded.snapshot' in snapshots
    uploaded = _download_snapshot(collection_name, 'uploaded.snapshot')
    assert uploaded == snapshot


@pytest.mark.parametrize("sparse_vectors", [
    None,
    {"other": {}},
    {"sparse-text": {"modifier": "idf"}},
    {"sparse-text": {"index": {"datatype": "float16"}}},
])
def test_snapshot_upload_rejects_incompatible_sparse_vectors(collection_name, on_disk_vectors, sparse_vectors):
    snapshot = _download_snapshot(collection_name, _create_snapshot(collection_name))

    # Keep the dense vector identical so only the sparse configuration differs.
    drop_collection(collection_name)
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "vectors": {"size": 4, "distance": "Dot", "on_disk": on_disk_vectors},
            "sparse_vectors": sparse_vectors,
        },
    )
    assert response.ok

    response = _upload_snapshot(collection_name, snapshot, 'incompatible.snapshot', priority='snapshot')
    assert response.status_code == 400
    assert 'Snapshot is not compatible with existing collection' in response.text
    assert 'sparse vectors' in response.text
    assert 'incompatible.snapshot' not in _list_snapshots(collection_name)


@pytest.mark.parametrize("sparse_params", [
    {"index": {"on_disk": True}},
    {"index": {"memory": "cold"}},
    {"index": {"full_scan_threshold": 1}},
    # Same as the omitted values in the snapshot
    {"modifier": "none", "index": {"datatype": "float32"}},
])
def test_snapshot_upload_accepts_changed_sparse_tuning(collection_name, sparse_params):
    def get_collection():
        response = request_with_validation(
            api='/collections/{collection_name}',
            method="GET",
            path_params={'collection_name': collection_name},
        )
        assert response.ok
        return response.json()['result']

    def scroll():
        response = request_with_validation(
            api='/collections/{collection_name}/points/scroll',
            method="POST",
            path_params={'collection_name': collection_name},
            body={"limit": 100, "with_vector": True},
        )
        assert response.ok
        return response.json()['result']['points']

    points = scroll()
    query = next(p['vector']['sparse-text'] for p in points if 'sparse-text' in p['vector'])
    snapshot = _download_snapshot(collection_name, _create_snapshot(collection_name))

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PATCH",
        path_params={'collection_name': collection_name},
        body={"sparse_vectors": {"sparse-text": sparse_params}},
    )
    assert response.ok
    sparse_config = get_collection()['config']['params']['sparse_vectors']
    assert sparse_config == {"sparse-text": sparse_params}

    # Remove all points, so that they can only come back from the snapshot.
    response = request_with_validation(
        api='/collections/{collection_name}/points/delete',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={"filter": {}},
    )
    assert response.ok
    assert scroll() == []

    response = _upload_snapshot(collection_name, snapshot, 'tuned.snapshot', priority='snapshot')
    assert response.status_code == 200, response.text

    # The points are restored, and the collection keeps its current config.
    assert scroll() == points
    assert get_collection()['config']['params']['sparse_vectors'] == sparse_config

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={"query": query, "using": "sparse-text", "limit": 100},
    )
    assert response.ok
    assert len(response.json()['result']['points']) > 0


def test_upload_snapshot_with_invalid_config_is_bad_request(collection_name):
    import json

    def drop_hnsw_config(raw):
        config = json.loads(raw)
        del config['hnsw_config']
        return json.dumps(config).encode()

    snapshot = _download_snapshot(collection_name, _create_snapshot(collection_name))
    snapshot = edit_snapshot_file(snapshot, 'config.json', drop_hnsw_config)
    response = _upload_snapshot(collection_name, snapshot, 'bad.snapshot')
    assert response.status_code == 400
    assert 'Snapshot collection config is invalid: missing field `hnsw_config`' in response.text
    assert 'recovery-' not in response.text


def test_upload_snapshot_with_invalid_payload_index_schema_is_bad_request(collection_name):
    snapshot = _download_snapshot(collection_name, _create_snapshot(collection_name))
    snapshot = edit_snapshot_file(snapshot, 'payload_index.json', lambda _: b'{"schema": 1}')
    response = _upload_snapshot(collection_name, snapshot, 'bad.snapshot')
    assert response.status_code == 400
    assert 'Snapshot payload index schema is invalid' in response.text
    assert 'recovery-' not in response.text
