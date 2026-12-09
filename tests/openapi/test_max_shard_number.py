import pytest

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import is_distributed_mode, request_with_validation

# Default of `storage.limits.max_shard_number`
MAX_SHARD_NUMBER = 1000


@pytest.fixture(autouse=True)
def setup(collection_name):
    drop_collection(collection_name=collection_name)
    yield
    drop_collection(collection_name=collection_name)


def test_create_collection_shard_number_over_limit(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "vectors": {"size": 4, "distance": "Dot"},
            "shard_number": MAX_SHARD_NUMBER + 1,
        },
    )
    assert response.status_code == 400, response.text
    assert "max_shard_number" in response.json()["status"]["error"]

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.status_code == 404


def test_create_shard_key_shard_number_over_limit(collection_name):
    if not is_distributed_mode():
        pytest.skip("Shard keys are only available in distributed mode")

    basic_collection_setup(collection_name=collection_name, sharding_method="custom")

    response = request_with_validation(
        api='/collections/{collection_name}/shards',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "shard_key": "over_limit",
            "shards_number": MAX_SHARD_NUMBER + 1,
        },
    )
    assert response.status_code == 400, response.text
    assert "max_shard_number" in response.json()["status"]["error"]

    response = request_with_validation(
        api='/collections/{collection_name}/shards',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    assert len(response.json()["result"]["shard_keys"] or []) == 0
