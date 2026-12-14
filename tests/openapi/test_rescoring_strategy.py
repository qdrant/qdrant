import pytest

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True)
def setup(collection_name):
    yield
    drop_collection(collection_name=collection_name)


def get_rescoring_strategy(collection_name):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    return response.json()["result"]["config"]["params"]["rescoring_strategy"]


def update_rescoring_strategy(collection_name, strategy):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PATCH",
        path_params={'collection_name': collection_name},
        body={"params": {"rescoring_strategy": strategy}},
    )
    assert response.ok


def test_new_collection_rescores_by_shard(collection_name):
    basic_collection_setup(collection_name=collection_name)
    assert get_rescoring_strategy(collection_name) == "by_shard"

    update_rescoring_strategy(collection_name, "by_segment")
    assert get_rescoring_strategy(collection_name) == "by_segment"

    # An update without the field keeps it
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PATCH",
        path_params={'collection_name': collection_name},
        body={"params": {"read_fan_out_factor": 1}},
    )
    assert response.ok
    assert get_rescoring_strategy(collection_name) == "by_segment"

    update_rescoring_strategy(collection_name, "by_shard")
    assert get_rescoring_strategy(collection_name) == "by_shard"


def test_create_with_rescoring_strategy(collection_name):
    drop_collection(collection_name)
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "vectors": {"size": 4, "distance": "Dot"},
            "rescoring_strategy": "by_segment",
        },
    )
    assert response.ok
    assert get_rescoring_strategy(collection_name) == "by_segment"
