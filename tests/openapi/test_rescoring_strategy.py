import pytest

from .helpers.collection_setup import basic_collection_setup, drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True)
def setup(collection_name):
    yield
    drop_collection(collection_name=collection_name)


def get_rescoring_strategy(collection_name):
    """Strategy shown in collection info, `None` if not shown (`auto`)"""
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok
    config = response.json()["result"]["config"]
    assert "rescoring_strategy" not in config["params"]
    return config.get("rescoring_strategy")


def update_rescoring_strategy(collection_name, strategy):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PATCH",
        path_params={'collection_name': collection_name},
        body={"rescoring_strategy": strategy},
    )
    assert response.ok


def test_new_collection_does_not_show_rescoring_strategy(collection_name):
    basic_collection_setup(collection_name=collection_name)
    # `auto` is not shown
    assert get_rescoring_strategy(collection_name) is None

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

    # An explicit choice is shown
    update_rescoring_strategy(collection_name, "by_shard")
    assert get_rescoring_strategy(collection_name) == "by_shard"

    # Back to the recommended strategy: hidden again
    update_rescoring_strategy(collection_name, "auto")
    assert get_rescoring_strategy(collection_name) is None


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
