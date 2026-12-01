import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation

collection_name = "test_hnsw_build_datatype"


@pytest.fixture(autouse=True)
def setup():
    drop_collection(collection_name)
    yield
    drop_collection(collection_name)


def get_params():
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="GET",
        path_params={"collection_name": collection_name},
    )
    assert response.ok, response.text
    return response.json()["result"]["config"]


def update_hnsw_config(hnsw_config):
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PATCH",
        path_params={"collection_name": collection_name},
        body={"vectors": {"": {"hnsw_config": hnsw_config}}},
    )
    assert response.ok, response.text


def test_build_datatype_update():
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={
            "vectors": {
                "size": 4,
                "distance": "Dot",
                "hnsw_config": {"build_datatype": "turbo8"},
            },
        },
    )
    assert response.ok, response.text
    assert get_params()["params"]["vectors"]["hnsw_config"]["build_datatype"] == "turbo8"

    # An update that leaves the field out keeps it
    update_hnsw_config({"m": 20})
    hnsw_config = get_params()["params"]["vectors"]["hnsw_config"]
    assert hnsw_config["m"] == 20
    assert hnsw_config["build_datatype"] == "turbo8"

    # `float32` switches back to the default
    update_hnsw_config({"build_datatype": "float32"})
    assert get_params()["params"]["vectors"]["hnsw_config"]["build_datatype"] == "float32"


def test_build_datatype_absent_by_default():
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={"vectors": {"size": 4, "distance": "Dot"}},
    )
    assert response.ok, response.text
    config = get_params()
    assert "build_datatype" not in config["params"]["vectors"].get("hnsw_config", {})
    assert "build_datatype" not in config["hnsw_config"]
