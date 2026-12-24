import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation

# Default of `storage.limits.max_named_vectors`
MAX_NAMED_VECTORS = 1000


@pytest.fixture(autouse=True)
def setup(collection_name):
    drop_collection(collection_name=collection_name)
    yield
    drop_collection(collection_name=collection_name)


def test_create_collection_named_vectors_over_limit(collection_name):
    # One sparse vector on top of the dense ones takes it over the limit
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "vectors": {
                f"dense-{i}": {"size": 4, "distance": "Dot"}
                for i in range(MAX_NAMED_VECTORS)
            },
            "sparse_vectors": {"sparse": {}},
        },
    )
    assert response.status_code == 400, response.text
    assert "max_named_vectors" in response.json()["status"]["error"]

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.status_code == 404
