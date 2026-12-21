import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True)
def setup(collection_name):
    sparse_collection_setup(collection_name=collection_name)
    yield
    drop_collection(collection_name=collection_name)


def sparse_collection_setup(
        collection_name='test_collection',
):
    response = request_with_validation(
        api='/collections/{collection_name}',
        method="DELETE",
        path_params={'collection_name': collection_name},
    )
    assert response.ok

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            "sparse_vectors": {
                "text": {}
            },
        }
    )
    assert response.ok


def test_sparse_dense_updates(collection_name):

    response = request_with_validation(
        api='/collections/{collection_name}/points',
        method="PUT",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={
            "points": [
                {
                    "id": 1,
                    "vector": {
                        "text": {
                            "indices": [100, 500, 10], "values": [0.9, 0.8, 0.5]
                        }
                    }
                }
            ]
        }
    )
    assert response.ok

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "limit": 10,
            "query": {
                "indices": [100],
                "values": [0.9]
            },
            "using": "text"
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 1

    # Overwrite existing vector with new indices
    response = request_with_validation(
        api='/collections/{collection_name}/points',
        method="PUT",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={
            "points": [
                {
                    "id": 1,
                    "vector": {
                        "text": {
                            "indices": [600, 700, 10], "values": [0.9, 0.8, 0.5]
                        }
                    }
                }
            ]
        }
    )
    assert response.ok

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "limit": 10,
            "query": {
                "indices": [100],
                "values": [0.9]
            },
            "using": "text"
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 0

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "limit": 10,
            "query": {
                "indices": [700],
                "values": [0.9]
            },
            "using": "text"
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 1

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "limit": 10,
            "query": {
                "indices": [10],
                "values": [0.9]
            },
            "using": "text"
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 1


def test_sparse_page_after_filtered_vector_deletion(collection_name):
    params = {"collection_name": collection_name}

    def upsert(points):
        response = request_with_validation(
            api="/collections/{collection_name}/points",
            method="PUT",
            path_params=params,
            query_params={"wait": "true"},
            body={"points": points},
        )
        assert response.ok, response.json()

    upsert([
        {"id": 6, "vector": {"text": {"indices": [3, 102], "values": [-2, -2]}}},
        {"id": 9, "vector": {"text": {"indices": [0, 102], "values": [1, -2]}}},
        {"id": 5, "vector": {"text": {"indices": [2, 102], "values": [1, 1]}}},
    ])
    response = request_with_validation(
        api="/collections/{collection_name}/points/vectors/delete",
        method="POST",
        path_params=params,
        query_params={"wait": "true"},
        body={"filter": {"must": [{"has_id": [6]}]}, "vector": ["text"]},
    )
    assert response.ok, response.json()
    upsert([{"id": 6, "vector": {"text": {"indices": [2, 100], "values": [1, -2]}}}])

    # The old dimension 102 would give point 6 a score of 4 and shift both pages.
    for offset, expected in enumerate([[(9, 2.0)], [(5, -2.0)], []]):
        response = request_with_validation(
            api="/collections/{collection_name}/points/query",
            method="POST",
            path_params=params,
            body={
                "using": "text",
                "query": {"indices": [0, 102], "values": [-2, -2]},
                "offset": offset,
                "limit": 1,
            },
        )
        assert response.ok, response.json()
        hits = response.json()["result"]["points"]
        assert [(hit["id"], hit["score"]) for hit in hits] == expected
