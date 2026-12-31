import time
from math import sqrt

import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation


@pytest.fixture(autouse=True)
def setup(on_disk_vectors, collection_name):
    multivector_collection_setup(collection_name=collection_name, on_disk_vectors=on_disk_vectors)
    yield
    drop_collection(collection_name=collection_name)


def multivector_collection_setup(
        collection_name='test_collection',
        on_disk_vectors=False,
        size=4,
        distance="Dot",
        optimizers_config=None,
        **vector_options):
    drop_collection(collection_name=collection_name)

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="PUT",
        path_params={'collection_name': collection_name},
        body={
            **({"optimizers_config": optimizers_config} if optimizers_config else {}),
            "vectors": {
                "my-multivec": {
                    "size": size,
                    "distance": distance,
                    "on_disk": on_disk_vectors,
                    **vector_options,
                    "multivector_config": {
                        "comparator": "max_sim"
                    }
                }
            },
        }
    )
    assert response.ok

    response = request_with_validation(
        api='/collections/{collection_name}',
        method="GET",
        path_params={'collection_name': collection_name},
    )
    assert response.ok


def test_multi_vector_float_persisted(collection_name):
    # batch upsert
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
                        "my-multivec": [
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74]
                        ]
                    }
                },
                {
                    "id": 2,
                    "vector": {
                        "my-multivec": [
                            [0.19, 0.81, 0.75, 0.11],
                            [0.19, 0.81, 0.75, 0.11],
                            [0.19, 0.81, 0.75, 0.11]
                        ]
                    }
                },
                {
                    "id": 3,
                    "vector": {
                        "my-multivec": [
                            [0.36, 0.55, 0.47, 0.94],
                            [0.36, 0.55, 0.47, 0.94],
                            [0.36, 0.55, 0.47, 0.94]
                        ]
                    }
                },
            ]
        }
    )
    assert response.ok

    # scroll
    response = request_with_validation(
        api='/collections/{collection_name}/points/scroll',
        method="POST",
        path_params={'collection_name': collection_name},
        body={"limit": 10, "with_vector": True}
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 3
    results = response.json()['result']['points']

    first_point = results[0]
    assert first_point['id'] == 1
    assert first_point['vector']['my-multivec'] == [[0.05, 0.61, 0.76, 0.74], [0.05, 0.61, 0.76, 0.74], [0.05, 0.61, 0.76, 0.74]]

    # retrieve by id
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 2},
    )
    assert response.ok
    point = response.json()['result']

    assert point['id'] == 2
    assert point['vector']['my-multivec'] == [[0.19, 0.81, 0.75, 0.11], [0.19, 0.81, 0.75, 0.11], [0.19, 0.81, 0.75, 0.11]]

    # delete by id
    response = request_with_validation(
        api='/collections/{collection_name}/points/delete',
        method="POST",
        path_params={'collection_name': collection_name},
        query_params={'wait': 'true'},
        body={
            "points": [2]
        }
    )
    assert response.ok

    # retrieve by id after deletion
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 2},
    )
    assert not response.ok


def test_multi_vector_validation(collection_name):
    # fails because it uses and empty multi vector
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
                        "my-multivec": []
                    }
                }
            ]
        }
    )
    assert not response.ok
    # `Vector` is an untagged enum with `Dense` listed before `MultiDense`, so
    # `[]` deserializes as an empty dense vector and is rejected at the
    # validation boundary rather than by the dimension check during apply.
    assert 'dense vector must not be empty' in response.json()["status"]["error"]

    # fails because it uses an empty inner vector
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
                        "my-multivec": [[]]
                    }
                }
            ]
        }
    )
    assert not response.ok
    assert 'Validation error in JSON body: [points[0].vector.?.data: all vectors must be non-empty]' in \
           response.json()["status"]["error"]

    # fails because it uses one inner vector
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
                        "my-multivec": [
                            [0.05, 0.61, 0.76, 0.74],
                            []
                        ]
                    }
                }
            ]
        }
    )
    assert not response.ok
    assert 'Validation error in JSON body: [points[0].vector.?.data: all vectors must be non-empty]' in \
           response.json()["status"]["error"]

    # fails because it uses inner vectors with different dimensions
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
                        "my-multivec": [
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76]
                        ]
                    }
                }
            ]
        }
    )
    assert not response.ok
    assert 'Validation error in JSON body: [points[0].vector.?.data: all vectors must have the same dimension, found vector with dimension 3' in \
           response.json()["status"]["error"]


# allow multivec upsert on legacy API by emulating a multivec input with a single dense vector
def test_upsert_legacy_api(collection_name):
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
                        "my-multivec": [
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74]
                        ]
                    }
                },
                {
                    "id": 2,
                    "vector": {
                        "my-multivec": [0.19, 0.81, 0.75, 0.11]
                    }
                },
            ]
        }
    )
    assert response.ok

    # retrieve by id 1
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 1},
    )
    assert response.ok
    point = response.json()['result']

    assert point['id'] == 1
    assert point['vector']['my-multivec'] == [[0.05, 0.61, 0.76, 0.74], [0.05, 0.61, 0.76, 0.74], [0.05, 0.61, 0.76, 0.74]]

    # retrieve by id 2
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 2},
    )
    assert response.ok
    point = response.json()['result']

    assert point['id'] == 2
    assert point['vector']['my-multivec'] == [[0.19, 0.81, 0.75, 0.11]]


# allow multivec search by emulating a multivec input with a single dense vector
def test_search_legacy_api(collection_name):
    # validate input size
    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "query": [0.05, 0.61, 0.76],
            "using": "my-multivec",
            "limit": 3
        }
    )
    assert not response.ok
    assert 'Wrong input: Vector dimension error: expected dim: 4, got 3' in \
           response.json()["status"]["error"]

    # search on empty collection
    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "query": [0.05, 0.61, 0.76, 0.74],
            "using": "my-multivec",
            "limit": 3
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 0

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
                        "my-multivec": [
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74],
                            [0.05, 0.61, 0.76, 0.74]
                        ]
                    }
                },
                {
                    "id": 2,
                    "vector": {
                        "my-multivec": [
                            [0.19, 0.81, 0.75, 0.11],
                            [0.19, 0.81, 0.75, 0.11],
                            [0.19, 0.81, 0.75, 0.11]
                        ]
                    }
                },
                {
                    "id": 3,
                    "vector": {
                        "my-multivec": [
                            [0.36, 0.55, 0.47, 0.94],
                            [0.36, 0.55, 0.47, 0.94],
                            [0.36, 0.55, 0.47, 0.94]
                        ]
                    }
                },
            ]
        }
    )
    assert response.ok

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "query": [0.05, 0.61, 0.76, 0.74],
            "using": "my-multivec",
            "limit": 3
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 3


def test_multi_with_euclidean(collection_name, on_disk_vectors):
    multivector_collection_setup(collection_name, on_disk_vectors, size=3, distance="Euclid")

    # insert vector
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
                        "my-multivec": [
                            [1.0, 2.0, 3.0],
                            [3.0, 3.0, 3.0],
                            [4.0, 5.0, 6.0]
                        ]
                    }
                },
                {
                    "id": 2,
                    "vector": {
                        "my-multivec": [
                            [3.0, 3.0, 3.0],
                            [4.0, 2.0, 1.0]
                        ]
                    }
                }
            ]
        }
    )
    assert response.ok

    # get by id 1
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 1},
    )

    assert response.ok
    point = response.json()['result']
    assert point['id'] == 1
    assert point['vector']['my-multivec'] == [
        [1.0, 2.0, 3.0],
        [3.0, 3.0, 3.0],
        [4.0, 5.0, 6.0]
    ]

    # get by id 2
    response = request_with_validation(
        api='/collections/{collection_name}/points/{id}',
        method="GET",
        path_params={'collection_name': collection_name, 'id': 2},
    )

    assert response.ok
    point = response.json()['result']
    assert point['id'] == 2
    assert point['vector']['my-multivec'] == [
        [3.0, 3.0, 3.0],
        [4.0, 2.0, 1.0]
    ]

    response = request_with_validation(
        api='/collections/{collection_name}/points/query',
        method="POST",
        path_params={'collection_name': collection_name},
        body={
            "query": [
                [1.0, 2.0, 3.0],
                [3.0, 3.0, 3.0],
                [4.0, 5.0, 6.0]
            ],
            "using": "my-multivec",
            "limit": 10
        }
    )
    assert response.ok
    assert len(response.json()['result']['points']) == 2
    assert response.json()['result']['points'][0]['id'] == 1
    assert response.json()['result']['points'][0]['score'] == 0.0

    assert response.json()['result']['points'][1]['id'] == 2
    assert response.json()['result']['points'][1]['score'] == pytest.approx(sqrt(5) + sqrt(14))


def _upsert_multivectors(collection_name, vectors):
    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={
            "points": [
                {"id": point_id, "vector": {"my-multivec": vector}}
                for point_id, vector in vectors.items()
            ]
        },
    )
    assert response.ok


def _query_multivectors(collection_name, query, **options):
    response = request_with_validation(
        api="/collections/{collection_name}/points/query",
        method="POST",
        path_params={"collection_name": collection_name},
        body={"query": query, "using": "my-multivec", **options},
    )
    assert response.ok
    return response.json()["result"]["points"]


@pytest.mark.parametrize(
    "query, first, second, scores, threshold",
    [
        # Point 2 wins by distance (0 + 5 < 3 + 3), but loses by squared distance.
        pytest.param(
            [[0.0, 0.0], [100.0, 0.0]], [[3.0, 0.0], [103.0, 0.0]], [[0.0, 0.0], [105.0, 0.0]],
            [5.0, 6.0], 5.5, id="ranking",
        ),
        # Both sums fit in f32, but squaring either sum would produce infinity.
        pytest.param(
            [[0.0, 0.0], [0.0, 0.0]], [[1.1e19, 0.0]], [[1.0e19, 0.0]],
            [2.0e19, 2.2e19], 2.1e19, id="large-distances",
        ),
        pytest.param(
            [[0.0, 0.0]], [[6.0, 0.0]], [[3.0, 4.0]],
            [5.0, 6.0], 5.5, id="single-row",
        ),
        pytest.param(
            [0.0, 0.0], [[6.0, 0.0]], [[3.0, 4.0]],
            [5.0, 6.0], 5.5, id="dense-query",
        ),
    ],
)
def test_euclidean_maxsim_ranking(
        collection_name, on_disk_vectors, query, first, second, scores, threshold):
    multivector_collection_setup(collection_name, on_disk_vectors, size=2, distance="Euclid")
    _upsert_multivectors(collection_name, {1: first, 2: second})

    def search(**params):
        return _query_multivectors(collection_name, query, params={"exact": True}, **params)

    hits = search(limit=2)
    assert [p["id"] for p in hits] == [2, 1]
    assert [p["score"] for p in hits] == pytest.approx(scores)
    assert search(limit=1) == hits[:1]
    assert search(limit=2, score_threshold=threshold) == hits[:1]


def test_euclidean_maxsim_mixed_examples(collection_name, on_disk_vectors):
    multivector_collection_setup(collection_name, on_disk_vectors, size=2, distance="Euclid")
    _upsert_multivectors(collection_name, {1: [[3.0, 0.0]]})

    # Combining one-row and two-row examples must add three distances in the same units.
    examples = [[[0.0, 0.0]], [[0.0, 0.0], [0.0, 0.0]]]
    query = {"recommend": {"positive": examples, "strategy": "sum_scores"}}
    hits = _query_multivectors(collection_name, query, params={"exact": True})
    assert hits[0]["score"] == -9.0


def test_euclidean_maxsim_mixed_segments(collection_name, on_disk_vectors):
    # First build an int8 index, then insert one point into a plain segment.
    dim = 32
    multivector_collection_setup(
        collection_name, on_disk_vectors, size=dim, distance="Euclid",
        optimizers_config={"default_segment_number": 1, "indexing_threshold": 10},
        quantization_config={"scalar": {"type": "int8"}},
    )

    def row(x):
        return [float(x)] + [0.0] * (dim - 1)

    points = {i: [row(i)] for i in (4, 10)}
    points.update({i: [[12.0] * dim] for i in range(100, 354)})
    _upsert_multivectors(collection_name, points)
    deadline = time.monotonic() + 30
    while True:
        response = request_with_validation(
            api="/collections/{collection_name}", method="GET",
            path_params={"collection_name": collection_name},
        )
        assert response.ok
        info = response.json()["result"]
        if info["indexed_vectors_count"] == len(points) and info["status"] == "green":
            break
        assert time.monotonic() < deadline, info
        time.sleep(0.1)
    _upsert_multivectors(collection_name, {6: [row(6)]})

    # The default scalar search does not rescore. Both segments must sum four distances.
    query = [row(0)] * 4
    hits = _query_multivectors(collection_name, query, limit=3)
    assert [p["id"] for p in hits] == [4, 6, 10]
    assert [p["score"] for p in hits] == pytest.approx([16, 24, 40], rel=0.02)
    filtered = _query_multivectors(collection_name, query, limit=3, score_threshold=30)
    assert [p["id"] for p in filtered] == [4, 6]

    flat = _query_multivectors(collection_name, row(0), limit=3)
    assert [p["score"] for p in flat] == pytest.approx([4, 6, 10], rel=0.02)
    recommend = {"recommend": {"positive": [query], "strategy": "sum_scores"}}
    recommended = _query_multivectors(collection_name, recommend, limit=3)
    assert [p["id"] for p in recommended] == [4, 6, 10]
    assert [p["score"] for p in recommended] == pytest.approx([-16, -24, -40], rel=0.02)


@pytest.mark.parametrize("options", [
    pytest.param({"quantization_config": {"binary": {}}}, id="binary"),
    pytest.param({"datatype": "turbo16"}, id="turbo16"),
])
def test_euclidean_maxsim_quantized_rows(collection_name, on_disk_vectors, options):
    multivector_collection_setup(collection_name, on_disk_vectors, size=32, distance="Euclid", **options)
    _upsert_multivectors(collection_name, {1: [[-1.0] * 4 + [1.0] * 28]})

    # Each differing sign contributes 4 to the squared distance of that row.
    query = [[1.0] * 32, [-1.0] * 32]
    hits = _query_multivectors(collection_name, query, params={"quantization": {"rescore": False}})
    assert hits[0]["score"] == pytest.approx(sqrt(4 * 4) + sqrt(4 * 28), rel=0.01)
