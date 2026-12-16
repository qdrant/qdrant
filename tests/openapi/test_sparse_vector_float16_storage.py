import struct

import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation

POINTS = [
    {"id": 1, "indices": [0, 2, 5], "values": [0.1, 0.2, 1000.3]},
    {"id": 2, "indices": [1, 2, 7], "values": [0.3, 0.4, 0.7]},
    {"id": 3, "indices": [0, 5, 7], "values": [1.1, 2.2, 3.3]},
]


def to_float16(value):
    """The value a float16 storage keeps."""
    return struct.unpack("e", struct.pack("e", value))[0]


def to_float32(value):
    """JSON carries the shortest decimal that reads back as the same f32."""
    return struct.unpack("f", struct.pack("f", value))[0]


def float32_twin(collection_name):
    return f"{collection_name}_float32"


def create_sparse_collection(collection_name, datatype):
    drop_collection(collection_name=collection_name)
    sparse_params = {} if datatype is None else {"datatype": datatype}
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={"sparse_vectors": {"text": sparse_params}},
    )
    assert response.ok, response.json()

    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={
            "points": [
                {
                    "id": point["id"],
                    "vector": {
                        "text": {"indices": point["indices"], "values": point["values"]}
                    },
                }
                for point in POINTS
            ]
        },
    )
    assert response.ok, response.json()


@pytest.fixture(autouse=True)
def setup(collection_name):
    create_sparse_collection(collection_name, "float16")
    create_sparse_collection(float32_twin(collection_name), None)
    yield
    drop_collection(collection_name=collection_name)
    drop_collection(collection_name=float32_twin(collection_name))


def query(collection_name, body):
    response = request_with_validation(
        api="/collections/{collection_name}/points/query",
        method="POST",
        path_params={"collection_name": collection_name},
        body=body,
    )
    assert response.ok, response.json()
    return response.json()["result"]["points"]


def test_collection_info_reports_datatype(collection_name):
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="GET",
        path_params={"collection_name": collection_name},
    )
    assert response.ok
    params = response.json()["result"]["config"]["params"]
    assert params["sparse_vectors"]["text"]["datatype"] == "float16"


def test_stored_values_are_rounded_to_float16(collection_name):
    response = request_with_validation(
        api="/collections/{collection_name}/points",
        method="POST",
        path_params={"collection_name": collection_name},
        body={"ids": [point["id"] for point in POINTS], "with_vector": True},
    )
    assert response.ok
    stored = {point["id"]: point["vector"]["text"] for point in response.json()["result"]}

    for point in POINTS:
        vector = stored[point["id"]]
        assert vector["indices"] == point["indices"]
        assert [to_float32(value) for value in vector["values"]] == [
            to_float16(value) for value in point["values"]
        ]


@pytest.mark.parametrize(
    "query_body",
    [
        {"query": {"indices": [0, 2, 5, 7], "values": [1.0, 0.5, 0.25, 1.0]}},
        {"query": {"recommend": {"positive": [1], "negative": [2]}}},
        {"query": {"indices": [0, 5], "values": [0.3, 0.7]}, "params": {"exact": True}},
    ],
    ids=["nearest", "recommend", "nearest_exact"],
)
def test_results_match_float32_within_tolerance(collection_name, query_body):
    body = {"limit": 10, "using": "text", **query_body}
    float16_points = query(collection_name, body)
    float32_points = query(float32_twin(collection_name), body)

    assert [point["id"] for point in float16_points] == [
        point["id"] for point in float32_points
    ]
    for float16_point, float32_point in zip(float16_points, float32_points):
        assert float16_point["score"] == pytest.approx(float32_point["score"], rel=1e-3)


def test_datatype_can_only_be_set_at_creation(collection_name):
    def patch(datatype):
        return request_with_validation(
            api="/collections/{collection_name}",
            method="PATCH",
            path_params={"collection_name": collection_name},
            body={"sparse_vectors": {"text": {"datatype": datatype}}},
        )

    response = patch("float32")
    assert not response.ok
    assert "can only be set at collection creation" in response.json()["status"]["error"]

    # Repeating the current datatype changes nothing
    assert patch("float16").ok


@pytest.mark.parametrize("datatype", ["uint8", "turbo4"])
def test_unsupported_datatype_is_rejected(collection_name, datatype):
    bad_collection = f"{collection_name}_{datatype}_rejected"
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": bad_collection},
        body={"sparse_vectors": {"text": {"datatype": datatype}}},
    )
    assert not response.ok
    assert "can be stored only as `float32` or `float16`" in response.json()["status"]["error"]


def sparse_point(point_id, value):
    return {"id": point_id, "vector": {"text": {"indices": [0, 3], "values": [0.5, value]}}}


def upsert(collection_name, value, wait="true"):
    return request_with_validation(
        api="/collections/{collection_name}/points",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": wait},
        body={"points": [sparse_point(10, value)]},
    )


FLOAT16_RANGE_ERROR = "values must be finite and within ±65504"


@pytest.mark.parametrize("wait", ["true", "false"])
@pytest.mark.parametrize("value", [70000.0, -65520.0])
def test_upsert_outside_float16_range_is_rejected(collection_name, value, wait):
    response = upsert(collection_name, value, wait=wait)
    assert response.status_code == 400, response.json()
    assert FLOAT16_RANGE_ERROR in response.json()["status"]["error"]


def test_update_vectors_outside_float16_range_is_rejected(collection_name):
    response = request_with_validation(
        api="/collections/{collection_name}/points/vectors",
        method="PUT",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={"points": [sparse_point(1, 70000.0)]},
    )
    assert response.status_code == 400, response.json()
    assert FLOAT16_RANGE_ERROR in response.json()["status"]["error"]


def test_batch_upsert_outside_float16_range_is_rejected(collection_name):
    response = request_with_validation(
        api="/collections/{collection_name}/points/batch",
        method="POST",
        path_params={"collection_name": collection_name},
        query_params={"wait": "true"},
        body={"operations": [{"upsert": {"points": [sparse_point(10, 70000.0)]}}]},
    )
    assert response.status_code == 400, response.json()
    assert FLOAT16_RANGE_ERROR in response.json()["status"]["error"]


def test_largest_float16_value_is_accepted(collection_name):
    response = upsert(collection_name, 65504.0)
    assert response.ok, response.json()


def test_float32_storage_accepts_values_beyond_float16_range(collection_name):
    response = upsert(float32_twin(collection_name), 70000.0)
    assert response.ok, response.json()
