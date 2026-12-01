import json
import random
import time

import pytest

from .helpers.collection_setup import drop_collection
from .helpers.helpers import request_with_validation
from .helpers.settings import OPENAPI_FILE

DIM = 8
NUM_POINTS = 64

with open(OPENAPI_FILE) as f:
    # Every datatype the API accepts, so a newly exposed value is covered without editing this test.
    DATATYPES = json.load(f)["components"]["schemas"]["Datatype"]["enum"]


def vector(multi: bool):
    one = lambda: [random.uniform(0, 1) for _ in range(DIM)]
    return [one(), one()] if multi else one()


@pytest.mark.parametrize("multi", [False, True], ids=["dense", "multivector"])
@pytest.mark.parametrize("datatype", DATATYPES)
def test_every_datatype_is_served_or_rejected(collection_name, datatype, multi):
    """Each accepted datatype must build, optimize and search; a rejected one must fail with 4xx, never take the node down."""
    params = {"size": DIM, "distance": "Cosine", "datatype": datatype}
    if multi:
        params["multivector_config"] = {"comparator": "max_sim"}

    drop_collection(collection_name)
    response = request_with_validation(
        api="/collections/{collection_name}",
        method="PUT",
        path_params={"collection_name": collection_name},
        body={"vectors": {"v": params}, "optimizers_config": {"indexing_threshold": 1}},
    )
    if not response.ok:
        assert 400 <= response.status_code < 500, response.text
        return

    try:
        response = request_with_validation(
            api="/collections/{collection_name}/points",
            method="PUT",
            path_params={"collection_name": collection_name},
            query_params={"wait": "true"},
            body={"points": [{"id": i, "vector": {"v": vector(multi)}} for i in range(NUM_POINTS)]},
        )
        assert response.ok, response.text

        # The optimizer builds indexed segments with this datatype's storage.
        deadline = time.monotonic() + 30
        while True:
            response = request_with_validation(
                api="/collections/{collection_name}",
                method="GET",
                path_params={"collection_name": collection_name},
            )
            assert response.ok, response.text
            status = response.json()["result"]["status"]
            assert status != "red", response.json()["result"]["optimizer_status"]
            if status == "green":
                break
            assert time.monotonic() < deadline, f"collection still {status} after 30s"
            time.sleep(0.1)

        response = request_with_validation(
            api="/collections/{collection_name}/points/query",
            method="POST",
            path_params={"collection_name": collection_name},
            body={"query": vector(multi), "using": "v", "limit": 5},
        )
        assert response.ok, response.text
        assert len(response.json()["result"]["points"]) == 5
    finally:
        drop_collection(collection_name)
