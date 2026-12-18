import requests

from .helpers.collection_setup import drop_collection
from .helpers.helpers import qdrant_host_headers, request_with_validation
from .helpers.settings import QDRANT_HOST


COLLECTION = "/collections/{collection_name}"
FACET = COLLECTION + "/facet"
ALIASES = "/collections/aliases"


def scrape(per_collection=False):
    response = request_with_validation(
        api="/metrics", method="GET", query_params={"per_collection": "true"} if per_collection else {},
    )
    response.raise_for_status()
    return response.text.splitlines()


def sample(lines, method, endpoint, collection=None, metric="rest_responses_total"):
    for line in lines:
        if (line.startswith(f"{metric}{{") and 'status="200"' in line
                and f'method="{method}"' in line and f'endpoint="{endpoint}"' in line
                and (f'collection="{collection}"' in line if collection else 'collection=' not in line)):
            return float(line.split()[-1])
    return 0


def create_collection(name):
    response = request_with_validation(
        api=COLLECTION, method="PUT", path_params={"collection_name": name},
        body={"vectors": {"size": 1, "distance": "Dot"}},
    )
    assert response.status_code == 200


def test_normalized_facet_metrics(collection_name):
    create_collection(collection_name)
    try:
        params = {"collection_name": collection_name}
        request_with_validation(
            api=COLLECTION + "/index", method="PUT", path_params=params, query_params={"wait": "true"},
            body={"field_name": "color", "field_schema": "keyword"},
        ).raise_for_status()
        before = {scope: scrape(per_collection=bool(scope)) for scope in (None, collection_name)}
        # The slash variant is accepted by Actix but has no separate OpenAPI operation.
        for suffix in ("", "/"):
            response = requests.post(
                QDRANT_HOST + FACET.format(**params) + suffix,
                json={"key": "color"}, headers=qdrant_host_headers(), allow_redirects=False,
            )
            assert response.status_code == 200
            assert response.json()["result"] == {"hits": []}

        for scope, previous in before.items():
            current = scrape(per_collection=bool(scope))
            for metric in ("rest_responses_total", "rest_responses_duration_seconds_count"):
                assert (sample(current, "POST", FACET, scope, metric)
                        - sample(previous, "POST", FACET, scope, metric)) == 2, (scope, metric)
    finally:
        drop_collection(collection_name)


def test_overlapping_collection_metrics():
    before = scrape()
    create_collection("aliases")
    try:
        response = request_with_validation(api=COLLECTION, method="GET", path_params={"collection_name": "aliases"})
        assert response.status_code == 200
        response = request_with_validation(
            api=ALIASES, method="POST",
            body={"actions": [{"create_alias": {"collection_name": "aliases", "alias_name": "route_metrics_alias"}}]},
        )
        assert response.status_code == 200

        after = scrape()
        for method, endpoint in (("PUT", COLLECTION), ("GET", COLLECTION), ("POST", ALIASES)):
            assert sample(after, method, endpoint) - sample(before, method, endpoint) == 1, (method, endpoint)
    finally:
        drop_collection("aliases")
