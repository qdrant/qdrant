"""
Regression test for GHSA-xw83-qp9w-5724.

The query endpoints ran inference for document queries before checking access to the target
collection. A JWT scoped to another collection could make the server call the inference service,
with the server's inference token, and only got a 403 afterwards.

A mock inference service counts the calls it receives. A query on a collection the token can't
access must be rejected without any call.

See: https://github.com/qdrant/qdrant/security/advisories/GHSA-xw83-qp9w-5724
"""

import http.server
import threading

import grpc
import grpc_requests
import pytest
import requests
from consensus_tests import fixtures
from grpc_interceptor import ClientCallDetails, ClientInterceptor
from consensus_tests.utils import kill_all_processes

from .utils import API_KEY_HEADERS, GRPC_URI, REST_URI, SECRET, encode_jwt, start_jwt_protected_cluster

ALLOWED = "inference_allowed"
DENIED = "inference_denied"

DOCUMENT = {"text": "hello", "model": "some/model"}
GRPC_DOCUMENT = {"nearest": {"document": DOCUMENT}}

TOKEN = encode_jwt({"access": [{"collection": ALLOWED, "access": "r"}]}, SECRET)


class _InferenceHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.server.calls += 1
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        body = b'{"error": "mock"}'
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


@pytest.fixture(scope="module")
def inference_mock():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _InferenceHandler)
    server.calls = 0
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield server
    finally:
        server.shutdown()


@pytest.fixture(scope="module", autouse=True)
def cluster(tmp_path_factory: pytest.TempPathFactory, inference_mock):
    tmp_path = tmp_path_factory.mktemp("query_inference_authorization")
    host, port = inference_mock.server_address
    start_jwt_protected_cluster(
        tmp_path,
        extra_env={
            "QDRANT__INFERENCE__ADDRESS": f"http://{host}:{port}",
            "QDRANT__INFERENCE__TOKEN": "server-inference-token",
        },
    )
    try:
        for collection in (ALLOWED, DENIED):
            fixtures.create_collection(REST_URI, collection=collection, headers=API_KEY_HEADERS)
        yield
    finally:
        kill_all_processes()


def _rest(collection: str, path: str, body: dict) -> int:
    res = requests.post(
        f"{REST_URI}/collections/{collection}/points/{path}",
        headers={"authorization": f"Bearer {TOKEN}"},
        json=body,
    )
    return res.status_code


class _TokenInterceptor(ClientInterceptor):
    def intercept(self, method, request_or_iterator, call_details: ClientCallDetails):
        metadata = [("authorization", f"Bearer {TOKEN}")]
        return method(request_or_iterator, call_details._replace(metadata=metadata))


def _grpc(method: str, request: dict) -> grpc.StatusCode:
    client = grpc_requests.Client(GRPC_URI, interceptors=[_TokenInterceptor()])
    try:
        client.request("qdrant.Points", method, request)
    except grpc.RpcError as err:
        return err.code()
    return grpc.StatusCode.OK


REST_QUERIES = [
    ("query", {"query": DOCUMENT}),
    ("query/batch", {"searches": [{"query": DOCUMENT}]}),
    ("query/groups", {"query": DOCUMENT, "group_by": "a"}),
]

GRPC_QUERIES = [
    ("Query", lambda c: {"collection_name": c, "query": GRPC_DOCUMENT}),
    (
        "QueryBatch",
        lambda c: {"collection_name": c, "query_points": [{"collection_name": c, "query": GRPC_DOCUMENT}]},
    ),
    ("QueryGroups", lambda c: {"collection_name": c, "query": GRPC_DOCUMENT, "group_by": "a"}),
]


def test_inference_runs_on_accessible_collection(inference_mock):
    """The mock is wired up: a query the token may run does reach it."""
    calls = inference_mock.calls
    assert _rest(ALLOWED, "query", {"query": DOCUMENT}) != 403
    assert inference_mock.calls > calls


@pytest.mark.parametrize("path,body", REST_QUERIES)
def test_rest_query_denied_before_inference(inference_mock, path, body):
    calls = inference_mock.calls
    assert _rest(DENIED, path, body) == 403
    assert inference_mock.calls == calls


@pytest.mark.parametrize("method,request_for", GRPC_QUERIES)
def test_grpc_query_denied_before_inference(inference_mock, method, request_for):
    calls = inference_mock.calls
    assert _grpc(method, request_for(DENIED)) == grpc.StatusCode.PERMISSION_DENIED
    assert inference_mock.calls == calls
