import itertools
import socket
import urllib.parse

import requests


def assert_http_ok(response: requests.Response, ok_status_code: int = 200):
    if response.status_code != ok_status_code:
        base_msg = f"HTTP request to {response.url} failed with status code {response.status_code} after {response.elapsed.total_seconds()}s"
        if not response.content:
            raise Exception(f"{base_msg} and without response body")
        else:
            raise Exception(
                f"{base_msg} with response body:\n{response.json()}")


def assert_http_not_modified(response: requests.Response) -> None:
    """
    Same idea as:

        assert response.status_code == 304
        assert response.content == b""      # (sic)

    But sends the request again over a raw socket, because Python's HTTP client
    always sets `response.content` to `b""` regardless of the server's response.

    https://github.com/qdrant/qdrant/issues/11996
    """
    assert response.status_code == 304

    request = response.request
    url = urllib.parse.urlsplit(request.url)
    headers = {**request.headers, "Host": url.netloc, "Connection": "close"}
    request_head = f"{request.method} {request.path_url} HTTP/1.1\r\n"
    request_head += "".join(f"{name}: {value}\r\n" for name, value in headers.items())

    with socket.create_connection((url.hostname, url.port)) as sock:
        sock.sendall(request_head.encode() + b"\r\n" + (request.body or b""))
        with sock.makefile("rb") as raw:
            head, _, body = raw.read().partition(b"\r\n\r\n")

    assert head.startswith(b"HTTP/1.1 304 "), head
    assert body == b"", body


def assert_hw_measurements_equal(left: dict[str, int], right: dict[str, int]):
    keys = set([key for key in itertools.chain(left.keys(), right.keys())])
    for key in keys:
        if key in left and left[key] > 0:
            assert right.get(key) == left[key]

        if key in right and right[key] > 0:
            assert left.get(key) == right[key]


def assert_hw_measurements_equal_many(left_list: list[dict[str, int]], right_list: list[dict[str, int]]):
    for left,right in zip(left_list, right_list):
        assert_hw_measurements_equal(left, right)
