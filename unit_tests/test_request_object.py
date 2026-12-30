import pytest

from robyn.robyn import Headers, QueryParams, Request, Url


def test_request_object():
    url = Url(
        scheme="https",
        host="localhost",
        path="/user",
    )
    request = Request(
        query_params=QueryParams(),
        headers=Headers({"Content-Type": "application/json"}),
        path_params={},
        body="",
        method="GET",
        url=url,
        ip_addr=None,
        identity=None,
        form_data={},
        files={},
    )

    assert request.url.scheme == "https"
    assert request.url.host == "localhost"
    print(request.headers.get("Content-Type"))
    assert request.headers.get("Content-Type") == "application/json"
    assert request.method == "GET"


def test_request_json_accepts_bytes_body():
    request = Request(
        query_params=QueryParams(),
        headers=Headers({"Content-Type": "application/json"}),
        path_params={},
        body=b'{"hello": "world", "count": 1}',
        method="POST",
        url=Url(scheme="https", host="localhost", path="/user"),
        ip_addr=None,
        identity=None,
        form_data={},
        files={},
    )

    assert request.json() == {"hello": "world", "count": 1}


def test_the_raw_body_follows_the_body():
    request = Request(
        query_params=QueryParams(),
        headers=Headers({}),
        path_params={},
        body="жé",
        method="POST",
        url=Url(scheme="https", host="localhost", path="/user"),
        ip_addr=None,
        identity=None,
        form_data={},
        files={},
    )

    assert (request.body, request.body_bytes) == ("жé", "жé".encode())

    request.body = b"\xff"
    assert (request.body, request.body_bytes) == (b"\xff", b"\xff")

    with pytest.raises(AttributeError):
        request.body_bytes = b"read-only"


def test_query_params_belong_to_the_request():
    """Every read once copied all parameters: a change was lost, and a loop over them took quadratic time."""
    request = Request(
        query_params=QueryParams(),
        headers=Headers({}),
        path_params={},
        body="",
        method="GET",
        url=Url(scheme="https", host="localhost", path="/user"),
        ip_addr=None,
        identity=None,
        form_data={},
        files={},
    )

    request.query_params.set("a", "1")

    assert request.query_params.get("a", None) == "1"
    assert request.query_params is request.query_params
