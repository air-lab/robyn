"""An object the application keeps must not collect what one request sets, and must not change an answer made of it."""

import pytest

from robyn import Request, Response
from robyn.responses import FileResponse, StreamingResponse
from robyn.robyn import Headers, QueryParams, Url
from robyn.robyn import StreamingResponse as RustStreamingResponse


def request(headers, query_params=None):
    return Request(query_params or QueryParams(), headers, {}, "", "GET", Url("http", "localhost", "/"), {}, {}, None, None)


MAKERS = {
    "response": lambda headers: Response(200, headers, "x"),
    "streaming": lambda headers: StreamingResponse(iter([]), headers=headers),
    "rust streaming": lambda headers: RustStreamingResponse(iter([]), 200, headers, "text/plain"),
    "file": lambda headers: FileResponse("x", headers=headers),
    "request": request,
}


@pytest.mark.parametrize("make", MAKERS.values(), ids=MAKERS)
@pytest.mark.parametrize("assigned", [False, True], ids=["constructor", "setter"])
def test_what_one_answer_sets_stays_out_of_the_headers_it_was_made_of(make, assigned):
    shared = Headers({"X-Common": "1"})
    first, second = (make(Headers({}) if assigned else shared) for _ in range(2))

    if assigned:
        first.headers = shared
        second.headers = shared

    first.headers.set("X-Tenant", "a")
    shared.set("X-Later", "1")

    assert first.headers.get("X-Common") == second.headers.get("X-Common") == "1"
    assert first.headers.get("X-Tenant") == "a"
    assert second.headers.get("X-Tenant") is None
    assert second.headers.get("X-Later") is None
    assert sorted(shared.keys()) == ["x-common", "x-later"]


def test_every_value_of_a_header_is_copied():
    shared = Headers({"Set-Cookie": ["a=1", "b=2"]})

    assert Response(200, shared, "x").headers.get_all("Set-Cookie") == ["a=1", "b=2"]
    assert shared.copy().get_all("Set-Cookie") == ["a=1", "b=2"]


@pytest.mark.parametrize("assigned", [False, True], ids=["constructor", "setter"])
def test_a_request_has_query_parameters_of_its_own(assigned):
    shared = QueryParams()
    made = request(Headers({}), None if assigned else shared)

    if assigned:
        made.query_params = shared

    made.query_params.set("a", "1")

    assert made.query_params.get("a") == "1"
    assert shared.empty()
