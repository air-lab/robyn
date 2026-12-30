import pytest

from robyn.robyn import Headers, HttpMethod, QueryParams, Request, Url
from robyn.router import Router

received = []


def typed(anything: Request):
    received.append(anything)


def named(req):
    received.append(req)


def named_with_a_string_type(request: "Request"):
    received.append(request)


def named_but_typed_as_headers(request: Headers):
    received.append(request)


def only_the_address(ip_addr):
    received.append(ip_addr)


@pytest.mark.parametrize(
    "handler, expected",
    [
        (typed, lambda request: request),
        (named, lambda request: request),
        (named_with_a_string_type, lambda request: request),
        (named_but_typed_as_headers, lambda request: request.headers),
        (only_the_address, lambda request: request.ip_addr),
    ],
)
def test_the_only_parameter_of_a_handler_gets_what_it_asks_for(handler, expected):
    """A handler that takes the request alone skips the lookups of the others; a type still wins over a name."""
    router = Router()
    router.add_route(
        route_type=HttpMethod.GET,
        endpoint="/",
        handler=handler,
        is_const=False,
        auth_required=False,
        openapi_name="",
        openapi_tags=[],
        exception_handler=None,
        injected_dependencies={"router_dependencies": {}, "global_dependencies": {}},
    )
    request = Request(
        query_params=QueryParams(),
        headers=Headers({}),
        path_params={},
        body="",
        method="GET",
        url=Url(scheme="https", host="localhost", path="/"),
        ip_addr="127.0.0.1",
        identity=None,
        form_data={},
        files={},
    )

    router.get_routes()[0].function.handler(request)

    assert received.pop() == expected(request)
