import pytest
import requests

from integration_tests.helpers.http_methods_helpers import BASE_URL, json_patch, json_post, json_put, post


@pytest.mark.parametrize(
    "route, body, expected_result",
    [
        ("/sync/request_json", '{"hello": "world"}', "<class 'dict'>"),
        ("/sync/request_json/key", '{"key": "world"}', "world"),
        ("/sync/request_json", '{"hello": "world"', "None"),
        ("/async/request_json", '{"hello": "world"}', "<class 'dict'>"),
        ("/async/request_json", '{"hello": "world"', "None"),
    ],
)
def test_request(route, body, expected_result, session):
    res = post(route, body)
    assert res.text == expected_result


@pytest.mark.parametrize("function_type", ["sync", "async"])
def test_request_json_method_parity(function_type: str, session):
    payload = {
        "name": "robyn",
        "count": 3,
        "active": True,
        "metadata": {
            "tags": ["post", "put", "patch"],
            "optional": None,
        },
    }

    responses = [
        json_post(f"/{function_type}/request_json/echo", json_data=payload),
        json_put(f"/{function_type}/request_json/echo", json_data=payload),
        json_patch(f"/{function_type}/request_json/echo", json_data=payload),
    ]

    for response in responses:
        assert response.json() == payload


@pytest.mark.parametrize("order", ["text-first", "bytes-first"])
@pytest.mark.parametrize(
    "sent, text",
    [("жé😀".encode(), ["str", "жé😀"]), (b"\xff\x00", ["bytes", "ff00"]), (b"", ["str", ""])],
)
def test_the_body_reads_as_text_and_as_the_bytes_that_were_sent(session, order, sent, text):
    """`body` stays what it was; `body_bytes` spares a JSON parser the detour through a str."""
    shown = requests.post(f"{BASE_URL}/raw-body/{order}", data=sent).json()

    assert shown == {"body": text, "body_bytes": ["bytes", sent.hex()]}


def test_a_body_that_was_replaced_shows_in_both(session):
    shown = requests.post(f"{BASE_URL}/raw-body/replaced", data=b"old").json()

    assert shown == {"body": ["str", "новое"], "body_bytes": ["bytes", "новое".encode().hex()]}


def test_json_reads_a_body_that_is_not_ascii(session):
    assert requests.post(f"{BASE_URL}/raw-body-as-json", data='{"a": "жé😀"}'.encode()).json() == {"json": {"a": "жé😀"}}
