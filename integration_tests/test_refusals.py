import http.client
import socket

import pytest
import requests

from integration_tests.helpers.own_server import own_server

LIMIT = 1_000_000


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    output = tmp_path_factory.mktemp("refusals") / "output"

    with output.open("wb") as file:
        with own_server(
            "refusals_app.py",
            output=file,
            ROBYN_MAX_PAYLOAD_SIZE=str(LIMIT),
            ROBYN_MAX_BUFFERED_SIZE=str(LIMIT),
            ROBYN_CLIENT_TIMEOUT="1",
        ) as port:
            yield port, output


def ask(port, head, body=b""):
    """Send raw bytes and return the status, the headers and the body of the answer."""
    with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
        client.sendall(head.encode() + b"\r\n" + body)
        response = http.client.HTTPResponse(client)
        response.begin()

        return response.status, dict(response.getheaders()), response.read()


def post(name, length, extra=""):
    return f"POST /upload HTTP/1.1\r\nHost: localhost\r\nX-Name: {name}\r\nContent-Length: {length}\r\n{extra}"


def seen(port, name):
    return [entry for entry in requests.get(f"http://127.0.0.1:{port}/seen", timeout=5).json() if name in entry]


def refuse(port, name, extra=""):
    """Have the server refuse one request in the way of that name."""
    if name.startswith("method"):
        return ask(port, f"PROPFIND /upload HTTP/1.1\r\nHost: localhost\r\nX-Name: {name}\r\n{extra}")

    if name.startswith("broken"):
        return ask(port, post(name, 3, f"Content-Type: multipart/form-data; boundary=B\r\n{extra}"), b"abc")

    if name.startswith("slow"):
        return ask(port, post(name, 100, extra), b"the rest never comes")

    if name.startswith("large"):
        # All of it is sent before the answer is read, and it must not be lost to a reset.
        return ask(port, post(name, 8 * LIMIT, extra), b"x" * 8 * LIMIT)

    with socket.create_connection(("127.0.0.1", port), timeout=5) as holder:
        holder.sendall(post("holder", LIMIT).encode() + b"\r\n" + b"x" * (LIMIT - 1))

        while (answer := ask(port, post(name, LIMIT // 2, extra), b"x" * (LIMIT // 2)))[0] == 200:
            pass

        return answer


REFUSALS = {"method": 405, "broken": 400, "slow": 408, "large": 413, "busy": 503}


@pytest.mark.parametrize("name", REFUSALS)
def test_a_refusal_passes_the_global_hooks_after_a_request(server, name):
    """No hook saw a refused request: it was in no metric and had none of the headers that every answer carries."""
    status, headers, body = refuse(server[0], name)

    assert status == REFUSALS[name]
    assert headers["x-after"] == "1"
    assert "x-path" not in headers
    assert name == "method" or headers["connection"] == "close"
    assert body == b"Method not allowed" if name == "method" else body.startswith(b'{"message":')

    method = "PROPFIND" if name == "method" else "POST"
    assert ["after", method, "/upload", name, "", status] in seen(server[0], name)


@pytest.mark.parametrize("name", ["method-fails", "large-fails"])
def test_a_hook_that_fails_leaves_the_refusal_as_it_is(server, name):
    port, output = server
    before = output.read_text().count("the hook is broken")
    status, headers, body = refuse(port, name, "X-Hook: fails\r\n")

    assert status == REFUSALS[name.split("-")[0]]
    assert headers["x-after"] == "1"
    assert b"Method not allowed" == body or b"PAYLOAD_TOO_LARGE" in body
    # One entry in the log: its traceback names the error once in the source line and once as the message.
    assert output.read_text().count("Error executing after middleware") >= 1
    assert output.read_text().count("the hook is broken") - before <= 3


def test_a_hook_may_replace_a_refusal_and_the_connection_still_closes_in_stages(server):
    status, headers, body = refuse(server[0], "large-replaced", "X-Hook: replaces\r\n")

    assert (status, headers["x-new"], headers["connection"], body) == (413, "1", "close", b"a new answer")
