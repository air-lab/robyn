import socket
import struct
import time

import pytest
import requests

from integration_tests.helpers.own_server import own_server

CLIENTS = 10


@pytest.fixture(scope="module")
def port():
    with own_server("streams_app.py") as port:
        yield port


def reset_during(port, path):
    """Send requests and reset their connections while the handlers work."""
    for number in range(CLIENTS):
        with socket.create_connection(("127.0.0.1", port), timeout=5) as client:
            client.sendall(f"GET {path}-{number} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            time.sleep(0.02)
            client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))


def wait_for(port, path, match, count):
    """What the application noted, once it noted as much as expected or had time for it."""
    deadline = time.monotonic() + 3

    while True:
        noted = [entry for entry in requests.get(f"http://127.0.0.1:{port}{path}", timeout=5).json() if match in str(entry)]

        if len(noted) >= count or time.monotonic() > deadline:
            return noted

        time.sleep(0.05)


def test_the_hooks_after_a_request_run_when_its_connection_was_reset(port):
    """The server dropped the request with the connection, so what a hook closes, counts or logs was left open."""
    reset_during(port, "/late/text/reset")

    answered = wait_for(port, "/answered", "/late/text/reset", CLIENTS)
    assert sorted(answered) == [[f"/late/text/reset-{number}", 200, f"text for reset-{number}"] for number in range(CLIENTS)]


@pytest.mark.parametrize("kind", ["waits", "sends", "blocks"])
def test_a_stream_nobody_waits_for_runs_its_cleanup(port, kind):
    """A generator that never started runs none of its cleanup, so what the handler took for it was never given back."""
    reset_during(port, f"/late/{kind}/{kind}")

    assert sorted(wait_for(port, "/ended", kind, CLIENTS)) == sorted(f"{kind}-{number}" for number in range(CLIENTS))
