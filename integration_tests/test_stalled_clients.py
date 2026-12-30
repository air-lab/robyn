import socket
import time

import pytest
import requests

from integration_tests.helpers.own_server import own_server

SEND_TIMEOUT = 2


@pytest.fixture(scope="module")
def port():
    with own_server("streams_app.py", ROBYN_SEND_TIMEOUT=str(SEND_TIMEOUT)) as port:
        yield port


def open_stream(port, name):
    client = socket.create_connection(("127.0.0.1", port), timeout=5)
    client.sendall(f"GET /endless/{name} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())

    return client


def ended(port):
    return requests.get(f"http://127.0.0.1:{port}/ended", timeout=5).json()


def test_a_client_that_reads_nothing_is_closed_and_its_generator_ends(port):
    """Nothing else ends such a connection: its answer or its generator stayed for as long as the client liked."""
    with open_stream(port, "stalled"):
        deadline = time.monotonic() + SEND_TIMEOUT * 3

        while "stalled" not in ended(port) and time.monotonic() < deadline:
            time.sleep(0.1)

        assert "stalled" in ended(port)


def test_a_client_that_reads_slowly_keeps_its_stream(port):
    """Only a client that takes nothing is ended: its receive window opens again after some reading, not after each."""
    with open_stream(port, "slow") as client:
        for _ in range(SEND_TIMEOUT * 4 * 4):
            assert client.recv(65536)
            time.sleep(0.25)

        assert "slow" not in ended(port)
