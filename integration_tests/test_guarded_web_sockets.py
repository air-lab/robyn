import socket
import time

import pytest
import requests
from websocket import ABNF, create_connection

from integration_tests.guarded_app import BIG, FLOOD
from integration_tests.helpers.own_server import own_server


@pytest.fixture(scope="module")
def port():
    with own_server("guarded_app.py") as port:
        yield port


@pytest.fixture
def client(port, request):
    client = create_connection(
        f"ws://127.0.0.1:{port}/guarded",
        header={"Authorization": request.node.name.replace("[", "-").strip("]"), "DPoP": "proof"},
        subprotocols=["test.v1"],
        suppress_origin=True,
        timeout=10,
        sockopt=[(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)],
    )
    yield client
    client.shutdown()


@pytest.fixture
def state(port, request):
    """What the handler of this test's client noted so far."""
    name = request.node.name.replace("[", "-").strip("]")

    return lambda: requests.get(f"http://127.0.0.1:{port}/seen", timeout=5).json()[name]


def settled(state, key):
    """The value of a counter once it stopped growing."""
    before = None

    for _ in range(30):
        if (now := state()[key]) == before and now:
            break

        before = now
        time.sleep(0.3)

    return now


def frames(client, last="last"):
    """The payloads of the text frames up to the last one."""
    texts = []

    while not texts or texts[-1] != last:
        texts.append(client.recv())

    return texts


def test_a_handler_waits_for_a_client_that_does_not_read(client, state):
    """Its messages went into a queue without a limit: a program that did not read made the server hold all of them."""
    client.send("flood")

    held = settled(state, "sent")
    assert held < FLOOD / 2

    texts = frames(client)
    assert [text.split(" ")[0] for text in texts] == [str(number) for number in range(FLOOD)] + ["last"]


def test_a_cancelled_send_is_not_sent_and_takes_no_room(client, state):
    client.send("timeout")
    settled(state, "sent")
    settled(state, "timeouts")

    texts = frames(client)
    assert [text.split(" ")[0] for text in texts] == [str(number) for number in range(state()["sent"])] + ["last"]
    assert state()["timeouts"] == 21
    # All room came back: a message larger than the whole queue goes out alone.
    assert client.recv() == "y" * 3 * 1024 * 1024


def test_a_send_is_sent_or_raises_and_never_both(client, state):
    """The message went out although its timeout had ended the await, so a handler that tried again sent it twice."""
    client.send("race")

    texts = frames(client)
    assert [int(text.split(" ")[0]) for text in texts[:-1]] == state()["sent"]
    assert state()["timeouts"]


def test_a_pong_passes_the_messages_that_wait(client, state):
    client.send("flood")
    held = settled(state, "sent")
    client.ping("alive")

    before = 0

    while (frame := client.recv_frame()).opcode != ABNF.OPCODE_PONG:
        assert frame.opcode == ABNF.OPCODE_TEXT
        before += 1

    assert frame.data == b"alive"
    # What the kernel holds goes first. Of the megabyte that waits in the server, at most the message being written does.
    assert held - before >= (1024 * 1024) // BIG - 3


def test_a_client_that_leaves_ends_the_wait(client, state):
    client.send("flood")
    settled(state, "sent")
    client.send_close()

    deadline = time.monotonic() + 3

    while "ended" not in state() and time.monotonic() < deadline:
        time.sleep(0.05)

    assert "ended" in state()


def test_a_guard_that_takes_too_long_is_cancelled(port):
    """The client got its 503 after five seconds, and the guard went on without an end: whoever made it slow could pile
    up as many as it liked."""
    with socket.create_connection(("127.0.0.1", port), timeout=10) as client:
        client.sendall(
            b"GET /guarded HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"
            b"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            b"Sec-WebSocket-Protocol: test.v1\r\nAuthorization: slow\r\nDPoP: proof\r\n\r\n"
        )
        assert client.recv(4096).startswith(b"HTTP/1.1 503 ")

    guards = requests.get(f"http://127.0.0.1:{port}/seen", timeout=5).json()
    assert (guards["guards"], guards["guards_cancelled"]) == (1, 1)
