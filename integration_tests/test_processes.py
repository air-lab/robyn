"""The supervisor of several processes, seen from outside: real processes, real signals, a real port."""

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
import requests

from robyn.resources import choose_processes

APP = Path(__file__).parent / "processes_app.py"

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="reads /proc")


def wait_until(condition, seconds=15.0):
    """Ask again and again until the condition holds; fail when the time is up."""
    deadline = time.monotonic() + seconds

    while not (found := condition()):
        assert time.monotonic() < deadline, "the time is up"
        time.sleep(0.05)

    return found


def children(parent: int) -> set[int]:
    """The living processes a process has started."""
    found = set()

    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue

        try:
            state, ppid = (entry / "stat").read_text().rsplit(")", 1)[1].split()[:2]
        except OSError:
            continue

        if int(ppid) == parent and state != "Z":
            found.add(int(entry.name))

    return found


def lives(pid: int) -> bool:
    """Whether a process still runs, a zombie not counted."""
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


@pytest.fixture
def start():
    """Start the application with options of its own; whatever is left of it is killed at the end."""
    started = []

    def run(*options: str, **environment: str) -> tuple[subprocess.Popen, str]:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]

        server = subprocess.Popen(
            [sys.executable, str(APP), "--disable-openapi", *options],
            env={**os.environ, "PORT": str(port), **environment},
            start_new_session=True,
        )
        started.append(server)

        return server, f"http://127.0.0.1:{port}/"

    yield run

    for server in started:
        for pid in (*children(server.pid), server.pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

        server.wait()


def answers(url: str) -> bool:
    """Whether the server answers one request."""
    try:
        return requests.get(url, timeout=2).status_code == 200
    except requests.RequestException:
        return False


def test_a_killed_process_is_replaced_and_the_others_go_on(start):
    server, url = start("--processes", "3")
    wait_until(lambda: answers(url))
    before = wait_until(lambda: len(found := children(server.pid)) == 3 and found)
    victim = min(before)

    os.kill(victim, signal.SIGKILL)

    after = wait_until(lambda: len(found := children(server.pid)) == 3 and victim not in found and found)

    assert before - {victim} < after
    assert answers(url)


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_ends_every_process(start, number):
    server, url = start("--processes", "3")
    wait_until(lambda: answers(url))
    workers = wait_until(lambda: len(found := children(server.pid)) == 3 and found)

    # Ctrl+C in a terminal reaches the whole group, so the test sends its signal there too.
    os.killpg(server.pid, number)

    assert server.wait(timeout=15) == 0
    assert not any(map(lives, workers))


@pytest.mark.parametrize(("limit", "shortest", "longest"), [("1", 0.9, 5.0), ("4", 3.9, 9.0)])
def test_a_process_that_does_not_end_is_killed_after_the_time_it_was_given(start, limit, shortest, longest):
    server, url = start("--processes", "2", STUBBORN="1", ROBYN_SHUTDOWN_TIMEOUT=limit)
    wait_until(lambda: answers(url))
    asked = time.monotonic()

    server.terminate()

    assert server.wait(timeout=15) == 0
    assert shortest < time.monotonic() - asked < longest


def test_the_processes_end_with_a_killed_supervisor(start):
    server, url = start("--processes", "2")
    wait_until(lambda: answers(url))
    workers = wait_until(lambda: len(found := children(server.pid)) == 2 and found)

    server.kill()

    wait_until(lambda: not any(map(lives, workers)))


def test_an_application_that_cannot_start_ends_the_server(start):
    server, _url = start("--processes", "2", FAIL_START="1")

    assert server.wait(timeout=30) == 1


def test_auto_starts_the_number_it_has_chosen(start):
    server, url = start("--processes", "auto")
    wait_until(lambda: answers(url))
    count = choose_processes().count

    assert count == 1 or wait_until(lambda: len(children(server.pid)) == count)


@pytest.mark.parametrize("value", ["0", "-1", "many"])
def test_a_number_that_means_nothing_is_refused(start, value):
    server, _url = start("--processes", value)

    assert server.wait(timeout=15) == 2
