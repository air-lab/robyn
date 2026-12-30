import os
import pathlib
import signal
import socket
import subprocess
import time
from contextlib import contextmanager


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@contextmanager
def own_server(app_file: str, output=None, **env: str):
    """Run an application of this folder in a process of its own, for tests that need other settings or hooks than
    `base_routes.py`. Yields its port; what it prints goes to the file `output`."""
    port = _free_port()
    path = pathlib.Path(__file__).parent.parent / app_file
    settings = {**os.environ, "ROBYN_HOST": "127.0.0.1", "ROBYN_PORT": str(port), **env}
    process = subprocess.Popen(["python3", str(path)], env=settings, stdout=output, stderr=output, start_new_session=True)

    try:
        deadline = time.monotonic() + 15

        while True:
            if process.poll() is not None:
                raise RuntimeError(f"{app_file} ended at start with {process.returncode}")

            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise

                time.sleep(0.05)

        yield port
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)

        process.wait()
