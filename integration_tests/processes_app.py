"""Names the process that answers; with ``FAIL_START`` in the environment no process comes to serve."""

import os

from robyn import Robyn

app = Robyn(__file__)


@app.startup_handler
async def startup():
    if "FAIL_START" in os.environ:
        raise RuntimeError("cannot start")


@app.get("/")
async def index():
    return str(os.getpid())


if __name__ == "__main__":
    app.start(host="127.0.0.1", port=int(os.environ["PORT"]), _check_port=False)
