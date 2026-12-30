"""An application with streams that tell how they ended, for tests of clients that leave, stall or are reset."""

import asyncio
import time

from robyn import Request, Response, Robyn, StreamingResponse

app = Robyn(__file__)
ended: list[str] = []
answered: list[list] = []


@app.after_request()
def note_the_answer(request: Request, response: Response):
    if request.url.path.startswith("/late/"):
        answered.append([request.url.path, response.status_code, response.description])

    return response


@app.get("/answered")
async def get_answered(request: Request):
    return answered


@app.get("/ended")
async def get_ended(request: Request):
    return ended


@app.get("/endless/:name")
async def endless(request: Request):
    name = request.path_params["name"]

    async def chunks():
        try:
            while True:
                yield b"x" * 65536
                await asyncio.sleep(0)
        finally:
            ended.append(name)

    return StreamingResponse(chunks(), media_type="application/octet-stream")


@app.get("/late/:kind/:name")
async def late(request: Request):
    """Answer after the client had time to leave."""
    kind, name = request.path_params["kind"], request.path_params["name"]

    async def waits():
        try:
            await asyncio.sleep(30)
            yield "never"
        finally:
            await asyncio.sleep(0.01)
            ended.append(name)

    async def sends():
        try:
            yield "first"
            await asyncio.sleep(30)
        finally:
            await asyncio.sleep(0.01)
            ended.append(name)

    def blocks():
        try:
            yield "first"
            time.sleep(30)
        finally:
            ended.append(name)

    await asyncio.sleep(0.3)

    streams = {"waits": waits, "sends": sends, "blocks": blocks}

    return StreamingResponse(streams[kind]()) if kind in streams else f"text for {name}"


if __name__ == "__main__":
    app.start()
