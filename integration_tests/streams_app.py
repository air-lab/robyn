"""An application with streams that tell how they ended, for tests of clients that leave, stall or are reset."""

import asyncio

from robyn import Request, Robyn, StreamingResponse

app = Robyn(__file__)
ended: list[str] = []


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


if __name__ == "__main__":
    app.start()
