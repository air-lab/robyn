"""An application with a guarded WebSocket whose handler sends more than its client takes."""

import asyncio
import time

from robyn import Request, Robyn, WebSocketAdapter, WebSocketDisconnect

app = Robyn(__file__)
seen: dict = {"guards": 0, "guards_cancelled": 0}

BIG = 64 * 1024
# 32 MiB, far more than the 1 MiB that may wait in the server and what both kernels hold on the way.
FLOOD = 512


@app.get("/seen")
async def get_seen(request: Request):
    return seen


async def guard(authorization: str, proof: str):
    if authorization == "slow":
        seen["guards"] += 1

        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            seen["guards_cancelled"] += 1
            raise

    return 101, authorization


@app.websocket("/guarded", upgrade_guard=guard, subprotocol="test.v1")
async def guarded(websocket: WebSocketAdapter):
    name = websocket.upgrade_identity
    state = seen[name] = {"sent": 0, "timeouts": 0}

    try:
        command = await websocket.receive_text()

        if command == "flood":
            for number in range(FLOOD):
                await websocket.send_text(f"{number} ".ljust(BIG, "x"))
                state["sent"] += 1

            await websocket.send_text("last")
        elif command == "timeout":
            # Fill the queue until a send gives up. Bounded: a server that never makes it wait must not run out of memory.
            for number in range(FLOOD):
                try:
                    async with asyncio.timeout(0.3):
                        await websocket.send_text(f"{number} ".ljust(BIG, "x"))
                except TimeoutError:
                    state["timeouts"] += 1
                    break

                state["sent"] += 1

            for _ in range(20):
                try:
                    async with asyncio.timeout(0.01):
                        await websocket.send_text("cancelled".ljust(BIG, "x"))
                except TimeoutError:
                    state["timeouts"] += 1

            await websocket.send_text("last")
            # All room came back: a message larger than the whole queue goes out alone.
            await websocket.send_text("y" * 3 * 1024 * 1024)

        elif command == "race":
            # Timeouts that end about when the message does, with room and without: 100 MiB at most, taken as they come.
            state["sent"], state["timeouts"] = [], []

            for number in range(3000):
                try:
                    async with asyncio.timeout(number % 30 / 100_000):
                        await websocket.send_text(f"{number} ".ljust(BIG // 2 if number % 2 else 10, "x"))
                except TimeoutError:
                    state["timeouts"].append(number)
                else:
                    state["sent"].append(number)

            await websocket.send_text("last")

        await websocket.receive_text()
    except WebSocketDisconnect:
        state["ended"] = time.time()


if __name__ == "__main__":
    app.start()
