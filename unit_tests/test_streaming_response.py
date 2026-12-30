import asyncio

import pytest

from robyn.responses import AsyncGeneratorWrapper


def test_wrapper_drives_generator_on_constructing_loop():
    """The async generator must run on the loop that was active at construction
    (the handler's loop), so async resources bound to it work (#1219)."""
    captured = {}

    async def gen():
        captured["loop"] = asyncio.get_running_loop()
        yield "a"
        yield "b"

    async def main():
        wrapper = AsyncGeneratorWrapper(gen())  # constructed on THIS loop
        # Robyn drives __next__ from a worker thread, not the loop thread.
        chunks = await asyncio.to_thread(lambda: list(wrapper))
        return chunks, asyncio.get_running_loop()

    chunks, handler_loop = asyncio.run(main())
    assert chunks == ["a", "b"]
    assert captured["loop"] is handler_loop


def test_wrapper_propagates_generator_errors():
    """Errors inside the generator are raised, not silently swallowed."""

    async def gen():
        yield "ok"
        raise ValueError("boom")

    async def main():
        wrapper = AsyncGeneratorWrapper(gen())

        def drive():
            collected = []
            with pytest.raises(ValueError, match="boom"):
                for chunk in wrapper:
                    collected.append(chunk)
            return collected

        return await asyncio.to_thread(drive)

    assert asyncio.run(main()) == ["ok"]


def test_wrapper_without_running_loop_uses_background_loop():
    """When constructed outside an async context (sync handler), the wrapper
    runs the generator on its own background loop."""

    async def gen():
        yield "x"
        yield "y"

    wrapper = AsyncGeneratorWrapper(gen())  # no running loop here
    assert wrapper._owns_loop is True
    assert list(wrapper) == ["x", "y"]


def test_wrapper_supports_bytes_chunks():
    """The wrapper passes bytes chunks through unchanged (Rust encodes them)."""

    async def gen():
        yield b"\x00\x01"
        yield b"\x02"

    wrapper = AsyncGeneratorWrapper(gen())
    assert list(wrapper) == [b"\x00\x01", b"\x02"]


def test_owned_loop_thread_is_cleaned_up_when_dropped_early():
    """The background loop thread must not leak if the stream is abandoned
    before exhaustion (e.g. a client disconnect)."""
    import gc

    async def gen():
        yield "a"
        yield "b"
        yield "c"

    wrapper = AsyncGeneratorWrapper(gen())  # sync context -> owns a background loop
    assert wrapper._owns_loop is True
    thread = wrapper._thread
    assert thread.is_alive()

    assert next(wrapper) == "a"  # consume one chunk, then abandon the rest
    del wrapper
    gc.collect()

    thread.join(timeout=3)
    assert not thread.is_alive()


def test_a_client_that_leaves_during_the_cleanup_does_not_cancel_it():
    """A stream that already closes its generator must let the cleanup finish: it releases what the stream
    held, and a send that finds the client gone races with the notice that it left."""
    cleaned = []

    async def main():
        cleaning = asyncio.Event()

        async def gen():
            try:
                yield "a"
            finally:
                cleaning.set()
                await asyncio.sleep(0.01)
                cleaned.append(True)

        class LeftClient:
            def send(self, chunk):
                return False

            def close(self):
                pass

        wrapper = AsyncGeneratorWrapper(gen())
        wrapper.stream_into(LeftClient())
        await asyncio.wait_for(cleaning.wait(), 5)
        wrapper.abandon()
        await asyncio.sleep(0.1)

    asyncio.run(main())
    assert cleaned == [True]


@pytest.mark.parametrize("started_by_server", [True, False])
@pytest.mark.parametrize("first_step", ["waits", "yields", "returns"])
def test_a_stream_abandoned_before_its_start_runs_its_cleanup(first_step, started_by_server):
    """`aclose()` on a generator that never started skips its `finally`. It is started and cancelled at its first wait
    instead, as if the client had left a moment later, and then its cleanup is left alone."""
    steps = []

    async def main():
        async def gen():
            try:
                steps.append("started")
                if first_step == "waits":
                    await asyncio.sleep(30)
                if first_step == "yields":
                    yield "a"
            except asyncio.CancelledError:
                steps.append("cancelled")
                raise
            finally:
                if first_step != "returns":
                    await asyncio.sleep(0.01)
                steps.append("cleaned")

        class LeftClient:
            def send(self, chunk):
                return False

            def close(self):
                pass

        wrapper = AsyncGeneratorWrapper(gen())

        if started_by_server:
            wrapper.stream_into(LeftClient())

        wrapper.abandon()
        await asyncio.sleep(0.1)

    asyncio.run(main())
    assert steps == ["started", *(["cancelled"] if first_step == "waits" else []), "cleaned"]
