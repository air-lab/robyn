import asyncio
import concurrent.futures
import logging
import mimetypes
import os
import threading
import weakref
from contextlib import suppress
from contextvars import Context
from typing import AsyncGenerator, Generator, Optional, Union

from robyn.robyn import Headers, Response, StreamSink

logger = logging.getLogger(__name__)

# asyncio keeps only a weak reference to a task; a stream that nobody else refers to must not vanish mid-way.
_running_streams: set[asyncio.Task[None]] = set()


def _own_headers() -> property:
    """The `headers` of a response: a copy of what is assigned, as the Rust `Response` makes one.

    The application may give one object to many answers, and none may carry what another one set.
    """

    def get(self) -> Headers:
        return self._headers

    def assign(self, headers: Headers) -> None:
        self._headers = headers.copy()

    return property(get, assign)


class FileResponse:
    def __init__(
        self,
        file_path: str,
        status_code: int | None = None,
        headers: Headers | None = None,
    ):
        self.file_path = file_path
        self.description = ""
        self.status_code = status_code or 200
        self.headers = headers or Headers({"Content-Disposition": "attachment"})

    headers = _own_headers()


def html(html: str) -> Response:
    """
    This function will help in serving a simple html string

    :param html str: html to serve as a response
    """
    return Response(
        description=html,
        status_code=200,
        headers=Headers({"Content-Type": "text/html"}),
    )


def serve_html(file_path: str) -> FileResponse:
    """
    This function will help in serving a single html file

    :param file_path str: file path to serve as a response
    """

    return FileResponse(file_path, headers=Headers({"Content-Type": "text/html"}))


def serve_file(file_path: str, file_name: str | None = None) -> FileResponse:
    """
    This function will help in serving a file

    :param file_path str: file path to serve as a response
    :param file_name [str | None]: file name to serve as a response, defaults to None
    """
    file_name = file_name or os.path.basename(file_path)

    mime_type = mimetypes.guess_type(file_name)[0]

    headers = Headers({"Content-Type": mime_type})
    headers.append("Content-Disposition", f"attachment; filename={file_name}")

    return FileResponse(
        file_path,
        headers=headers,
    )


class _StreamEnd:
    """Marks the end of an async generator as a step result instead of a raised exception."""


_STREAM_END = _StreamEnd()


class AsyncGeneratorWrapper:
    """Feed a response from an async generator.

    The server calls ``stream_into``: one task on the owning loop runs the generator and pushes every
    chunk into the server's sink, so an open stream that waits for its next event costs no thread.
    Iterating the wrapper steps the generator from the calling thread instead, one blocking step per
    chunk; ``TestClient`` reads a response that way.

    The generator is driven on the event loop that was running when the
    ``StreamingResponse`` was constructed — i.e. the handler's loop. That keeps
    any async resources created in the handler (DB sessions, HTTP clients) on
    the loop they are bound to, so ``await``-ing them inside the generator works
    instead of raising "attached to a different loop" (#1219). When constructed
    outside an async context (a sync handler), a dedicated background loop is
    used instead.

    Errors raised by the generator are propagated (not swallowed), so a failing
    stream surfaces the real traceback in the server logs rather than silently
    truncating.

    When the response stream is abandoned (client disconnect), the Rust
    streaming layer calls ``abandon``. That cancels the in-flight ``__anext__``
    step and schedules ``aclose`` on the owning loop, so the wrapped generator
    is unwound deterministically instead of outliving the response and holding
    upstream resources (database sessions, HTTP connections, admission slots).
    """

    _streaming = False
    _task: Optional["asyncio.Task[None]"] = None
    _task_started = False

    def __init__(self, async_gen: AsyncGenerator[Union[str, bytes], None]):
        self._async_gen = async_gen
        self._iterator: Optional[AsyncGenerator] = None
        self._exhausted = False
        self._abandoned = False
        self._in_flight: Optional["concurrent.futures.Future"] = None
        self._in_flight_settled: Optional["concurrent.futures.Future"] = None
        self._in_flight_started = False
        self._state_lock = threading.Lock()
        self._owns_loop = False
        self._thread: Optional[threading.Thread] = None
        self._finalizer: Optional[weakref.finalize] = None
        try:
            # Constructed inside an async handler -> reuse its running loop.
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            # Constructed in a sync handler -> drive on a dedicated background
            # loop. The thread target and finalizer must NOT capture ``self``, or
            # the running thread would keep the wrapper alive forever and the
            # finalizer could never fire.
            self._loop = asyncio.new_event_loop()
            self._owns_loop = True
            self._thread = threading.Thread(target=self._run_loop, args=(self._loop,), daemon=True)
            self._thread.start()
            # Guarantee the background loop is stopped even if iteration ends
            # early (client disconnect, unsupported chunk type) and _finish() is
            # never reached — otherwise the daemon loop thread would leak.
            self._finalizer = weakref.finalize(self, self._stop_loop, self._loop)

    @staticmethod
    def _run_loop(loop):
        asyncio.set_event_loop(loop)
        try:
            loop.run_forever()
        finally:
            loop.close()

    @staticmethod
    def _stop_loop(loop):
        if not loop.is_closed():
            loop.call_soon_threadsafe(loop.stop)

    def __aiter__(self) -> AsyncGenerator[Union[str, bytes], None]:
        """The generator itself, for code on its loop that wraps the stream before the server gets it."""
        return self._async_gen

    def stream_into(self, sink: StreamSink) -> None:
        """Start the task that runs the generator into ``sink``, and return at once. Safe from any thread."""
        self._streaming = True
        # An empty context, as every step of the generator had before: the context of the handler may
        # hold what ended with it, a database transaction for example.
        self._loop.call_soon_threadsafe(self._start_task, sink, context=Context())

    def _start_task(self, sink: StreamSink | None) -> None:
        self._task = self._loop.create_task(self._run_into(sink))
        _running_streams.add(self._task)
        self._task.add_done_callback(_running_streams.discard)

    async def _run_into(self, sink: StreamSink | None) -> None:
        """Push every chunk; a full sink makes the generator wait, a closed one ends it."""
        self._task_started = True
        completed = False

        try:
            if self._abandoned or sink is None:
                await self._cancel_at_first_wait()
            else:
                async for chunk in self._async_gen:
                    accepted = sink.send(chunk)

                    if accepted is not True and (accepted is False or not await accepted):
                        break
                else:
                    completed = True
        except asyncio.CancelledError:
            if not self._abandoned:
                raise
        except Exception:
            logger.exception("The generator of a streaming response failed")
        finally:
            # Only the cleanup is left. `_stop_task` finds no task any more, so a client that leaves now
            # does not cancel it halfway.
            self._task = None

            if sink is not None:
                sink.close()

            if not completed:
                await self._close_generator()

            self._finish()

    async def _cancel_at_first_wait(self) -> None:
        """Start a generator whose client has left already, as if it had left a moment later.

        Closing a generator that never started runs none of its cleanup, and an application relies on the cleanup
        to give back what the stream or its handler took.
        A generator that ends before it waits or yields has its first wait in the cleanup itself, which is cancelled.
        """
        task = asyncio.current_task()
        assert task is not None
        task.cancel()

        try:
            with suppress(StopAsyncIteration):
                await anext(self._async_gen)

            # It had nothing to wait for. The cancellation ends here, before the cleanup.
            await asyncio.sleep(0)
        except asyncio.CancelledError:
            pass

    async def _close_generator(self) -> None:
        """Let the generator run its cleanup on its own loop."""
        aclose = getattr(self._async_gen, "aclose", None)

        if aclose is None:
            return

        try:
            await aclose()
        except Exception:
            logger.exception("Failed to close an abandoned response stream")

    def _stop_task(self) -> None:
        # A task that has not started sees the flag itself; cancelled now, it would never run, and the
        # generator would never be closed.
        if self._task is not None and self._task_started and not self._task.done():
            self._task.cancel()

    def __iter__(self) -> "AsyncGeneratorWrapper":
        return self

    def __next__(self) -> Union[str, bytes]:
        if self._exhausted:
            raise StopIteration

        if self._iterator is None:
            self._iterator = self._async_gen.__aiter__()

        # Schedule one step on the owning loop and block until it yields a value.
        # run_coroutine_threadsafe is safe to call from the worker thread Robyn
        # drives the stream on, and works whether or not we own the loop.
        with self._state_lock:
            if self._abandoned:
                raise StopIteration

            settled = concurrent.futures.Future()
            future = asyncio.run_coroutine_threadsafe(
                self._next_step(settled),
                self._loop,
            )
            self._in_flight = future
            self._in_flight_settled = settled
        try:
            result = future.result()
            if result is _STREAM_END:
                self._finish()
                raise StopIteration
            if result is None and self._abandoned:
                raise StopIteration
            return result
        except StopAsyncIteration:
            self._finish()
            raise StopIteration
        except BaseException:
            # Surface real errors instead of silently ending the stream.
            self._finish()
            if self._abandoned and future.cancelled():
                # The response stream was abandoned and the Rust layer cancelled
                # this step; end the stream quietly instead of logging it.
                raise StopIteration
            raise
        finally:
            with self._state_lock:
                if self._in_flight is future:
                    self._in_flight = None
                    self._in_flight_settled = None
                    self._in_flight_started = False

    async def _next_step(
        self,
        settled: "concurrent.futures.Future",
    ) -> Optional[Union[str, bytes, _StreamEnd]]:
        """Run one async-generator step and signal after its finally unwinds.

        The end of the generator is returned as ``_STREAM_END``, not raised: a step that
        finishes after the response was abandoned has no reader, and a raised
        ``StopAsyncIteration`` would surface as "Task exception was never retrieved".
        """
        with self._state_lock:
            if self._abandoned:
                if not settled.done():
                    settled.set_result(None)
                return None

            self._in_flight_started = True

        try:
            return await self._iterator.__anext__()
        except StopAsyncIteration:
            return _STREAM_END
        finally:
            if not settled.done():
                settled.set_result(None)

    def abandon(self):
        """Abandon the stream when the client disconnects.

        Called from the Rust streaming layer when the response stream is
        dropped. Cancels the in-flight ``__anext__`` step (if any) and schedules
        ``aclose`` on the owning loop. The ``_abandon`` task waits for an
        independent settlement signal from the owning loop's ``__anext__``
        finally before closing the generator. Idempotent and safe to call from
        any thread.
        """
        with self._state_lock:
            if self._abandoned:
                return

            self._abandoned = True
            in_flight = self._in_flight
            settled = self._in_flight_settled
            started = self._in_flight_started
            exhausted = self._exhausted
            if settled is not None and not started and not settled.done():
                settled.set_result(None)

        if in_flight is not None and not in_flight.done():
            in_flight.cancel()

        if exhausted:
            return

        if self._streaming or self._iterator is None:
            try:
                if self._streaming:
                    self._loop.call_soon_threadsafe(self._stop_task)
                else:
                    self._loop.call_soon_threadsafe(self._start_task, None, context=Context())
            except RuntimeError:
                logger.error("Cannot close an abandoned stream because its event loop is closed")

            return

        abandon_coro = self._abandon(settled)
        try:
            close_future = asyncio.run_coroutine_threadsafe(abandon_coro, self._loop)
        except RuntimeError:
            abandon_coro.close()
            logging.getLogger(__name__).error(
                "Cannot close an abandoned stream because its event loop is closed"
            )
            return

        close_future.add_done_callback(self._report_abandon_failure)

    async def _abandon(
        self,
        settled: Optional["concurrent.futures.Future"],
    ):
        """Close only after the loop-side async-generator step has settled."""
        if settled is not None:
            await asyncio.wrap_future(settled)

        await self._async_gen.aclose()

    @staticmethod
    def _report_abandon_failure(future: "concurrent.futures.Future") -> None:
        """Log a generator-close failure instead of dropping its future error."""
        try:
            error = future.exception()
        except concurrent.futures.CancelledError:
            return

        if error is not None:
            logging.getLogger(__name__).error(
                "Failed to close an abandoned response stream",
                exc_info=(type(error), error, error.__traceback__),
            )

    def _finish(self):
        self._exhausted = True
        if self._finalizer is not None:
            # Stops the background loop now; idempotent and also runs on GC if
            # the stream is dropped before exhaustion.
            self._finalizer()


class StreamingResponse:
    def __init__(
        self,
        content: Generator[str | bytes, None, None] | AsyncGenerator[str | bytes, None],
        status_code: int | None = None,
        headers: Headers | None = None,
        media_type: str = "text/event-stream",
    ):
        # Convert async generator to sync generator if needed
        # The Rust implementation detects async generators but falls back to Python wrapper
        if hasattr(content, "__anext__"):
            # This is an async generator - wrap it with optimized wrapper
            self.content = AsyncGeneratorWrapper(content)
        else:
            # This is a sync generator - use as is
            self.content = content

        self.status_code = status_code or 200
        self.headers = headers or Headers({})
        self.media_type = media_type

        # Set default SSE headers
        if media_type == "text/event-stream":
            self.headers.set("Content-Type", "text/event-stream")
            # Cache-Control and Connection headers are set by Rust layer with optimized headers

    headers = _own_headers()


def SSEResponse(
    content: Generator[str | bytes, None, None] | AsyncGenerator[str | bytes, None],
    status_code: int | None = None,
    headers: Headers | None = None,
) -> StreamingResponse:
    """
    Create a Server-Sent Events (SSE) streaming response.

    :param content: Generator or AsyncGenerator yielding SSE-formatted strings
    :param status_code: HTTP status code (default: 200)
    :param headers: Additional headers
    :return: StreamingResponse configured for SSE
    """
    return StreamingResponse(content=content, status_code=status_code, headers=headers, media_type="text/event-stream")


def SSEMessage(data: str, event: str | None = None, id: str | None = None, retry: int | None = None) -> str:
    """
    Optimized SSE message formatting with minimal allocations.

    :param data: The message data
    :param event: Optional event type
    :param id: Optional event ID
    :param retry: Optional retry time in milliseconds
    :return: SSE-formatted string
    """
    # Pre-calculate size to avoid multiple string concatenations
    parts = []

    # Add optional fields first
    if event:
        parts.append(f"event: {event}\n")
    if id:
        parts.append(f"id: {id}\n")
    if retry:
        parts.append(f"retry: {retry}\n")

    # Handle data with optimized multi-line processing
    if data:
        data_str = str(data)
        # Fast path for single-line data (most common case)
        if "\n" not in data_str and "\r" not in data_str:
            parts.append(f"data: {data_str}\n")
        else:
            # Multi-line data handling
            normalized_data = data_str.replace("\r\n", "\n").replace("\r", "\n")
            for line in normalized_data.split("\n"):
                parts.append(f"data: {line}\n")
    else:
        parts.append("data: \n")

    # Add the required double newline terminator
    parts.append("\n")

    # Single join operation for optimal performance
    return "".join(parts)
