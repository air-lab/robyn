import asyncio
import concurrent.futures
import logging
import mimetypes
import os
import threading
import weakref
from typing import AsyncGenerator, Generator, Optional, Union

from robyn.robyn import Headers, Response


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
    """Drive an async generator through Robyn's synchronous streaming protocol.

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
