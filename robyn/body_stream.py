"""The route policy and the error of a request body read as a stream.

A route registered with a ``BodyStreamPolicy`` receives ``request.body_stream`` (``BodyStream``)
instead of a buffered body. Every failure of that body reaches the handler as a
``BodyStreamError``; the application turns it into its own answer.
"""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BodyStreamPolicy:
    """Opt a route into a streamed body.

    Attributes:
        max_bytes (int): The cap on the raw request body, framing included. A declared length over
            it fails the first read; a chunked body fails when it passes it.
        max_concurrent (int): The streams this route reads at once in one process. The first read
            of a stream over the ceiling fails with ``UPLOAD_BUSY``.
        length_required (bool): Refuse a raw body without ``Content-Length`` before it is read. Without
            this the size of such a body is known only at its end; one that is cut short fails either way.
    """

    max_bytes: int
    max_concurrent: int
    length_required: bool = True

    def __post_init__(self) -> None:
        """Refuse a policy without a real byte cap or ceiling."""
        for name in ("max_bytes", "max_concurrent"):
            value = getattr(self, name)

            if not isinstance(value, int) or isinstance(value, bool) or value < 1:
                raise ValueError(f"BodyStreamPolicy.{name} must be a positive integer")


class BodyStreamError(OSError):
    """A streamed body failed: the HTTP status and the stable code tell the application what to answer.

    Codes: ``PAYLOAD_TOO_LARGE`` (413), ``LENGTH_REQUIRED`` (411, a raw body without
    ``Content-Length``), ``UPLOAD_BUSY`` (503, the route's ceiling), ``INVALID_REQUEST_BODY``
    (400: a broken or short body, a malformed multipart body, or a call that does not fit it).
    """

    def __init__(self, status_code: int, code: str, message: str) -> None:
        """Keep the status and the code beside the message."""
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
