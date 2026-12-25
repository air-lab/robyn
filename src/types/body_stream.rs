//! A request body read as a stream by a route that opts in with a `BodyStreamPolicy`.
//!
//! The handler reads the body through `BodyStream` while the pump forwards it from the socket.
//! The pump runs in the request's own task, next to the handler (`index()` polls both), because
//! actix expects a request body to be consumed from that task; a pump spawned elsewhere stalls.
//! Nothing is read from the socket before the handler's first read, so a handler that refuses a
//! request first never pulls its body. Every body failure reaches the handler as a
//! `BodyStreamError` with an HTTP status and a code; the application shapes the answer.

use actix_multipart::{Multipart, MultipartError};
use actix_web::{error::PayloadError, http::header, web::Bytes, HttpRequest};
use futures_util::{future::LocalBoxFuture, Stream, StreamExt as _};
use parking_lot::Mutex;
use pyo3::{prelude::*, types::PyBytes};
use std::cell::Cell;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};

use super::function_info::BodyStreamLimits;
use super::request::{CountedPayload, SharedPayload};

pyo3::import_exception!(robyn.body_stream, BodyStreamError);

/// Events the pump may hold ahead of the handler: the backpressure window of one stream. When it
/// is full the pump stops polling the payload, actix stops reading the socket, and the client waits.
/// With data cut into `PIECE_BYTES` pieces the window holds at most about 1 MiB.
const QUEUE_EVENTS: usize = 16;
/// The largest data event. actix hands over socket reads of any size (hundreds of KiB on a fast
/// link), so a window counted in events must also bound each event to bound its bytes.
const PIECE_BYTES: usize = 64 * 1024;
/// Socket reads arrive in small pieces; one `read()` joins the data already queued, up to this
/// size, so the cost of crossing into Python is paid per batch instead of per socket read.
const READ_JOIN_BYTES: usize = 256 * 1024;

/// One body failure, raised to Python as `BodyStreamError(status_code, code, message)`.
#[derive(Debug, Clone, Copy)]
struct Failure {
    status_code: u16,
    code: &'static str,
    message: &'static str,
}

impl Failure {
    fn to_py_err(self) -> PyErr {
        BodyStreamError::new_err((self.status_code, self.code, self.message))
    }
}

const TOO_LARGE: Failure = Failure {
    status_code: 413,
    code: "PAYLOAD_TOO_LARGE",
    message: "Request body exceeds the configured limit",
};
const LENGTH_REQUIRED: Failure = Failure {
    status_code: 411,
    code: "LENGTH_REQUIRED",
    message: "Content-Length is required",
};
const BUSY: Failure = Failure {
    status_code: 503,
    code: "UPLOAD_BUSY",
    message: "Too many uploads in progress",
};
const INVALID_LENGTH: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Invalid Content-Length header",
};
const BROKEN: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Request body stream failed",
};
const INCOMPLETE: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Request body ended before its declared length",
};
const STOPPED: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Request body stopped before its end",
};
const MALFORMED: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Multipart body is incomplete or malformed",
};
const NOT_MULTIPART: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Request body is not multipart",
};
const NO_CURRENT_PART: Failure = Failure {
    status_code: 400,
    code: "INVALID_REQUEST_BODY",
    message: "Multipart body has no current part to read",
};

fn payload_failure(error: &PayloadError) -> Failure {
    match error {
        PayloadError::Overflow => TOO_LARGE,
        _ => BROKEN,
    }
}

fn multipart_failure(error: &MultipartError) -> Failure {
    match error {
        MultipartError::Payload(error) => payload_failure(error),
        _ => MALFORMED,
    }
}

/// Counts the bytes the multipart pump pulls from the socket, so the body can be checked against
/// its declared length after the parser and the epilogue are done with it.
struct Tally<S> {
    inner: S,
    seen: Rc<Cell<usize>>,
}

impl<S> Stream for Tally<S>
where
    S: Stream<Item = Result<Bytes, PayloadError>> + Unpin,
{
    type Item = Result<Bytes, PayloadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = Pin::new(&mut self.inner).poll_next(cx);

        if let Poll::Ready(Some(Ok(chunk))) = &next {
            self.seen.set(self.seen.get() + chunk.len());
        }

        next
    }
}

struct PartHead {
    name: String,
    filename: Option<String>,
    content_type: Option<String>,
}

enum BodyEvent {
    Part(PartHead),
    Data(Bytes),
    Failure(Failure),
    /// The body was read to its end and checked. A channel that closes without it was cut off.
    End,
}

/// The headers of one multipart part. Its data follows through `BodyStream.read()`.
#[pyclass(name = "BodyPart", frozen, get_all)]
pub struct PyBodyPart {
    name: String,
    filename: Option<String>,
    content_type: Option<String>,
}

/// The handler's side of the event channel. A failure is sticky: every later call raises it.
struct EventReader {
    receiver: mpsc::Receiver<BodyEvent>,
    pending: Option<BodyEvent>,
    failure: Option<Failure>,
    in_part: bool,
}

impl EventReader {
    async fn next_event(&mut self) -> Option<BodyEvent> {
        match self.pending.take() {
            Some(event) => Some(event),
            None => self.receiver.recv().await,
        }
    }

    /// The next data of the raw body or of the current part, joined up to `READ_JOIN_BYTES`;
    /// `None` at the end of the body or of the part. A channel that closes without `End` means
    /// the pump was dropped while the handler kept reading, so it fails instead of ending.
    async fn read(&mut self, multipart: bool) -> Result<Option<Vec<Bytes>>, Failure> {
        if let Some(failure) = self.failure {
            return Err(failure);
        }

        if multipart && !self.in_part {
            return Err(NO_CURRENT_PART);
        }

        let first = match self.next_event().await {
            Some(BodyEvent::Data(bytes)) => bytes,
            Some(BodyEvent::Part(head)) => {
                self.pending = Some(BodyEvent::Part(head));
                self.in_part = false;

                return Ok(None);
            }
            Some(BodyEvent::Failure(failure)) => {
                self.failure = Some(failure);

                return Err(failure);
            }
            Some(BodyEvent::End) => {
                self.pending = Some(BodyEvent::End);
                self.in_part = false;

                return Ok(None);
            }
            None => {
                self.failure = Some(STOPPED);

                return Err(STOPPED);
            }
        };

        let mut size = first.len();
        let mut chunks = vec![first];

        while size < READ_JOIN_BYTES {
            match self.receiver.try_recv() {
                Ok(BodyEvent::Data(bytes)) => {
                    size += bytes.len();
                    chunks.push(bytes);
                }
                Ok(event) => {
                    self.pending = Some(event);

                    break;
                }
                Err(_) => break,
            }
        }

        Ok(Some(chunks))
    }

    /// Skip what is left of the current part and return the next part's headers; `None` at the
    /// end of the body.
    async fn next_part(&mut self, multipart: bool) -> Result<Option<PartHead>, Failure> {
        if let Some(failure) = self.failure {
            return Err(failure);
        }

        if !multipart {
            return Err(NOT_MULTIPART);
        }

        loop {
            match self.next_event().await {
                Some(BodyEvent::Data(_)) => continue,
                Some(BodyEvent::Part(head)) => {
                    self.in_part = true;

                    return Ok(Some(head));
                }
                Some(BodyEvent::Failure(failure)) => {
                    self.failure = Some(failure);

                    return Err(failure);
                }
                Some(BodyEvent::End) => {
                    self.pending = Some(BodyEvent::End);
                    self.in_part = false;

                    return Ok(None);
                }
                None => {
                    self.failure = Some(STOPPED);

                    return Err(STOPPED);
                }
            }
        }
    }
}

/// A request body read chunk by chunk from Python: `read()` for a raw body or the current part,
/// `next_part()` for a multipart body. The first call takes the route's concurrency slot and
/// starts the pump; a refusal before that call never reads the body.
#[pyclass(name = "BodyStream", frozen)]
pub struct PyBodyStream {
    declared_length: Option<usize>,
    multipart: bool,
    admission: Option<Failure>,
    permits: Arc<Semaphore>,
    start: Mutex<Option<oneshot::Sender<OwnedSemaphorePermit>>>,
    reader: Arc<tokio::sync::Mutex<EventReader>>,
}

impl PyBodyStream {
    /// Raise an admission failure, or take the route's slot and start the pump once. Over the
    /// ceiling the call raises `UPLOAD_BUSY` and the stream stays unstarted.
    fn begin(&self) -> PyResult<()> {
        if let Some(failure) = self.admission {
            return Err(failure.to_py_err());
        }

        let mut start = self.start.lock();

        if let Some(sender) = start.take() {
            match self.permits.clone().try_acquire_owned() {
                Ok(permit) => {
                    let _ = sender.send(permit);
                }
                Err(_) => {
                    *start = Some(sender);

                    return Err(BUSY.to_py_err());
                }
            }
        }

        Ok(())
    }
}

#[pymethods]
impl PyBodyStream {
    /// The `Content-Length` the client declared; `None` for a chunked body.
    #[getter]
    fn declared_length(&self) -> Option<usize> {
        self.declared_length
    }

    /// Await the next data: `bytes`, or `None` at the end of the raw body or of the current part.
    fn read<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.begin()?;

        let reader = self.reader.clone();
        let multipart = self.multipart;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let next = reader.lock().await.read(multipart).await;

            Python::attach(|py| match next {
                Ok(Some(chunks)) => {
                    let size = chunks.iter().map(Bytes::len).sum();

                    // One copy, straight from the socket chunks into the Python object.
                    let bytes = PyBytes::new_with(py, size, |buffer| {
                        let mut offset = 0;

                        for chunk in &chunks {
                            buffer[offset..offset + chunk.len()].copy_from_slice(chunk);
                            offset += chunk.len();
                        }

                        Ok(())
                    })?;

                    Ok(Some(bytes.into_any().unbind()))
                }
                Ok(None) => Ok(None),
                Err(failure) => Err(failure.to_py_err()),
            })
        })
    }

    /// Await the next multipart part's headers, skipping the rest of the current part; `None`
    /// at the end of the body.
    fn next_part<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.begin()?;

        let reader = self.reader.clone();
        let multipart = self.multipart;

        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let next = reader.lock().await.next_part(multipart).await;

            Python::attach(|py| match next {
                Ok(Some(head)) => Ok(Some(Py::new(
                    py,
                    PyBodyPart {
                        name: head.name,
                        filename: head.filename,
                        content_type: head.content_type,
                    },
                )?)),
                Ok(None) => Ok(None),
                Err(failure) => Err(failure.to_py_err()),
            })
        })
    }
}

/// What a finished pump reports: `complete` only when the whole body was read to its end. It
/// keeps the route's slot until `index()` drops it with the request.
pub struct PumpOutcome {
    pub complete: bool,
    _permit: Option<OwnedSemaphorePermit>,
}

pub type BodyPump = LocalBoxFuture<'static, PumpOutcome>;

/// Build the stream of one request and its pump. A failure known from the headers alone (a
/// declared length over the cap, a raw body without `Content-Length`) is raised by the first call
/// instead of an answer here, so the application shapes every answer.
pub fn body_stream(
    req: &HttpRequest,
    payload: SharedPayload,
    limits: &BodyStreamLimits,
) -> (PyBodyStream, BodyPump) {
    let multipart = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim_start()
                .to_ascii_lowercase()
                .starts_with("multipart/form-data")
        });
    let declared = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .map(|value| value.to_str().ok().and_then(|text| text.parse::<usize>().ok()));

    let admission = match declared {
        Some(None) => Some(INVALID_LENGTH),
        Some(Some(length)) if length > limits.max_bytes => Some(TOO_LARGE),
        None if !multipart && limits.length_required => Some(LENGTH_REQUIRED),
        _ => None,
    };
    let declared_length = declared.flatten();

    let (start_tx, start_rx) = oneshot::channel::<OwnedSemaphorePermit>();
    let (tx, rx) = mpsc::channel::<BodyEvent>(QUEUE_EVENTS);
    let max_bytes = limits.max_bytes;
    let seen = Rc::new(Cell::new(0));
    let parts = multipart.then(|| {
        let tally = Tally {
            inner: payload.clone(),
            seen: seen.clone(),
        };

        Multipart::new(req.headers(), CountedPayload::new(tally, max_bytes))
    });

    let pump = async move {
        let Ok(permit) = start_rx.await else {
            return PumpOutcome {
                complete: false,
                _permit: None,
            };
        };

        let complete = match parts {
            Some(parts) => {
                let epilogue = Tally {
                    inner: payload,
                    seen: seen.clone(),
                };

                pump_multipart(parts, epilogue, max_bytes, &tx).await
                    && pump_reached_declared_length(seen.get(), declared_length, &tx).await
            }
            None => pump_raw(payload, max_bytes, declared_length.unwrap_or(0), &tx).await,
        };

        let complete = complete && tx.send(BodyEvent::End).await.is_ok();

        PumpOutcome {
            complete,
            _permit: Some(permit),
        }
    };

    let stream = PyBodyStream {
        declared_length,
        multipart,
        admission,
        permits: limits.permits.clone(),
        start: Mutex::new(Some(start_tx)),
        reader: Arc::new(tokio::sync::Mutex::new(EventReader {
            receiver: rx,
            pending: None,
            failure: None,
            in_part: false,
        })),
    };

    (stream, Box::pin(pump))
}

/// Send `bytes` as data events of at most `PIECE_BYTES` each, without copying; `false` once the
/// handler's side is gone.
async fn send_pieces(tx: &mpsc::Sender<BodyEvent>, mut bytes: Bytes) -> bool {
    while !bytes.is_empty() {
        let piece = bytes.split_to(bytes.len().min(PIECE_BYTES));

        if tx.send(BodyEvent::Data(piece)).await.is_err() {
            return false;
        }
    }

    true
}

/// Forward a raw body. actix fails the payload when the client leaves before the end; the bytes are
/// counted against the declared length all the same, because only a body that reached it is complete:
/// a shorter one is a broken upload, not a smaller file.
async fn pump_raw(
    payload: SharedPayload,
    max_bytes: usize,
    declared: usize,
    tx: &mpsc::Sender<BodyEvent>,
) -> bool {
    let mut counted = CountedPayload::new(payload, max_bytes);
    let mut received = 0usize;

    while let Some(chunk) = counted.next().await {
        match chunk {
            Ok(bytes) if bytes.is_empty() => {}
            Ok(bytes) => {
                received += bytes.len();

                if !send_pieces(tx, bytes).await {
                    return false;
                }
            }
            Err(error) => {
                let _ = tx.send(BodyEvent::Failure(payload_failure(&error))).await;

                return false;
            }
        }
    }

    if received < declared {
        let _ = tx.send(BodyEvent::Failure(INCOMPLETE)).await;

        return false;
    }

    true
}

/// Forward a multipart body part by part. A part ends only at its boundary, and a body that ends
/// inside a part, its headers, or a boundary fails, so a cut upload fails here even without
/// `Content-Length`.
async fn pump_multipart(
    mut parts: Multipart,
    epilogue: Tally<SharedPayload>,
    max_bytes: usize,
    tx: &mpsc::Sender<BodyEvent>,
) -> bool {
    while let Some(item) = parts.next().await {
        let mut field = match item {
            Ok(field) => field,
            Err(error) => {
                let _ = tx.send(BodyEvent::Failure(multipart_failure(&error))).await;

                return false;
            }
        };

        let disposition = field.content_disposition();
        let head = PartHead {
            name: disposition
                .and_then(|value| value.get_name())
                .unwrap_or_default()
                .to_string(),
            filename: disposition
                .and_then(|value| value.get_filename())
                .map(str::to_string),
            content_type: field.content_type().map(|value| value.to_string()),
        };

        if tx.send(BodyEvent::Part(head)).await.is_err() {
            return false;
        }

        while let Some(chunk) = field.next().await {
            match chunk {
                Ok(bytes) if bytes.is_empty() => {}
                Ok(bytes) => {
                    if !send_pieces(tx, bytes).await {
                        return false;
                    }
                }
                Err(error) => {
                    let _ = tx.send(BodyEvent::Failure(multipart_failure(&error))).await;

                    return false;
                }
            }
        }
    }

    drop(parts);

    // RFC 2046 allows an epilogue after the closing boundary and actix-multipart leaves it
    // unread; drain it, so a kept-alive connection starts its next request at a request line.
    let mut epilogue = CountedPayload::new(epilogue, max_bytes);

    while let Some(chunk) = epilogue.next().await {
        if let Err(error) = chunk {
            let _ = tx.send(BodyEvent::Failure(payload_failure(&error))).await;

            return false;
        }
    }

    true
}

/// A multipart body that declared its length is complete only when all of it arrived: the
/// closing boundary already proves the parts whole, the declared length also covers a body that
/// ended before its first byte.
async fn pump_reached_declared_length(
    seen: usize,
    declared: Option<usize>,
    tx: &mpsc::Sender<BodyEvent>,
) -> bool {
    if declared.is_some_and(|length| seen < length) {
        let _ = tx.send(BodyEvent::Failure(INCOMPLETE)).await;

        return false;
    }

    true
}
