use actix_multipart::Multipart;
use actix_web::{
    error::{
        ErrorBadRequest, ErrorInternalServerError, ErrorPayloadTooLarge, ErrorRequestTimeout,
        ErrorServiceUnavailable, PayloadError,
    },
    http::header,
    web::{self, Bytes},
    Error, HttpRequest,
};
use futures_util::StreamExt as _;
use log::warn;
use parking_lot::Mutex;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};
use pyo3::{exceptions::PyValueError, prelude::*, IntoPyObject};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::io::ErrorKind;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{ready, Context, Poll};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Sleep;

use crate::types::{check_body_type, get_body_from_pyobject, Url};

use super::body_stream::{body_stream, BodyPump, PyBodyStream};
use super::function_info::BodyStreamLimits;
use super::{headers::Headers, identity::Identity, multimap::QueryParams};

/// The request body behind a shared handle. The parser reads it through one clone; when the parser
/// refuses the body, `index()` keeps reading the rest through another, so the answer reaches the
/// client instead of a TCP reset (`RefusedResponse`). Both clones live in the request's own task.
#[derive(Clone)]
pub struct SharedPayload(Rc<RefCell<web::Payload>>);

impl SharedPayload {
    pub fn new(payload: web::Payload) -> Self {
        Self(Rc::new(RefCell::new(payload)))
    }
}

impl futures_util::Stream for SharedPayload {
    type Item = Result<Bytes, PayloadError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut *self.0.borrow_mut()).poll_next(cx)
    }
}

pub(crate) struct CountedPayload<S> {
    inner: S,
    total: usize,
    limit: usize,
}

impl<S> CountedPayload<S> {
    pub(crate) fn new(inner: S, limit: usize) -> Self {
        Self {
            inner,
            total: 0,
            limit,
        }
    }
}

impl<S> futures_util::Stream for CountedPayload<S>
where
    S: futures_util::Stream<Item = Result<Bytes, actix_web::error::PayloadError>> + Unpin,
{
    type Item = Result<Bytes, actix_web::error::PayloadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                let Some(total) = self.total.checked_add(chunk.len()) else {
                    return Poll::Ready(Some(Err(actix_web::error::PayloadError::Overflow)));
                };

                if total > self.limit {
                    return Poll::Ready(Some(Err(actix_web::error::PayloadError::Overflow)));
                }

                self.total = total;

                Poll::Ready(Some(Ok(chunk)))
            }
            other => other,
        }
    }
}

/// The start of every body that takes nothing from the shared memory. Ordinary requests (a login, a
/// chat message) fit in it, so they keep working while large bodies are refused with 503.
const FREE_BODY_BYTES: usize = 64 * 1024;
/// What a client must send, or the end of the body, within one client timeout. A plain silence
/// timeout would let a client hold its memory for hours with one byte at a time.
const PACE_BYTES: usize = 64 * 1024;
/// The most parts of a buffered multipart body. An empty part is about 50 bytes on the wire and several
/// allocations here, before any hook runs, so the byte cap alone let one request hold up all others.
const MAX_MULTIPART_PARTS: usize = 1_000;
/// How often the log may say that the shared memory is taken: a flood must not flood the log too.
const BUSY_WARNING_SECONDS: u64 = 60;

/// The bounds of a buffered body, one value for the whole process: the cap of one body, the memory
/// all bodies share, and how long a client may stall. Robyn buffers a body before any middleware
/// runs, so these are the only bounds a client without a session meets.
#[derive(Clone)]
pub struct BodyLimits {
    pub max_bytes: usize,
    memory: Arc<Semaphore>,
    client_timeout: Option<Duration>,
}

impl BodyLimits {
    pub fn new(max_bytes: usize, memory_bytes: usize, client_timeout: Option<Duration>) -> Self {
        Self {
            max_bytes,
            memory: Arc::new(Semaphore::new(memory_bytes.min(Semaphore::MAX_PERMITS))),
            client_timeout,
        }
    }
}

/// One request's share of the memory in `BodyLimits`; dropping the last clone returns it. `index()`
/// holds it until the request has its answer, because the body lives that long. A streamed answer is
/// only beginning then, and its generator may keep the request, so the stream takes the share over
/// from the request's extensions (`StreamingResponse::respond_to`) and holds it to its end.
#[derive(Clone, Debug, Default)]
pub struct BodyShare(Rc<RefCell<Option<OwnedSemaphorePermit>>>);

impl BodyShare {
    /// Take `bytes` more from the shared memory, or `false` when it is spent.
    fn grow(&self, memory: &Arc<Semaphore>, bytes: usize) -> bool {
        let Some(more) = u32::try_from(bytes)
            .ok()
            .and_then(|bytes| Arc::clone(memory).try_acquire_many_owned(bytes).ok())
        else {
            return false;
        };

        match &mut *self.0.borrow_mut() {
            Some(held) => held.merge(more),
            empty => *empty = Some(more),
        }

        true
    }
}

/// A body on its way into memory: capped (`CountedPayload`), charged to its `BodyShare` as the bytes
/// arrive, and refused when the client falls behind the pace. The declared length is never charged
/// in advance, or a client could take the memory by announcing a body it does not send.
struct BufferedPayload<S> {
    inner: CountedPayload<S>,
    limits: BodyLimits,
    share: BodyShare,
    received: usize,
    since_deadline: usize,
    deadline: Option<Pin<Box<Sleep>>>,
}

impl<S> BufferedPayload<S> {
    fn new(inner: S, limits: &BodyLimits, share: &BodyShare) -> Self {
        Self {
            inner: CountedPayload::new(inner, limits.max_bytes),
            limits: limits.clone(),
            share: share.clone(),
            received: 0,
            since_deadline: 0,
            deadline: None,
        }
    }
}

impl<S> futures_util::Stream for BufferedPayload<S>
where
    S: futures_util::Stream<Item = Result<Bytes, PayloadError>> + Unpin,
{
    type Item = Result<Bytes, PayloadError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                let charged = self.received.max(FREE_BODY_BYTES);

                self.received += chunk.len();

                let charge = self.received.saturating_sub(charged);

                if charge > 0 && !self.share.grow(&self.limits.memory, charge) {
                    warn_memory_taken();

                    return Poll::Ready(Some(Err(PayloadError::Io(
                        ErrorKind::ResourceBusy.into(),
                    ))));
                }

                self.since_deadline += chunk.len();

                if self.since_deadline >= PACE_BYTES {
                    self.since_deadline = 0;
                    self.deadline = None;
                }

                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Pending => {
                let Some(timeout) = self.limits.client_timeout else {
                    return Poll::Pending;
                };

                let deadline = self
                    .deadline
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));

                ready!(deadline.as_mut().poll(cx));

                Poll::Ready(Some(Err(PayloadError::Io(ErrorKind::TimedOut.into()))))
            }
            other => other,
        }
    }
}

/// Tell the operator that bodies are being refused, at most once per `BUSY_WARNING_SECONDS`.
fn warn_memory_taken() {
    static STARTED: OnceLock<Instant> = OnceLock::new();
    static NEXT_WARNING: AtomicU64 = AtomicU64::new(0);

    let now = STARTED.get_or_init(Instant::now).elapsed().as_secs();
    let next = NEXT_WARNING.load(Ordering::Relaxed);

    if now >= next
        && NEXT_WARNING
            .compare_exchange(
                next,
                now + BUSY_WARNING_SECONDS,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    {
        warn!("Refusing large request bodies with 503: the memory for buffered bodies is taken");
    }
}

/// The path a route is matched against: the request path without one trailing slash.
pub fn route_path(req: &HttpRequest) -> &str {
    let path = req.path();

    if path.ends_with('/') && path.len() > 1 {
        &path[..path.len() - 1]
    } else {
        path
    }
}

/// Return the declared length, and refuse a body over `limit` before one byte of it is read.
/// A body without `Content-Length` (chunked transfer) is bounded by `CountedPayload` instead.
fn validate_declared_length(req: &HttpRequest, limit: usize) -> Result<Option<usize>, Error> {
    let Some(value) = req.headers().get(header::CONTENT_LENGTH) else {
        return Ok(None);
    };

    let length = value
        .to_str()
        .map_err(|_| ErrorBadRequest("Invalid Content-Length header"))?
        .parse::<usize>()
        .map_err(|_| ErrorBadRequest("Invalid Content-Length header"))?;

    if length > limit {
        return Err(ErrorPayloadTooLarge(
            "Request body exceeds the configured limit",
        ));
    }

    Ok(Some(length))
}

/// A body over its cap is a 413, one that stalls a 408, one the shared memory has no room for a 503;
/// any other broken stream is the client's 400, never a panic.
fn map_payload_error(error: PayloadError) -> Error {
    match error {
        PayloadError::Overflow => ErrorPayloadTooLarge("Request body exceeds the configured limit"),
        PayloadError::Io(error) if error.kind() == ErrorKind::TimedOut => {
            ErrorRequestTimeout("Request body arrives too slowly")
        }
        PayloadError::Io(error) if error.kind() == ErrorKind::ResourceBusy => {
            ErrorServiceUnavailable("No memory left for request bodies")
        }
        _ => ErrorBadRequest("Invalid request body"),
    }
}

/// The multipart parser wraps the payload error; unwrap it so both body shapes answer alike.
fn map_multipart_error(error: actix_multipart::MultipartError) -> Error {
    match error {
        actix_multipart::MultipartError::Payload(payload_error) => map_payload_error(payload_error),
        _ => ErrorBadRequest("Invalid multipart body"),
    }
}

/// One part of a multipart body. Python sees it as a dict, so a request that a `before_request` hook
/// returns is read back by key.
#[derive(Default, Debug, Clone, FromPyObject)]
#[pyo3(from_item_all)]
pub struct MultipartPart {
    pub name: String,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    #[pyo3(from_py_with = get_body_from_pyobject)]
    pub content: Vec<u8>,
}

#[derive(Default, Debug, Clone, FromPyObject)]
pub struct Request {
    pub query_params: QueryParams,
    pub headers: Headers,
    pub method: String,
    pub path_params: HashMap<String, String>,
    // https://pyo3.rs/v0.19.2/function.html?highlight=from_py_#per-argument-options
    #[pyo3(from_py_with = get_body_from_pyobject)]
    pub body: Vec<u8>,
    pub url: Url,
    pub ip_addr: Option<String>,
    pub identity: Option<Identity>,
    pub form_data: Option<HashMap<String, String>>,
    /// Set only when the request was read back from Python; a parsed one has its files in the parts.
    pub files: Option<HashMap<String, Vec<u8>>>,
    pub multipart_parts: Option<Vec<MultipartPart>>,
    // A Python session object (robyn.session.Session) shared by reference across
    // the before_request / handler / after_request phases, so in-handler mutations
    // are visible when the cookie is written back. Set by configure_sessions().
    pub session: Option<Py<PyAny>>,
    /// The body of a route with a `BodyStreamPolicy`; `body` stays empty for such a route.
    pub body_stream: Option<Py<PyBodyStream>>,
}

impl Request {
    /// Build the one Python object that every hook and the handler of the request share. Each buffer
    /// is freed as soon as Python holds its copy, so a large body is in memory twice for a moment only.
    pub fn into_python(self, py: Python<'_>) -> PyResult<Py<PyRequest>> {
        let body = Body::Raw(PyBytes::new(py, &self.body).unbind());
        drop(self.body);

        let headers: Py<Headers> = self.headers.into_pyobject(py)?.extract()?;
        let path_params = self.path_params.into_pyobject(py)?.extract()?;

        let form_data: Py<PyDict> = match self.form_data {
            Some(data) if !data.is_empty() => {
                let dict = PyDict::new(py);
                // Use with_capacity equivalent by setting items directly
                for (key, value) in data {
                    dict.set_item(key, value)?;
                }
                dict.into()
            }
            _ => PyDict::new(py).into(),
        };

        let files = PyDict::new(py);
        for (key, value) in self.files.unwrap_or_default() {
            files.set_item(key, PyBytes::new(py, &value))?;
        }

        let multipart_parts = PyList::empty(py);
        for part in self.multipart_parts.unwrap_or_default() {
            let content = PyBytes::new(py, &part.content);
            drop(part.content);

            // `files` and `multipart_parts` show the same bytes object: a file is held once.
            if let Some(filename) = &part.filename {
                files.set_item(filename, &content)?;
            }

            let item = PyDict::new(py);
            item.set_item("name", part.name)?;
            item.set_item("filename", part.filename)?;
            item.set_item("content_type", part.content_type)?;
            item.set_item("content", content)?;

            multipart_parts.append(item)?;
        }

        let request = PyRequest {
            query_params: Py::new(py, self.query_params)?,
            path_params,
            headers,
            body: Mutex::new(body),
            method: self.method,
            url: self.url,
            ip_addr: self.ip_addr,
            identity: self.identity,
            form_data,
            files: files.into(),
            multipart_parts: multipart_parts.into(),
            session: self.session,
            body_stream: self.body_stream,
        };

        Py::new(py, request)
    }
}

async fn handle_multipart(
    mut payload: Multipart,
    form_data: &mut HashMap<String, String>,
    body: &mut Vec<u8>,
    multipart_parts: &mut Vec<MultipartPart>,
) -> Result<(), Error> {
    // Iterate over multipart stream

    while let Some(item) = payload.next().await {
        let mut field = item.map_err(map_multipart_error)?;

        if multipart_parts.len() == MAX_MULTIPART_PARTS {
            return Err(ErrorPayloadTooLarge("Multipart body has too many parts"));
        }

        let mut data = Vec::new();
        while let Some(chunk) = field.next().await {
            let data_chunk = chunk.map_err(map_multipart_error)?;
            data.extend_from_slice(&data_chunk);
        }

        let content_disposition = field.content_disposition();
        let field_name = content_disposition
            .and_then(|value| value.get_name())
            .unwrap_or_default();
        let file_name = content_disposition
            .and_then(|value| value.get_filename())
            .map(|s| s.to_string());
        let content_type = field.content_type().map(|value| value.to_string());

        body.extend_from_slice(&data);

        if file_name.is_none() {
            if let Ok(text) = std::str::from_utf8(&data) {
                form_data.insert(field_name.to_string(), text.to_string());
            }
        }

        multipart_parts.push(MultipartPart {
            name: field_name.to_string(),
            filename: file_name,
            content_type,
            content: data,
        });
    }

    Ok(())
}

impl Request {
    /// The request as its first line and its headers tell it, with an empty body.
    pub fn without_body(req: &HttpRequest, global_headers: &Headers) -> Self {
        let mut query_params: QueryParams = QueryParams::new();

        if !req.query_string().is_empty() {
            let split = req.query_string().split('&');
            for s in split {
                let path_params = s.split_once('=').unwrap_or((s, ""));
                let key = path_params.0.to_string();
                let value = path_params.1.to_string();

                query_params.set(key, value);
            }
        }

        let mut headers = Headers::from_actix_headers(req.headers());
        headers.extend(global_headers);

        let url = Url::new(
            req.connection_info().scheme(),
            req.connection_info().host(),
            route_path(req),
        );

        Self {
            query_params,
            headers,
            method: req.method().as_str().to_owned(),
            url,
            ip_addr: req.peer_addr().map(|val| val.ip().to_string()),
            ..Self::default()
        }
    }

    /// Build the Python-facing request. Every buffered body is read through a `BufferedPayload`, so
    /// it stays within `body_limits`, and the memory it takes is charged to `share`. A route with
    /// stream limits reads no body here: the request carries a `BodyStream`, and the returned pump
    /// feeds it.
    pub async fn from_actix_request(
        req: &HttpRequest,
        payload: SharedPayload,
        global_headers: &Headers,
        body_limits: &BodyLimits,
        share: &BodyShare,
        stream_limits: Option<&BodyStreamLimits>,
    ) -> Result<(Self, Option<BodyPump>), Error> {
        let request = Self::without_body(req, global_headers);
        let headers = &request.headers;
        let mut form_data: HashMap<String, String> = HashMap::new();
        let mut multipart_parts = Vec::new();

        // A streamed body checks its declared length itself, when the handler first reads it.
        let declared_length = match stream_limits {
            Some(_) => None,
            None => validate_declared_length(req, body_limits.max_bytes)?,
        };

        let mut stream = None;
        let mut pump = None;

        let body: Vec<u8> = if let Some(limits) = stream_limits {
            let (body_stream, body_pump) = body_stream(req, payload, limits);

            stream = Some(
                Python::attach(|py| Py::new(py, body_stream))
                    .map_err(|error| ErrorInternalServerError(error.to_string()))?,
            );
            pump = Some(body_pump);

            Vec::new()
        } else if headers.contains(String::from("content-type"))
            && headers
                .get(String::from("content-type"))
                .is_some_and(|val| val.contains("multipart/form-data"))
        {
            let mut body_local: Vec<u8> = Vec::new();

            let buffered = BufferedPayload::new(payload, body_limits, share);
            let multipart = Multipart::new(req.headers(), buffered);

            handle_multipart(
                multipart,
                &mut form_data,
                &mut body_local,
                &mut multipart_parts,
            )
            .await?;

            body_local
        } else if declared_length.unwrap_or(0) == 0
            && !req.headers().contains_key(header::TRANSFER_ENCODING)
        {
            // No body (RFC 9112, section 6.3). actix makes one of all that follows a WebSocket handshake or a
            // CONNECT, so reading it here would hold the answer back until the client timeout.
            Vec::new()
        } else {
            let mut body_local = Vec::new();
            let mut buffered = BufferedPayload::new(payload, body_limits, share);

            while let Some(chunk) = buffered.next().await {
                body_local.extend_from_slice(&chunk.map_err(map_payload_error)?);
            }

            body_local
        };

        Ok((
            Self {
                body,
                form_data: Some(form_data),
                multipart_parts: Some(multipart_parts),
                body_stream: stream,
                ..request
            },
            pump,
        ))
    }
}

/// The body of a Python request: its bytes, until `Request.body` is read. The text made of them takes their place, so a
/// large body is not held twice, and gives them back when they are asked for after that.
enum Body {
    Raw(Py<PyBytes>),
    /// `Request.body`, or what a hook put there.
    Shown(Py<PyAny>),
}

impl Body {
    /// `str` for valid UTF-8, else the bytes.
    fn show(&mut self, py: Python<'_>) -> Py<PyAny> {
        let raw = match self {
            Self::Shown(shown) => return shown.clone_ref(py),
            Self::Raw(raw) => raw,
        };
        let shown = match std::str::from_utf8(raw.as_bytes(py)) {
            Ok(text) => PyString::new(py, text).into_any().unbind(),
            Err(_) => raw.clone_ref(py).into_any(),
        };

        *self = Self::Shown(shown.clone_ref(py));
        shown
    }

    fn raw(&self, py: Python<'_>) -> PyResult<Py<PyBytes>> {
        let shown = match self {
            Self::Raw(raw) => return Ok(raw.clone_ref(py)),
            Self::Shown(shown) => shown,
        };

        match shown.cast_bound::<PyString>(py) {
            Ok(text) => Ok(PyBytes::new(py, text.to_str()?.as_bytes()).unbind()),
            Err(_) => Ok(shown.extract(py)?),
        }
    }
}

#[pyclass(name = "Request")]
pub struct PyRequest {
    // The hooks and the handler share these two objects: a getter of a Rust value would copy all parameters on every
    // read. What the application sets is copied, because it may give one object to many requests.
    #[pyo3(get)]
    pub query_params: Py<QueryParams>,
    #[pyo3(get)]
    pub headers: Py<Headers>,
    #[pyo3(get, set)]
    pub path_params: Py<PyDict>,
    #[pyo3(get, set)]
    pub identity: Option<Identity>,
    /// Never locked across a call into Python code, so its holder cannot wait for the GIL.
    body: Mutex<Body>,
    #[pyo3(get)]
    pub method: String,
    #[pyo3(get)]
    pub url: Url,
    #[pyo3(get)]
    pub ip_addr: Option<String>,
    #[pyo3(get, set)]
    pub form_data: Py<PyDict>,
    #[pyo3(get, set)]
    pub files: Py<PyDict>,
    #[pyo3(get, set)]
    pub multipart_parts: Py<PyList>,
    #[pyo3(get, set)]
    pub session: Option<Py<PyAny>>,
    #[pyo3(get)]
    pub body_stream: Option<Py<PyBodyStream>>,
}

#[pymethods]
impl PyRequest {
    #[new]
    #[pyo3(signature = (query_params, headers, path_params, body, method, url, form_data, files, identity, ip_addr, session=None, multipart_parts=None, body_stream=None))]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        py: Python<'_>,
        query_params: QueryParams,
        headers: Headers,
        path_params: Py<PyDict>,
        body: Py<PyAny>,
        method: String,
        url: Url,
        form_data: Py<PyDict>,
        files: Py<PyDict>,
        identity: Option<Identity>,
        ip_addr: Option<String>,
        session: Option<Py<PyAny>>,
        multipart_parts: Option<Py<PyList>>,
        body_stream: Option<Py<PyBodyStream>>,
    ) -> PyResult<Self> {
        Ok(Self {
            query_params: Py::new(py, query_params)?,
            headers: Py::new(py, headers)?,
            path_params,
            identity,
            body: Mutex::new(Body::Shown(body)),
            method,
            url,
            form_data,
            files,
            multipart_parts: multipart_parts.unwrap_or_else(|| PyList::empty(py).into()),
            ip_addr,
            session,
            body_stream,
        })
    }

    #[setter]
    pub fn set_query_params(&mut self, py: Python, query_params: QueryParams) -> PyResult<()> {
        self.query_params = Py::new(py, query_params)?;
        Ok(())
    }

    #[setter]
    pub fn set_headers(&mut self, py: Python, headers: Headers) -> PyResult<()> {
        self.headers = Py::new(py, headers)?;
        Ok(())
    }

    #[getter]
    pub fn get_body(&self, py: Python) -> Py<PyAny> {
        self.body.lock().show(py)
    }

    #[setter]
    pub fn set_body(&mut self, py: Python, body: Py<PyAny>) -> PyResult<()> {
        check_body_type(py, &body)?;
        *self.body.get_mut() = Body::Shown(body);
        Ok(())
    }

    /// The bytes of the body, without decoding them.
    #[getter]
    pub fn get_body_bytes(&self, py: Python) -> PyResult<Py<PyBytes>> {
        self.body.lock().raw(py)
    }

    pub fn json(&self, py: Python) -> PyResult<Py<PyAny>> {
        let parsed: Value = match &*self.body.lock() {
            Body::Raw(raw) => serde_json::from_slice(raw.as_bytes(py)),
            Body::Shown(shown) => {
                if let Ok(text) = shown.cast_bound::<PyString>(py) {
                    serde_json::from_str(text.to_str()?)
                } else if let Ok(bytes) = shown.cast_bound::<PyBytes>(py) {
                    serde_json::from_slice(bytes.as_bytes())
                } else {
                    return Err(PyValueError::new_err("Invalid JSON body"));
                }
            }
        }
        .map_err(|e| PyValueError::new_err(format!("Invalid JSON: {}", e)))?;

        json_value_to_py(py, &parsed)
    }
}

/// Maximum allowed recursion depth for JSON parsing to prevent stack overflow attacks.
const MAX_JSON_DEPTH: usize = 128;

/// Converts a serde_json::Value to a Python object with proper type preservation.
/// This is a convenience wrapper that starts recursion with MAX_JSON_DEPTH.
fn json_value_to_py(py: Python, value: &Value) -> PyResult<Py<PyAny>> {
    json_value_to_py_with_depth(py, value, MAX_JSON_DEPTH)
}

/// Converts a serde_json::Value to a Python object with recursion depth limiting.
fn json_value_to_py_with_depth(py: Python, value: &Value, depth: usize) -> PyResult<Py<PyAny>> {
    if depth == 0 {
        return Err(PyValueError::new_err(
            "JSON nesting depth exceeds maximum allowed limit",
        ));
    }

    match value {
        Value::Null => Ok(py.None()),
        Value::Bool(b) => Ok(b.into_pyobject(py)?.to_owned().into_any().unbind()),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any().unbind())
            } else if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.into_any().unbind())
            } else {
                Err(PyValueError::new_err("Invalid number in JSON"))
            }
        }
        Value::String(s) => Ok(s.as_str().into_pyobject(py)?.into_any().unbind()),
        Value::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(json_value_to_py_with_depth(py, item, depth - 1)?)?;
            }
            Ok(list.into_pyobject(py)?.into_any().unbind())
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_value_to_py_with_depth(py, v, depth - 1)?)?;
            }
            Ok(dict.into_pyobject(py)?.into_any().unbind())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test]
    async fn counted_payload_accepts_chunked_body_within_limit() {
        let chunks = vec![
            Ok(Bytes::from_static(b"first")),
            Ok(Bytes::from_static(b"second")),
        ];
        let mut payload = CountedPayload::new(stream::iter(chunks), 11);

        assert_eq!(
            payload.next().await.unwrap().unwrap(),
            Bytes::from_static(b"first")
        );
        assert_eq!(
            payload.next().await.unwrap().unwrap(),
            Bytes::from_static(b"second")
        );
        assert!(payload.next().await.is_none());
    }

    #[tokio::test]
    async fn counted_payload_rejects_chunked_body_overrun() {
        let chunks = vec![
            Ok(Bytes::from_static(b"first")),
            Ok(Bytes::from_static(b"second")),
        ];
        let mut payload = CountedPayload::new(stream::iter(chunks), 10);

        assert!(payload.next().await.unwrap().is_ok());
        assert!(matches!(
            payload.next().await,
            Some(Err(actix_web::error::PayloadError::Overflow))
        ));
    }

    #[test]
    fn declared_length_over_the_cap_is_refused_before_reading() {
        let request = actix_web::test::TestRequest::default()
            .insert_header((header::CONTENT_LENGTH, "11"))
            .to_http_request();

        let refused = validate_declared_length(&request, 10).unwrap_err();

        assert_eq!(
            refused.as_response_error().status_code(),
            actix_web::http::StatusCode::PAYLOAD_TOO_LARGE
        );
        assert!(validate_declared_length(&request, 11).is_ok());
    }

    #[test]
    fn broken_body_streams_answer_client_statuses() {
        assert_eq!(
            map_payload_error(PayloadError::Overflow)
                .as_response_error()
                .status_code(),
            actix_web::http::StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            map_payload_error(PayloadError::Incomplete(None))
                .as_response_error()
                .status_code(),
            actix_web::http::StatusCode::BAD_REQUEST
        );
    }
}
