use actix_http::{
    body::{BodySize, BoxBody, MessageBody},
    StatusCode,
};
use actix_web::{
    web::Bytes, HttpMessage, HttpRequest, HttpResponse, HttpResponseBuilder, Responder,
};
use futures::Stream;
use pyo3::{
    exceptions::{PyIOError, PyStopIteration, PyTypeError},
    prelude::*,
    sync::PyOnceLock,
    types::{PyBytes, PyDict, PyEllipsis},
    Bound, IntoPyObject,
};
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio;

use crate::io_helpers::{apply_hashmap_headers, read_file};
use crate::types::{check_body_type, check_description_type, get_description_from_pyobject};

use super::cookie::{Cookie, Cookies};
use super::headers::Headers;
use super::peer::{PeerSocket, WhileConnected};
use super::request::{BodyShare, SharedPayload};
use super::stream_sink::{chunk_bytes, StreamSink};

/// RFC 9112 section 9.6: after a refusal the server keeps reading and dropping the rest of the
/// body before it closes, so the client can read the answer instead of losing it to a TCP reset.
/// The bounds are nginx's `lingering_time` and `lingering_timeout` defaults.
const REFUSED_BODY_LINGER_TOTAL: Duration = Duration::from_secs(30);
const REFUSED_BODY_LINGER_IDLE: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct Response {
    pub status_code: u16,
    pub response_type: String,
    pub headers: Headers,
    pub description: Vec<u8>,
    pub file_path: Option<String>,
    pub cookies: Cookies,
}

#[derive(Debug)]
pub struct StreamingResponse {
    pub status_code: u16,
    pub headers: Headers,
    content: PythonStream,
}

/// An answer given before the request body was read to its end. It carries `Connection: close`
/// and the rest of the body, which its response body drops after the answer is written.
pub struct RefusedResponse {
    pub response: Response,
    pub rest: SharedPayload,
}

impl std::fmt::Debug for RefusedResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefusedResponse")
            .field("response", &self.response)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum ResponseType {
    Standard(Response),
    Streaming(StreamingResponse),
    Refused(RefusedResponse),
}

impl ResponseType {
    pub fn headers_mut(&mut self) -> &mut Headers {
        match self {
            ResponseType::Standard(response) => &mut response.headers,
            ResponseType::Streaming(streaming_response) => &mut streaming_response.headers,
            ResponseType::Refused(refused) => &mut refused.response.headers,
        }
    }
}

/// The body of a `RefusedResponse`: the answer first, then the staged close. actix writes and
/// flushes the answer, keeps feeding the request body while this body is pending, and closes the
/// connection when it ends: at the end of the request body, on a broken one, after
/// `REFUSED_BODY_LINGER_IDLE` without data, or after `REFUSED_BODY_LINGER_TOTAL` in all.
struct RefusedBody {
    answer: Option<Bytes>,
    size: u64,
    rest: SharedPayload,
    total: Pin<Box<tokio::time::Sleep>>,
    idle: Pin<Box<tokio::time::Sleep>>,
}

impl MessageBody for RefusedBody {
    type Error = Infallible;

    fn size(&self) -> BodySize {
        BodySize::Sized(self.size)
    }

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, Self::Error>>> {
        let this = self.get_mut();

        if let Some(answer) = this.answer.take() {
            return Poll::Ready(Some(Ok(answer)));
        }

        loop {
            if this.total.as_mut().poll(cx).is_ready() || this.idle.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }

            match Pin::new(&mut this.rest).poll_next(cx) {
                Poll::Ready(Some(Ok(_))) => {
                    this.idle
                        .as_mut()
                        .reset(tokio::time::Instant::now() + REFUSED_BODY_LINGER_IDLE);
                }
                Poll::Ready(_) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Responder for RefusedResponse {
    type Body = BoxBody;

    fn respond_to(self, req: &HttpRequest) -> HttpResponse<Self::Body> {
        let RefusedResponse { mut response, rest } = self;
        let answer = Bytes::from(std::mem::take(&mut response.description));
        let body = RefusedBody {
            size: answer.len() as u64,
            answer: Some(answer),
            rest,
            total: Box::pin(tokio::time::sleep(REFUSED_BODY_LINGER_TOTAL)),
            idle: Box::pin(tokio::time::sleep(REFUSED_BODY_LINGER_IDLE)),
        };

        response.respond_to(req).set_body(BoxBody::new(body))
    }
}

impl Responder for ResponseType {
    type Body = BoxBody;

    fn respond_to(self, req: &HttpRequest) -> HttpResponse<Self::Body> {
        match self {
            ResponseType::Standard(response) => response.respond_to(req),
            ResponseType::Streaming(streaming_response) => streaming_response.respond_to(req),
            ResponseType::Refused(refused) => refused.respond_to(req),
        }
    }
}

impl Responder for Response {
    type Body = BoxBody;

    fn respond_to(self, _req: &HttpRequest) -> HttpResponse<Self::Body> {
        let mut response_builder = HttpResponseBuilder::new(
            StatusCode::from_u16(self.status_code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        );
        apply_hashmap_headers(&mut response_builder, &self.headers);

        // actix owns the Connection header and drops a copied one; a response that asks to close
        // must say so through the builder, or the connection stays open.
        if self
            .headers
            .get("connection".to_string())
            .is_some_and(|value| value.eq_ignore_ascii_case("close"))
        {
            response_builder.force_close();
        }

        // Apply cookies as Set-Cookie headers
        for (name, cookie) in &self.cookies.cookies {
            match cookie.to_header_value(name) {
                Ok(header_value) => {
                    response_builder.append_header(("Set-Cookie", header_value));
                }
                Err(e) => {
                    log::debug!("Skipping invalid cookie '{}': {}", name, e);
                }
            }
        }

        response_builder.body(self.description)
    }
}

impl StreamingResponse {
    pub fn new(status_code: u16, headers: Headers, generator: Py<PyAny>) -> Self {
        Self {
            status_code,
            headers,
            content: PythonStream {
                generator,
                started: false,
                body_share: None,
            },
        }
    }
}

impl Responder for StreamingResponse {
    type Body = BoxBody;

    fn respond_to(mut self, req: &HttpRequest) -> HttpResponse<Self::Body> {
        let mut response_builder = HttpResponseBuilder::new(
            StatusCode::from_u16(self.status_code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        );

        apply_hashmap_headers(&mut response_builder, &self.headers);

        // A stream that answers a request whose body stays unread must close after it, like a
        // standard response (`Response::respond_to`); actix drops a copied Connection header.
        if self
            .headers
            .get("connection".to_string())
            .is_some_and(|value| value.eq_ignore_ascii_case("close"))
        {
            response_builder.force_close();
        } else {
            response_builder.append_header(("Connection", "keep-alive"));
        }

        // Optimized headers for SSE streaming
        response_builder
            .append_header(("X-Accel-Buffering", "no")) // Disable nginx buffering
            .append_header(("Cache-Control", "no-cache, no-store, must-revalidate"))
            .append_header(("Pragma", "no-cache"))
            .append_header(("Expires", "0"));

        // The generator may keep the request to its last event, so the body stays charged until then.
        self.content.body_share = req.extensions_mut().remove::<BodyShare>();

        // Create the optimized stream from the Python generator
        let stream = WhileConnected::new(
            create_python_stream(self.content),
            req.conn_data::<PeerSocket>().copied(),
        );

        // Build streaming response with optimized settings
        response_builder.streaming(stream)
    }
}

/// The generator of a streamed response, from the moment the handler returned it to the end of the stream.
///
/// Dropping it means that nobody takes the stream, any more or at all, and an application relies on the cleanup in its
/// generator either way. An async generator does the rest itself (`AsyncGeneratorWrapper.abandon`). A sync one that is
/// stepped is closed when its last step lets it go; one that never started is started for its cleanup.
#[derive(Debug)]
struct PythonStream {
    generator: Py<PyAny>,
    /// Whether a sync generator was stepped.
    started: bool,
    /// Held only for its drop: the request body's share of the memory for buffered bodies.
    body_share: Option<BodyShare>,
}

impl Drop for PythonStream {
    fn drop(&mut self) {
        // `Py::clone` requires the GIL, so bind the stored pointer inside the
        // attach block instead of cloning it outside.
        Python::attach(|py| {
            let generator = self.generator.bind(py);
            match generator.hasattr("abandon") {
                Ok(true) => {
                    if let Err(error) = generator.call_method0("abandon") {
                        log::error!("Failed to abandon Python streaming response: {}", error);
                    }
                }
                Ok(false) => {
                    if !self.started && generator.hasattr("close").unwrap_or(false) {
                        start_and_close(generator.clone().unbind());
                    }
                }
                Err(error) => {
                    log::error!("Failed to inspect Python streaming response: {}", error);
                }
            }
        });
    }
}

/// Take one step of a sync generator and close it, on a thread of its own because it blocks. Closing one that never
/// started runs none of its cleanup.
fn start_and_close(generator: Py<PyAny>) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };

    runtime.spawn_blocking(move || {
        Python::attach(|py| {
            let generator = generator.bind(py);
            let closed = generator
                .call_method0("__next__")
                .and_then(|_| generator.call_method0("close"));

            match closed {
                Err(e) if !e.is_instance_of::<PyStopIteration>(py) => {
                    log::error!("Failed to close a stream that nobody waits for: {}", e);
                }
                _ => {}
            }
        })
    });
}

/// The body of a streaming response. An async generator pushes its chunks from a task on its own loop
/// (`StreamSink`), so any number of streams may wait for their next event at once. A sync generator
/// blocks while it works, so each of its steps runs on a thread of the blocking pool.
fn create_python_stream(
    content: PythonStream,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, actix_web::Error>>>> {
    let pushed = Python::attach(|py| -> PyResult<_> {
        let generator = content.generator.bind(py);

        if !generator.hasattr("stream_into")? {
            return Ok(None);
        }

        let (sink, chunks) = StreamSink::new();
        generator.call_method1("stream_into", (sink,))?;

        Ok(Some(chunks))
    });

    match pushed {
        Ok(Some(chunks)) => Box::pin(futures::stream::unfold(
            (chunks, content),
            |(mut chunks, content)| async move {
                let chunk = chunks.recv().await?;

                Some((Ok(chunk), (chunks, content)))
            },
        )),
        Ok(None) => Box::pin(futures::stream::unfold(content, step_sync_generator)),
        Err(error) => {
            log::error!("Failed to start a streaming response: {}", error);

            Box::pin(futures::stream::empty())
        }
    }
}

/// Run one `__next__` on the blocking pool; the stream ends when the generator does, or fails.
async fn step_sync_generator(
    mut content: PythonStream,
) -> Option<(Result<Bytes, actix_web::Error>, PythonStream)> {
    // The content stays with the stream, so a client that leaves mid-step drops it at once.
    let generator = Python::attach(|py| content.generator.clone_ref(py));
    content.started = true;
    let step = tokio::task::spawn_blocking(move || {
        Python::attach(|py| {
            let chunk = generator
                .bind(py)
                .call_method0("__next__")
                .and_then(|chunk| chunk_bytes(&chunk));

            match chunk {
                Ok(chunk) => Some(chunk),
                Err(e) => {
                    if !e.is_instance_of::<PyStopIteration>(py) {
                        log::error!("Generator error: {}", e);
                    }
                    None
                }
            }
        })
    });

    Some((Ok(step.await.ok()??), content))
}

/// Default sentinel for the `description`/`body` constructor args.
///
/// Python has no way to represent "argument omitted" as a value, so to support
/// the `body=`/`description=` aliasing we must tell "not passed" apart from an
/// explicitly-passed value. `Option<..> = None` can't do this: pyo3 extracts a
/// Python `None` into Rust `None`, which is indistinguishable from an omitted
/// argument. Using `...` (Ellipsis) as the sentinel keeps `None` a distinct,
/// observable value, so `Response(body=None)` is forwarded to `check_body_type`
/// and rejected with a `ValueError` ("Could not convert specified body to
/// bytes") -- the existing behavior -- rather than being mistaken for a missing
/// argument and raising a `TypeError` instead.
fn missing_response_body() -> Py<PyAny> {
    Python::attach(|py| py.Ellipsis())
}

impl Response {
    fn default_text_headers() -> Headers {
        let mut headers = Headers::new(None);
        headers.set("Content-Type".to_string(), "text/plain".to_string());
        headers
    }

    pub fn not_found(headers: Option<&Headers>) -> Self {
        const NOT_FOUND_BYTES: &[u8] = b"Not found";

        Self {
            status_code: 404,
            response_type: "text".to_string(),
            headers: headers.cloned().unwrap_or_else(Self::default_text_headers),
            description: NOT_FOUND_BYTES.to_vec(),
            file_path: None,
            cookies: Cookies::new(),
        }
    }

    pub fn internal_server_error(headers: Option<&Headers>) -> Self {
        const SERVER_ERROR_BYTES: &[u8] = b"Internal server error";

        Self {
            status_code: 500,
            response_type: "text".to_string(),
            headers: headers.cloned().unwrap_or_else(Self::default_text_headers),
            description: SERVER_ERROR_BYTES.to_vec(),
            file_path: None,
            cookies: Cookies::new(),
        }
    }

    pub fn method_not_allowed(headers: Option<&Headers>) -> Self {
        const METHOD_NOT_ALLOWED_BYTES: &[u8] = b"Method not allowed";

        Self {
            status_code: 405,
            response_type: "text".to_string(),
            headers: headers.cloned().unwrap_or_else(Self::default_text_headers),
            description: METHOD_NOT_ALLOWED_BYTES.to_vec(),
            file_path: None,
            cookies: Cookies::new(),
        }
    }
}

impl<'py> IntoPyObject<'py> for Response {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let headers = self.headers.into_pyobject(py)?.extract()?;
        let cookies: Py<Cookies> = Py::new(py, self.cookies)?;

        let response = PyResponse {
            status_code: self.status_code,
            response_type: self.response_type,
            headers,
            description: Description::Held {
                bytes: self.description,
                shown: PyOnceLock::new(),
            },
            file_path: self.file_path,
            cookies,
        };
        Ok(Py::new(py, response)?.into_bound(py).into_any())
    }
}

/// The body of a Python response: what Python gave, or what the server holds while the `after_request` hooks
/// run. Most hooks never look at the body, so it becomes a `str` or `bytes` only when one does: for a long
/// text that is not ASCII, decoding and encoding it again cost more than the rest of the answer.
enum Description {
    Given(Py<PyAny>),
    Held {
        bytes: Vec<u8>,
        shown: PyOnceLock<Py<PyAny>>,
    },
}

#[pyclass(name = "Response")]
pub struct PyResponse {
    #[pyo3(get)]
    pub status_code: u16,
    #[pyo3(get)]
    pub response_type: String,
    #[pyo3(get, set)]
    pub headers: Py<Headers>,
    description: Description,
    #[pyo3(get)]
    pub file_path: Option<String>,
    #[pyo3(get)]
    pub cookies: Py<Cookies>,
}

impl PyResponse {
    /// The response as the server sends it.
    pub fn to_response(&self, py: Python<'_>) -> PyResult<Response> {
        let description = match &self.description {
            Description::Given(given) => get_description_from_pyobject(given.bind(py))?,
            Description::Held { bytes, .. } => bytes.clone(),
        };

        Ok(Response {
            status_code: self.status_code,
            response_type: self.response_type.clone(),
            headers: self.headers.try_borrow(py)?.clone(),
            description,
            file_path: self.file_path.clone(),
            cookies: self.cookies.try_borrow(py)?.clone(),
        })
    }
}

#[pyclass(name = "StreamingResponse")]
#[derive(Debug, Clone)]
pub struct PyStreamingResponse {
    #[pyo3(get)]
    pub status_code: u16,
    #[pyo3(get, set)]
    pub headers: Py<Headers>,
    #[pyo3(get)]
    pub content: Py<PyAny>,
    #[pyo3(get)]
    pub media_type: String,
}

#[pymethods]
impl PyStreamingResponse {
    #[new]
    pub fn new(
        py: Python,
        content: Py<PyAny>,
        status_code: Option<u16>,
        headers: Option<Bound<'_, PyAny>>,
        media_type: Option<String>,
    ) -> PyResult<Self> {
        let status_code = status_code.unwrap_or(200);
        let media_type = media_type.unwrap_or_else(|| "text/event-stream".to_string());

        let headers_output: Py<Headers> = if let Some(headers) = headers {
            if let Ok(headers_dict) = headers.cast::<PyDict>() {
                let headers = Headers::new(Some(headers_dict));
                Py::new(py, headers)?
            } else if let Ok(headers) = headers.extract::<Py<Headers>>() {
                headers
            } else {
                return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
                    "headers must be a Headers instance or a dict",
                ));
            }
        } else {
            let mut headers = Headers::new(None);
            if media_type == "text/event-stream" {
                headers.set("Content-Type".to_string(), "text/event-stream".to_string());
                headers.set("Cache-Control".to_string(), "no-cache".to_string());
                headers.set("Connection".to_string(), "keep-alive".to_string());
            } else {
                // For non-SSE streaming responses, still set appropriate headers
                headers.set("Content-Type".to_string(), media_type.clone());
            }
            Py::new(py, headers)?
        };

        Ok(Self {
            status_code,
            headers: headers_output,
            content,
            media_type,
        })
    }
}

#[pymethods]
impl PyResponse {
    // To do: Add check for content-type in header and change response_type accordingly
    #[new]
    #[pyo3(signature = (status_code, headers=None, description=missing_response_body(), *, body=missing_response_body()))]
    pub fn new(
        py: Python,
        status_code: u16,
        headers: Option<Bound<'_, PyAny>>,
        description: Py<PyAny>,
        body: Py<PyAny>,
    ) -> PyResult<Self> {
        // `body` is the preferred, intuitively-named alias for the response body;
        // `description` is the legacy name. Exactly one must be supplied (see
        // `missing_response_body` for why we use an Ellipsis sentinel here).
        let description_is_missing = description.bind(py).is(&**PyEllipsis::get(py));
        let body_is_missing = body.bind(py).is(&**PyEllipsis::get(py));

        let description = match (description_is_missing, body_is_missing) {
            (false, true) => description,
            (true, false) => body,
            (false, false) => {
                return Err(PyTypeError::new_err(
                    "Response() got both 'description' and 'body'; pass only one",
                ));
            }
            (true, true) => {
                return Err(PyTypeError::new_err(
                    "Response() missing required argument: 'description' (or its alias 'body')",
                ));
            }
        };

        check_body_type(py, &description)?;

        let headers_output: Py<Headers> = if let Some(headers) = headers {
            if let Ok(headers_dict) = headers.cast::<PyDict>() {
                // Here you'd have logic to create a Headers instance from a PyDict
                // For simplicity, let's assume you have a method `from_dict` on Headers for this
                let headers = Headers::new(Some(headers_dict)); // Hypothetical method
                Py::new(py, headers)?
            } else if let Ok(headers) = headers.extract::<Py<Headers>>() {
                // If it's already a Py<Headers>, use it directly
                headers
            } else {
                return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
                    "headers must be a Headers instance or a dict",
                ));
            }
        } else {
            Py::new(py, Headers::new(None))?
        };

        let cookies: Py<Cookies> = Py::new(py, Cookies::new())?;

        Ok(Self {
            status_code,
            // we should be handling based on headers but works for now
            response_type: "text".to_string(),
            headers: headers_output,
            description: Description::Given(description),
            file_path: None,
            cookies,
        })
    }

    #[getter]
    pub fn get_description(&self, py: Python) -> PyResult<Py<PyAny>> {
        let (bytes, shown) = match &self.description {
            Description::Given(given) => return Ok(given.clone_ref(py)),
            Description::Held { bytes, shown } => (bytes, shown),
        };
        let shown = shown.get_or_try_init(py, || -> PyResult<_> {
            Ok(match std::str::from_utf8(bytes) {
                Ok(text) => text.into_pyobject(py)?.into_any().unbind(),
                Err(_) => PyBytes::new(py, bytes).into_any().unbind(),
            })
        })?;

        Ok(shown.clone_ref(py))
    }

    #[setter]
    pub fn set_description(&mut self, py: Python, description: Py<PyAny>) -> PyResult<()> {
        check_description_type(py, &description)?;
        self.description = Description::Given(description);
        Ok(())
    }

    #[setter]
    pub fn set_file_path(&mut self, py: Python, file_path: &str) -> PyResult<()> {
        self.response_type = "static_file".to_string();
        self.file_path = Some(file_path.to_string());

        match read_file(file_path) {
            Ok(content) => {
                self.description = Description::Given(PyBytes::new(py, &content).into());
                Ok(())
            }
            Err(e) => Err(PyIOError::new_err(format!("Failed to read file: {}", e))),
        }
    }

    #[pyo3(signature = (key, value, path=None, domain=None, max_age=None, expires=None, secure=false, http_only=false, same_site=None))]
    pub fn set_cookie(
        &mut self,
        py: Python,
        key: &str,
        value: &str,
        path: Option<String>,
        domain: Option<String>,
        max_age: Option<i64>,
        expires: Option<String>,
        secure: bool,
        http_only: bool,
        same_site: Option<String>,
    ) -> PyResult<()> {
        let cookie = Cookie::new(
            value.to_string(),
            path,
            domain,
            max_age,
            expires,
            secure,
            http_only,
            same_site,
        );

        self.cookies
            .try_borrow_mut(py)
            .expect("value already borrowed")
            .set(key.to_string(), cookie);
        Ok(())
    }
}

impl FromPyObject<'_, '_> for Response {
    type Error = PyErr;

    #[inline]
    fn extract(obj: pyo3::Borrowed<'_, '_, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(response) = obj.cast_exact::<PyResponse>() {
            return response.try_borrow()?.to_response(obj.py());
        }

        let type_name = obj.get_type().name()?;
        if type_name != "Response" {
            return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(format!(
                "Expected Response, got {}",
                type_name
            )));
        }

        let status_code: u16 = obj.getattr("status_code")?.extract()?;
        let response_type: String = obj.getattr("response_type")?.extract()?;
        let headers: Headers = obj.getattr("headers")?.extract()?;
        let description: Vec<u8> = get_description_from_pyobject(&obj.getattr("description")?)?;
        let file_path: Option<String> = obj.getattr("file_path")?.extract()?;
        let cookies: Cookies = obj.getattr("cookies")?.extract()?;

        Ok(Response {
            status_code,
            response_type,
            headers,
            description,
            file_path,
            cookies,
        })
    }
}

impl FromPyObject<'_, '_> for StreamingResponse {
    type Error = PyErr;

    #[inline]
    fn extract(obj: pyo3::Borrowed<'_, '_, PyAny>) -> Result<Self, Self::Error> {
        if !obj.hasattr("content").unwrap_or(false) || !obj.hasattr("media_type").unwrap_or(false) {
            return Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
                "Object is missing required StreamingResponse attributes",
            ));
        }

        let status_code: u16 = obj.getattr("status_code")?.extract()?;
        let mut headers: Headers = obj.getattr("headers")?.extract()?;

        let media_type: String = obj
            .getattr("media_type")
            .and_then(|a| a.extract())
            .unwrap_or_else(|_| "text/event-stream".to_string());

        if media_type == "text/event-stream" {
            headers.set("Content-Type".to_string(), "text/event-stream".to_string());
            if headers.get("Cache-Control".to_string()).is_none() {
                headers.set("Cache-Control".to_string(), "no-cache".to_string());
            }
            if headers.get("Connection".to_string()).is_none() {
                headers.set("Connection".to_string(), "keep-alive".to_string());
            }
        }

        let content: pyo3::Py<PyAny> = obj.getattr("content")?.unbind();

        Ok(StreamingResponse::new(status_code, headers, content))
    }
}
