#[deny(clippy::if_same_then_else)]
pub mod web_socket_executors;

use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::Result;
use pyo3::exceptions::PyTypeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString, PyTuple};
use pyo3_async_runtimes::TaskLocals;

use crate::asyncio::run_in_context_helper;
use crate::types::cookie::Cookies;
use crate::types::headers::Headers;
use crate::types::response::PyResponse;
use crate::types::{
    function_info::FunctionInfo,
    request::{PyRequest, Request},
    response::{Response, ResponseType, StreamingResponse},
};

/// Cached `orjson.dumps` callable. Resolved once at first use, reused across
/// every request that returns a bare `dict`/`list` from its handler.
static ORJSON_DUMPS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn orjson_dumps<'py>(py: Python<'py>) -> PyResult<&'py Bound<'py, PyAny>> {
    Ok(ORJSON_DUMPS
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py.import("orjson")?.getattr("dumps")?.unbind())
        })?
        .bind(py))
}

#[inline]
fn json_headers() -> Headers {
    let h = Headers::default();
    h.headers
        .entry("content-type".to_string())
        .or_default()
        .push("application/json".to_string());
    h
}

#[inline]
fn text_plain_headers() -> Headers {
    let h = Headers::default();
    h.headers
        .entry("content-type".to_string())
        .or_default()
        .push("text/plain".to_string());
    h
}

#[inline]
fn octet_stream_headers() -> Headers {
    let h = Headers::default();
    h.headers
        .entry("content-type".to_string())
        .or_default()
        .push("application/octet-stream".to_string());
    h
}

#[inline]
fn response_from_bytes(body: Vec<u8>, headers: Headers) -> Response {
    Response {
        status_code: 200,
        response_type: "text".to_string(),
        headers,
        description: body,
        file_path: None,
        cookies: Cookies::default(),
    }
}

/// Try every fast path before falling back to the generic `FromPyObject for
/// Response` conversion. Order matters:
///   1. `#[pyclass] Response`  — read fields from the Rust struct directly.
///   2. `dict`/`list`          — hand to orjson, skip Python-side wrapping.
///   3. `str`/`bytes`          — wrap in a preset Response.
///   4. `StreamingResponse`    — existing extract path.
///   5. Fallback               — `FromPyObject` chain (handles subclasses).
#[inline]
fn extract_response_type_fast(output: &Bound<'_, PyAny>) -> PyResult<ResponseType> {
    let py = output.py();

    // 1. PyResponse pyclass downcast — zero getattr calls.
    //    `downcast_exact` (not `downcast`) so that user `Response` subclasses
    //    with overridden properties fall through to the getattr-based slow
    //    path below, preserving their custom read semantics.
    if let Ok(py_resp) = output.downcast_exact::<PyResponse>() {
        let borrowed = py_resp.borrow();
        let description =
            crate::types::get_description_from_pyobject(borrowed.description.bind(py))?;
        let headers = borrowed.headers.borrow(py).clone();
        let cookies = borrowed.cookies.borrow(py).clone();
        return Ok(ResponseType::Standard(Response {
            status_code: borrowed.status_code,
            response_type: borrowed.response_type.clone(),
            headers,
            description,
            file_path: borrowed.file_path.clone(),
            cookies,
        }));
    }

    // 2. Bare dict/list — serialize via orjson directly in Rust.
    //    Uses subclass-aware `downcast` to match the Python router's
    //    `isinstance(res, (dict, list, ...))` check; orjson serializes
    //    dict/list subclasses as their base type by default.
    if output.downcast::<PyDict>().is_ok() || output.downcast::<PyList>().is_ok() {
        let dumps = orjson_dumps(py)?;
        let encoded = dumps.call1((output,))?;
        let bytes = encoded.downcast::<PyBytes>()?.as_bytes().to_vec();
        return Ok(ResponseType::Standard(response_from_bytes(
            bytes,
            json_headers(),
        )));
    }

    // 3. Bare str/bytes — `downcast` (subclass-aware) to match the Python
    //    router's `isinstance` gate.
    if let Ok(s) = output.downcast::<PyString>() {
        let bytes = s.to_string().into_bytes();
        return Ok(ResponseType::Standard(response_from_bytes(
            bytes,
            text_plain_headers(),
        )));
    }
    if let Ok(b) = output.downcast::<PyBytes>() {
        let bytes = b.as_bytes().to_vec();
        return Ok(ResponseType::Standard(response_from_bytes(
            bytes,
            octet_stream_headers(),
        )));
    }

    // 4. StreamingResponse (duck-typed via `content`/`media_type` attrs).
    if let Ok(streaming) = output.extract::<StreamingResponse>() {
        return Ok(ResponseType::Streaming(streaming));
    }

    // 5. Slow-path fallback: anything that implements the Response protocol
    //    (e.g. user subclasses) still works through the getattr chain.
    match output.extract::<Response>() {
        Ok(response) => Ok(ResponseType::Standard(response)),
        Err(_) => Err(PyErr::new::<pyo3::exceptions::PyTypeError, _>(
            "Function must return a Response, StreamingResponse, dict, list, str, or bytes",
        )),
    }
}

/// Whether the function asks for injected dependencies, which Robyn passes as keywords.
fn takes_dependencies(kwargs: &Bound<'_, PyDict>) -> bool {
    ["global_dependencies", "router_dependencies"]
        .iter()
        .any(|name| kwargs.get_item(name).is_ok_and(|value| value.is_some()))
}

/// Call a hook or a handler with as many of `args` as it takes, inside `context` when there is one.
/// A function that takes fewer gets the last ones: an `after_request` hook with one parameter
/// receives the response, not the request.
fn call_function<'py>(
    py: Python<'py>,
    function: &FunctionInfo,
    context: Option<&Py<PyAny>>,
    args: &[Bound<'py, PyAny>],
) -> PyResult<Bound<'py, PyAny>> {
    let handler = function.handler.bind(py);
    let kwargs = function.kwargs.bind(py);
    let takes = usize::from(function.number_of_params);

    let (args, kwargs) = if takes == 0 {
        (&args[..0], None)
    } else if takes > args.len() {
        (args, Some(kwargs))
    } else if takes_dependencies(kwargs) {
        // The only parameter of such a function is the dependency itself.
        (if takes == 1 { &args[..0] } else { args }, Some(kwargs))
    } else {
        (&args[args.len() - takes..], None)
    };

    match context {
        Some(context) => {
            let args = std::iter::once(handler).chain(args);

            context
                .bind(py)
                .getattr(intern!(py, "run"))?
                .call(PyTuple::new(py, args.collect::<Vec<_>>())?, kwargs)
        }
        None => handler.call(PyTuple::new(py, args)?, kwargs),
    }
}

/// Start an async hook or handler as a task bound to `context`; the future resolves to its result.
fn start_function(
    py: Python<'_>,
    function: &FunctionInfo,
    context: Option<&Py<PyAny>>,
    args: &[Bound<'_, PyAny>],
) -> PyResult<impl Future<Output = PyResult<Py<PyAny>>> + Send> {
    let coroutine = call_function(py, function, None, args)?;
    let awaitable = match context {
        Some(context) => wrap_coro_in_context(py, context.bind(py), coroutine)?,
        None => coroutine,
    };

    pyo3_async_runtimes::tokio::into_future(awaitable)
}

/// Wrap a user coroutine so that it runs as an `asyncio.Task` bound to `ctx`.
///
/// The returned awaitable, when scheduled via `into_future`, dispatches the
/// user coroutine via `loop.create_task(coro, context=ctx)`. Because `ctx`
/// is passed directly (not copied), `ContextVar` mutations inside the user
/// coroutine persist in `ctx` and are observable in subsequent phases that
/// reuse the same context.
#[inline]
fn wrap_coro_in_context<'a>(
    py: Python<'a>,
    ctx: &Bound<'a, PyAny>,
    coroutine: Bound<'a, PyAny>,
) -> PyResult<Bound<'a, PyAny>> {
    run_in_context_helper(py)?.call1((coroutine, ctx))
}

/// One pass over hooks: what each hook is called with, and what its result does to the request.
pub trait HookPass {
    fn arguments<'py>(&self, py: Python<'py>) -> Vec<Bound<'py, PyAny>>;

    /// Take a hook's result; `Break` skips the hooks after it.
    fn accept(&mut self, output: &Bound<'_, PyAny>) -> PyResult<ControlFlow<()>>;
}

/// The `before_request` hooks. They share one Python request, so its body is not copied for each
/// hook; a hook may still return another request, or a response that answers in the handler's place.
pub struct BeforeRequest {
    pub request: Py<PyRequest>,
    pub answer: Option<Response>,
}

impl HookPass for BeforeRequest {
    fn arguments<'py>(&self, py: Python<'py>) -> Vec<Bound<'py, PyAny>> {
        vec![self.request.bind(py).clone().into_any()]
    }

    fn accept(&mut self, output: &Bound<'_, PyAny>) -> PyResult<ControlFlow<()>> {
        if let Ok(request) = output.cast_exact::<PyRequest>() {
            if !request.is(&self.request) {
                self.request = request.clone().unbind();
            }

            return Ok(ControlFlow::Continue(()));
        }

        if let Ok(answer) = output.extract::<Response>() {
            self.answer = Some(answer);

            return Ok(ControlFlow::Break(()));
        }

        // Any other object with the attributes of a request stands for one.
        self.request = output.extract::<Request>()?.into_python(output.py())?;

        Ok(ControlFlow::Continue(()))
    }
}

/// The `after_request` hooks. They share one Python response the same way.
pub struct AfterRequest<'a> {
    pub request: &'a Py<PyRequest>,
    pub response: Py<PyAny>,
}

impl HookPass for AfterRequest<'_> {
    fn arguments<'py>(&self, py: Python<'py>) -> Vec<Bound<'py, PyAny>> {
        vec![
            self.request.bind(py).clone().into_any(),
            self.response.bind(py).clone(),
        ]
    }

    fn accept(&mut self, output: &Bound<'_, PyAny>) -> PyResult<ControlFlow<()>> {
        // `Response` is read back only once, after the last hook; here only its kind is checked.
        if !output.is_exact_instance_of::<PyResponse>() && output.get_type().name()? != "Response" {
            return Err(PyTypeError::new_err(format!(
                "An after_request hook must return a Response, got {}",
                output.get_type().name()?
            )));
        }

        self.response = output.clone().unbind();

        Ok(ControlFlow::Continue(()))
    }
}

/// Run `hooks` in order. Sync hooks in a row run under one GIL acquisition: every other thread that
/// wants the interpreter, the event loop first, may take it whenever it is let go.
pub async fn run_hooks<'a>(
    hooks: impl Iterator<Item = &'a FunctionInfo>,
    context: &Py<PyAny>,
    pass: &mut impl HookPass,
) -> PyResult<()> {
    let mut hooks = hooks.peekable();
    let mut output: Option<Py<PyAny>> = None;

    while output.is_some() || hooks.peek().is_some() {
        let started = Python::attach(|py| -> PyResult<_> {
            if let Some(output) = output.take() {
                if pass.accept(output.bind(py))?.is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }

            for hook in hooks.by_ref() {
                let args = pass.arguments(py);

                if hook.is_async {
                    return start_function(py, hook, Some(context), &args)
                        .map(|task| ControlFlow::Continue(Some(task)));
                }

                if pass
                    .accept(&call_function(py, hook, Some(context), &args)?)?
                    .is_break()
                {
                    return Ok(ControlFlow::Break(()));
                }
            }

            Ok(ControlFlow::Continue(None))
        })?;

        match started {
            ControlFlow::Continue(Some(task)) => output = Some(task.await?),
            ControlFlow::Continue(None) | ControlFlow::Break(()) => return Ok(()),
        }
    }

    Ok(())
}

pub async fn execute_http_function(
    request: &Py<PyRequest>,
    function: &FunctionInfo,
    context: Option<&Py<PyAny>>,
) -> PyResult<ResponseType> {
    if !function.is_async {
        return Python::attach(|py| {
            let args = [request.bind(py).clone().into_any()];

            extract_response_type_fast(&call_function(py, function, context, &args)?)
        });
    }

    let task = Python::attach(|py| {
        let args = [request.bind(py).clone().into_any()];

        start_function(py, function, context, &args)
    })?;
    let output = task.await?;

    Python::attach(|py| extract_response_type_fast(output.bind(py)))
}

pub async fn execute_startup_handler(
    event_handler: Option<Arc<FunctionInfo>>,
    task_locals: &TaskLocals,
) -> Result<()> {
    if let Some(function) = event_handler {
        if function.is_async {
            Python::with_gil(|py| {
                pyo3_async_runtimes::into_future_with_locals(
                    task_locals,
                    function.handler.bind(py).call0()?,
                )
            })?
            .await?;
        } else {
            Python::with_gil(|py| function.handler.call0(py))?;
        }
    }
    Ok(())
}
