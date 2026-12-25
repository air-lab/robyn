use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::Arc,
};

use pyo3::{exceptions::PyValueError, prelude::*, types::PyDict};
use tokio::sync::Semaphore;

#[pyclass]
#[derive(Debug, PartialEq, Eq, Hash)]
pub enum MiddlewareType {
    #[pyo3(name = "BEFORE_REQUEST")]
    BeforeRequest = 0,
    #[pyo3(name = "AFTER_REQUEST")]
    AfterRequest = 1,
}

#[pymethods]
impl MiddlewareType {
    // This is needed because pyo3 doesn't support hashing enums from Python
    pub fn __hash__(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }
}

/// The streamed-body limits of one route: its byte cap and its per-process ceiling of concurrent
/// streams. The permits are created with the route, so every process that registers the route
/// counts its own streams.
#[derive(Debug, Clone)]
pub struct BodyStreamLimits {
    pub max_bytes: usize,
    pub permits: Arc<Semaphore>,
    /// Whether a raw body without `Content-Length` is refused before it is read.
    pub length_required: bool,
}

#[pyclass(from_py_object)]
#[derive(Debug)]
pub struct FunctionInfo {
    #[pyo3(get, set)]
    pub handler: Py<PyAny>,
    #[pyo3(get, set)]
    pub is_async: bool,
    #[pyo3(get, set)]
    pub number_of_params: u8,
    #[pyo3(get, set)]
    pub args: Py<PyDict>,
    #[pyo3(get, set)]
    pub kwargs: Py<PyDict>,
    /// `Some` for a route that reads its body as a stream (`BodyStreamPolicy`); `None` buffers it.
    pub body_stream: Option<BodyStreamLimits>,
}

#[pymethods]
impl FunctionInfo {
    #[new]
    #[pyo3(signature = (handler, is_async, number_of_params, args, kwargs, body_stream_max_bytes=None, body_stream_max_concurrent=None, body_stream_length_required=true))]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        handler: Py<PyAny>,
        is_async: bool,
        number_of_params: u8,
        args: Py<PyDict>,
        kwargs: Py<PyDict>,
        body_stream_max_bytes: Option<usize>,
        body_stream_max_concurrent: Option<usize>,
        body_stream_length_required: bool,
    ) -> PyResult<Self> {
        let body_stream = match (body_stream_max_bytes, body_stream_max_concurrent) {
            (None, None) => None,
            (Some(max_bytes), Some(max_concurrent)) if max_bytes > 0 && max_concurrent > 0 => {
                Some(BodyStreamLimits {
                    max_bytes,
                    permits: Arc::new(Semaphore::new(max_concurrent)),
                    length_required: body_stream_length_required,
                })
            }
            _ => {
                return Err(PyValueError::new_err(
                    "A streamed body needs a positive byte cap and a positive concurrency ceiling",
                ))
            }
        };

        Ok(Self {
            handler,
            is_async,
            number_of_params,
            args,
            kwargs,
            body_stream,
        })
    }
}

impl Clone for FunctionInfo {
    fn clone(&self) -> Self {
        Python::attach(|py| Self {
            handler: self.handler.clone_ref(py),
            is_async: self.is_async,
            number_of_params: self.number_of_params,
            args: self.args.clone_ref(py),
            kwargs: self.kwargs.clone_ref(py),
            body_stream: self.body_stream.clone(),
        })
    }
}
