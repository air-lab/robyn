//! The channel between an async generator and the response it feeds.
//!
//! The generator runs as one task on its own event loop and pushes chunks into the `StreamSink`; the
//! response reads them from the other end without the GIL and without a thread of its own.

use actix_web::web::Bytes;
use parking_lot::Mutex;
use pyo3::{
    exceptions::PyTypeError,
    prelude::*,
    types::{PyBool, PyBytes, PyString},
};
use tokio::sync::mpsc::{self, error::TrySendError};

/// Chunks a generator may be ahead of its client. It smooths short bursts, a model's tokens for
/// example; past it the generator waits, so a slow client holds a few chunks and not the whole answer.
const CHUNKS_AHEAD: usize = 16;

#[pyclass(frozen)]
pub struct StreamSink {
    sender: Mutex<Option<mpsc::Sender<Bytes>>>,
}

impl StreamSink {
    pub fn new() -> (Self, mpsc::Receiver<Bytes>) {
        let (sender, receiver) = mpsc::channel(CHUNKS_AHEAD);

        (
            Self {
                sender: Mutex::new(Some(sender)),
            },
            receiver,
        )
    }
}

/// A chunk as the bytes that go to the client: `bytes` as they are, `str` as UTF-8.
pub fn chunk_bytes(chunk: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(bytes) = chunk.cast::<PyBytes>() {
        Ok(Bytes::copy_from_slice(bytes.as_bytes()))
    } else if let Ok(text) = chunk.cast::<PyString>() {
        Ok(Bytes::copy_from_slice(text.to_str()?.as_bytes()))
    } else {
        Err(PyTypeError::new_err(
            "StreamingResponse generator yielded a value that is neither str nor bytes",
        ))
    }
}

#[pymethods]
impl StreamSink {
    /// Take one chunk: `True` when taken, `False` when the client is gone, an awaitable of either when
    /// the client is `CHUNKS_AHEAD` chunks behind.
    fn send<'py>(
        &self,
        py: Python<'py>,
        chunk: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let chunk = chunk_bytes(chunk)?;
        let sender = self.sender.lock().clone();
        let taken = match &sender {
            Some(sender) => sender.try_send(chunk),
            None => Err(TrySendError::Closed(chunk)),
        };

        match (taken, sender) {
            (Ok(()), _) => Ok(PyBool::new(py, true).to_owned().into_any()),
            (Err(TrySendError::Full(chunk)), Some(sender)) => {
                pyo3_async_runtimes::tokio::future_into_py(py, async move {
                    Ok(sender.send(chunk).await.is_ok())
                })
            }
            _ => Ok(PyBool::new(py, false).to_owned().into_any()),
        }
    }

    /// End the response after the chunks already taken.
    fn close(&self) {
        self.sender.lock().take();
    }
}
