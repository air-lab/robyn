mod asyncio;
mod blocking;
mod callbacks;
mod conversion;
mod executors;
mod io_helpers;
mod routers;
mod run_to_end;
mod runtime;
mod server;
mod shared_socket;
mod types;
mod websockets;

use server::Server;
use shared_socket::SocketHeld;

// pyO3 module
use pyo3::prelude::*;
use types::{
    body_stream::{PyBodyPart, PyBodyStream},
    cookie::{Cookie, Cookies, CookiesIter},
    function_info::{FunctionInfo, MiddlewareType},
    headers::Headers,
    identity::Identity,
    multimap::QueryParams,
    request::PyRequest,
    response::{PyResponse, PyStreamingResponse},
    HttpMethod, Url,
};

use websockets::{registry::WebSocketRegistry, WebSocketChannel, WebSocketConnector};

#[pyfunction]
fn get_version() -> String {
    env!("CARGO_PKG_VERSION").into()
}

// The code was never checked for a Python without the GIL; pyo3 0.28 assumes it was unless told.
#[pymodule(gil_used = true)]
pub fn robyn(_py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    // the pymodule class/function to make the rustPyFunctions available
    m.add_function(wrap_pyfunction!(get_version, m)?)?;

    m.add_class::<Server>()?;
    m.add_class::<Headers>()?;
    m.add_class::<Cookie>()?;
    m.add_class::<Cookies>()?;
    m.add_class::<CookiesIter>()?;
    m.add_class::<WebSocketRegistry>()?;
    m.add_class::<WebSocketConnector>()?;
    m.add_class::<WebSocketChannel>()?;
    m.add_class::<SocketHeld>()?;
    m.add_class::<FunctionInfo>()?;
    m.add_class::<Identity>()?;
    m.add_class::<PyRequest>()?;
    m.add_class::<PyBodyStream>()?;
    m.add_class::<PyBodyPart>()?;
    m.add_class::<PyResponse>()?;
    m.add_class::<PyStreamingResponse>()?;
    m.add_class::<types::stream_sink::StreamSink>()?;
    m.add_class::<Url>()?;
    m.add_class::<QueryParams>()?;
    m.add_class::<MiddlewareType>()?;
    m.add_class::<HttpMethod>()?;

    // Register awaitable types
    m.add_class::<callbacks::PyEmptyAwaitable>()?;
    m.add_class::<callbacks::PyDoneAwaitable>()?;
    m.add_class::<callbacks::PyErrAwaitable>()?;
    m.add_class::<callbacks::PyIterAwaitable>()?;
    m.add_class::<callbacks::PyFutureAwaitable>()?;

    Ok(())
}
