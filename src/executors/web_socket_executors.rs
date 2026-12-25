use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;
use std::future::Future;

use crate::types::function_info::FunctionInfo;
use crate::websockets::WebSocketConnector;

/// Call a connect or close handler and return the text it wants to send, if any. Python is called at once, so
/// two calls keep their order; the returned future only waits for the answer. A failure is logged.
pub fn execute_ws_function(
    function: &FunctionInfo,
    task_locals: &TaskLocals,
    ws: WebSocketConnector,
) -> impl Future<Output = Option<String>> {
    let called = Python::attach(|py| {
        let result = function.handler.bind(py).call1((ws,))?;

        if function.is_async {
            pyo3_async_runtimes::into_future_with_locals(task_locals, result).map(Ok)
        } else {
            Ok(Err(result.unbind()))
        }
    });

    async move {
        let output = match called {
            Ok(Ok(pending)) => pending.await,
            Ok(Err(output)) => Ok(output),
            Err(error) => Err(error),
        };

        output
            .and_then(|output| Python::attach(|py| output.extract::<Option<String>>(py)))
            .unwrap_or_else(|error| {
                log::error!("WebSocket handler failed: {}", error);
                None
            })
    }
}
