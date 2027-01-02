//! WebSocket routes. One task per connection carries messages between the client and the Python handler.
mod outbox;
pub mod registry;
mod upgrade;

use crate::executors::web_socket_executors::execute_ws_function;
use crate::runtime;
use crate::types::function_info::FunctionInfo;
use crate::types::multimap::QueryParams;
use outbox::{deliver, Outbox, Outgoing};
use registry::WebSocketRegistry;

use actix_http::body::{BodyStream, BoxBody};
use actix_web::web::Bytes;
use actix_web::{web, Error, HttpRequest, HttpResponse};
use actix_ws::{CloseCode, CloseReason, Message, MessageStream, ProtocolError};
use bytestring::ByteString;
use futures_util::StreamExt;
use once_cell::sync::OnceCell;
use parking_lot::RwLock;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyString};
use pyo3_async_runtimes::TaskLocals;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::sync::mpsc;
use uuid::Uuid;

/// The largest frame of a guarded route, and how many messages may wait for its handler.
const GUARDED_FRAME_SIZE: usize = 256 * 1024;
const GUARDED_INBOX: usize = 8;

/// One message for the handler, UTF-8 text or raw binary bytes.
enum WsPayload {
    Text(ByteString),
    Binary(Bytes),
}

/// The connection's end of a handler's inbox. Dropping it makes `receive()` return None.
enum InboxSender {
    Standard(mpsc::UnboundedSender<WsPayload>),
    Guarded(mpsc::Sender<WsPayload>),
}

enum Inbox {
    Standard(mpsc::UnboundedReceiver<WsPayload>),
    Guarded(mpsc::Receiver<WsPayload>),
}

/// A Rust-backed channel receiver exposed to Python.
/// Python handlers call `await channel.receive()` to get the next message.
/// Returns a `str` for text frames, `bytes` for binary frames, or None when
/// the connection is closed.
#[pyclass]
pub struct WebSocketChannel {
    receiver: Arc<tokio::sync::Mutex<Inbox>>,
}

#[pymethods]
impl WebSocketChannel {
    /// Await the next message from the WebSocket.
    /// Returns a `str` (text frame) or `bytes` (binary frame), or None if the
    /// connection was closed.
    fn receive<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let receiver = self.receiver.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let mut rx = receiver.lock().await;
            let next = match &mut *rx {
                Inbox::Standard(queue) => queue.recv().await,
                Inbox::Guarded(queue) => queue.recv().await,
            };
            Ok(Python::attach(|py| {
                next.map(|payload| match payload {
                    WsPayload::Text(text) => PyString::new(py, &text).into_any().unbind(),
                    WsPayload::Binary(bytes) => PyBytes::new(py, &bytes).into_any().unbind(),
                })
            }))
        })
    }
}

/// What a Python handler holds of its connection: who it is, its inbox, and the clients of its route.
#[pyclass]
pub struct WebSocketConnector {
    id: Uuid,
    #[pyo3(get)]
    upgrade_identity: Option<String>,
    query_params: QueryParams,
    registry: Arc<WebSocketRegistry>,
    message_channel: Option<Py<WebSocketChannel>>,
}

impl WebSocketConnector {
    /// The queue of one client of this route, when it is there.
    fn outbox_of(&self, recipient_id: &str) -> PyResult<Option<(Uuid, Outbox)>> {
        let id = Uuid::parse_str(recipient_id).map_err(|e| {
            PyValueError::new_err(format!("Invalid recipient_id '{}': {}", recipient_id, e))
        })?;

        Ok(self.registry.find(&id).map(|outbox| (id, outbox)))
    }

    /// Queue a message at once, for callers that do not wait.
    fn push_to(&self, recipient_id: &str, message: Message) {
        match self.outbox_of(recipient_id) {
            Ok(Some((_, outbox))) => outbox.push(message),
            Ok(None) => {}
            Err(e) => log::error!("{}", e),
        }
    }

    /// The awaitable that sends a message. On a guarded route it waits for room and sends at its end; on an ordinary
    /// one the message is queued already, and awaiting it lets the event loop's other tasks run.
    fn send_to(
        &self,
        py: Python,
        recipients: impl IntoIterator<Item = (Uuid, Outbox)>,
        message: impl Fn() -> Message,
    ) -> PyResult<Py<PyAny>> {
        let recipients = recipients.into_iter();

        let awaitable = if self.upgrade_identity.is_some() {
            deliver(py, recipients.map(|(id, outbox)| (id, outbox, message())))?
        } else {
            recipients.for_each(|(_, outbox)| outbox.push(message()));
            runtime::future_into_py(py, async { Ok(()) })?
        };

        Ok(awaitable.unbind())
    }
}

#[pymethods]
impl WebSocketConnector {
    pub fn sync_send_to(&self, recipient_id: String, message: String) {
        self.push_to(&recipient_id, Message::Text(message.into()));
    }

    pub fn async_send_to(
        &self,
        py: Python,
        recipient_id: String,
        message: String,
    ) -> PyResult<Py<PyAny>> {
        let text = ByteString::from(message);
        self.send_to(py, self.outbox_of(&recipient_id)?, || {
            Message::Text(text.clone())
        })
    }

    pub fn sync_broadcast(&self, message: String) {
        let text = ByteString::from(message);
        self.registry.broadcast(|| Message::Text(text.clone()));
    }

    pub fn async_broadcast(&self, py: Python, message: String) -> PyResult<Py<PyAny>> {
        let text = ByteString::from(message);
        self.send_to(py, self.registry.all(), || Message::Text(text.clone()))
    }

    pub fn sync_send_bytes_to(&self, recipient_id: String, data: Vec<u8>) {
        self.push_to(&recipient_id, Message::Binary(data.into()));
    }

    pub fn async_send_bytes_to(
        &self,
        py: Python,
        recipient_id: String,
        data: Vec<u8>,
    ) -> PyResult<Py<PyAny>> {
        let bytes = Bytes::from(data);
        self.send_to(py, self.outbox_of(&recipient_id)?, || {
            Message::Binary(bytes.clone())
        })
    }

    pub fn sync_broadcast_bytes(&self, data: Vec<u8>) {
        let bytes = Bytes::from(data);
        self.registry.broadcast(|| Message::Binary(bytes.clone()));
    }

    pub fn async_broadcast_bytes(&self, py: Python, data: Vec<u8>) -> PyResult<Py<PyAny>> {
        let bytes = Bytes::from(data);
        self.send_to(py, self.registry.all(), || Message::Binary(bytes.clone()))
    }

    /// Close the connection after the messages that are already queued.
    pub fn close(&self) {
        let Some(outbox) = self.registry.remove(&self.id) else {
            return;
        };

        // Clients of an ordinary route have always been told in words as well.
        if self.upgrade_identity.is_none() {
            outbox.push(Message::Text("Connection closed".into()));
        }

        outbox.push(Message::Close(None));
    }

    #[getter]
    pub fn get_id(&self) -> String {
        self.id.to_string()
    }

    #[getter]
    pub fn get_query_params(&self) -> QueryParams {
        self.query_params.clone()
    }

    /// Get the message channel for WebSocket handlers.
    #[getter]
    pub fn get_message_channel(&self, py: Python) -> Option<Py<WebSocketChannel>> {
        self.message_channel.as_ref().map(|c| c.clone_ref(py))
    }
}

/// One open connection. Its task runs on the worker that accepted the socket.
struct Connection {
    id: Uuid,
    upgrade_identity: Option<String>,
    query_params: QueryParams,
    handlers: HashMap<String, FunctionInfo>,
    task_locals: TaskLocals,
    registry: Arc<WebSocketRegistry>,
}

impl Connection {
    /// The Python object of this connection. Only the connect handler gets the inbox: messages that nobody can
    /// read any more are then dropped with it.
    fn connector(&self, inbox: Option<Inbox>) -> WebSocketConnector {
        let message_channel = inbox.map(|inbox| {
            let receiver = Arc::new(tokio::sync::Mutex::new(inbox));
            Python::attach(|py| Py::new(py, WebSocketChannel { receiver }).unwrap())
        });

        WebSocketConnector {
            id: self.id,
            upgrade_identity: self.upgrade_identity.clone(),
            query_params: self.query_params.clone(),
            registry: self.registry.clone(),
            message_channel,
        }
    }

    async fn serve(self, outbox: Outbox, pongs: mpsc::Sender<Bytes>, frames: MessageStream) {
        let (sender, inbox) = if self.upgrade_identity.is_some() {
            let (tx, rx) = mpsc::channel(GUARDED_INBOX);
            (InboxSender::Guarded(tx), Inbox::Guarded(rx))
        } else {
            let (tx, rx) = mpsc::unbounded_channel();
            (InboxSender::Standard(tx), Inbox::Standard(rx))
        };
        let removed = self.registry.insert(self.id, outbox.clone());

        // A task of its own: the connection must read while the handler greets the client.
        if let Some(function) = self.handlers.get("connect") {
            let greeting =
                execute_ws_function(function, &self.task_locals, self.connector(Some(inbox)));
            let outbox = outbox.clone();
            actix_web::rt::spawn(async move {
                if let Some(text) = greeting.await {
                    outbox.push(Message::Text(text.into()));
                }
            });
        }

        tokio::select! {
            // `close()` took the connection out and queued its last messages.
            _ = removed => (),
            reason = read(frames, pongs, sender) => {
                self.registry.remove(&self.id);
                outbox.push(Message::Close(reason));
            }
        }

        // The reader is gone, and with it its end of the inbox: a waiting `receive()` returns now. The response
        // body goes on alone, so a client that takes its last messages slowly does not hold up the close handler.
        match self.handlers.get("close") {
            Some(function) => {
                execute_ws_function(function, &self.task_locals, self.connector(None)).await;
            }
            None => log::error!("No 'close' handler registered for WebSocket"),
        }
    }
}

/// Give the client's messages to the handler until the client leaves or breaks the rules of the route.
/// Returns the reason for the closing frame that answers it.
async fn read(
    mut frames: MessageStream,
    pongs: mpsc::Sender<Bytes>,
    inbox: InboxSender,
) -> Option<CloseReason> {
    // Set once the client has left without a closing frame. The stream tells that before it gives the frames that came
    // earlier and still lie in its buffer, and one of them may be the last answer of the client.
    let mut left = None;

    while let Some(frame) = frames.next().await {
        let payload = match frame {
            Ok(Message::Text(text)) => WsPayload::Text(text),
            Ok(Message::Binary(bytes)) => WsPayload::Binary(bytes),
            // Not through the queue: this waits while the client does not read, so its pings cannot pile up here.
            Ok(Message::Ping(data)) => {
                if pongs.send(data).await.is_err() {
                    return None;
                }
                continue;
            }
            Ok(Message::Pong(_) | Message::Nop) => continue,
            Ok(Message::Close(reason)) => return reason.map(|reason| reason.code.into()),
            Ok(Message::Continuation(_)) => match inbox {
                InboxSender::Guarded(_) => return Some(CloseCode::Unsupported.into()),
                InboxSender::Standard(_) => continue,
            },
            // Only once: the stream takes nothing more from the connection, so what it has ends by itself.
            Err(ProtocolError::Io(error))
                if left.is_none() && error.kind() != ErrorKind::InvalidData =>
            {
                left = Some(CloseCode::Protocol.into());
                continue;
            }
            // A broken frame leaves no place to go on from: the bytes after it have no known boundary.
            Err(error) => return Some(close_code(&error).into()),
        };

        match (&inbox, payload) {
            // A handler that has returned reads no more, and its client may still listen.
            (InboxSender::Standard(queue), payload) => drop(queue.send(payload)),
            (InboxSender::Guarded(_), WsPayload::Binary(_)) => {
                return Some(CloseCode::Unsupported.into())
            }
            // A full inbox stops the reading, so TCP holds the client back until the handler has taken a message.
            // Closing instead would end every new connection of a client that sends the same messages again.
            (InboxSender::Guarded(queue), text) => {
                if queue.send(text).await.is_err() {
                    return Some(CloseCode::Policy.into());
                }
            }
        }
    }

    left
}

fn close_code(error: &ProtocolError) -> CloseCode {
    match error {
        ProtocolError::Overflow => CloseCode::Size,
        // Text that is not UTF-8.
        ProtocolError::Io(error) if error.kind() == ErrorKind::InvalidData => CloseCode::Invalid,
        _ => CloseCode::Protocol,
    }
}

static REGISTRIES: OnceCell<RwLock<HashMap<String, Arc<WebSocketRegistry>>>> = OnceCell::new();

/// The registry of a route, the same one for every worker.
fn registry_of(endpoint: String) -> Arc<WebSocketRegistry> {
    REGISTRIES
        .get_or_init(Default::default)
        .write()
        .entry(endpoint)
        .or_default()
        .clone()
}

pub async fn start_web_socket(
    req: HttpRequest,
    stream: web::Payload,
    router: HashMap<String, FunctionInfo>,
    task_locals: TaskLocals,
    endpoint: String,
    max_frame_size: usize,
) -> Result<HttpResponse, Error> {
    let Some(connect) = router.get("connect") else {
        return Ok(HttpResponse::InternalServerError().finish());
    };
    let permit = match upgrade::authorize(&req, connect, &task_locals).await {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    let mut query_params = QueryParams::new();

    if !req.query_string().is_empty() {
        let split = req.query_string().split('&');
        for s in split {
            let path_params = s.split_once('=').unwrap_or((s, ""));
            let key = path_params.0.to_string();
            let value = path_params.1.to_string();

            query_params.set(key, value);
        }
    }

    let protocol = permit.as_ref().map(|permit| permit.protocol.as_str());
    let (response, _, frames) = actix_ws::handle_with_protocols(&req, stream, protocol.as_slice())?;
    let (outbox, messages) = Outbox::new(permit.is_some());
    // One pong at a time: the reader waits until it is taken, so a client's pings cannot pile up here.
    let (pongs, waiting_pongs) = mpsc::channel(1);
    let response = response.map_body(|_, body| {
        BoxBody::new(BodyStream::new(Outgoing::new(
            messages,
            waiting_pongs,
            body,
        )))
    });
    let frames = frames.max_frame_size(match permit {
        Some(_) => max_frame_size.min(GUARDED_FRAME_SIZE),
        None => max_frame_size,
    });
    let connection = Connection {
        id: Uuid::new_v4(),
        upgrade_identity: permit.map(|permit| permit.identity),
        query_params,
        handlers: router,
        task_locals,
        registry: registry_of(endpoint),
    };
    actix_web::rt::spawn(connection.serve(outbox, pongs, frames));

    Ok(response)
}
