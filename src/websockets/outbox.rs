//! The messages that wait for one client, and the response body that sends them.

use actix_http::ws::{OpCode, Parser};
use actix_web::web::{Bytes, BytesMut};
use actix_ws::Message;
use futures_util::{future::join_all, Stream};
use parking_lot::Mutex;
use pyo3::{prelude::*, sync::PyOnceLock};
use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

/// What may wait for a client of a guarded route before its handler has to wait as well.
const GUARDED_OUTBOX_BYTES: usize = 1024 * 1024;
/// Small frames go out together up to this size, so that many of them cost one write.
const JOINED_BYTES: usize = 32 * 1024;

/// A message with the room it takes. The room comes back when the message is dropped or goes to the socket.
pub struct Queued {
    message: Message,
    _room: Option<OwnedSemaphorePermit>,
}

/// The sending end of one connection's queue.
#[derive(Clone)]
pub struct Outbox {
    queue: mpsc::UnboundedSender<Queued>,
    /// `None` on an ordinary route, whose queue has no limit.
    room: Option<Arc<Semaphore>>,
}

impl Outbox {
    pub fn new(guarded: bool) -> (Self, mpsc::UnboundedReceiver<Queued>) {
        let (queue, messages) = mpsc::unbounded_channel();
        let room = guarded.then(|| Arc::new(Semaphore::new(GUARDED_OUTBOX_BYTES)));

        (Self { queue, room }, messages)
    }

    /// Queue a message at once, however much waits already.
    pub fn push(&self, message: Message) {
        self.queue_with(message, None);
    }

    /// End every wait for room: this client gets no more messages.
    pub fn close(&self) {
        if let Some(room) = &self.room {
            room.close();
        }
    }

    // A client that has just left takes the message with it, as one that leaves a moment later does.
    fn queue_with(&self, message: Message, _room: Option<OwnedSemaphorePermit>) {
        let _ = self.queue.send(Queued { message, _room });
    }
}

/// The room a message takes, its place in the queue included. One larger than the whole queue takes all of it, so it
/// goes out alone.
fn room_of(message: &Message) -> u32 {
    let payload = match message {
        Message::Text(text) => text.len(),
        Message::Binary(bytes) => bytes.len(),
        _ => 0,
    };

    (payload + size_of::<Queued>()).min(GUARDED_OUTBOX_BYTES) as u32
}

/// A message on its way to one client. Without room it waits, and is dropped when that client is closed meanwhile.
struct Parcel {
    client: Uuid,
    outbox: Outbox,
    message: Message,
    room: Option<OwnedSemaphorePermit>,
}

impl Parcel {
    async fn wait_for_room(mut self) -> Option<Self> {
        if let (None, Some(room)) = (&self.room, self.outbox.room.clone()) {
            match room.acquire_many_owned(room_of(&self.message)).await {
                Ok(room) => self.room = Some(room),
                Err(_) => {
                    super::registry::warn_no_client(&self.client);
                    return None;
                }
            }
        }

        Some(self)
    }
}

/// Messages that have their room. `send()` queues them in the last step of the handler's `await`. A handler whose
/// `await` was cancelled has therefore sent nothing, and the room goes back with this object.
#[pyclass(frozen)]
pub struct Delivery(Mutex<Vec<Parcel>>);

#[pymethods]
impl Delivery {
    fn send(&self) {
        for parcel in self.0.lock().drain(..) {
            parcel.outbox.queue_with(parcel.message, parcel.room);
        }
    }
}

/// The awaitable that sends messages to clients of a guarded route, as soon as there is room for all of them.
pub fn deliver(
    py: Python<'_>,
    messages: impl Iterator<Item = (Uuid, Outbox, Message)>,
) -> PyResult<Bound<'_, PyAny>> {
    static SEND_NOW: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    static SEND_WHEN_ROOM: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

    let parcels: Vec<Parcel> = messages
        .map(|(client, outbox, message)| Parcel {
            room: outbox
                .room
                .clone()
                .and_then(|room| room.try_acquire_many_owned(room_of(&message)).ok()),
            client,
            outbox,
            message,
        })
        .collect();

    if parcels.iter().all(|parcel| parcel.room.is_some()) {
        return SEND_NOW
            .import(py, "robyn.ws", "_send_now")?
            .call1((Delivery(Mutex::new(parcels)),));
    }

    let delivery = pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let parcels = join_all(parcels.into_iter().map(Parcel::wait_for_room)).await;

        Ok(Delivery(Mutex::new(
            parcels.into_iter().flatten().collect(),
        )))
    })?;

    SEND_WHEN_ROOM
        .import(py, "robyn.ws", "_send_when_room")?
        .call1((delivery,))
}

/// The response body of a connection: its queued messages as frames. actix asks for more only when it has written the
/// last ones, so what a slow client does not take stays in the queue and is counted there.
pub struct Outgoing<B> {
    messages: mpsc::UnboundedReceiver<Queued>,
    /// Pongs go before the messages that wait: a client that reads slowly must still hear that the server is alive.
    pongs: mpsc::Receiver<Bytes>,
    ended: bool,
    /// The body `actix_ws` made. It is never read; its drop tells the reader of the connection that this one is gone.
    _connection: B,
}

impl<B> Outgoing<B> {
    pub fn new(
        messages: mpsc::UnboundedReceiver<Queued>,
        pongs: mpsc::Receiver<Bytes>,
        connection: B,
    ) -> Self {
        Self {
            messages,
            pongs,
            ended: false,
            _connection: connection,
        }
    }

    fn poll_message(&mut self, cx: &mut Context<'_>) -> Poll<Option<Message>> {
        if let Poll::Ready(Some(data)) = self.pongs.poll_recv(cx) {
            return Poll::Ready(Some(Message::Pong(data)));
        }

        self.messages
            .poll_recv(cx)
            .map(|queued| queued.map(|queued| queued.message))
    }
}

impl<B: Unpin> Stream for Outgoing<B> {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut frames = BytesMut::new();

        while !self.ended && frames.len() < JOINED_BYTES {
            let mut write = |payload: &[u8], kind| {
                Parser::write_message(&mut frames, payload, kind, true, false);
            };

            match self.poll_message(cx) {
                Poll::Ready(Some(Message::Text(text))) => write(text.as_bytes(), OpCode::Text),
                Poll::Ready(Some(Message::Binary(bytes))) => write(&bytes, OpCode::Binary),
                Poll::Ready(Some(Message::Pong(data))) => write(&data, OpCode::Pong),
                // Nothing follows a closing frame.
                Poll::Ready(Some(Message::Close(reason))) => {
                    Parser::write_close(&mut frames, reason, false);
                    self.ended = true;
                }
                Poll::Ready(Some(_)) => {}
                Poll::Ready(None) => self.ended = true,
                Poll::Pending => break,
            }
        }

        match (frames.is_empty(), self.ended) {
            (false, _) => Poll::Ready(Some(Ok(frames.freeze()))),
            (true, true) => Poll::Ready(None),
            (true, false) => Poll::Pending,
        }
    }
}
