use actix_ws::Message;
use parking_lot::RwLock;
use pyo3::prelude::*;
use std::collections::HashMap;
use tokio::sync::{mpsc::UnboundedSender, oneshot};
use uuid::Uuid;

struct Client {
    outbox: UnboundedSender<Message>,
    /// Dropped with the entry, which tells the connection that it was taken out.
    _open: oneshot::Sender<()>,
}

/// The open connections of one route, each by the queue its writer empties. Every worker thread shares it,
/// and a message is only queued here, so a client that reads slowly keeps nobody waiting.
#[derive(Default)]
#[pyclass]
pub struct WebSocketRegistry {
    clients: RwLock<HashMap<Uuid, Client>>,
}

impl WebSocketRegistry {
    /// Add a connection. The returned receiver is ready as soon as somebody removes it.
    pub fn insert(&self, id: Uuid, outbox: UnboundedSender<Message>) -> oneshot::Receiver<()> {
        let (_open, removed) = oneshot::channel();
        self.clients.write().insert(id, Client { outbox, _open });
        removed
    }

    /// Take a connection out, so that it gets no more messages, and return its queue.
    pub fn remove(&self, id: &Uuid) -> Option<UnboundedSender<Message>> {
        self.clients.write().remove(id).map(|client| client.outbox)
    }

    pub fn send(&self, id: &Uuid, message: Message) {
        let outbox = self
            .clients
            .read()
            .get(id)
            .map(|client| client.outbox.clone());

        // Logging takes the GIL, so it must not happen under the lock.
        match outbox {
            Some(outbox) => drop(outbox.send(message)),
            None => log::warn!("No client found for id: {}", id),
        }
    }

    pub fn broadcast(&self, message: impl Fn() -> Message) {
        for client in self.clients.read().values() {
            let _ = client.outbox.send(message());
        }
    }
}
