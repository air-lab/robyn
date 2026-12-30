use super::outbox::Outbox;
use actix_ws::Message;
use parking_lot::RwLock;
use pyo3::prelude::*;
use std::collections::HashMap;
use tokio::sync::oneshot;
use uuid::Uuid;

struct Client {
    outbox: Outbox,
    /// Dropped with the entry, which tells the connection that it was taken out.
    _open: oneshot::Sender<()>,
}

/// The open connections of one route, each by the queue its socket empties. Every worker thread shares it.
#[derive(Default)]
#[pyclass]
pub struct WebSocketRegistry {
    clients: RwLock<HashMap<Uuid, Client>>,
}

impl WebSocketRegistry {
    /// Add a connection. The returned receiver is ready as soon as somebody removes it.
    pub fn insert(&self, id: Uuid, outbox: Outbox) -> oneshot::Receiver<()> {
        let (_open, removed) = oneshot::channel();
        self.clients.write().insert(id, Client { outbox, _open });
        removed
    }

    /// Take a connection out, so that it gets no more messages, and return its queue.
    pub fn remove(&self, id: &Uuid) -> Option<Outbox> {
        let client = self.clients.write().remove(id)?;

        client.outbox.close();
        Some(client.outbox)
    }

    /// The queue of one client; without that client the log says so.
    pub fn find(&self, id: &Uuid) -> Option<Outbox> {
        let outbox = self
            .clients
            .read()
            .get(id)
            .map(|client| client.outbox.clone());

        // Logging takes the GIL, so it must not happen under the lock.
        if outbox.is_none() {
            warn_no_client(id);
        }

        outbox
    }

    /// The queues of all clients.
    pub fn all(&self) -> Vec<(Uuid, Outbox)> {
        let clients = self.clients.read();

        clients
            .iter()
            .map(|(id, client)| (*id, client.outbox.clone()))
            .collect()
    }

    /// Queue a message for every client at once.
    pub fn broadcast(&self, message: impl Fn() -> Message) {
        for client in self.clients.read().values() {
            client.outbox.push(message());
        }
    }
}

pub fn warn_no_client(id: &Uuid) {
    log::warn!("No client found for id: {}", id);
}
