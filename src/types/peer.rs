//! Notice that the client of a streamed response has left.
//!
//! actix keeps answering a connection whose client closed its side, because a client may still read
//! after that. A stream that waits for its next chunk writes nothing, so nobody notices until the next
//! two writes, and the work behind the stream, a model for example, goes on. No client of a stream
//! closes its side and reads on, so for a stream that close means the client is gone, as it does for
//! nginx, Go and Node.

use actix_web::rt::net::TcpStream;
use futures::Stream;
use socket2::SockRef;
use std::any::Any;
use std::future::Future;
use std::io::ErrorKind;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, BorrowedFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::{sleep, Sleep};

/// How often a waiting stream looks at its socket: one system call, so a closed tab costs a second at most.
const LOOK_EVERY: Duration = Duration::from_secs(1);

/// The socket of a connection, kept in the connection's data. It is read only while a response of that
/// connection is being sent, and the connection owns the socket for longer than that.
#[derive(Clone, Copy)]
pub struct PeerSocket(RawFd);

impl PeerSocket {
    /// `None` for a connection that is not plain TCP.
    pub fn of(connection: &dyn Any) -> Option<Self> {
        connection
            .downcast_ref::<TcpStream>()
            .map(|stream| Self(stream.as_raw_fd()))
    }

    fn peer_left(self) -> bool {
        // SAFETY: the descriptor belongs to the connection that is sending this response, see above.
        let socket = unsafe { BorrowedFd::borrow_raw(self.0) };

        // The socket does not block. Zero bytes mean the end of the client's side; bytes are its next request.
        match SockRef::from(&socket).peek(&mut [MaybeUninit::uninit()]) {
            Ok(read) => read == 0,
            Err(error) => !matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted),
        }
    }
}

/// A stream that ends when its client leaves, also while it has nothing to send.
pub struct WhileConnected<S> {
    inner: S,
    socket: Option<PeerSocket>,
    next_look: Pin<Box<Sleep>>,
}

impl<S> WhileConnected<S> {
    pub fn new(inner: S, socket: Option<PeerSocket>) -> Self {
        Self {
            inner,
            socket,
            next_look: Box::pin(sleep(LOOK_EVERY)),
        }
    }
}

impl<S: Stream + Unpin> Stream for WhileConnected<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Poll::Ready(chunk) = Pin::new(&mut self.inner).poll_next(cx) {
            return Poll::Ready(chunk);
        }

        while let Some(socket) = self.socket {
            if self.next_look.as_mut().poll(cx).is_pending() {
                break;
            }

            if socket.peer_left() {
                return Poll::Ready(None);
            }

            self.next_look = Box::pin(sleep(LOOK_EVERY));
        }

        Poll::Pending
    }
}
