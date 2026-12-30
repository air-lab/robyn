use std::future::Future;
use std::pin::Pin;
use std::task::{ready, Context, Poll};

/// A request that runs to its end even when nobody waits for its answer any more.
///
/// actix drops a request as soon as its connection was reset. Its Python handler runs on, but the hooks after it would
/// never run, and a stream it returns would be lost. The rest of a dropped request goes on as a task of its own, on the
/// same thread; its answer is dropped at the end. A request that is not dropped costs one allocation and no task.
pub struct RunToEnd<F: Future + 'static> {
    request: Option<Pin<Box<F>>>,
    /// Whether it runs as a task of its own already.
    alone: bool,
}

impl<F: Future + 'static> RunToEnd<F> {
    pub fn new(request: F) -> Self {
        Self {
            request: Some(Box::pin(request)),
            alone: false,
        }
    }
}

impl<F: Future + 'static> Future for RunToEnd<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let request = self.request.as_mut().expect("polled after its end");
        let answer = ready!(request.as_mut().poll(cx));

        self.request = None;
        Poll::Ready(answer)
    }
}

impl<F: Future + 'static> Drop for RunToEnd<F> {
    fn drop(&mut self) {
        let Some(request) = self.request.take() else {
            return;
        };

        // The thread of a stopped server takes no task any more and drops those it has.
        if self.alone {
            log::warn!("The server stopped during a request; the hooks after it do not run");
            return;
        }

        let rest = Self {
            request: Some(request),
            alone: true,
        };
        actix_web::rt::spawn(async move { drop(rest.await) });
    }
}
