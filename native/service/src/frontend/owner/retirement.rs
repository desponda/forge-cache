//! Permanently close one owner, including buffered and reconnecting old channels.
use http_body_util::BodyExt as _;
use hyper::{Response, rt::Executor};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, ready},
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, timeout_at},
};
use tonic::{
    Status,
    body::Body,
    transport::{self, channel},
};

const CLOSED: usize = 1 << (usize::BITS - 1);

#[derive(Default)]
pub(super) struct Gate {
    // Close and admission share one atomic modification order. A separate
    // closed flag could allow a late lease after drain had observed zero.
    state: AtomicUsize,
    stop: watch::Sender<bool>,
    empty: Notify,
}

impl Gate {
    #[allow(
        deprecated,
        reason = "try_update requires Rust 1.95, the service supports 1.89"
    )]
    pub(super) fn enter(self: &Arc<Self>) -> Option<Lease> {
        self.state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state < CLOSED - 1).then(|| state + 1)
            })
            .ok()?;
        Some(Lease(self.clone()))
    }

    pub(super) fn closed(&self) -> bool {
        self.state.load(Ordering::Acquire) & CLOSED != 0
    }

    pub(super) fn close(&self) {
        self.state.fetch_or(CLOSED, Ordering::AcqRel);
        self.stop.send_if_modified(|stop| {
            let changed = !*stop;
            *stop = true;
            changed
        });
    }

    pub(super) async fn drain(&self, deadline: Instant) -> Result<(), Status> {
        if !self.closed() {
            return Err(Status::failed_precondition(
                "owner retirement has not started",
            ));
        }
        let drained = async {
            loop {
                let notified = self.empty.notified();
                if self.state.load(Ordering::Acquire) == CLOSED {
                    return;
                }
                notified.await;
            }
        };
        timeout_at(deadline, drained)
            .await
            .map_err(|_| Status::deadline_exceeded("owner retirement did not drain"))
    }
}

pub(super) struct Lease(Arc<Gate>);

impl Drop for Lease {
    fn drop(&mut self) {
        if self.0.state.fetch_sub(1, Ordering::AcqRel) == CLOSED + 1 {
            self.0.empty.notify_waiters();
        }
    }
}

pub(super) struct TransportExecutor(pub(super) Arc<Gate>);

type Worker = Pin<Box<dyn Future<Output = ()> + Send>>;

// Tonic uses this executor for both the Channel buffer worker (which owns
// lazy reconnect futures) and HTTP/2 connection drivers. Waking only the
// connector would miss a canceled request whose worker stopped polling it.
impl Executor<Worker> for TransportExecutor {
    fn execute(&self, future: Worker) {
        if let Some(lease) = self.0.enter() {
            let mut task = TransportTask { future, lease };
            tokio::spawn(async move {
                task.run().await;
                drop(task);
            });
        }
    }
}

struct TransportTask {
    // Drop the worker, including its I/O, before releasing the drain charge.
    future: Worker,
    lease: Lease,
}

impl TransportTask {
    async fn run(&mut self) {
        let mut stop = self.lease.0.stop.subscribe();
        tokio::select! {
            biased;
            _ = stop.wait_for(|stop| *stop) => {}
            _ = &mut self.future => {}
        }
    }
}

pub(in crate::frontend) struct ResponseFuture {
    inner: Option<(channel::ResponseFuture, Arc<Lease>)>,
    echo: Option<hyper::header::HeaderValue>,
}

impl ResponseFuture {
    pub(super) fn refused() -> Self {
        Self {
            inner: None,
            echo: None,
        }
    }

    pub(super) fn running(
        future: channel::ResponseFuture,
        lease: Arc<Lease>,
        echo: Option<hyper::header::HeaderValue>,
    ) -> Self {
        Self {
            echo,
            inner: Some((future, lease)),
        }
    }
}

impl Future for ResponseFuture {
    type Output = Result<Response<Body>, transport::Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some((future, _)) = self.inner.as_mut() else {
            return Poll::Ready(Ok(refusal().into_http()));
        };
        let response = ready!(Pin::new(future).poll(cx));
        let (_, lease) = self.inner.take().unwrap();
        Poll::Ready(response.map(|reply| {
            // Inspect the original envelope before tonic can discard an
            // initial failure or duplicate trailers. Keep the same lease on
            // the surviving response body.
            super::super::completion::inspect_owner(reply, self.echo.as_ref())
                .map(|body| track(body, lease))
        }))
    }
}

pub(super) fn refusal() -> Status {
    Status::unavailable("owner transport retired for replacement")
}

pub(super) fn track(body: Body, lease: Arc<Lease>) -> Body {
    // This charge follows the body after headers. Existing byte permits
    // still follow queued outbound DATA separately.
    Body::new(body.map_frame(move |frame| {
        let _lease = &lease;
        frame
    }))
}

#[cfg(test)]
mod held_egress;
#[cfg(test)]
mod tests;
