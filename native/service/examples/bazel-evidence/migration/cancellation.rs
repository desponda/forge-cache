//! Keep the synchronous migration on its owning thread so cancellation unwinds
//! Process and Scratch in order.
use crate::evidence::Result;
use std::task::{Context, Waker};
use tokio::{
    runtime::{Builder, Runtime},
    signal::unix::{Signal, SignalKind, signal},
};

pub(super) struct Cancellation {
    interrupt: Signal,
    terminate: Signal,
    cancelled: Option<&'static str>,
    _runtime: Runtime,
}

impl Cancellation {
    pub(super) fn new() -> Result<Self> {
        // A single reactor worker delivers signals while the caller polls
        // subprocesses or removes scratch. Install both before taking ownership.
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_io()
            .build()
            .map_err(|error| format!("start migration signal reactor: {error}"))?;
        let (interrupt, terminate) = {
            let _entered = runtime.enter();
            signal(SignalKind::interrupt()).and_then(|interrupt| {
                signal(SignalKind::terminate()).map(|terminate| (interrupt, terminate))
            })
        }
        .map_err(|error| format!("register migration signals: {error}"))?;
        Ok(Self {
            interrupt,
            terminate,
            cancelled: None,
            _runtime: runtime,
        })
    }

    pub(super) fn check(&mut self) -> Result<()> {
        let mut context = Context::from_waker(Waker::noop());
        if self.cancelled.is_none() {
            // This synchronous caller already has bounded poll intervals and
            // needs no task wakeup. Remember the signal through cleanup.
            if self.interrupt.poll_recv(&mut context).is_ready() {
                self.cancelled = Some("SIGINT");
            } else if self.terminate.poll_recv(&mut context).is_ready() {
                self.cancelled = Some("SIGTERM");
            }
        }
        match self.cancelled {
            Some(name) => Err(format!("migration cancelled by {name}")),
            None => Ok(()),
        }
    }
}
