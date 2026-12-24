//! Install before announcing the listener, including when running as PID 1.
use std::{error::Error, io, time::Duration};
use tokio::sync::oneshot;

pub(crate) struct Shutdown {
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
}

impl Shutdown {
    pub(crate) fn install() -> io::Result<Self> {
        Ok(Self {
            #[cfg(unix)]
            terminate: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?,
        })
    }

    // Let an already registered signal reach the runtime after a synchronous
    // store audit. Never cancel an index transaction halfway through startup.
    pub(crate) async fn requested(&mut self) -> bool {
        tokio::select! {
            biased;
            () = self.wait() => true,
            () = tokio::task::yield_now() => false,
        }
    }

    async fn wait(&mut self) {
        #[cfg(unix)]
        self.terminate.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    }

    pub(crate) async fn run<F>(
        mut self,
        start: impl FnOnce(oneshot::Receiver<()>) -> F,
    ) -> Result<(), Box<dyn Error>>
    where
        F: Future<Output = Result<(), tonic::transport::Error>>,
    {
        let (signal, stopped) = oneshot::channel();
        let server = start(stopped);
        tokio::pin!(server);
        tokio::select! {
            result = &mut server => return Ok(result?),
            () = self.wait() => {}
        }
        // Tonic stops accepting and sends GOAWAY. A peer can keep an
        // in-flight stream open indefinitely, so bound transport drain.
        let _ = signal.send(());
        eprintln!("draining gRPC requests");
        tokio::time::timeout(Duration::from_secs(30), server)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "gRPC drain expired"))??;
        Ok(())
    }
}
