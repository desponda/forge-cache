//! Retire an owner channel whose request bodies outlive the RPC deadlines.
//! A channel may reconnect while an older connection is still draining.
use crate::incoming::{
    Transport,
    drain::{CHECK_INTERVAL, Pending},
};
use hyper_util::rt::TokioIo;
#[cfg(any(test, not(feature = "guest-lab")))]
use std::net::Ipv4Addr;
use std::{
    io,
    net::{Shutdown, TcpStream},
    sync::{Arc, Mutex, Weak},
};
use tokio::sync::OwnedSemaphorePermit;
use tonic::transport::{Channel, Endpoint};
use tower::Service as _;

mod retirement;
pub(super) use retirement::ResponseFuture;

pub(super) struct Owner {
    endpoint: Endpoint,
    port: u16,
    masked: bool,
    current: Arc<Mutex<Option<Generation>>>,
    retirement: Arc<retirement::Gate>,
}

struct Generation {
    channel: Channel,
    pending: Pending,
    sockets: Arc<Mutex<Sockets>>,
}

#[derive(Default)]
struct Sockets {
    live: Vec<Weak<TcpStream>>,
    retired: bool,
}

impl Sockets {
    fn register(&mut self, handle: &Arc<TcpStream>) -> io::Result<()> {
        if self.retired {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.live.retain(|s| s.strong_count() != 0);
        if self.live.len() >= 16 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.live.push(Arc::downgrade(handle));
        Ok(())
    }

    fn retire(&mut self) -> bool {
        self.retired = true;
        // Keep failed shutdowns for the next tick. Never release permits
        // manually. The old transport must drop the bytes it actually owns.
        self.live.retain(|weak| {
            weak.upgrade().is_some_and(|socket| {
                matches!(socket.shutdown(Shutdown::Both), Err(e) if e.kind() != io::ErrorKind::NotConnected)
            })
        });
        self.live.is_empty()
    }
}

impl Generation {
    fn drained(&self) -> bool {
        let mut sockets = self.sockets.lock().unwrap();
        (sockets.retired || self.pending.expired()) && sockets.retire()
    }
}

// The placement can disappear on rollback while HTTP/2 still owns DATA.
// Keep the generation under its original deadline until its final charge
// drops. A normal retirement must not interrupt a legitimate in-flight RPC.
fn maintain(current: &mut Option<Generation>, detached: bool) -> bool {
    if let Some(generation) = current
        && (generation.drained() || (detached && !generation.pending.is_live()))
    {
        current.take();
    }
    !detached || current.is_some()
}

impl Drop for Owner {
    fn drop(&mut self) {
        // Drop ordinary idle channels immediately, without waiting for a tick.
        let current = &mut *self.current.lock().unwrap_or_else(|e| e.into_inner());
        if current.as_ref().is_some_and(|g| !g.pending.is_live()) {
            current.take();
        }
    }
}

impl Owner {
    pub(super) fn new(endpoint: Endpoint, port: u16) -> Arc<Self> {
        Self::with_mask(endpoint, port, false)
    }

    pub(super) fn with_mask(endpoint: Endpoint, port: u16, masked: bool) -> Arc<Self> {
        let owner = Arc::new(Self {
            endpoint,
            port,
            masked,
            current: Arc::default(),
            retirement: Arc::default(),
        });
        if masked {
            return owner;
        }
        let current = owner.current.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(CHECK_INTERVAL).await;
                let detached = Arc::strong_count(&current) == 1;
                if !maintain(&mut current.lock().unwrap(), detached) {
                    return;
                }
            }
        });
        owner
    }

    #[cfg(test)]
    pub(super) fn fixture_port(&self) -> u16 {
        self.port
    }

    pub(super) fn is_masked(&self) -> bool {
        self.masked
    }

    pub(super) fn is_retiring(&self) -> bool {
        self.retirement.closed()
    }

    // Cluster replacement closes the original shared Owner, before permitting
    // a fresh Owner with the successor pin to use the same port.
    pub(super) fn begin_retirement(&self) {
        self.retirement.close();
        self.current.lock().unwrap().take();
    }

    pub(super) async fn drain_retirement(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), tonic::Status> {
        self.retirement.drain(deadline).await
    }

    pub(super) fn channel(
        &self,
        permit: &Arc<OwnedSemaphorePermit>,
    ) -> Result<Channel, tonic::Status> {
        if self.is_masked() {
            return Err(tonic::Status::unavailable(
                "owner slot masked for replacement",
            ));
        }
        let mut current = self.current.lock().unwrap();
        if self.is_retiring() {
            return Err(retirement::refusal());
        }
        let generation = current.get_or_insert_with(|| self.connect());
        if generation.sockets.lock().unwrap().retired {
            return Err(tonic::Status::unavailable("owner channel retiring"));
        }
        generation.pending.track(permit);
        Ok(generation.channel.clone())
    }

    pub(super) fn call(
        &self,
        channel: &mut Channel,
        request: super::HttpRequest,
        permit: Arc<OwnedSemaphorePermit>,
    ) -> ResponseFuture {
        let Some(lease) = self.retirement.enter().map(Arc::new) else {
            return ResponseFuture::refused();
        };
        let request = request.map(|body| {
            retirement::track(crate::incoming::charge_body(body, permit), lease.clone())
        });
        let echo = request
            .headers()
            .get(crate::incoming::REPLICA)
            .filter(|id| {
                id.as_bytes().starts_with(crate::incoming::CYCLE_PREFIX)
                    && request.uri().path()
                        != "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
            })
            .cloned();
        ResponseFuture::running(channel.call(request), lease, echo)
    }

    fn connect(&self) -> Generation {
        let port = self.port;
        self.connect_with(move || async move {
            #[cfg(not(feature = "guest-lab"))]
            let ip = Ipv4Addr::LOCALHOST;
            #[cfg(feature = "guest-lab")]
            let ip = crate::guest::destination(port)?;
            tokio::net::TcpStream::connect((ip, port)).await
        })
    }

    fn connect_with<F, Dial>(&self, dial: Dial) -> Generation
    where
        F: Future<Output = io::Result<tokio::net::TcpStream>> + Send + 'static,
        Dial: Fn() -> F + Send + 'static,
    {
        let sockets = Arc::new(Mutex::new(Sockets::default()));
        let weak = Arc::downgrade(&sockets);
        // Only the current generation owns its registry. Late connector
        // completions cannot attach to a replacement or keep an old one alive.
        let connector = tower::service_fn(move |_| {
            let weak = weak.clone();
            let dial = dial();
            async move {
                if weak.strong_count() == 0 {
                    return Err(io::ErrorKind::NotConnected.into());
                }
                let stream = dial.await?;
                stream.set_nodelay(true)?;
                let stream = stream.into_std()?;
                let state = Arc::new(stream.try_clone()?);
                let socket = tokio::net::TcpStream::from_std(stream)?;
                let registry = weak.upgrade().ok_or(io::ErrorKind::NotConnected)?;
                registry.lock().unwrap().register(&state)?;
                Ok::<_, io::Error>(TokioIo::new(Transport { socket, state }))
            }
        });
        Generation {
            channel: self
                .endpoint
                .clone()
                .executor(retirement::TransportExecutor(self.retirement.clone()))
                .connect_with_connector_lazy(connector),
            pending: Pending::default(),
            sockets,
        }
    }
}

#[cfg(test)]
mod abandoned;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::time::Duration;

    #[test]
    fn retiring_a_generation_closes_draining_sockets_and_refuses_late_registration() {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let pair = || {
            let stream = Arc::new(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            let (peer, _) = listener.accept().unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            (stream, peer)
        };
        let mut registry = Sockets::default();
        let (first, mut one) = pair();
        let (second, mut two) = pair();
        let (next, _) = pair();
        registry.register(&first).unwrap();
        registry.register(&second).unwrap();
        assert!(registry.retire());
        for peer in [&mut one, &mut two] {
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        }
        assert_eq!(
            registry.register(&next).unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
        let mut replacement = Sockets::default();
        replacement.register(&next).unwrap();
        assert!(registry.retire());
        assert_eq!(replacement.live.len(), 1);
    }
    #[test]
    fn reconnects_cannot_accumulate_unbounded_shutdown_handles() {
        let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut sockets = Sockets::default();
        let mut held = Vec::new();
        for _ in 0..16 {
            let handle = Arc::new(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
            listener.accept().unwrap();
            sockets.register(&handle).unwrap();
            held.push(handle);
        }
        let next = Arc::new(TcpStream::connect(listener.local_addr().unwrap()).unwrap());
        listener.accept().unwrap();
        assert_eq!(
            sockets.register(&next).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        held.pop();
        sockets.register(&next).unwrap();
        assert_eq!(sockets.live.len(), 16);
    }
    #[tokio::test]
    async fn detached_generation_outlives_only_outstanding_body_charges() {
        let owner = Owner::new(Endpoint::from_static("http://127.0.0.1:1"), 1);
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let slot = Arc::new(pool.clone().try_acquire_owned().unwrap());
        drop(owner.channel(&slot).unwrap());
        let guard = owner.current.clone();
        drop(owner);
        let mut current = guard.lock().unwrap();
        assert!(maintain(&mut current, true));
        assert!(!current.as_ref().unwrap().sockets.lock().unwrap().retired);
        assert_eq!(pool.available_permits(), 0);
        drop(slot);
        assert!(!maintain(&mut current, true));
        assert!(current.is_none());
        assert_eq!(pool.available_permits(), 1);
    }

    #[tokio::test]
    async fn idle_detach_releases_the_channel_without_waiting_for_the_timer() {
        let owner = Owner::new(Endpoint::from_static("http://127.0.0.1:1"), 1);
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let slot = Arc::new(pool.try_acquire_owned().unwrap());
        drop(owner.channel(&slot).unwrap());
        let guard = owner.current.clone();
        drop(slot);
        drop(owner);
        assert!(guard.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn shutdown_retry_never_dispatches_on_a_retired_channel() {
        let owner = Owner::new(Endpoint::from_static("http://127.0.0.1:1"), 1);
        let pool = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::new(pool.try_acquire_owned().unwrap());
        let generation = owner.connect();
        generation.sockets.lock().unwrap().retired = true;
        *owner.current.lock().unwrap() = Some(generation);
        assert_eq!(
            owner.channel(&permit).unwrap_err().code(),
            tonic::Code::Unavailable
        );
    }
}
