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

pub(super) struct Owner {
    endpoint: Endpoint,
    port: u16,
    current: Mutex<Option<Generation>>,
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

impl Owner {
    pub(super) fn new(endpoint: Endpoint, port: u16) -> Arc<Self> {
        let owner = Arc::new(Self {
            endpoint,
            port,
            current: Mutex::default(),
        });
        let weak = Arc::downgrade(&owner);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(CHECK_INTERVAL).await;
                let Some(owner) = weak.upgrade() else { return };
                let mut current = owner.current.lock().unwrap();
                if current.as_ref().is_some_and(Generation::drained) {
                    current.take();
                }
            }
        });
        owner
    }

    pub(super) fn channel(
        &self,
        permit: &Arc<OwnedSemaphorePermit>,
    ) -> Result<Channel, tonic::Status> {
        let mut current = self.current.lock().unwrap();
        let generation = current.get_or_insert_with(|| self.connect());
        if generation.sockets.lock().unwrap().retired {
            return Err(tonic::Status::unavailable("owner channel retiring"));
        }
        generation.pending.track(permit);
        Ok(generation.channel.clone())
    }

    fn connect(&self) -> Generation {
        let sockets = Arc::new(Mutex::new(Sockets::default()));
        let weak = Arc::downgrade(&sockets);
        let port = self.port;
        // Only the current generation owns its registry. Late connector
        // completions cannot attach to a replacement or keep an old one alive.
        let connector = tower::service_fn(move |_| {
            let weak = weak.clone();
            async move {
                if weak.strong_count() == 0 {
                    return Err(io::ErrorKind::NotConnected.into());
                }
                #[cfg(not(feature = "guest-lab"))]
                let ip = Ipv4Addr::LOCALHOST;
                #[cfg(feature = "guest-lab")]
                let ip = crate::guest::destination(port)?;
                let stream = tokio::net::TcpStream::connect((ip, port)).await?;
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
            channel: self.endpoint.connect_with_connector_lazy(connector),
            pending: Pending::default(),
            sockets,
        }
    }
}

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
