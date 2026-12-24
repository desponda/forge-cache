//! Deliver repair obligations to the only writer of the action database.
//! The same-UID, generation-bound socket is for trusted local edges only.
use super::{
    Cluster,
    debt_wire::{self, Request},
};
use std::{io, os::linux::net::SocketAddrExt, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream, unix::SocketAddr},
    task::JoinSet,
    time::timeout,
};
use tonic::Status;

const DEADLINE: Duration = Duration::from_secs(2);
const MAX_HANDLERS: usize = 4;

pub(super) struct Endpoint {
    pin: String,
    addr: SocketAddr,
    uid: u32,
}

impl Endpoint {
    pub(super) fn new(pin: String) -> io::Result<Self> {
        let (local, _) = UnixStream::pair()?;
        let uid = local.peer_cred()?.uid();
        let name = format!("forge-debt-v1-{uid}-{pin}");
        let addr = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
        Ok(Self {
            pin,
            addr: addr.into(),
            uid,
        })
    }

    fn check_peer(&self, stream: &UnixStream) -> io::Result<()> {
        if stream.peer_cred()?.uid() != self.uid {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    pub(super) async fn send(&self, request: Request) -> Result<bool, Status> {
        let bytes = debt_wire::encode(&self.pin, &request)
            .map_err(|_| Status::internal("invalid repair request"))?;
        let exchange = async {
            let mut stream = UnixStream::connect_addr(&self.addr).await?;
            self.check_peer(&stream)?;
            stream.write_all(&bytes).await?;
            stream.shutdown().await?;
            let mut reply = [0; 34];
            let mut len = 0;
            while len < reply.len() {
                let count = stream.read(&mut reply[len..]).await?;
                if count == 0 {
                    break;
                }
                len += count;
            }
            debt_wire::validate(&bytes, &reply[..len])
        };
        let ok = timeout(DEADLINE, exchange)
            .await
            .map_err(|_| Status::deadline_exceeded("repair authority timed out"))?
            .map_err(|_| Status::unavailable("repair authority unavailable"))?;
        if !ok && !matches!(request, Request::Pending(_)) {
            return Err(Status::unavailable("repair not confirmed"));
        }
        Ok(ok)
    }

    pub(super) fn bind(&self) -> io::Result<UnixListener> {
        UnixListener::bind_addr(&self.addr)
    }
}

async fn handle(mut stream: UnixStream, pin: &str, router: &Cluster) -> io::Result<()> {
    let mut bytes = Vec::new();
    (&mut stream)
        .take(debt_wire::MAX_REQUEST as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    let pending = match debt_wire::decode(pin, &bytes)? {
        Request::Probe => true,
        Request::Record(items) => {
            router.record(items).await.map_err(io::Error::other)?;
            true
        }
        Request::Pending((key, size)) => router
            .repair_pending(key, size)
            .await
            .map_err(io::Error::other)?,
    };
    // No positive response before the immediate transaction has completed.
    stream
        .write_all(&debt_wire::receipt(&bytes, pending))
        .await?;
    stream.shutdown().await
}

pub(super) async fn serve(
    server: Option<(Endpoint, UnixListener)>,
    router: Cluster,
) -> io::Result<()> {
    let Some((endpoint, listener)) = server else {
        return std::future::pending().await;
    };
    let mut tasks = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            result = tasks.join_next(), if !tasks.is_empty() => {
                if let Some(Err(error)) = result {
                    return Err(io::Error::other(error));
                }
            }
            result = listener.accept() => {
                let (stream, _) = result?;
                // Refuse excess requests before reading or allocating their bodies.
                if tasks.len() == MAX_HANDLERS || endpoint.check_peer(&stream).is_err() {
                    continue;
                }
                let router = router.clone();
                let pin = endpoint.pin.clone();
                tasks.spawn(async move {
                    // Closing without a receipt fails the operation at the edge.
                    // Cache::run retains the worker permit across cancellation.
                    let _ = timeout(DEADLINE, handle(stream, &pin, &router)).await;
                });
            }
        }
    }
}
