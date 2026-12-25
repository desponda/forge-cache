//! Pause one write RPC headed to a real owner. Forward HTTP/2
//! bodies and headers unchanged, including the owner's actual replica pin.
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Endpoint, Server},
};
use tower::{ServiceExt, service_fn};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriteKind {
    Batch,
    Stream,
}

type Hold = (oneshot::Sender<WriteKind>, oneshot::Receiver<()>);

pub(super) struct Gate {
    pub(super) port: u16,
    next: Arc<Mutex<Option<Hold>>>,
    inventory_calls: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl Gate {
    pub(super) async fn start(owner: SocketAddrV4) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = Endpoint::from_shared(format!("http://{owner}"))
            .unwrap()
            .connect_timeout(Duration::from_secs(1));
        let next = Arc::new(Mutex::new(None::<Hold>));
        let gate = Arc::clone(&next);
        let inventory_calls = Arc::new(AtomicUsize::new(0));
        let inventory = Arc::clone(&inventory_calls);
        let proxy = service_fn(move |request: http::Request<Body>| {
            let kind = match request.uri().path() {
                "/google.bytestream.ByteStream/Write" => Some(WriteKind::Stream),
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs" => {
                    Some(WriteKind::Batch)
                }
                "/forge.migration.v1.Migration/ListCas" => {
                    inventory.fetch_add(1, Ordering::SeqCst);
                    None
                }
                _ => None,
            };
            let hold = kind.and_then(|kind| gate.lock().unwrap().take().map(|hold| (kind, hold)));
            let endpoint = endpoint.clone();
            async move {
                if let Some((kind, (arrived, release))) = hold {
                    let _ = arrived.send(kind);
                    if !matches!(timeout(Duration::from_secs(4), release).await, Ok(Ok(()))) {
                        return Ok::<_, Infallible>(
                            Status::unavailable("fixture copy gate expired").into_http(),
                        );
                    }
                }
                // Use a new connection so retries can reach the original store after rejoin.
                let reply = endpoint
                    .connect_lazy()
                    .oneshot(request)
                    .await
                    .unwrap_or_else(|_| Status::unavailable("target owner offline").into_http());
                Ok(reply)
            }
        });
        let server = tokio::spawn(async move {
            Server::builder()
                // Match the real owner. An unpolled stream must not consume
                // the connection's entire credit and stall sibling writes.
                .initial_stream_window_size(128 * 1024)
                .initial_connection_window_size(1024 * 1024)
                .concurrency_limit_per_connection(4)
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .expect("serve destination gate");
        });
        Self {
            port,
            next,
            inventory_calls,
            server,
        }
    }

    pub(super) fn inventory_calls(&self) -> usize {
        self.inventory_calls.load(Ordering::SeqCst)
    }

    pub(super) fn arm(&self) -> (oneshot::Receiver<WriteKind>, oneshot::Sender<()>) {
        let (arrived, arrival) = oneshot::channel();
        let (release, held) = oneshot::channel();
        assert!(self.next.lock().unwrap().replace((arrived, held)).is_none());
        (arrival, release)
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.server.abort();
    }
}
