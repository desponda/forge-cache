//! A same-port witness that forwards all owner RPCs except one held body.

use std::{
    convert::Infallible,
    net::SocketAddrV4,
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

pub(super) struct Gate {
    pub(super) arrived: oneshot::Receiver<oneshot::Sender<()>>,
    server: JoinHandle<()>,
}

impl Gate {
    pub(super) async fn close(mut self) {
        self.server.abort();
        assert!((&mut self.server).await.unwrap_err().is_cancelled());
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.server.abort();
    }
}

pub(super) fn hold_second_write(listener: TcpListener, owner: SocketAddrV4) -> Gate {
    let endpoint = Endpoint::from_shared(format!("http://{owner}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(1));
    let (arrived, signal) = oneshot::channel();
    let arrived = Arc::new(Mutex::new(Some(arrived)));
    let writes = Arc::new(AtomicUsize::new(0));
    let proxy = service_fn(move |request: http::Request<Body>| {
        let second = request.uri().path() == "/google.bytestream.ByteStream/Write"
            && writes.fetch_add(1, Ordering::Relaxed) == 1;
        let hold = second.then(|| arrived.lock().unwrap().take().unwrap());
        let endpoint = endpoint.clone();
        async move {
            if let Some(arrived) = hold {
                let (release, released) = oneshot::channel();
                if arrived.send(release).is_err()
                    || !matches!(timeout(Duration::from_secs(15), released).await, Ok(Ok(())))
                {
                    return Ok::<_, Infallible>(
                        Status::unavailable("fixture held the second copy before dispatch")
                            .into_http(),
                    );
                }
            }
            let reply = endpoint
                .connect_lazy()
                .oneshot(request)
                .await
                .unwrap_or_else(|_| Status::unavailable("fixture candidate offline").into_http());
            Ok(reply)
        }
    });
    let server = tokio::spawn(async move {
        Server::builder()
            .concurrency_limit_per_connection(4)
            .serve_with_incoming(proxy, TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    Gate {
        arrived: signal,
        server,
    }
}
