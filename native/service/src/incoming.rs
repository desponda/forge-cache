use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::{Connected, TcpIncoming};

pub(crate) mod drain;

// A pin mismatch must remain distinguishable from a transient refusal
// through transport, health reporting and live placement checks.
pub(crate) const WRONG_MEMBER: &str = "wrong storage member";

pub(crate) type Connection = Transport<Inbound>;

pub(crate) struct Transport<T> {
    pub socket: TcpStream,
    pub state: T,
}

pub(crate) struct Inbound {
    peer: drain::Peer,
    _shutdown: Arc<std::net::TcpStream>,
    watchdog: tokio::task::JoinHandle<()>,
    _permit: OwnedSemaphorePermit,
}

// Shed excess sockets before HTTP/2 allocates per-connection buffers.
// The permit follows the transport, including idle and draining connections.
pub(crate) fn bounded(listener: TcpListener) -> impl Stream<Item = io::Result<Connection>> {
    let slots = Arc::new(Semaphore::new(16));
    TcpIncoming::from(listener).filter_map(move |accepted| {
        let socket = match accepted {
            Ok(socket) => socket,
            Err(error) => return Some(Err(error)),
        };
        if !socket.peer_addr().is_ok_and(|addr| {
            #[cfg(feature = "guest-lab")]
            if let Ok(local) = socket.local_addr()
                && !local.ip().is_loopback()
            {
                return crate::guest::accepts(local, addr);
            }
            addr.ip().is_loopback()
        }) {
            return None;
        }
        let permit = Arc::clone(&slots).try_acquire_owned().ok()?;
        Some(Connection::new(socket, permit))
    })
}

impl Connection {
    fn new(socket: TcpStream, permit: OwnedSemaphorePermit) -> io::Result<Self> {
        socket.set_nodelay(true)?;
        let peer = drain::Peer::new(socket.connect_info());
        let socket = socket.into_std()?;
        let shutdown = Arc::new(socket.try_clone()?);
        let socket = TcpStream::from_std(socket)?;
        let watchdog = tokio::spawn(peer.clone().watch(Arc::downgrade(&shutdown)));
        Ok(Self {
            socket,
            state: Inbound {
                peer,
                _shutdown: shutdown,
                watchdog,
                _permit: permit,
            },
        })
    }
}

impl Drop for Inbound {
    fn drop(&mut self) {
        self.watchdog.abort();
    }
}

impl Connected for Connection {
    type ConnectInfo = drain::Peer;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.state.peer.clone()
    }
}

impl<T: Unpin> AsyncRead for Transport<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl<T: Unpin> AsyncWrite for Transport<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.socket).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

// Tonic 0.14 treats a cancelled request body as EOF for both unary and
// streaming calls. Keep a reset after the last message from authorizing a write.
pub(crate) fn preserve_request_errors(
    request: hyper::Request<tonic::body::Body>,
) -> hyper::Request<tonic::body::Body> {
    use http_body_util::BodyExt;
    request.map(|body| {
        tonic::body::Body::new(body.map_err(|status| {
            if status.code() == tonic::Code::Cancelled {
                tonic::Status::aborted("request cancelled before end of stream")
            } else {
                status
            }
        }))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::io::AsyncReadExt;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn publication_requires_clean_request_eof() {
        use crate::wire::google::bytestream::{WriteRequest, byte_stream_server::ByteStreamServer};
        use crate::{Cache, ContentAddressableStorageServer, Store, api, cas_dir};
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use prost::{Message, bytes::Bytes};
        use sha2::{Digest, Sha256};
        use tonic::{Status, body::Body, service::Routes};
        use tower::ServiceExt;

        let key = Sha256::digest([42]);
        let hash = format!("{key:x}");
        let write = WriteRequest {
            resource_name: format!("uploads/test/blobs/{hash}/1"),
            finish_write: true,
            data: vec![42],
            ..Default::default()
        };
        let batch = api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(api::Digest {
                    hash,
                    size_bytes: 1,
                }),
                data: vec![42],
                ..Default::default()
            }],
            ..Default::default()
        };
        for (path, message) in [
            (
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
                batch.encode_to_vec(),
            ),
            ("/google.bytestream.ByteStream/Write", write.encode_to_vec()),
        ] {
            let dir = cas_dir::Dir::new();
            let cache = Cache::new(Store::open(&dir.0, 1024, 4, 4).unwrap());
            let routes = Routes::new(ByteStreamServer::new(cache.clone()))
                .add_service(ContentAddressableStorageServer::new(cache.clone()))
                .map_request(super::preserve_request_errors);
            let mut wire = vec![0];
            wire.extend_from_slice(&(message.len() as u32).to_be_bytes());
            wire.extend(message);
            for error in [
                Some(Status::cancelled("reset")),
                Some(Status::unavailable("lost transport")),
                None,
            ] {
                let expected = error.is_none().then(|| vec![42]);
                let frames = std::iter::once(Ok(Frame::data(Bytes::copy_from_slice(&wire))))
                    .chain(error.map(Err));
                let request = hyper::Request::post(path)
                    .header("content-type", "application/grpc")
                    .body(Body::new(StreamBody::new(tokio_stream::iter(frames))))
                    .unwrap();
                routes.clone().oneshot(request).await.unwrap();
                assert_eq!(
                    cache.store.read().unwrap().get(key.into(), 1).unwrap(),
                    expected,
                    "{path}"
                );
            }
        }
    }

    #[tokio::test]
    async fn excess_socket_is_closed_then_capacity_recovers() {
        timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            let mut incoming = bounded(listener);
            let mut live = Vec::new();
            for _ in 0..16 {
                let client = TcpStream::connect(address).await.unwrap();
                let conn = incoming.next().await.unwrap().unwrap();
                assert!(conn.socket.nodelay().unwrap());
                assert_eq!(
                    conn.connect_info().address.remote_addr(),
                    Some(client.local_addr().unwrap())
                );
                live.push((client, conn));
            }

            let mut excess = TcpStream::connect(address).await.unwrap();
            let mut byte = [0];
            tokio::select! {
                _ = incoming.next() => panic!("accepted a seventeenth connection"),
                result = excess.read(&mut byte) => assert_eq!(result.unwrap(), 0),
            }
            drop(live.pop());
            let next = TcpStream::connect(address).await.unwrap();
            let conn = incoming.next().await.unwrap().unwrap();
            assert_eq!(
                conn.connect_info().address.remote_addr(),
                Some(next.local_addr().unwrap())
            );
        })
        .await
        .expect("listener did not shed or recover");
    }
}

mod admission;
pub(crate) use admission::{AdmissionLayer, charge_body};
#[cfg(test)]
mod admission_tests;

// Trusted loopback role check, never an authorization credential.
pub(crate) const REPLICA: &str = "x-forge-static-replica-v1";
// Capability responses from dedicated large stores must never let legacy
// routers enroll them into a placement with a smaller object limit.
pub(crate) const LARGE_REPLICA: &str = "x-forge-large-replica-v1";
pub(crate) const CYCLE_REPLICA: &str = "x-forge-cycle-replica-v1";

pub(crate) const CYCLE_PREFIX: &[u8] = b"cycle-v1.";

pub(crate) fn cycle_member_pin(
    identity: &hyper::header::HeaderValue,
) -> hyper::header::HeaderValue {
    let mut pin = CYCLE_PREFIX.to_vec();
    pin.extend_from_slice(identity.as_bytes());
    hyper::header::HeaderValue::from_bytes(&pin).expect("valid cycle identity header")
}
// One-copy disposable owners use a separate typed role so ordinary and large
// replica profiles cannot authenticate against the same route by accident.
pub(crate) const DISPOSABLE_REPLICA: &str = "x-forge-disposable-replica-v1";

/// Bind a pinned request to the large storage profile. Discovery still
/// advertises the raw identity under LARGE_REPLICA.
pub(crate) fn large_member_pin(
    identity: &hyper::header::HeaderValue,
) -> hyper::header::HeaderValue {
    let mut pin = b"large-v1.".to_vec();
    pin.extend_from_slice(identity.as_bytes());
    hyper::header::HeaderValue::from_bytes(&pin).expect("valid profile and identity header")
}

/// Bind a pinned request to the one-copy disposable storage profile.
pub(crate) fn disposable_member_pin(
    identity: &hyper::header::HeaderValue,
) -> hyper::header::HeaderValue {
    let mut pin = b"disposable-v1-".to_vec();
    pin.extend_from_slice(identity.as_bytes());
    hyper::header::HeaderValue::from_bytes(&pin).expect("valid profile and identity header")
}

pub(crate) fn member_header(id: &[u8; 32]) -> hyper::header::HeaderValue {
    const HEX: &[u8] = b"0123456789abcdef";
    let mut encoded = [0; 64];
    for (byte, pair) in id.iter().zip(encoded.as_chunks_mut::<2>().0) {
        pair[0] = HEX[usize::from(byte >> 4)];
        pair[1] = HEX[usize::from(byte & 15)];
    }
    hyper::header::HeaderValue::from_bytes(&encoded).expect("hex header")
}
