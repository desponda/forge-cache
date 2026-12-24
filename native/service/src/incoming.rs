use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::{Connected, TcpIncoming};

pub(crate) struct Connection {
    socket: TcpStream,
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
        if !socket.peer_addr().is_ok_and(|addr| addr.ip().is_loopback()) {
            return None;
        }
        let permit = Arc::clone(&slots).try_acquire_owned().ok()?;
        Some(socket.set_nodelay(true).map(|()| Connection {
            socket,
            _permit: permit,
        }))
    })
}

impl Connected for Connection {
    type ConnectInfo = <TcpStream as Connected>::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.socket.connect_info()
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;
    use tokio::io::AsyncReadExt;
    use tokio::time::{Duration, timeout};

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
                    conn.connect_info().remote_addr(),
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
                conn.connect_info().remote_addr(),
                Some(next.local_addr().unwrap())
            );
        })
        .await
        .expect("listener did not shed or recover");
    }
}
