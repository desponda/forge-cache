use super::{
    EVENT,
    frames::{Frames, Side},
};
use http_body_util::StreamBody;
use hyper::{
    Request, Response,
    body::{Bytes, Frame, Incoming},
    client::conn::http2,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    future::Future,
    io,
    net::SocketAddrV4,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_stream::wrappers::ReceiverStream;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Trace {
    pub sent: Side,
    pub received: Side,
    pub disconnected: bool,
}

struct Observed<S> {
    socket: S,
    sent: Frames,
    received: Frames,
    report: watch::Sender<Trace>,
}

impl<S> Observed<S> {
    fn disconnect(&self) {
        self.report.send_if_modified(|trace| {
            let first = !trace.disconnected;
            trace.disconnected = true;
            first
        });
    }
}

fn closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
    )
}

impl<S: AsyncRead + Unpin> AsyncRead for Observed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let had_room = buffer.remaining() != 0;
        let output = Pin::new(&mut self.socket).poll_read(cx, buffer);
        match &output {
            Poll::Ready(Ok(())) if had_room && buffer.filled().len() == before => self.disconnect(),
            Poll::Ready(Ok(())) => {
                self.received.feed(&buffer.filled()[before..]);
                let next = self.received.side;
                self.report.send_if_modified(|trace| {
                    let changed = trace.received != next;
                    trace.received = next;
                    changed
                });
            }
            Poll::Ready(Err(error)) if closed(error) => self.disconnect(),
            _ => {}
        }
        output
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Observed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let output = Pin::new(&mut self.socket).poll_write(cx, buffer);
        match &output {
            Poll::Ready(Ok(count)) => {
                self.sent.feed(&buffer[..*count]);
                let next = self.sent.side;
                self.report.send_if_modified(|trace| {
                    let changed = trace.sent != next;
                    trace.sent = next;
                    changed
                });
            }
            Poll::Ready(Err(error)) if closed(error) => self.disconnect(),
            _ => {}
        }
        output
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

type Chunk = Result<Frame<Bytes>, Infallible>;
type Body = StreamBody<ReceiverStream<Chunk>>;
type ResponseFuture = Pin<Box<dyn Future<Output = hyper::Result<Response<Incoming>>> + Send>>;

pub(super) struct Pending {
    response: ResponseFuture,
    // Kept open until after response cancellation. Dropping it first would
    // send a clean EOF and change what the service is being asked to test.
    open: Option<mpsc::Sender<Chunk>>,
}

impl Pending {
    pub(super) fn cancel(self) -> OpenBody {
        let Self { response, open } = self;
        drop(response);
        // Keep ownership of the sender until the caller observes RST_STREAM.
        OpenBody { _sender: open }
    }

    pub(super) async fn headers(&mut self, label: &str) -> Response<Incoming> {
        let response = timeout(EVENT, &mut self.response)
            .await
            .unwrap_or_else(|_| panic!("{label}: response headers timed out"))
            .unwrap_or_else(|error| panic!("{label}: response headers: {error}"));
        assert_eq!(response.status(), 200, "{label}");
        response
    }
}

pub(super) struct OpenBody {
    _sender: Option<mpsc::Sender<Chunk>>,
}

pub(super) struct Session {
    address: SocketAddrV4,
    sender: http2::SendRequest<Body>,
    trace: watch::Receiver<Trace>,
    driver: JoinHandle<hyper::Result<()>>,
}

impl Session {
    pub(super) async fn open(address: SocketAddrV4, zero_window: bool) -> Self {
        Self::with_window(address, zero_window.then_some(0)).await
    }

    pub(super) async fn with_window(address: SocketAddrV4, window: Option<u32>) -> Self {
        let socket = timeout(EVENT, TcpStream::connect(address))
            .await
            .expect("TCP connection deadline")
            .unwrap();
        Self::handshake(address, socket, window).await
    }

    async fn handshake(
        address: SocketAddrV4,
        socket: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        window: Option<u32>,
    ) -> Self {
        timeout(EVENT, async {
            let (report, trace) = watch::channel(Trace::default());
            let observed = Observed {
                socket,
                sent: Frames::outbound(),
                received: Frames::default(),
                report,
            };
            let mut builder = http2::Builder::new(TokioExecutor::new());
            if let Some(window) = window {
                builder
                    .initial_stream_window_size(window)
                    .adaptive_window(false);
            }
            let (sender, connection) = builder.handshake(TokioIo::new(observed)).await.unwrap();
            let mut session = Self {
                address,
                sender,
                trace,
                driver: tokio::spawn(connection),
            };
            session
                .wait(EVENT, "client SETTINGS acknowledgement", |trace| {
                    trace.received.settings_ack
                })
                .await;
            session
        })
        .await
        .expect("HTTP/2 handshake and SETTINGS deadline")
    }

    pub(super) async fn request(&mut self, path: &str, data: Bytes, open: bool) -> Pending {
        timeout(EVENT, self.sender.ready())
            .await
            .expect("HTTP/2 dispatch deadline")
            .unwrap();
        let (tx, rx) = mpsc::channel(1);
        if !data.is_empty() {
            tx.try_send(Ok(Frame::data(data))).unwrap();
        }
        let open = open.then_some(tx);
        let request = Request::post(format!("http://{}{path}", self.address))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(StreamBody::new(ReceiverStream::new(rx)))
            .unwrap();
        Pending {
            response: Box::pin(self.sender.send_request(request)),
            open,
        }
    }

    pub(super) fn trace(&self) -> Trace {
        *self.trace.borrow()
    }

    pub(super) async fn wait(
        &mut self,
        limit: Duration,
        label: &str,
        check: impl FnMut(&Trace) -> bool,
    ) {
        let last = self.trace.clone();
        match timeout(limit, self.trace.wait_for(check)).await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) => panic!("{label}: connection closed"),
            Err(_) => panic!("{label}: timed out, wire state {:?}", *last.borrow()),
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use hyper::{server::conn::http2 as server, service::service_fn};
    use tokio::io::duplex;

    #[tokio::test]
    async fn partial_body_progress_and_cancel_are_visible_on_the_wire() {
        let (local, remote) = duplex(128 << 10);
        let server = tokio::spawn(server::Builder::new(TokioExecutor::new()).serve_connection(
            TokioIo::new(remote),
            service_fn(|request: Request<Incoming>| async move {
                let mut body = request.into_body();
                while let Some(Ok(_)) = body.frame().await {}
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())))
            }),
        ));
        let mut session = Session::handshake("127.0.0.1:1".parse().unwrap(), local, None).await;
        let size = 3 << 20;
        let partial = session
            .request("/partial", Bytes::from(vec![0; size]), true)
            .await;
        session
            .wait(EVENT, "full prefix", |trace| {
                trace.sent.streams[0].data_bytes == size
            })
            .await;
        assert!(!session.trace().sent.streams[0].end);
        assert_eq!(session.trace().received.streams[0].headers, 0);
        let open = partial.cancel();
        session
            .wait(EVENT, "client CANCEL", |trace| {
                trace.sent.streams[0].reset == Some(8)
            })
            .await;
        assert!(!session.trace().sent.streams[0].end);
        drop(open);
        server.abort();
    }

    #[tokio::test]
    async fn acknowledged_zero_window_allows_headers_and_holds_data() {
        let (local, remote) = duplex(128 << 10);
        let server = tokio::spawn(server::Builder::new(TokioExecutor::new()).serve_connection(
            TokioIo::new(remote),
            service_fn(|_: Request<Incoming>| async move {
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(
                    b"blocked DATA",
                ))))
            }),
        ));
        let mut session = Session::handshake("127.0.0.1:1".parse().unwrap(), local, Some(0)).await;
        let mut response = session.request("/blocked", Bytes::new(), false).await;
        let mut contents = response.headers("zero-window headers").await.into_body();
        assert!(
            timeout(Duration::from_millis(100), contents.frame())
                .await
                .is_err()
        );
        let trace = session.trace();
        assert!(trace.received.settings_ack);
        assert_eq!(trace.received.streams[0].headers, 1);
        assert_eq!(trace.received.streams[0].data_frames, 0);
        assert_eq!(trace.sent.streams[0].window_updates, 0);
        server.abort();
    }
}
