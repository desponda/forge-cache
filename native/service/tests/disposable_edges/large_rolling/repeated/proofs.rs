//! Bounded transparent owner observation on the real rolling proof path.
use super::*;
use http_body_util::BodyExt as _;
use hyper::{body::Incoming, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    net::{Shutdown, SocketAddrV4},
    os::fd::OwnedFd,
    sync::Arc,
};
use tokio::{
    sync::oneshot,
    task::{JoinHandle, JoinSet},
};
use tonic::body::Body;
use tower::ServiceExt as _;

#[derive(Clone, Default)]
pub(super) struct Trace(Arc<Mutex<Option<Capture>>>);

#[derive(Default)]
struct Capture {
    fail_slot: Option<usize>,
    verifies: Vec<usize>,
    reads: usize,
}

impl Trace {
    pub(super) fn begin(&self, fail_slot: Option<usize>) {
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace(Capture {
                    fail_slot,
                    ..Capture::default()
                })
                .is_none()
        );
    }

    pub(super) fn expect(&self, expected: &[usize], sidecar: Option<usize>) {
        let captured = self.0.lock().unwrap().take().expect("armed observer");
        assert!(
            captured.fail_slot.is_none(),
            "terminal fault was not exercised"
        );
        assert_eq!(captured.reads, 0, "lookup performed a payload download");
        // Slot zero is the only historical home of the ordinary sidecar.
        let count = captured.verifies.iter().filter(|&&slot| slot == 0).count();
        if let Some(expected) = sidecar {
            assert_eq!(count, expected);
        } else {
            // The closure can stop on a hard error before visiting the sidecar.
            assert!(count <= 1);
        }
        let file: Vec<_> = captured
            .verifies
            .into_iter()
            .filter(|&slot| slot != 0)
            .collect();
        assert_eq!(file, expected, "one Verify per attempted large-file home");
    }

    fn observe(&self, slot: usize, request: &hyper::Request<Incoming>, pin: &str) -> bool {
        let mut state = self.0.lock().unwrap();
        let Some(capture) = state.as_mut() else {
            return false;
        };
        match request.uri().path() {
            "/forge.migration.v1.ContentVerifier/Verify" => {
                let mut pins = request
                    .headers()
                    .get_all("x-forge-static-replica-v1")
                    .iter();
                assert_eq!(pins.next().unwrap().to_str().unwrap(), pin);
                assert!(pins.next().is_none());
                assert!(capture.verifies.len() < 8, "exceeded lookup probe budget");
                capture.verifies.push(slot);
                let fail = capture.fail_slot == Some(slot);
                if fail {
                    capture.fail_slot = None;
                }
                fail
            }
            "/google.bytestream.ByteStream/Read" => {
                capture.reads += 1;
                assert!(capture.reads < 8, "exceeded payload probe budget");
                false
            }
            _ => false,
        }
    }
}

pub(super) struct Relay {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Relay {
    pub(super) async fn shutdown(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
            (&mut self.task).await.expect("owner relay");
        }
    }
}

pub(super) fn relay(
    socket: std::net::TcpListener,
    target: SocketAddrV4,
    pin: &str,
    slot: usize,
    trace: &Trace,
) -> Relay {
    socket.set_nonblocking(true).unwrap();
    let listener = tokio::net::TcpListener::from_std(socket).unwrap();
    let channel = Endpoint::from_shared(format!("http://{target}"))
        .unwrap()
        .connect_timeout(RPC)
        .buffer_size(4)
        .concurrency_limit(4)
        .connect_lazy();
    let trace = trace.clone();
    let pin = format!("large-v1.{pin}");
    let (stop, mut stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut stopped => break,
                result = connections.join_next(), if !connections.is_empty() => {
                    result.unwrap().expect("owner relay task");
                }
                accepted = listener.accept(), if connections.len() < 16 => {
                    let (socket, _) = accepted.expect("accept owner relay");
                    let channel = channel.clone();
                    let trace = trace.clone();
                    let pin = pin.clone();
                    connections.spawn(async move {
                        let rpc = service_fn(move |request: hyper::Request<Incoming>| {
                            let fail = trace.observe(slot, &request, &pin);
                            let channel = channel.clone();
                            async move {
                                let response = channel.oneshot(request.map(Body::new)).await?;
                                if !fail {
                                    return Ok::<_, tonic::transport::Error>(response);
                                }
                                // Forward the real typed receipt and replace only
                                // the successful trailers, after the message.
                                Ok(response.map(|body| Body::new(body.map_frame(|mut frame| {
                                    if let Some(trailers) = frame.trailers_mut() {
                                        assert_eq!(trailers["grpc-status"], "0");
                                        trailers.insert("grpc-status", hyper::header::HeaderValue::from_static("5"));
                                    }
                                    frame
                                }))))
                            }
                        });
                        let _ = http2::Builder::new(TokioExecutor::new())
                            .max_concurrent_streams(4)
                            .serve_connection(TokioIo::new(socket), rpc)
                            .await;
                    });
                }
            }
        }
        // On Linux, shut down the listening socket itself. Closing only this
        // descriptor leaves it listening while a concurrent child holds a copy.
        let socket = listener.into_std().unwrap();
        std::net::TcpStream::from(OwnedFd::from(socket))
            .shutdown(Shutdown::Both)
            .expect("stop listening on the owner relay");
        connections.shutdown().await;
    });
    Relay {
        stop: Some(stop),
        task,
    }
}
