//! A loopback relay changes the initial HTTP/2 stream credit on the wire.
//! Hyper still believes each response starts with 65,535 bytes of credit.
//! Granting exactly that credit later lets Hyper validate data and trailers
//! and manage subsequent flow-control updates normally.
use super::*;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    body::{Bytes, Incoming},
    client::conn::http2,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex, split},
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinSet,
};
use wire::google::bytestream::ReadResponse;

#[path = "../transport_pressure/frames.rs"]
mod frames;
use frames::{Frames, Side};

const WINDOW: u32 = 65_535;
const CONTROL: Duration = Duration::from_secs(5);

pub(super) fn envelope(message: &impl Message) -> Bytes {
    let mut wire = Vec::with_capacity(5 + message.encoded_len());
    wire.push(0);
    wire.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut wire).unwrap();
    Bytes::from(wire)
}

struct Session {
    address: SocketAddrV4,
    client: http2::SendRequest<Full<Bytes>>,
    outgoing: watch::Receiver<Side>,
    incoming: watch::Receiver<Side>,
    grant: mpsc::Sender<u32>,
    // Aborts the HTTP/2 driver and both relay tasks, including on panic.
    _tasks: JoinSet<()>,
}

impl Session {
    async fn connect(address: SocketAddrV4) -> Self {
        timeout(CONTROL, async {
            let socket = TcpStream::connect(address).await.unwrap();
            let (mut upstream_read, mut upstream_write) = socket.into_split();
            let (hyper, relay) = duplex(64 << 10);
            let (mut local_read, mut local_write) = split(relay);
            let (send, mut grants) = mpsc::channel::<u32>(3);
            let (sent, outgoing) = watch::channel(Side::default());
            let (received, incoming) = watch::channel(Side::default());
            let mut tasks = JoinSet::new();
            tasks.spawn(async move {
                let mut frames = Frames::outbound();
                let mut preface = [0; 24];
                local_read.read_exact(&mut preface).await.unwrap();
                assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
                upstream_write.write_all(&preface).await.unwrap();
                frames.feed(&preface);

                // SETTINGS_INITIAL_WINDOW_SIZE is a six-byte setting. Hyper
                // may omit its default value, so replace it or add it.
                let mut header = [0; 9];
                local_read.read_exact(&mut header).await.unwrap();
                assert_eq!(&header[3..], &[4, 0, 0, 0, 0, 0]);
                let size = frame_length(&header);
                assert!(size <= 60 && size.is_multiple_of(6));
                let mut settings = vec![0; size];
                local_read.read_exact(&mut settings).await.unwrap();
                if let Some(initial) = settings
                    .as_chunks_mut::<6>()
                    .0
                    .iter_mut()
                    .find(|s| s[..2] == [0, 4])
                {
                    assert_eq!(initial[2..], WINDOW.to_be_bytes());
                    initial[2..].fill(0);
                } else {
                    settings.extend_from_slice(&[0, 4, 0, 0, 0, 0]);
                    header[2] = settings.len() as u8;
                }
                upstream_write.write_all(&header).await.unwrap();
                upstream_write.write_all(&settings).await.unwrap();
                frames.feed(&header);
                frames.feed(&settings);

                let mut payload = vec![0; 16 << 10];
                loop {
                    tokio::select! {
                        id = grants.recv() => {
                            let Some(id) = id else { return };
                            let mut update = [0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0];
                            update[5..9].copy_from_slice(&id.to_be_bytes());
                            update[9..].copy_from_slice(&WINDOW.to_be_bytes());
                            upstream_write.write_all(&update).await.unwrap();
                            frames.feed(&update);
                        }
                        // read() is cancellation safe. Complete the frame
                        // before granting credit so bytes never interleave.
                        next = local_read.read(&mut header[..1]) => {
                            if next.unwrap() == 0 { return }
                            local_read.read_exact(&mut header[1..]).await.unwrap();
                            let len = frame_length(&header);
                            assert!(len <= payload.len());
                            local_read.read_exact(&mut payload[..len]).await.unwrap();
                            upstream_write.write_all(&header).await.unwrap();
                            upstream_write.write_all(&payload[..len]).await.unwrap();
                            frames.feed(&header);
                            frames.feed(&payload[..len]);
                        }
                    }
                    sent.send_if_modified(|side| update_side(side, frames.side));
                }
            });
            tasks.spawn(async move {
                let mut buffer = [0; 8192];
                let mut frames = Frames::default();
                loop {
                    let size = upstream_read.read(&mut buffer).await.unwrap();
                    if size == 0 {
                        return;
                    }
                    frames.feed(&buffer[..size]);
                    received.send_if_modified(|side| update_side(side, frames.side));
                    local_write.write_all(&buffer[..size]).await.unwrap();
                }
            });
            let (client, driver) = http2::Builder::new(TokioExecutor::new())
                .initial_stream_window_size(WINDOW)
                .adaptive_window(false)
                .handshake(TokioIo::new(hyper))
                .await
                .unwrap();
            tasks.spawn(async {
                driver.await.unwrap();
            });
            let mut session = Self {
                address,
                client,
                outgoing,
                incoming,
                grant: send,
                _tasks: tasks,
            };
            session
                .incoming
                .wait_for(|side| side.settings_ack)
                .await
                .unwrap();
            session
        })
        .await
        .expect("zero-stream-window handshake deadline")
    }

    async fn open(&mut self, blob: &Blob) -> Incoming {
        timeout(CONTROL, async {
            let response = self
                .client
                .send_request(
                    hyper::Request::post(format!("http://{}{}", self.address, scripted::READ_PATH))
                        .header("content-type", "application/grpc")
                        .header("te", "trailers")
                        .body(Full::new(envelope(&blob.request(0, 0))))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), 200);
            assert!(response.headers().get("grpc-status").is_none());
            response.into_body()
        })
        .await
        .expect("held cache hit did not send response headers")
    }
}

fn frame_length(header: &[u8; 9]) -> usize {
    u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize
}

fn update_side(previous: &mut Side, next: Side) -> bool {
    let changed = *previous != next;
    *previous = next;
    changed
}

async fn drain(body: Incoming, expected: &[u8]) {
    let collected = Limited::new(body, expected.len() + 1024)
        .collect()
        .await
        .expect("complete bounded old response");
    assert_eq!(
        collected.trailers().expect("gRPC trailers")["grpc-status"],
        "0"
    );
    let wire = collected.to_bytes();
    let mut cursor = wire.as_ref();
    let mut checked = 0;
    while !cursor.is_empty() {
        assert!(cursor.len() >= 5);
        assert_eq!(cursor[0], 0, "identity compression");
        let len = u32::from_be_bytes(cursor[1..5].try_into().unwrap()) as usize;
        let frame = ReadResponse::decode(&cursor[5..5 + len]).unwrap();
        assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
        let end = checked + frame.data.len();
        assert_eq!(expected.get(checked..end), Some(frame.data.as_ref()));
        checked = end;
        cursor = &cursor[5 + len..];
    }
    assert_eq!(checked, expected.len());
}

pub(super) async fn hold(
    address: SocketAddrV4,
    client: &Channel,
    metrics: SocketAddrV4,
    a: &Blob,
    b: &Blob,
) {
    let mut session = Session::connect(address).await;
    let before = real::counts(metrics).await;
    let left = session.open(a).await;
    let middle = session.open(a).await;
    let right = session.open(a).await;
    let cancelled = session.open(a).await;
    let held = |side: Side, count: usize| {
        for stream in &side.streams[..count] {
            assert_eq!(stream.headers, 1, "{stream:?}");
            assert_eq!(stream.data_frames, 0, "{stream:?}");
            assert!(!stream.end && stream.reset.is_none(), "{stream:?}");
        }
    };
    held(*session.incoming.borrow(), 4);
    assert_eq!(
        real::counts(metrics).await,
        before,
        "held hits avoid owner dispatch"
    );
    real::delta(metrics, 0, async {
        assert_eq!(
            read(client, a.request(0, 0), &[], READ).await,
            Code::ResourceExhausted
        );
    })
    .await;
    drop(cancelled);
    timeout(
        CONTROL,
        session
            .outgoing
            .wait_for(|side| side.streams[3].reset == Some(8)),
    )
    .await
    .expect("client reset deadline")
    .expect("client reset observed");

    // The normal transfer admission wait covers server processing of the
    // reset. Exactly one replacement read must succeed.
    real::delta(metrics, 1, exact(client, b, 0, 0, READ)).await;
    held(*session.incoming.borrow(), 3);

    timeout(READ, async {
        for id in [1, 3, 5] {
            session.grant.send(id).await.unwrap();
        }
        tokio::join!(
            drain(left, &a.bytes),
            drain(middle, &a.bytes),
            drain(right, &a.bytes)
        );
    })
    .await
    .expect("three evicted responses still drain with exact bytes and clean trailers");
}
