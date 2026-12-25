use super::*;
use frames::{Flow, Observed, Trace};
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::BoxBody};
use hyper::{
    Request as HttpRequest, Response as HttpResponse,
    body::{Bytes, Frame, Incoming},
    client::conn::http2 as client_http2,
    server::conn::http2 as server_http2,
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep},
};
use tonic::Code;
use wire::google::bytestream::{ReadResponse, WriteResponse};

const HEADERS: Duration = Duration::from_secs(8);
const RELEASE: Duration = Duration::from_secs(2);

fn encode(message: &impl Message) -> Bytes {
    let mut wire = Vec::with_capacity(5 + message.encoded_len());
    wire.push(0);
    wire.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
    message.encode(&mut wire).unwrap();
    wire.into()
}

async fn observe(
    query: &mut watch::Receiver<Flow>,
    deadline: Duration,
    label: &str,
    check: impl Fn(&Flow) -> bool,
) {
    timeout(deadline, query.wait_for(check))
        .await
        .unwrap_or_else(|_| panic!("{label}: timed out"))
        .unwrap_or_else(|_| panic!("{label}: transport closed"));
}

async fn range(channel: &Channel, large: &Blob) -> Result<(), Status> {
    // Check refusal before comparing any bytes. A failed pressure probe must
    // never have returned a data message.
    timeout(RPC, async {
        let mut stream = Stream::new(channel.clone())
            .read(request(large.read(65_534, 65_539)))
            .await?
            .into_inner();
        let expected = &large.bytes[65_534..131_073];
        let mut checked = 0;
        loop {
            match stream.message().await {
                Ok(Some(frame)) => {
                    let end = checked + frame.data.len();
                    assert_eq!(expected.get(checked..end), Some(frame.data.as_ref()));
                    checked = end;
                }
                Ok(None) => {
                    assert_eq!(checked, expected.len());
                    return Ok(());
                }
                Err(status) => {
                    assert_eq!(checked, 0);
                    return Err(status);
                }
            }
        }
    })
    .await
    .expect("range deadline")
}

#[derive(Debug, PartialEq, Eq)]
enum ZeroWindowRead {
    Parked,
    TerminalTrailers,
}

fn zero_window_read(stream: &frames::Stream) -> Option<ZeroWindowRead> {
    if stream.data != 0 || stream.reset.is_some() {
        return None;
    }
    match (stream.headers, stream.end) {
        (1, false) => Some(ZeroWindowRead::Parked),
        (2, true) => Some(ZeroWindowRead::TerminalTrailers),
        _ => None,
    }
}

fn deadline_trailers(trailers: &hyper::HeaderMap) -> bool {
    let statuses = trailers.get_all("grpc-status");
    let mut codes = statuses.iter();
    codes.next().is_some_and(|value| value.as_bytes() == b"4") && codes.next().is_none()
}

#[test]
fn zero_window_reads_accept_only_parked_or_clean_deadline_paths() {
    let parked = frames::Stream {
        headers: 1,
        ..Default::default()
    };
    let terminal = frames::Stream {
        headers: 2,
        end: true,
        ..Default::default()
    };
    assert_eq!(zero_window_read(&parked), Some(ZeroWindowRead::Parked));
    assert_eq!(
        zero_window_read(&terminal),
        Some(ZeroWindowRead::TerminalTrailers)
    );
    for invalid in [
        frames::Stream {
            end: true,
            ..parked
        },
        frames::Stream {
            end: false,
            ..terminal
        },
        frames::Stream {
            headers: 3,
            ..terminal
        },
        frames::Stream {
            data: 1,
            ..terminal
        },
        frames::Stream {
            reset: Some(8),
            ..terminal
        },
    ] {
        assert_eq!(zero_window_read(&invalid), None, "{invalid:?}");
    }

    let mut trailers = hyper::HeaderMap::new();
    assert!(!deadline_trailers(&trailers));
    for invalid in ["0", "1", "04", "4, 0"] {
        trailers.insert("grpc-status", invalid.parse().unwrap());
        assert!(!deadline_trailers(&trailers), "{invalid}");
    }
    trailers.insert("grpc-status", "4".parse().unwrap());
    assert!(deadline_trailers(&trailers));
    trailers.append("grpc-status", "0".parse().unwrap());
    assert!(!deadline_trailers(&trailers));
}

async fn stall_response_credit(proxy: bool) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("stalled-owner").unwrap();
    let work = root.store("stateless").unwrap();
    let owner = storage(&root, &dir, 0);
    let front = proxy.then(|| frontend(&root, &work, owner.ready.address.port()));
    let address = front.as_ref().unwrap_or(&owner).ready.address;
    let direct = connect(owner.ready.address).await;
    let probe = connect(address).await;
    let large = Blob::large();
    upload(&direct, &large, "seed-range", false).await.unwrap();
    let big = Blob::new(vec![42; 2 << 20]);
    let items = rpc(Cas::new(direct.clone()).batch_update_blobs(request(
        api::BatchUpdateBlobsRequest {
            requests: vec![big.put()],
            ..Default::default()
        },
    )))
    .await
    .unwrap()
    .responses;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].digest.as_ref(), Some(&big.digest));
    assert_eq!(items[0].status.as_ref().map_or(0, |status| status.code), 0);

    let socket = timeout(RPC, TcpStream::connect(address))
        .await
        .unwrap()
        .unwrap();
    let (socket, mut trace) = Observed::new(socket, true);
    let (mut client, driver) = timeout(
        RPC,
        client_http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(0)
            .adaptive_window(false)
            .handshake(TokioIo::new(socket)),
    )
    .await
    .unwrap()
    .unwrap();
    let driver = Abort(tokio::spawn(driver));
    observe(
        &mut trace.received,
        RPC,
        "client SETTINGS acknowledgement",
        |flow| flow.ack,
    )
    .await;
    assert_eq!(trace.sent.borrow().initial_window, Some(0));

    let requests = (0..4)
        .map(|_| {
            client.send_request(
                HttpRequest::post(format!("http://{address}{READ_PATH}"))
                    .header("content-type", "application/grpc")
                    .header("te", "trailers")
                    .body(Full::new(encode(&big.read(0, 0))))
                    .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let mut held = timeout(HEADERS, async {
        let mut held = Vec::with_capacity(4);
        for request in requests {
            let response = request.await.unwrap();
            assert_eq!(response.status(), 200);
            assert!(response.headers().get("grpc-status").is_none());
            held.push(response.into_body());
        }
        held
    })
    .await
    .expect("four zero-window response headers");
    assert_eq!(
        range(&probe, &large).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    let flow = trace.received.borrow().clone();
    assert!(flow.open);
    for stream in &flow.streams[..4] {
        assert_eq!(
            zero_window_read(stream),
            Some(ZeroWindowRead::Parked),
            "{stream:?}"
        );
    }

    sleep(Duration::from_secs(31)).await;
    // Recover on another connection while keeping every blocked body and
    // the original HTTP/2 driver alive. Do not grant credit or cancel reads.
    timeout(RPC, async {
        range(&probe, &large).await.unwrap();
        let flow = trace.received.borrow().clone();
        assert!(flow.open);
        for (stream, body) in flow.streams[..4].iter().zip(&mut held) {
            match zero_window_read(stream) {
                Some(ZeroWindowRead::Parked) => {}
                Some(ZeroWindowRead::TerminalTrailers) => {
                    // HTTP/2 does not charge HEADERS to the DATA window.
                    let trailers = body
                        .frame()
                        .await
                        .expect("missing deadline trailers")
                        .expect("failed to decode deadline trailers")
                        .into_trailers()
                        .expect("unexpected DATA in a zero-window response");
                    assert!(deadline_trailers(&trailers), "{trailers:?}");
                    assert!(body.frame().await.is_none(), "extra frames after deadline");
                }
                None => panic!("invalid zero-window response: {stream:?}"),
            }
        }
    })
    .await
    .expect("exact range recovery and deadline trailer verification");
    drop((held, client, probe, direct, driver));
    if let Some(front) = front {
        stop(front);
    }
    stop(owner);
    empty_work(&work);
}

struct Abort<T>(JoinHandle<T>);

impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Body = BoxBody<Bytes, Infallible>;

fn successful(message: &impl Message) -> HttpResponse<Body> {
    let mut trailers = hyper::HeaderMap::new();
    trailers.insert("grpc-status", "0".parse().unwrap());
    let frames = tokio_stream::iter([
        Ok(Frame::data(encode(message))),
        Ok(Frame::trailers(trailers)),
    ]);
    HttpResponse::builder()
        .header("content-type", "application/grpc")
        .body(StreamBody::new(frames).boxed())
        .unwrap()
}

fn busy(details: &'static str) -> HttpResponse<Body> {
    HttpResponse::builder()
        .header("content-type", "application/grpc")
        .header("grpc-status", "8")
        .header("grpc-message", details)
        .body(Full::new(Bytes::new()).boxed())
        .unwrap()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Read,
    Upload,
    Unary,
}

impl Kind {
    fn path(self) -> &'static str {
        match self {
            Self::Read => READ_PATH,
            Self::Upload => WRITE_PATH,
            Self::Unary => PUT_PATH,
        }
    }

    fn queue_full(self) -> &'static str {
        match self {
            Self::Read => "owner read queue full",
            Self::Upload => "owner upload queue full",
            Self::Unary => "owner unary queue full",
        }
    }
}

struct Seen {
    index: usize,
    kind: Kind,
    body: Incoming,
    read_release: Option<oneshot::Sender<()>>,
}

struct Peer {
    address: SocketAddrV4,
    reports: mpsc::Receiver<Trace>,
    seen: mpsc::Receiver<Seen>,
    accepted_connections: Arc<AtomicUsize>,
    retired_requests: Arc<AtomicUsize>,
    recovered_requests: Arc<AtomicUsize>,
    _driver: Abort<()>,
}

impl Peer {
    async fn listen() -> Self {
        let (listener, address) = listen().await;
        let (reports, report) = mpsc::channel(2);
        let (seen, receiver) = mpsc::channel(16);
        let retired_requests = Arc::new(AtomicUsize::new(0));
        let recovered_requests = Arc::new(AtomicUsize::new(0));
        let accepted_connections = Arc::new(AtomicUsize::new(0));
        let accepted = Arc::clone(&accepted_connections);
        let retirement = Arc::clone(&retired_requests);
        let recovery = Arc::clone(&recovered_requests);

        let server = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            for index in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                accepted.fetch_add(1, Ordering::SeqCst);
                let (socket, trace) = Observed::new(socket, false);
                reports.send(trace).await.unwrap();
                if index == 0 {
                    let service = stalled_owner(seen.clone(), Arc::clone(&retirement));
                    sessions.spawn(async move {
                        let _result = server_http2::Builder::new(TokioExecutor::new())
                            .initial_stream_window_size(0)
                            .adaptive_window(false)
                            .serve_connection(TokioIo::new(socket), service)
                            .await;
                    });
                } else {
                    let recovery = Arc::clone(&recovery);
                    sessions.spawn(async move {
                        let service = service_fn(move |request| {
                            recovered_owner(Arc::clone(&recovery), request)
                        });
                        server_http2::Builder::new(TokioExecutor::new())
                            .initial_stream_window_size(65_535)
                            .serve_connection(TokioIo::new(socket), service)
                            .await
                            .unwrap();
                    });
                }
            }
            if listener.accept().await.is_ok() {
                accepted.fetch_add(1, Ordering::SeqCst);
            }
        });

        Self {
            address,
            reports: report,
            seen: receiver,
            accepted_connections,
            retired_requests,
            recovered_requests,
            _driver: Abort(server),
        }
    }

    async fn trace(&mut self) -> Trace {
        timeout(RPC, self.reports.recv())
            .await
            .expect("owner connection deadline")
            .unwrap()
    }

    async fn next(&mut self, kind: Kind) -> Seen {
        let event = timeout(RPC, self.seen.recv())
            .await
            .expect("owner dispatch deadline")
            .unwrap();
        assert_eq!(event.kind, kind);
        event
    }
}

fn stalled_owner(
    events: mpsc::Sender<Seen>,
    calls: Arc<AtomicUsize>,
) -> impl hyper::service::Service<
    HttpRequest<Incoming>,
    Response = HttpResponse<Body>,
    Error = Infallible,
    Future: Send,
> + Send {
    let tally = [
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    ];
    service_fn(move |request: HttpRequest<Incoming>| {
        let kind = match request.uri().path() {
            READ_PATH => Kind::Read,
            WRITE_PATH => Kind::Upload,
            PUT_PATH => Kind::Unary,
            path => panic!("unexpected request to stalled owner: {path}"),
        };
        let index = calls.fetch_add(1, Ordering::SeqCst);
        let number = tally[kind as usize].fetch_add(1, Ordering::SeqCst);
        let (read_release, release) = if kind == Kind::Read && (1..=4).contains(&number) {
            let (tx, rx) = oneshot::channel();
            (Some(tx), Some(rx))
        } else {
            (None, None)
        };
        events
            .try_send(Seen {
                index,
                kind,
                body: request.into_body(),
                read_release,
            })
            .unwrap();
        async move {
            if let Some(release) = release {
                timeout(RPC, release)
                    .await
                    .expect("release owner Read wave")
                    .unwrap();
            }
            let response = if kind == Kind::Read {
                successful(&ReadResponse {
                    data: Bytes::from_static(b"stored"),
                })
            } else if number < 4 {
                busy("owner busy")
            } else {
                busy("owner resumed")
            };
            Ok(response)
        }
    })
}

fn decode<T: Message + Default>(wire: &Bytes) -> T {
    assert!(wire.len() >= 5);
    assert_eq!(wire[0], 0);
    assert_eq!(
        u32::from_be_bytes(wire[1..5].try_into().unwrap()) as usize,
        wire.len() - 5
    );
    T::decode(&wire[5..]).unwrap()
}

async fn recovered_owner(
    calls: Arc<AtomicUsize>,
    request: HttpRequest<Incoming>,
) -> Result<HttpResponse<Body>, Infallible> {
    let index = calls.fetch_add(1, Ordering::SeqCst);
    let kind = [Kind::Read, Kind::Upload, Kind::Unary, Kind::Read][index];
    assert_eq!(request.uri().path(), kind.path());
    let data = timeout(RPC, Limited::new(request.into_body(), 1024).collect())
        .await
        .expect("recovered owner request deadline")
        .unwrap()
        .to_bytes();
    let small = Blob::new(b"stored");
    let response = match kind {
        Kind::Read => {
            assert_eq!(decode::<ReadRequest>(&data), small.read(0, 0));
            successful(&ReadResponse {
                data: Bytes::from_static(b"stored"),
            })
        }
        Kind::Upload => {
            let item = decode::<WriteRequest>(&data);
            assert_eq!(item.resource_name, small.upload("recovered"));
            assert_eq!(item.write_offset, 0);
            assert!(item.finish_write);
            assert_eq!(item.data, small.bytes);
            successful(&WriteResponse {
                committed_size: small.digest.size_bytes,
            })
        }
        Kind::Unary => {
            let batch = decode::<api::BatchUpdateBlobsRequest>(&data);
            assert_eq!(batch.requests, [small.put()]);
            successful(&api::BatchUpdateBlobsResponse {
                responses: vec![api::batch_update_blobs_response::Response {
                    digest: Some(small.digest),
                    status: Some(wire::google::rpc::Status::default()),
                }],
            })
        }
    };
    Ok(response)
}

async fn before_dispatch_retry<T, F, Fut>(kind: Kind, mut call: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let until = Instant::now() + RELEASE;
    loop {
        match call().await {
            Err(status)
                if Instant::now() < until
                    && status.code() == Code::ResourceExhausted
                    && status.message() == kind.queue_full() =>
            {
                sleep(Duration::from_millis(20)).await;
            }
            result => return result,
        }
    }
}

fn refused<T: std::fmt::Debug>(result: Result<T, Status>, details: &str) {
    let status = result.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), details);
}

async fn still_held(trace: &mut Trace, items: &[Seen]) {
    observe(
        &mut trace.sent,
        RPC,
        "early responses ended on the wire",
        |flow| items.iter().all(|item| flow.streams[item.index].end),
    )
    .await;
    let wire = trace.received.borrow();
    let outgoing = trace.sent.borrow();
    assert!(wire.open && outgoing.open);
    for item in items {
        let read = wire.streams[item.index];
        assert_eq!(read.headers, 1, "stream {}: {read:?}", item.index);
        assert_eq!(read.data, 0, "stream {}: {read:?}", item.index);
        assert!(
            !read.end && read.reset.is_none(),
            "stream {}: {read:?}",
            item.index
        );
        assert!(
            outgoing.streams[item.index].end,
            "response has not ended: {}",
            item.index
        );
        assert!(
            outgoing.streams[item.index].reset.is_none(),
            "owner reset too early: {}",
            item.index
        );
    }
}

async fn reset(items: Vec<Seen>, trace: &mut Trace, skip_closed: bool) {
    let active: Vec<_> = items
        .iter()
        .filter_map(|item| {
            let open = {
                let received = trace.received.borrow();
                let out = trace.sent.borrow();
                !received.streams[item.index].end
                    && received.streams[item.index].reset.is_none()
                    && out.streams[item.index].reset.is_none()
            };
            assert!(
                open || skip_closed,
                "expected an open request {}",
                item.index
            );
            open.then_some(item.index)
        })
        .collect();
    // Once the response has ended, dropping Hyper's last handle to the
    // request sends RST_STREAM(NO_ERROR). It releases the same send-side
    // resources as the Node fixture's explicit CANCEL reset.
    for item in items {
        drop(item.body);
    }
    observe(&mut trace.sent, STOP, "owner stream resets", |flow| {
        active
            .iter()
            .all(|&index| matches!(flow.streams[index].reset, Some(0 | 8)))
    })
    .await;
}

async fn early_rejection() {
    let root = TestRoot::new().unwrap();
    let work = root.store("stateless").unwrap();
    let mut peer = Peer::listen().await;
    let front = frontend(&root, &work, peer.address.port());
    let client = connect(front.ready.address).await;
    let read_blob = Blob::new(b"stored");
    let large = Blob::large();
    let batch = Blob::new(vec![42; 3 << 20]);
    let read = || read_exact(&client, read_blob.read(0, 0), &read_blob.bytes);
    let write = |id| upload(&client, &large, id, false);
    let put = || async {
        rpc(
            Cas::new(client.clone()).batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                requests: vec![batch.put()],
                ..Default::default()
            })),
        )
        .await
    };

    let started = Instant::now();
    read().await.unwrap();
    let mut trace = peer.trace().await;
    observe(
        &mut trace.received,
        RPC,
        "owner SETTINGS acknowledgement",
        |flow| flow.ack,
    )
    .await;
    assert_eq!(trace.sent.borrow().initial_window, Some(0));
    let mut reads = vec![peer.next(Kind::Read).await];

    let mut uploads = Vec::with_capacity(4);
    let mut tasks = JoinSet::new();
    for id in ["upload-0", "upload-1", "upload-2", "upload-3"] {
        let client = client.clone();
        let large = Blob::large();
        tasks.spawn(async move { refused(upload(&client, &large, id, false).await, "owner busy") });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
        uploads.push(peer.next(Kind::Upload).await);
    }
    assert_eq!(uploads.len(), 4);

    let mut wave = JoinSet::new();
    for _ in 0..4 {
        let client = client.clone();
        let request = read_blob.read(0, 0);
        wave.spawn(async move { read_exact(&client, request, b"stored").await.unwrap() });
    }
    for _ in 0..4 {
        reads.push(peer.next(Kind::Read).await);
    }
    for item in &mut reads[1..] {
        item.read_release.take().unwrap().send(()).unwrap();
    }
    while let Some(result) = wave.join_next().await {
        result.unwrap();
    }
    assert_eq!(reads.len(), 5);
    still_held(&mut trace, &uploads).await;
    refused(write("refused-upload").await, Kind::Upload.queue_full());
    assert_eq!(peer.retired_requests.load(Ordering::SeqCst), 9);

    reset(uploads, &mut trace, false).await;
    before_dispatch_retry(Kind::Read, read).await.unwrap();
    reads.push(peer.next(Kind::Read).await);
    refused(
        before_dispatch_retry(Kind::Upload, || write("reset-upload")).await,
        "owner resumed",
    );
    let retained_upload = peer.next(Kind::Upload).await;

    let mut batches = Vec::with_capacity(4);
    for _ in 0..4 {
        refused(put().await, "owner busy");
        batches.push(peer.next(Kind::Unary).await);
    }
    still_held(&mut trace, &batches).await;
    refused(put().await, Kind::Unary.queue_full());
    assert_eq!(peer.retired_requests.load(Ordering::SeqCst), 15);
    reset(batches, &mut trace, false).await;
    before_dispatch_retry(Kind::Read, read).await.unwrap();
    reads.push(peer.next(Kind::Read).await);
    refused(
        before_dispatch_retry(Kind::Unary, put).await,
        "owner resumed",
    );
    let retained_batch = peer.next(Kind::Unary).await;

    let prior = reads.len();
    reset(reads, &mut trace, true).await;
    let mut retained_reads = Vec::with_capacity(8);
    for _ in 0..8 {
        before_dispatch_retry(Kind::Read, read).await.unwrap();
        retained_reads.push(peer.next(Kind::Read).await);
    }
    still_held(&mut trace, &retained_reads).await;
    refused(read().await, Kind::Read.queue_full());
    assert_eq!(
        peer.retired_requests.load(Ordering::SeqCst),
        5 + 5 + prior + 8
    );
    reset(retained_reads, &mut trace, false).await;
    before_dispatch_retry(Kind::Read, read).await.unwrap();
    // Every request after the warm-up held its body at zero stream credit.
    assert!(
        trace.received.borrow().streams[1..]
            .iter()
            .all(|stream| stream.data == 0)
    );

    let mut all = vec![retained_upload, retained_batch, peer.next(Kind::Read).await];
    for id in ["retire-1", "retire-2", "retire-3"] {
        refused(
            before_dispatch_retry(Kind::Upload, || write(id)).await,
            "owner resumed",
        );
        all.push(peer.next(Kind::Upload).await);
        refused(
            before_dispatch_retry(Kind::Unary, put).await,
            "owner resumed",
        );
        all.push(peer.next(Kind::Unary).await);
    }
    for _ in 0..7 {
        before_dispatch_retry(Kind::Read, read).await.unwrap();
        all.push(peer.next(Kind::Read).await);
    }
    refused(
        write("final-refused-upload").await,
        Kind::Upload.queue_full(),
    );
    refused(put().await, Kind::Unary.queue_full());
    refused(read().await, Kind::Read.queue_full());
    assert_eq!(all.len(), 16);
    still_held(&mut trace, &all).await;
    observe(
        &mut trace.received,
        Duration::from_secs(52),
        "idle owner connection retirement",
        |flow| !flow.open,
    )
    .await;
    assert!(
        started.elapsed() >= Duration::from_secs(45),
        "premature owner disconnect"
    );
    assert_eq!(
        peer.retired_requests.load(Ordering::SeqCst),
        8 + 8 + prior + 16
    );
    assert!(
        trace.received.borrow().streams[1..]
            .iter()
            .all(|stream| stream.data == 0)
    );
    // Each retained body must terminate when its connection dies, without
    // delivering the queued request or waiting for individual stream resets.
    timeout(STOP, async {
        for mut item in all {
            match item.body.frame().await {
                None | Some(Err(_)) => {}
                Some(Ok(frame)) => panic!("retired request received a frame: {frame:?}"),
            }
        }
    })
    .await
    .expect("all sixteen owner request bodies must close");

    before_dispatch_retry(Kind::Read, read).await.unwrap();
    let recovered = peer.trace().await;
    before_dispatch_retry(Kind::Upload, || {
        upload(&client, &read_blob, "recovered", false)
    })
    .await
    .unwrap();
    let result = before_dispatch_retry(Kind::Unary, || async {
        rpc(
            Cas::new(client.clone()).batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                requests: vec![read_blob.put()],
                ..Default::default()
            })),
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(result.responses.len(), 1);
    assert_eq!(result.responses[0].digest.as_ref(), Some(&read_blob.digest));
    assert_eq!(result.responses[0].status.as_ref().unwrap().code, 0);
    read().await.unwrap();
    assert!(recovered.received.borrow().open);
    drop(client);
    stop(front);
    assert_eq!(peer.recovered_requests.load(Ordering::SeqCst), 4);
    assert_eq!(peer.accepted_connections.load(Ordering::SeqCst), 2);
    empty_work(&work);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_window_capacity_recovers_in_both_directions() {
    // Overlap the two 31-second response waits with the 45-second owner
    // connection retirement check, as in the original fixture.
    tokio::join!(
        stall_response_credit(false),
        stall_response_credit(true),
        early_rejection()
    );
}
