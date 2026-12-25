#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Live transport admission and complete recovery over synthetic loopback traffic.

#[path = "transport_pressure/frames.rs"]
mod frames;
#[path = "transport_pressure/h2.rs"]
mod h2;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use frames::SLOTS;
use h2::{Pending, Session};
use http_body_util::BodyExt;
use hyper::{
    Response,
    body::{Bytes, Incoming},
};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{
    fs::File,
    io::Read,
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tonic::{Code, transport::Endpoint};
use wire::build::bazel::remote::execution::v2::{
    self as api, content_addressable_storage_client::ContentAddressableStorageClient,
};

const EVENT: Duration = Duration::from_secs(5);
const START: Duration = Duration::from_secs(10);
const PARTIAL_BYTES: usize = 3 << 20;
const SEED_BYTES: usize = 2 << 20;
const READ: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const MISSING: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";

struct Seed {
    bytes: Vec<u8>,
    digest: api::Digest,
}

impl Seed {
    fn new() -> Self {
        let bytes = vec![19; SEED_BYTES];
        let digest = api::Digest {
            hash: format!("{:x}", Sha256::digest(&bytes)),
            size_bytes: SEED_BYTES as i64,
        };
        Self { bytes, digest }
    }

    fn batch(&self) -> Bytes {
        frame(&api::BatchReadBlobsRequest {
            digests: vec![self.digest.clone()],
            ..Default::default()
        })
    }

    async fn put(&self, service: &Service) {
        timeout(EVENT, async {
            let address = format!("http://{}", service.ready.address);
            let channel = Endpoint::from_shared(address)
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut client = ContentAddressableStorageClient::new(channel);
            let outcome = client
                .batch_update_blobs(api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(self.digest.clone()),
                        data: self.bytes.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let [reply] = outcome.responses.as_slice() else {
                panic!("expected one seed result");
            };
            assert_eq!(reply.digest.as_ref(), Some(&self.digest));
            assert_eq!(reply.status.as_ref().map_or(0, |status| status.code), 0);
        })
        .await
        .expect("seed RPC deadline");
    }

    async fn verify(&self, probe: &mut Session) {
        let presence = frame(&api::FindMissingBlobsRequest {
            blob_digests: vec![self.digest.clone()],
            ..Default::default()
        });
        let (status, data) = complete(probe, MISSING, presence).await;
        assert_eq!(status, Code::Ok);
        let present = api::FindMissingBlobsResponse::decode(message(&data)).unwrap();
        assert!(present.missing_blob_digests.is_empty());

        let (status, data) = complete(probe, BATCH, self.batch()).await;
        assert_eq!(status, Code::Ok);
        self.assert_readback(&data);
    }

    fn assert_readback(&self, data: &[u8]) {
        let read = api::BatchReadBlobsResponse::decode(message(data)).unwrap();
        let [reply] = read.responses.as_slice() else {
            panic!("expected one exact readback");
        };
        assert_eq!(reply.digest.as_ref(), Some(&self.digest));
        assert_eq!(reply.status.as_ref().map_or(0, |status| status.code), 0);
        assert_eq!(reply.compressor, 0);
        assert_eq!(reply.data.as_ref(), self.bytes);
    }
}

fn frame(body: &impl Message) -> Bytes {
    let mut result = Vec::with_capacity(5 + body.encoded_len());
    result.push(0);
    result.extend_from_slice(&(body.encoded_len() as u32).to_be_bytes());
    body.encode(&mut result).unwrap();
    result.into()
}

fn message(bytes: &[u8]) -> &[u8] {
    assert!(bytes.len() >= 5);
    assert_eq!(bytes[0], 0, "unexpected compression");
    let length = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
    assert_eq!(
        length,
        bytes.len() - 5,
        "expected exactly one complete frame"
    );
    &bytes[5..]
}

fn status(headers: &hyper::HeaderMap) -> Option<Code> {
    let mut codes = headers.get_all("grpc-status").iter();
    let first = codes
        .next()
        .map(|value| Code::from_i32(value.to_str().unwrap().parse().unwrap()));
    assert!(codes.next().is_none(), "duplicate gRPC status");
    first
}

async fn complete(session: &mut Session, path: &str, data: Bytes) -> (Code, Vec<u8>) {
    let mut pending = session.request(path, data, false).await;
    collect(pending.headers(path).await).await
}

async fn collect(reply: Response<Incoming>) -> (Code, Vec<u8>) {
    timeout(EVENT, async {
        let mut code = status(reply.headers());
        let mut body = reply.into_body();
        let mut bytes = Vec::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            if let Some(data) = frame.data_ref() {
                assert!(
                    data.len() <= SEED_BYTES + 4096 - bytes.len(),
                    "oversized probe response"
                );
                bytes.extend_from_slice(data);
            }
            if let Some(terminal) = frame.trailers_ref().and_then(status) {
                assert!(code.replace(terminal).is_none(), "multiple status sources");
            }
        }
        let code = code.expect("missing terminal gRPC status");
        if code != Code::Ok {
            assert!(bytes.is_empty(), "failed probe leaked response bytes");
        }
        (code, bytes)
    })
    .await
    .expect("probe body and trailers deadline")
}

async fn final_byte_recovery(service: &Running, seed: &Seed) {
    let address = service.address();
    let mut probe = Session::open(address, false).await;
    // Measure the framed length from an independently validated read so the
    // pressure window does not depend on optional protobuf field encodings.
    let (code, expected) = complete(&mut probe, BATCH, seed.batch()).await;
    assert_eq!(code, Code::Ok);
    seed.assert_readback(&expected);
    let prefix = expected.len() - 1;
    recovered(&mut probe, MISSING, Code::Ok).await;

    let mut blocked = Blocked::open(address).await;
    for _ in 0..SLOTS - 1 {
        blocked.enqueue(seed.batch()).await;
    }
    let mut sliced = Session::with_window(address, Some(prefix.try_into().unwrap())).await;
    let reply = sliced
        .request(BATCH, seed.batch(), false)
        .await
        .headers("one-byte-short response")
        .await;
    assert_eq!(status(reply.headers()), None);
    sliced
        .wait(EVENT, "all but the final DATA byte", |trace| {
            trace.received.streams[0].data_bytes >= prefix
        })
        .await;
    overloaded(&mut probe, MISSING).await;
    blocked.assert_blocked();
    let trace = sliced.trace();
    let received = trace.received.streams[0];
    assert_eq!(received.data_bytes, prefix);
    assert!(received.data_frames > 1, "expected HTTP/2 DATA slicing");
    assert_eq!(received.headers, 1, "premature trailers");
    assert!(!received.end && received.reset.is_none() && !trace.disconnected);
    assert_eq!(trace.sent.streams[0].window_updates, 0);

    // Polling this response returns stream credit. Keep all seven other
    // windows closed and recover the slot without a reset or disconnect.
    let (code, actual) = collect(reply).await;
    assert_eq!(code, Code::Ok);
    assert_eq!(actual, expected);
    let trace = sliced.trace();
    let received = trace.received.streams[0];
    assert_eq!(received.data_bytes, prefix + 1);
    assert_eq!(received.headers, 2, "missing terminal HEADERS");
    assert!(received.end && received.reset.is_none() && !trace.disconnected);
    assert!(trace.sent.streams[0].window_updates > 0);

    recovered(&mut probe, MISSING, Code::Ok).await;
    blocked.enqueue(seed.batch()).await;
    overloaded(&mut probe, MISSING).await;
    blocked.assert_blocked();
}

async fn overloaded(probe: &mut Session, path: &str) {
    // Neither an empty protobuf message nor EOF is sent. The overload
    // response has to be in the initial headers before any body consumption.
    let mut call = probe.request(path, Bytes::new(), true).await;
    let response = call.headers("body-free overload").await;
    assert_eq!(status(response.headers()), Some(Code::ResourceExhausted));
}

async fn recovered(probe: &mut Session, path: &str, expected: Code) {
    timeout(Duration::from_secs(6), async {
        for _ in 0..50 {
            let (status, _) = complete(probe, path, Bytes::from_static(&[0; 5])).await;
            if status == expected {
                return;
            }
            assert_eq!(status, Code::ResourceExhausted, "{path}");
            sleep(Duration::from_millis(20)).await;
        }
        panic!("{path}: admission did not recover after 50 probes");
    })
    .await
    .expect("admission recovery deadline");
}

struct Running {
    child: Service,
    pid: u32,
}

impl Running {
    fn address(&self) -> SocketAddrV4 {
        self.child.ready.address
    }

    fn sample(&self, role: &str, stage: &str) {
        let mut text = String::new();
        File::open(format!("/proc/{}/status", self.pid))
            .unwrap()
            .take(16 << 10)
            .read_to_string(&mut text)
            .unwrap();
        let kib = |field| {
            let line = text
                .lines()
                .find_map(|line| line.strip_prefix(field))
                .expect("process RSS field");
            let mut values = line.split_whitespace();
            let number: u64 = values.next().unwrap().parse().unwrap();
            assert_eq!(values.next(), Some("kB"));
            assert!(values.next().is_none());
            number
        };
        println!(
            "{}",
            serde_json::json!({
                "role": role, "stage": stage, "rssKiB": kib("VmRSS:"), "peakKiB": kib("VmHWM:")
            })
        );
    }
}

fn recorded_command(root: &TestRoot, name: &str) -> (Command, PathBuf) {
    let path = root.path().join(format!("{name}.pid"));
    // The shell records its own PID and execs in place. The fixture
    // supervisor owns and reaps that same direct child.
    let mut cmd = Command::new("/bin/sh");
    cmd.env_clear()
        .args([
            "-c",
            r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
            "admission-fixture",
        ])
        .arg(&path)
        .arg(env!("CARGO_BIN_EXE_forge-service"));
    (cmd, path)
}

fn start(root: &TestRoot, cmd: Command, pid_file: &Path) -> Running {
    let child = root
        .start(cmd, START)
        .expect("start admission fixture role");
    let pid = std::fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(child.ready.inventory.is_none());
    Running { child, pid }
}

fn owner(root: &TestRoot, name: &str) -> Running {
    let (mut cmd, pid) = recorded_command(root, name);
    cmd.arg(root.store(name).unwrap()).arg("0");
    start(root, cmd, &pid)
}

fn frontend(root: &TestRoot, owner: &Running) -> Running {
    let (mut cmd, pid) = recorded_command(root, "frontend");
    cmd.args(["frontend", &owner.address().port().to_string(), "0"]);
    start(root, cmd, &pid)
}

struct Partial {
    session: Session,
    calls: Vec<Pending>,
}

impl Partial {
    async fn open(address: SocketAddrV4, path: &str, fragment: Bytes) -> Self {
        let mut session = Session::open(address, false).await;
        let mut calls = Vec::new();
        for _ in 0..SLOTS / 2 {
            calls.push(session.request(path, fragment.clone(), true).await);
        }
        session
            .wait(EVENT, "all partial bodies reached the wire", |trace| {
                trace.sent.streams[..SLOTS / 2]
                    .iter()
                    .all(|stream| stream.data_bytes == PARTIAL_BYTES)
            })
            .await;
        let result = Self { session, calls };
        result.assert_pending();
        result
    }

    fn assert_pending(&self) {
        let trace = self.session.trace();
        for (sent, received) in trace.sent.streams[..SLOTS / 2]
            .iter()
            .zip(trace.received.streams)
        {
            assert_eq!(sent.data_bytes, PARTIAL_BYTES);
            assert!(!sent.end && sent.reset.is_none());
            assert_eq!(received.headers, 0);
            assert!(received.reset.is_none() && !received.end);
        }
        assert!(!trace.disconnected);
    }

    async fn cancel(mut self) {
        let open_bodies: Vec<_> = self.calls.drain(..).map(Pending::cancel).collect();
        self.session
            .wait(EVENT, "four sent CANCEL resets", |trace| {
                trace.sent.streams[..SLOTS / 2]
                    .iter()
                    .all(|stream| stream.reset == Some(8))
            })
            .await;
        assert!(
            self.session.trace().sent.streams[..SLOTS / 2]
                .iter()
                .all(|stream| !stream.end)
        );
        drop(open_bodies);
    }
}

struct Blocked {
    session: Session,
    responses: Vec<Response<Incoming>>,
}

impl Blocked {
    async fn open(address: SocketAddrV4) -> Self {
        Self {
            session: Session::open(address, true).await,
            responses: Vec::new(),
        }
    }

    async fn enqueue(&mut self, request: Bytes) {
        let mut pending = self.session.request(BATCH, request, false).await;
        let response = pending.headers("queued zero-window response").await;
        assert_eq!(status(response.headers()), None);
        self.responses.push(response);
    }

    fn assert_blocked(&self) {
        assert!(!self.session.trace().disconnected);
        let received = self.session.trace().received;
        for stream in &received.streams[..self.responses.len()] {
            assert_eq!(stream.headers, 1);
            assert!(stream.reset.is_none() && !stream.end);
        }
        self.assert_no_credit_or_data();
    }

    fn assert_no_credit_or_data(&self) {
        let trace = self.session.trace();
        for (sent, received) in trace.sent.streams[..self.responses.len()]
            .iter()
            .zip(trace.received.streams)
        {
            assert_eq!(
                (sent.window_updates, sent.reset),
                (0, None),
                "fixture released a held response"
            );
            assert_eq!(
                received.data_frames, 0,
                "peer sent DATA with no stream credit"
            );
        }
    }

    async fn full(&mut self, probe: &mut Session, request: Bytes) {
        for _ in 0..SLOTS {
            self.enqueue(request.clone()).await;
        }
        overloaded(probe, MISSING).await;
        self.assert_blocked();
    }
}

async fn cancellation(role: &str, service: &Running, seed: &Seed) {
    let address = service.address();
    let mut probe = Session::open(address, false).await;
    service.sample(role, "start");

    let mut fragment = vec![0; PARTIAL_BYTES];
    fragment[1..5].copy_from_slice(&(4_u32 << 20).to_be_bytes());
    let fragment = Bytes::from(fragment);
    let mut held = Vec::new();
    for (path, rejected) in [(BATCH, MISSING), (READ, READ)] {
        let (a, b) = tokio::join!(
            Partial::open(address, path, fragment.clone()),
            Partial::open(address, path, fragment.clone()),
        );
        held.extend([a, b]);
        overloaded(&mut probe, rejected).await;
    }
    for pair in &held {
        pair.assert_pending();
    }
    service.sample(role, "partial");
    for pair in held {
        pair.cancel().await;
    }
    recovered(&mut probe, MISSING, Code::Ok).await;
    recovered(&mut probe, READ, Code::InvalidArgument).await;

    let mut stalled = [Blocked::open(address).await, Blocked::open(address).await];
    let request = seed.batch();
    for i in 0..SLOTS {
        stalled[i % 2].enqueue(request.clone()).await;
    }
    overloaded(&mut probe, MISSING).await;
    for session in &stalled {
        session.assert_blocked();
    }
    service.sample(role, "stalled");
    // Drop the entire stalled connection, as a disconnected caller would.
    drop(stalled);
    recovered(&mut probe, MISSING, Code::Ok).await;
    seed.verify(&mut probe).await;
    service.sample(role, "recovered");
}

async fn drain(service: &Running, seed: &Seed, role: &str) {
    let address = service.address();
    let mut probe = Session::open(address, false).await;
    let mut blocked = Blocked::open(address).await;
    recovered(&mut probe, MISSING, Code::Ok).await;
    let start = Instant::now();
    timeout_at(start + Duration::from_secs(60), async {
        blocked.full(&mut probe, seed.batch()).await;
        blocked
            .session
            .wait(Duration::from_secs(60), role, |trace| trace.disconnected)
            .await;
    })
    .await
    .unwrap_or_else(|_| panic!("{role}: stalled connection survived the 60-second guard"));
    assert!(
        start.elapsed() >= Duration::from_secs(45),
        "{role}: connection closed before 45 seconds"
    );
    blocked.assert_no_credit_or_data();
    recovered(&mut probe, MISSING, Code::Ok).await;
    seed.verify(&mut probe).await;

    // A single successful probe would hide a partially leaked pool.
    let mut replacement = Blocked::open(address).await;
    replacement.full(&mut probe, seed.batch()).await;
}

#[tokio::test]
async fn partial_and_zero_window_requests_refuse_before_decode_and_recover() {
    let root = TestRoot::new().unwrap();
    let seed = Seed::new();
    let owner = owner(&root, "owner");
    seed.put(&owner.child).await;
    timeout(
        Duration::from_secs(90),
        cancellation("owner", &owner, &seed),
    )
    .await
    .expect("owner pressure fixture deadline");
    let frontend = frontend(&root, &owner);
    timeout(
        Duration::from_secs(90),
        cancellation("frontend", &frontend, &seed),
    )
    .await
    .expect("frontend pressure fixture deadline");
}

#[tokio::test]
async fn zero_window_connection_retires_without_losing_another_connection_or_a_slot() {
    let root = TestRoot::new().unwrap();
    let seed = Seed::new();
    let direct = owner(&root, "direct");
    let backend = owner(&root, "backend");
    seed.put(&direct.child).await;
    seed.put(&backend.child).await;
    let frontend = frontend(&root, &backend);
    // Use two independent stores so owner pressure cannot stand in for
    // frontend saturation. The two 45-second holds run concurrently.
    tokio::join!(
        drain(&direct, &seed, "owner"),
        drain(&frontend, &seed, "frontend")
    );
}

#[tokio::test]
async fn the_last_queued_data_byte_holds_the_admission_slot() {
    let root = TestRoot::new().unwrap();
    let seed = Seed::new();
    let direct = owner(&root, "direct");
    let backend = owner(&root, "backend");
    seed.put(&direct.child).await;
    seed.put(&backend.child).await;
    let frontend = frontend(&root, &backend);
    let (direct_result, frontend_result) = tokio::join!(
        timeout(Duration::from_secs(35), final_byte_recovery(&direct, &seed)),
        timeout(
            Duration::from_secs(35),
            final_byte_recovery(&frontend, &seed)
        ),
    );
    direct_result.expect("owner final-byte fixture deadline");
    frontend_result.expect("frontend final-byte fixture deadline");
}
