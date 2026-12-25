use super::{Blob, Client, EXIT, FRAME, START, http};
use crate::{
    cas_dir::Dir,
    growth_process::Process,
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use rustix::process::{Signal, pidfd_send_signal};
use std::{
    collections::BTreeMap,
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    os::fd::OwnedFd,
    os::unix::fs::PermissionsExt,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{Code, Request, Response, Status, codegen::BoxStream, transport::Server};

const READ: Duration = Duration::from_secs(10);
const EVENT: Duration = Duration::from_secs(4);
const STOP: Duration = Duration::from_secs(3);
const METRICS_READ: Duration = Duration::from_secs(5);
const METRICS_CANCEL: Duration = Duration::from_secs(3);
const SIZE: usize = FRAME + 19;
const FIELDS: [&str; 8] = [
    "resident_bytes",
    "resident_keys",
    "hits_total",
    "misses_total",
    "verified_fills_total",
    "failures_total",
    "evictions_total",
    "coalesced_joins_total",
];

#[derive(Clone, Copy)]
enum Behavior {
    Good,
    Missing,
    Corrupt,
    Held,
    HeldAfterFrame,
}

struct Source {
    bytes: Arc<[u8]>,
    behavior: Behavior,
    full: usize,
    partial: usize,
}

struct Held {
    name: String,
    frames: mpsc::Sender<Result<ReadResponse, Status>>,
}

impl Held {
    fn finish(self, bytes: &[u8]) {
        for frame in frames(bytes) {
            self.frames.try_send(frame).expect("bounded fixture frame");
        }
    }

    async fn cancelled(&self) {
        self.cancelled_within(EVENT).await;
    }

    async fn cancelled_within(&self, deadline: Duration) {
        timeout(deadline, self.frames.closed())
            .await
            .expect("cancelled readers left owner work running");
    }

    fn fail(self, error: Status) {
        self.frames
            .try_send(Err(error))
            .expect("send fixture trailers");
    }
}

fn frames(bytes: &[u8]) -> impl Iterator<Item = Result<ReadResponse, Status>> + '_ {
    bytes.chunks(FRAME).map(|part| {
        Ok(ReadResponse {
            data: hyper::body::Bytes::copy_from_slice(part),
        })
    })
}

#[derive(Clone)]
struct Peer {
    sources: Arc<Mutex<BTreeMap<String, Source>>>,
    holds: mpsc::Sender<Held>,
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let request = request.into_inner();
        assert_eq!(request.read_offset, 0);
        let mut sources = self.sources.lock().unwrap();
        let source = sources
            .get_mut(&request.resource_name)
            .expect("known synthetic resource");
        let limit = usize::try_from(request.read_limit).unwrap();
        let partial = limit != 0 && limit < source.bytes.len();
        if partial {
            source.partial += 1;
        } else {
            source.full += 1;
        }
        let (send, receive) = mpsc::channel(3);
        match (partial, source.behavior) {
            (_, Behavior::Missing) => return Err(Status::not_found("fixture miss")),
            (false, Behavior::Held | Behavior::HeldAfterFrame) => {
                if matches!(source.behavior, Behavior::HeldAfterFrame) {
                    send.try_send(frames(&source.bytes).next().unwrap())
                        .unwrap();
                }
                assert!(
                    self.holds
                        .try_send(Held {
                            name: request.resource_name,
                            frames: send
                        })
                        .is_ok()
                );
            }
            _ => {
                let good = if partial {
                    &source.bytes[..limit]
                } else {
                    &source.bytes
                };
                let corrupt;
                let bytes = if matches!(source.behavior, Behavior::Corrupt) {
                    corrupt = vec![0; good.len()];
                    corrupt.as_slice()
                } else {
                    good
                };
                for frame in frames(bytes) {
                    send.try_send(frame).unwrap();
                }
            }
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(receive))))
    }
}

struct Stub {
    address: SocketAddrV4,
    sources: Arc<Mutex<BTreeMap<String, Source>>>,
    holds: mpsc::Receiver<Held>,
    driver: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Stub {
    async fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let std::net::SocketAddr::V4(address) = listener.local_addr().unwrap() else {
            unreachable!()
        };
        let (tx, holds) = mpsc::channel(16);
        let sources = Arc::new(Mutex::new(BTreeMap::new()));
        let peer = Peer {
            sources: Arc::clone(&sources),
            holds: tx,
        };
        let driver = tokio::spawn(
            Server::builder()
                .add_service(ByteStreamServer::new(peer))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        Self {
            address,
            sources,
            holds,
            driver,
        }
    }

    fn add(&self, blob: &Blob, behavior: Behavior) {
        let mut sources = self.sources.lock().unwrap();
        assert!(
            sources
                .insert(
                    blob.resource(),
                    Source {
                        bytes: Arc::from(blob.bytes.as_slice()),
                        behavior,
                        full: 0,
                        partial: 0,
                    }
                )
                .is_none()
        );
    }

    fn release(&self, blob: &Blob) {
        self.sources
            .lock()
            .unwrap()
            .get_mut(&blob.resource())
            .unwrap()
            .behavior = Behavior::Good;
    }

    fn calls(&self, blob: &Blob) -> (usize, usize) {
        let sources = self.sources.lock().unwrap();
        let source = &sources[&blob.resource()];
        (source.full, source.partial)
    }

    async fn held(&mut self, blob: &Blob) -> Held {
        self.held_within(blob, EVENT).await
    }

    async fn held_within(&mut self, blob: &Blob, deadline: Duration) -> Held {
        let held = timeout(deadline, self.holds.recv())
            .await
            .expect("read did not reach stub")
            .unwrap();
        assert_eq!(held.name, blob.resource());
        held
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

fn test_dir() -> Arc<Dir> {
    let dir = Dir::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    Arc::new(dir)
}

fn frontend_cmd(stub: &Stub, root: &Dir, pid_file: &str, settings: &[(&str, &str)]) -> Command {
    let mut command = super::command_recording_pid(&root.0.join(pid_file));
    command
        .current_dir(&root.0)
        .args(["frontend", &stub.address.port().to_string(), "0"])
        .envs(settings.iter().copied());
    command
}

struct Frontend {
    child: Process,
    pidfd: OwnedFd,
    address: SocketAddrV4,
    metrics: Option<SocketAddrV4>,
}

fn endpoint(text: &str) -> SocketAddrV4 {
    let address: SocketAddrV4 = text.parse().unwrap();
    assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);
    address
}

impl Frontend {
    async fn start(stub: &Stub, settings: &[(&str, &str)]) -> Self {
        let root = test_dir();
        let pid_file = "frontend.pid";
        let child = Process::start(
            &root,
            "telemetry-frontend",
            frontend_cmd(stub, &root, pid_file, settings),
        );
        let line = timeout(START, async {
            loop {
                if let Some(exit) = child.try_output() {
                    panic!("frontend exited before readiness: {exit:?}");
                }
                let output = child.stdout();
                if let Some(end) = output.iter().position(|&byte| byte == b'\n') {
                    break String::from_utf8(output[..end].to_vec()).unwrap();
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("frontend readiness: {}", child.stderr()));
        let (grpc, metrics) = line
            .split_once(" metrics=")
            .map_or((line.as_str(), None), |(grpc, metrics)| {
                (grpc, Some(endpoint(metrics)))
            });
        let address = endpoint(grpc);
        assert_eq!(
            metrics.is_some(),
            settings
                .iter()
                .any(|(key, _)| *key == "FORGE_FRONTEND_METRICS_PORT")
        );
        assert_ne!(metrics, Some(address));
        let (_, pidfd) = super::owned_pid(&root.0.join(pid_file));
        Self {
            child,
            pidfd,
            address,
            metrics,
        }
    }

    async fn stop(self) {
        pidfd_send_signal(&self.pidfd, Signal::TERM).unwrap();
        let exit = tokio::task::spawn_blocking(move || self.child.wait(STOP))
            .await
            .unwrap();
        assert!(exit.status.success(), "{exit:?}");
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Counts([u64; 8]);

impl Counts {
    async fn sample(metrics: SocketAddrV4) -> Self {
        Self::parse(&http::scrape(metrics).await)
    }

    async fn during_churn(metrics: SocketAddrV4) -> Self {
        Self::parse(&http::scrape_while_busy(metrics).await)
    }

    fn parse(body: &str) -> Self {
        assert!(
            body.ends_with('\n'),
            "RAM exposition must end with a newline"
        );
        let mut lines = body.split_terminator('\n');
        let values = std::array::from_fn(|i| {
            let name = format!("forge_cache_frontend_ram_{}", FIELDS[i]);
            let kind = if i < 2 { "gauge" } else { "counter" };
            assert_eq!(lines.next().unwrap(), format!("# TYPE {name} {kind}"));
            let (series, value) = lines.next().unwrap().split_once(' ').unwrap();
            assert_eq!(series, name);
            assert!(!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()));
            value.parse().unwrap()
        });
        assert!(lines.next().is_none(), "extra RAM series");
        Self(values)
    }
}

async fn exact(client: &Client, blob: &Blob, limit: usize) {
    exact_within(client, blob, limit, READ).await;
}

async fn exact_within(client: &Client, blob: &Blob, limit: usize, deadline: Duration) {
    let end = if limit == 0 { blob.bytes.len() } else { limit };
    assert_eq!(
        client
            .read(blob.resource(), limit, &blob.bytes[..end], deadline)
            .await,
        Code::Ok
    );
}

fn read_without_payload(client: &Client, blob: &Blob, deadline: Duration) -> JoinHandle<Code> {
    let client = client.clone();
    let name = blob.resource();
    tokio::spawn(async move { client.read(name, 0, &[], deadline).await })
}

async fn failed(client: &Client, resource: String, expected: Code) {
    assert_eq!(client.read(resource, 0, &[], METRICS_READ).await, expected);
}

#[tokio::test]
async fn ram_metrics_report_exact_admission_churn_faults_and_http_limits() {
    async fn exact(client: &Client, blob: &Blob, limit: usize) {
        exact_within(client, blob, limit, METRICS_READ).await;
    }

    let mut stub = Stub::start().await;
    let [first, second, absent, corrupt, pending] = [
        b"first----",
        b"second---",
        b"absent---",
        b"corrupt--",
        b"cancel---",
    ]
    .map(Blob::new);
    for (blob, behavior) in [
        (&first, Behavior::Good),
        (&second, Behavior::Good),
        (&absent, Behavior::Missing),
        (&corrupt, Behavior::Corrupt),
        (&pending, Behavior::HeldAfterFrame),
    ] {
        stub.add(blob, behavior);
    }
    let root = test_dir();
    for invalid in ["bad", "65536", &stub.address.port().to_string()] {
        let result = Process::start(
            &root,
            "invalid frontend metrics port",
            frontend_cmd(
                &stub,
                &root,
                "invalid.pid",
                &[("FORGE_FRONTEND_METRICS_PORT", invalid)],
            ),
        )
        .wait(EXIT);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        let stderr = String::from_utf8(result.stderr).unwrap();
        assert!(
            stderr.contains("FORGE_FRONTEND_METRICS_PORT")
                || stderr.contains("cannot bind the owner port"),
            "{stderr}"
        );
    }

    let disabled = Frontend::start(&stub, &[]).await;
    exact(&Client::connect(disabled.address).await, &first, 0).await;
    disabled.stop().await;
    let enabled = Frontend::start(&stub, &[("FORGE_FRONTEND_METRICS_PORT", "0")]).await;
    exact(&Client::connect(enabled.address).await, &first, 0).await;
    assert_eq!(
        Counts::sample(enabled.metrics.unwrap()).await,
        Counts([0; 8])
    );
    enabled.stop().await;

    let settings = [
        ("FORGE_FRONTEND_METRICS_PORT", "0"),
        ("FORGE_FRONTEND_RAM_BYTES", "9"),
    ];
    let frontend = Frontend::start(&stub, &settings).await;
    let metrics = frontend.metrics.unwrap();
    let client = Client::connect(frontend.address).await;
    assert_eq!(Counts::sample(metrics).await, Counts([0; 8]));
    exact(&client, &first, 0).await;
    exact(&client, &first, 3).await;
    exact(&client, &second, 3).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 2, 1, 0, 0, 0])
    );
    exact(&client, &second, 0).await;
    exact(&client, &first, 3).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 4, 2, 0, 1, 0])
    );
    failed(&client, absent.resource(), Code::NotFound).await;
    failed(&client, corrupt.resource(), Code::DataLoss).await;
    failed(
        &client,
        format!("other/{}", first.resource()),
        Code::InvalidArgument,
    )
    .await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 6, 2, 2, 1, 0])
    );
    let request = read_without_payload(&client, &pending, METRICS_READ);
    let owner = stub.held_within(&pending, METRICS_CANCEL).await;
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    owner.cancelled_within(METRICS_CANCEL).await;
    let expected = Counts([9, 1, 1, 7, 2, 3, 1, 0]);
    timeout(EVENT, async {
        while Counts::during_churn(metrics).await != expected {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled fill did not reconcile");
    http::rejects(metrics, &format!("/metrics?object={}", first.digest.hash)).await;
    http::connection_budget(metrics, Duration::from_secs(8)).await;
    assert_eq!(Counts::sample(metrics).await, expected);

    // A local task abort cannot read server trailers. Let the same digest
    // reach a terminal owner error after all correct bytes have been queued
    // to prove independently that no unverified data or entry is exposed.
    let request = read_without_payload(&client, &pending, METRICS_READ);
    stub.held_within(&pending, METRICS_CANCEL)
        .await
        .fail(Status::unavailable("fixture failed before clean EOF"));
    assert_eq!(request.await.unwrap(), Code::Unavailable);
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 8, 2, 4, 1, 0])
    );
    drop(client);
    frontend.stop().await;

    let frontend = Frontend::start(
        &stub,
        &[
            settings[0],
            settings[1],
            ("FORGE_FRONTEND_RAM_ADMISSION", "second-hit"),
        ],
    )
    .await;
    let metrics = frontend.metrics.unwrap();
    let client = Client::connect(frontend.address).await;
    exact(&client, &first, 0).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([0, 0, 0, 1, 1, 0, 0, 0])
    );
    exact(&client, &first, 0).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 0, 2, 2, 0, 0, 0])
    );
    exact(&client, &first, 3).await;
    exact(&client, &second, 0).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 3, 3, 0, 0, 0])
    );
    exact(&client, &second, 0).await;
    assert_eq!(
        Counts::sample(metrics).await,
        Counts([9, 1, 1, 4, 4, 0, 1, 0])
    );
    drop(client);
    frontend.stop().await;
}

fn group(client: &Client, blob: &Blob, count: usize) -> JoinSet<Code> {
    let mut tasks = JoinSet::new();
    for _ in 0..count {
        let client = client.clone();
        let name = blob.resource();
        let data = blob.bytes.clone();
        tasks.spawn(async move { client.read(name, 0, &data, READ).await });
    }
    tasks
}

async fn early_refusal(reads: &mut JoinSet<Code>) {
    let code = timeout(EXIT, reads.join_next())
        .await
        .expect("fifth reader was not refused")
        .expect("no reader")
        .unwrap();
    assert_eq!(code, Code::ResourceExhausted);
}

async fn verify_group(mut reads: JoinSet<Code>, count: usize, expected: Code) {
    for _ in 0..count {
        assert_eq!(reads.join_next().await.unwrap().unwrap(), expected);
    }
    assert!(reads.join_next().await.is_none());
}

async fn coalescing_frontend(stub: &Stub, coalesce: bool, admission: &str) -> Frontend {
    Frontend::start(
        stub,
        &[
            ("FORGE_FRONTEND_RAM_BYTES", "1048576"),
            (
                "FORGE_FRONTEND_RAM_COALESCE",
                if coalesce { "1" } else { "0" },
            ),
            ("FORGE_FRONTEND_METRICS_PORT", "0"),
            ("FORGE_FRONTEND_RAM_ADMISSION", admission),
        ],
    )
    .await
}

#[tokio::test]
async fn ram_cold_waves_count_reads_joins_and_transfer_refusals() {
    let mut stub = Stub::start().await;
    for (id, coalesce, calls, joins) in [(1, false, 4, 0), (2, true, 1, 3)] {
        let frontend = coalescing_frontend(&stub, coalesce, "first-hit").await;
        let metrics = frontend.metrics.unwrap();
        let client = Client::connect(frontend.address).await;
        let blob = Blob::new(vec![id; SIZE]);
        stub.add(&blob, Behavior::Held);
        let mut readers = group(&client, &blob, if coalesce { 5 } else { 4 });
        let mut held = Vec::new();
        for _ in 0..calls {
            held.push(stub.held(&blob).await);
        }
        if coalesce {
            early_refusal(&mut readers).await;
            wait_joins(metrics, joins).await;
        }
        assert_eq!(stub.calls(&blob), (calls, 0));
        for call in held {
            call.finish(&blob.bytes);
        }
        verify_group(readers, 4, Code::Ok).await;
        assert_eq!(
            Counts::sample(metrics).await,
            Counts([SIZE as u64, 1, 0, 4, calls as u64, 0, 0, joins])
        );
        drop(client);
        frontend.stop().await;
    }
}

async fn wait_joins(metrics: SocketAddrV4, expected: u64) {
    timeout(EVENT, async {
        loop {
            let joins = Counts::during_churn(metrics).await.0[7];
            assert!(joins <= expected);
            if joins == expected {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("readers did not join their expected flights");
}

#[tokio::test]
async fn ram_coalesced_faults_release_waiters_and_require_two_clean_fills() {
    let mut stub = Stub::start().await;
    let frontend = coalescing_frontend(&stub, true, "second-hit").await;
    let metrics = frontend.metrics.unwrap();
    let client = Client::connect(frontend.address).await;
    let blob = Blob::new(vec![3; SIZE]);
    stub.add(&blob, Behavior::Held);
    let driver = read_without_payload(&client, &blob, READ);
    let owner = stub.held(&blob).await;
    let mut survivors = group(&client, &blob, 4);
    early_refusal(&mut survivors).await;
    wait_joins(metrics, 3).await;
    assert_eq!(stub.calls(&blob), (1, 0));
    driver.abort();
    assert!(driver.await.unwrap_err().is_cancelled());
    // The four slots include three surviving waiters, so cancellation must
    // drop the driver's slot before the partial relay can pass.
    timeout(EVENT, async {
        loop {
            let code = client
                .read(blob.resource(), 3, &blob.bytes[..3], READ)
                .await;
            if code == Code::Ok {
                break;
            }
            assert_eq!(code, Code::ResourceExhausted);
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("driver's transfer slot was not released");
    assert_eq!(stub.calls(&blob), (1, 1));
    owner.finish(&blob.bytes);
    verify_group(survivors, 3, Code::Ok).await;
    assert_eq!(stub.calls(&blob), (1, 1));
    stub.release(&blob);
    exact(&client, &blob, 0).await;
    assert_eq!(stub.calls(&blob), (2, 1));
    exact(&client, &blob, 0).await;
    assert_eq!(stub.calls(&blob), (2, 1));

    let bad = Blob::new(vec![4; SIZE]);
    stub.add(&bad, Behavior::Held);
    let mut readers = group(&client, &bad, 5);
    let owner = stub.held(&bad).await;
    early_refusal(&mut readers).await;
    wait_joins(metrics, 6).await;
    assert_eq!(stub.calls(&bad), (1, 0));
    owner.finish(&vec![0; SIZE]);
    verify_group(readers, 4, Code::DataLoss).await;
    stub.release(&bad);
    for expected in [2, 3, 3] {
        exact(&client, &bad, 0).await;
        assert_eq!(stub.calls(&bad), (expected, 0));
    }

    let abandoned = Blob::new(vec![5; SIZE]);
    stub.add(&abandoned, Behavior::Held);
    let reader = read_without_payload(&client, &abandoned, READ);
    let owner = stub.held(&abandoned).await;
    exact(&client, &abandoned, 3).await;
    assert_eq!(stub.calls(&abandoned), (1, 1));
    reader.abort();
    assert!(reader.await.unwrap_err().is_cancelled());
    owner.cancelled().await;
    stub.release(&abandoned);
    exact(&client, &abandoned, 0).await;
    assert_eq!(stub.calls(&abandoned), (2, 1));
    drop(client);
    frontend.stop().await;
}

#[tokio::test]
async fn ram_eight_cancelled_waves_do_not_poison_other_flights_or_admission() {
    let mut stub = Stub::start().await;
    let frontend = coalescing_frontend(&stub, true, "second-hit").await;
    let metrics = frontend.metrics.unwrap();
    let client = Client::connect(frontend.address).await;
    for wave in 0..8 {
        let lost = Blob::new(vec![10 + wave * 2; SIZE]);
        let live = Blob::new(vec![11 + wave * 2; SIZE]);
        stub.add(&lost, Behavior::Held);
        stub.add(&live, Behavior::Held);
        let before = Counts::during_churn(metrics).await.0;
        let cancelled = [
            read_without_payload(&client, &lost, READ),
            read_without_payload(&client, &lost, READ),
        ];
        let lost_owner = stub.held(&lost).await;
        let verified = group(&client, &live, 2);
        let live_owner = stub.held(&live).await;
        wait_joins(metrics, before[7] + 2).await;
        assert_eq!(stub.calls(&lost), (1, 0));
        assert_eq!(stub.calls(&live), (1, 0));
        for reader in cancelled {
            reader.abort();
            assert!(reader.await.unwrap_err().is_cancelled());
        }
        lost_owner.cancelled().await;
        live_owner.finish(&live.bytes);
        verify_group(verified, 2, Code::Ok).await;
        let after = Counts::during_churn(metrics).await.0;
        assert_eq!(after[5] - before[5], 1);
        assert_eq!(after[4] - before[4], 1);
        stub.release(&lost);
        for expected in [2, 3, 3] {
            exact(&client, &lost, 0).await;
            assert_eq!(stub.calls(&lost), (expected, 0));
        }
    }
    drop(client);
    frontend.stop().await;
}
