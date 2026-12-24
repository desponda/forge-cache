#![cfg(target_os = "linux")]
//! Observe the real cluster router's upstream and downstream ByteStream reads.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Permissions},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::PermissionsExt,
    process::{Command, ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc as supervisor,
    },
    thread,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const BLOCK: usize = 65_536;
const SIZE: usize = 16_777_216;
const PIN: &str = "x-forge-static-replica-v1";
const STARTUP_LIMIT: Duration = Duration::from_secs(12);
const RPC_LIMIT: Duration = Duration::from_secs(8);
const POLL: Duration = Duration::from_millis(10);
const CLEANUP_LIMIT: Duration = Duration::from_secs(2);

struct Router {
    stop: supervisor::Sender<()>,
    exited: supervisor::Receiver<io::Result<ExitStatus>>,
}

impl Router {
    async fn start(ports: [u16; 3]) -> (Self, SocketAddrV4) {
        let root = cas_dir::Dir::new();
        fs::set_permissions(&root.0, Permissions::from_mode(0o700)).unwrap();
        fs::create_dir(root.0.join("actions")).unwrap();
        let ready = root.0.join("ready");
        let output = File::create(&ready).unwrap();
        let (stop, stopping) = supervisor::channel();
        let (finished, exited) = supervisor::channel();
        thread::Builder::new()
            .name("range-wire-router".into())
            .spawn(move || {
                // Retain the disposable directory until the child is reaped,
                // even if the test panics or times out during startup.
                let result = (|| {
                    let [a, b, c] = ports;
                    let mut child = Command::new(env!("CARGO_BIN_EXE_forge-service"))
                        .env_clear()
                        .args(["cluster", "actions", "0", &format!("{a},{b},{c}")])
                        .current_dir(&root.0)
                        .stdin(Stdio::null())
                        .stdout(output)
                        .spawn()?;
                    let kill = loop {
                        match child.try_wait() {
                            Ok(Some(status)) => return Ok(status),
                            Ok(None) => {}
                            Err(error) => {
                                let _ = child.kill();
                                let _ = child.wait();
                                return Err(error);
                            }
                        }
                        if !matches!(
                            stopping.recv_timeout(POLL),
                            Err(supervisor::RecvTimeoutError::Timeout)
                        ) {
                            break child.kill();
                        }
                    };
                    let status = child.wait()?;
                    kill?;
                    Ok(status)
                })();
                drop(root);
                let _ = finished.send(result);
            })
            .expect("start router supervisor");
        let router = Self { stop, exited };
        let address = timeout(STARTUP_LIMIT, async {
            loop {
                if let Ok(status) = router.exited.try_recv() {
                    panic!("router exited before readiness: {status:?}");
                }
                let mut output = String::new();
                File::open(&ready)
                    .expect("router readiness file")
                    .take(128)
                    .read_to_string(&mut output)
                    .expect("read router readiness");
                if let Some(line) = output.lines().next().filter(|_| output.contains('\n')) {
                    let address: SocketAddrV4 = line.parse().expect("router readiness address");
                    assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
                    assert_ne!(address.port(), 0);
                    return address;
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("router readiness deadline");
        (router, address)
    }

    fn finish(self) {
        self.stop.send(()).expect("router alive after all reads");
        let status = self
            .exited
            .recv_timeout(CLEANUP_LIMIT)
            .expect("router cleanup deadline")
            .expect("reap router");
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(9),
            "expected supervised kill: {status}"
        );
    }
}

struct Call {
    request: ReadRequest,
    bytes: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct Peer {
    identity: MetadataValue<Ascii>,
    name: Arc<str>,
    payload: Bytes,
    calls: mpsc::Sender<Call>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.identity.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let bytes = Arc::new(AtomicUsize::new(0));
        self.calls
            .try_send(Call {
                request: request.get_ref().clone(),
                bytes: Arc::clone(&bytes),
            })
            .map_err(|_| Status::resource_exhausted("fixture call limit"))?;
        if request.metadata().get(PIN) != Some(&self.identity) {
            return Err(Status::unavailable("wrong replica identity"));
        }
        let request = request.into_inner();
        if request.resource_name != *self.name {
            return Err(Status::not_found("unexpected fixture object"));
        }
        let start = usize::try_from(request.read_offset)
            .ok()
            .filter(|&start| start <= self.payload.len())
            .ok_or_else(|| Status::out_of_range("fixture read offset"))?;
        let limit = usize::try_from(request.read_limit)
            .map_err(|_| Status::invalid_argument("fixture read limit"))?;
        let end = match limit {
            0 => self.payload.len(),
            n => start.saturating_add(n).min(self.payload.len()),
        };
        let mut data = self.payload.slice(start..end);
        // Use frame boundaries different from the proof blocks.
        let frames = std::iter::from_fn(move || {
            if data.is_empty() {
                return None;
            }
            let data = data.split_to(data.len().min(49_153));
            bytes.fetch_add(data.len(), Relaxed);
            Some(Ok(ReadResponse { data }))
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(frames))))
    }
}

struct Case {
    label: &'static str,
    offset: usize,
    limit: usize,
    reply_bytes: usize,
    peer_read: (i64, i64, usize),
}

const CASES: [Case; 5] = [
    Case {
        label: "cold aligned",
        offset: 2 * BLOCK,
        limit: BLOCK,
        reply_bytes: BLOCK,
        peer_read: (0, 0, SIZE),
    },
    Case {
        label: "warm aligned",
        offset: 2 * BLOCK,
        limit: BLOCK,
        reply_bytes: BLOCK,
        peer_read: (131_072, 65_536, 65_536),
    },
    Case {
        label: "warm crossing",
        offset: 4 * BLOCK - 13,
        limit: BLOCK,
        reply_bytes: BLOCK,
        peer_read: (196_608, 131_072, 131_072),
    },
    Case {
        label: "warm clipped EOF",
        offset: SIZE - 17,
        limit: BLOCK,
        reply_bytes: 17,
        peer_read: (16_711_680, 65_536, 65_536),
    },
    Case {
        label: "exact EOF",
        offset: SIZE,
        limit: BLOCK,
        reply_bytes: 0,
        peer_read: (0, 0, SIZE),
    },
];

async fn verify_reply(
    client: &mut ByteStreamClient<Channel>,
    name: &str,
    payload: &[u8],
    case: &Case,
) {
    let mut request = Request::new(ReadRequest {
        resource_name: name.to_owned(),
        read_offset: case.offset as i64,
        read_limit: case.limit as i64,
    });
    request.set_timeout(RPC_LIMIT);
    timeout(RPC_LIMIT, async {
        let mut reply = client
            .read(request)
            .await
            .unwrap_or_else(|error| panic!("{} failed: {error}", case.label))
            .into_inner();
        let expected = &payload[case.offset..case.offset + case.reply_bytes];
        let mut received = 0;
        while let Some(frame) = reply.message().await.expect("read through gRPC status") {
            assert!(!frame.data.is_empty() && frame.data.len() <= BLOCK);
            let end = received + frame.data.len();
            assert!(end <= expected.len(), "{} overlong reply", case.label);
            assert!(
                frame.data == expected[received..end],
                "{} reply mismatch at {received}",
                case.label
            );
            received = end;
        }
        assert_eq!(received, case.reply_bytes, "{} reply size", case.label);
    })
    .await
    .unwrap_or_else(|_| panic!("{} read deadline", case.label));
}

#[tokio::test]
async fn router_fetches_verified_block_ranges_after_one_cold_read() {
    let mut seed = 42u32;
    let payload = Bytes::from(
        (0..SIZE)
            .map(|_| {
                seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                (seed >> 24) as u8
            })
            .collect::<Vec<_>>(),
    );
    let name: Arc<str> = format!("blobs/{:x}/{SIZE}", Sha256::digest(&payload)).into();
    let (events, mut calls) = mpsc::channel(16);
    let mut servers = JoinSet::new();
    let mut ports = [0; 3];
    for (index, port) in ports.iter_mut().enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind fixture peer on IPv4 loopback");
        *port = listener.local_addr().unwrap().port();
        let peer = Peer {
            identity: format!("{:064x}", index + 1).parse().unwrap(),
            name: Arc::clone(&name),
            payload: payload.clone(),
            calls: events.clone(),
        };
        servers.spawn(async move {
            Server::builder()
                .add_service(CapabilitiesServer::new(peer.clone()))
                .add_service(ByteStreamServer::new(peer))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("serve loopback fixture peer");
        });
    }
    drop(events);
    let (router, address) = Router::start(ports).await;
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(CLEANUP_LIMIT)
        .connect()
        .await
        .expect("connect to loopback router");
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size(BLOCK + 16);
    for case in &CASES {
        verify_reply(&mut client, &name, &payload, case).await;
        let call = calls.try_recv().expect("one upstream read");
        assert_eq!(call.request.resource_name, *name);
        let observed = (
            call.request.read_offset,
            call.request.read_limit,
            call.bytes.load(Relaxed),
        );
        assert_eq!(
            observed, case.peer_read,
            "{} upstream offset, limit and response size",
            case.label
        );
        assert!(
            matches!(calls.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "{} unexpected extra peer call",
            case.label
        );
        println!(
            "{}: peer offset={} limit={} sent={} client={}",
            case.label, observed.0, observed.1, observed.2, case.reply_bytes
        );
    }
    drop(client);
    router.finish();
    timeout(CLEANUP_LIMIT, servers.shutdown())
        .await
        .expect("fixture peer shutdown deadline");
    assert!(
        calls.try_recv().is_err(),
        "extra upstream read during cleanup"
    );
}
