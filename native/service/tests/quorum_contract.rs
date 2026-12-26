#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[path = "quorum_contract/operator.rs"]
mod operator;

use sha2::{Digest, Sha256};
use std::{
    fs,
    net::Ipv4Addr,
    os::unix::fs::{MetadataExt, symlink},
    path::Path,
    process::Command,
    time::Duration,
};
use support::TestRoot;
use tokio::net::TcpSocket;

const START: Duration = Duration::from_secs(12);
const ACKS: &str = "FORGE_MIRROR_ACKS";
const ACK_RANGE: &str = "quorum routers require two or three mirror acknowledgements";
const ACK_MISMATCH: &str = "forge_mirror_acks must match the immutable catalog configuration";

fn command(mode: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg(mode).arg(path);
    command
}

fn triple([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn init(path: &Path, voters: [u16; 3], owners: [u16; 3]) -> Command {
    let mut command = command("quorum-init", path);
    command.args([triple(voters), triple(owners)]);
    command
}

fn router(path: &Path, port: u16) -> Command {
    let mut command = command("quorum-router", path);
    command.arg(port.to_string());
    command
}

fn with_acks(mut command: Command, acks: Option<&str>) -> Command {
    if let Some(acks) = acks {
        command.env(ACKS, acks);
    }
    command
}

fn refuse(root: &TestRoot, command: Command, reason: &[&str]) {
    let invocation = format!("{command:?}");
    let error = match root.start(command, START) {
        Ok(service) => panic!("{invocation} announced readiness at {:?}", service.ready),
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{invocation}: {error}");
    let exit = error
        .exit
        .as_ref()
        .unwrap_or_else(|| panic!("{invocation}: {error}"));
    assert_eq!(exit.status.code(), Some(1), "{invocation}: {error}");
    assert!(exit.stdout.is_empty(), "{invocation}: {error}");
    let diagnostic = exit.stderr.to_ascii_lowercase();
    assert!(
        reason.iter().any(|part| diagnostic.contains(part)),
        "{invocation}: expected one of {reason:?}: {error}"
    );
}

/// Hold unused loopback ports without listening, so even a stray binding
/// cannot satisfy discovery or enrollment in these tests.
fn offline_ports<const N: usize>() -> ([TcpSocket; N], [u16; N]) {
    let sockets = std::array::from_fn(|_| {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        socket
    });
    let ports = std::array::from_fn(|i| sockets[i].local_addr().unwrap().port());
    (sockets, ports)
}

fn v1_body(voters: [u16; 3], owners: [u16; 3], pins: [[u8; 32]; 3]) -> Vec<u8> {
    // Independent fixture for the documented local configuration format.
    let mut body = b"forge-catalog-config-v1\0".to_vec();
    body.extend(101u64.to_le_bytes()); // Catalog cluster ID.
    body.extend(1u64.to_le_bytes()); // Placement generation.
    for (id, port) in [11u64, 12, 13].into_iter().zip(voters) {
        body.extend(id.to_le_bytes());
        body.extend(port.to_le_bytes());
    }
    body.push(1); // One three-owner group.
    for (port, pin) in owners.into_iter().zip(pins) {
        body.extend(port.to_le_bytes());
        body.extend(pin);
    }
    body
}

fn checksummed(mut body: Vec<u8>) -> Vec<u8> {
    let digest = Sha256::digest(&body);
    body.extend(digest);
    body
}

fn profile_bytes(
    voters: [u16; 3],
    owners: [u16; 3],
    pins: [[u8; 32]; 3],
    two_copy: bool,
) -> Vec<u8> {
    let mut body = v1_body(voters, owners, pins);
    if two_copy {
        let magic = b"forge-catalog-config-2a\0";
        body[..magic.len()].copy_from_slice(magic);
    }
    checksummed(body)
}

#[test]
fn truncated_router_command_never_opens_a_standalone_store() {
    truncated("quorum-router");
}

#[test]
fn truncated_enrollment_never_opens_a_standalone_store() {
    truncated("quorum-init");
}

fn truncated(mode: &str) {
    let root = TestRoot::new().unwrap();
    let dir = root.store(mode).unwrap();
    // With a missing configuration argument, a numeric port can look
    // exactly like the standalone DIR PORT form, even with a real DIR.
    refuse(&root, command(mode, Path::new("0")), &["usage", "missing"]);
    assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
}

#[test]
fn quorum_commands_refuse_the_dedicated_owner_profile_before_discovery() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("unused.conf");
    let (_sockets, [v1, v2, v3, o1, o2, o3]) = offline_ports();
    for setting in ["0", "1", ""] {
        for mut cmd in [init(&path, [v1, v2, v3], [o1, o2, o3]), router(&path, 0)] {
            cmd.env("FORGE_LARGE_BLOBS", setting);
            refuse(&root, cmd, &["forge_large_blobs"]);
            assert_absent(&path);
        }
    }
}

fn assert_absent(path: &Path) {
    assert_eq!(
        fs::symlink_metadata(path).unwrap_err().kind(),
        std::io::ErrorKind::NotFound
    );
}

fn file_identity(path: &Path) -> (u64, u64, u32) {
    let stat = fs::symlink_metadata(path).unwrap();
    (stat.dev(), stat.ino(), stat.mode())
}

fn unchanged(path: &Path, expected: &[u8], identity: (u64, u64, u32)) {
    assert_eq!(file_identity(path), identity, "replaced {}", path.display());
    assert_eq!(
        fs::read(path).unwrap(),
        expected,
        "changed {}",
        path.display()
    );
}

#[test]
fn bootstrap_rejects_zero_duplicate_and_cross_role_ports() {
    let root = TestRoot::new().unwrap();
    let (_sockets, [a, b, c, d, e, f]) = offline_ports();
    let path = root.path().join("quorum.conf");
    for (voters, owners) in [
        ([0, b, c], [d, e, f]),
        ([a, a, c], [d, e, f]),
        ([a, b, c], [0, e, f]),
        ([a, b, c], [d, d, f]),
        ([a, b, c], [d, e, a]),
    ] {
        refuse(
            &root,
            init(&path, voters, owners),
            &["distinct", "nonzero", "overlap", "duplicate"],
        );
        assert_absent(&path);
    }
}

#[test]
fn router_rejects_missing_unknown_torn_and_role_overlapping_files() {
    let root = TestRoot::new().unwrap();
    let (_sockets, [a, b, c, d, e, f, occupied]) = offline_ports();
    let path = root.path().join("quorum.conf");
    refuse(&root, router(&path, 0), &["no such file", "not found"]);
    refuse(&root, command("quorum-health", &path), &["no such file"]);
    assert_absent(&path);

    let pins = [[1; 32], [2; 32], [3; 32]];
    let body = v1_body([a, b, c], [d, e, f], pins);
    let canonical = checksummed(body.clone());
    let mut unknown = body.clone();
    unknown[0] = b'X';
    let torn_body = checksummed(body[..body.len() - 1].to_vec());
    for (bytes, reason) in [
        (Vec::new(), "configuration length"),
        (canonical[..canonical.len() - 1].to_vec(), "checksum"),
        (torn_body, "owner record"),
        (checksummed(unknown), "configuration format"),
        (checksummed(v1_body([a, a, c], [d, e, f], pins)), "distinct"),
        (checksummed(v1_body([a, b, c], [d, e, a], pins)), "separate"),
        (
            checksummed(v1_body([a, b, c], [d, e, f], [[0; 32], pins[1], pins[2]])),
            "owner pin",
        ),
    ] {
        fs::write(&path, &bytes).unwrap();
        let identity = file_identity(&path);
        refuse(&root, router(&path, 0), &[reason]);
        refuse(&root, command("quorum-health", &path), &[reason]);
        // The same validation error must win over a failed bind.
        refuse(&root, router(&path, occupied), &[reason]);
        unchanged(&path, &bytes, identity);
    }

    fs::write(&path, &canonical).unwrap();
    let identity = file_identity(&path);
    for port in [a, d] {
        refuse(
            &root,
            router(&path, port),
            &["distinct", "overlap", "separate"],
        );
        unchanged(&path, &canonical, identity);
    }
}

#[test]
fn bootstrap_does_not_replace_a_complete_partial_or_symlinked_file() {
    let root = TestRoot::new().unwrap();
    let (_sockets, [a, b, c, d, e, f]) = offline_ports();
    let (voters, owners) = ([a, b, c], [d, e, f]);
    let path = root.path().join("quorum.conf");
    let complete = checksummed(v1_body(voters, owners, [[1; 32], [2; 32], [3; 32]]));
    for bytes in [&complete[..], &complete[..complete.len() / 2], b""] {
        fs::write(&path, bytes).unwrap();
        let identity = file_identity(&path);
        refuse(
            &root,
            init(&path, voters, owners),
            &["already exists", "must not exist", "existing catalog"],
        );
        unchanged(&path, bytes, identity);
    }

    let target = root.path().join("original");
    fs::rename(&path, &target).unwrap();
    fs::write(&target, b"protected target").unwrap();
    let target_identity = file_identity(&target);
    symlink(&target, &path).unwrap();
    let link_identity = file_identity(&path);
    refuse(
        &root,
        init(&path, voters, owners),
        &[
            "already exists",
            "must not exist",
            "existing catalog",
            "symlink",
        ],
    );
    refuse(&root, router(&path, 0), &["regular", "symlink"]);
    assert_eq!(file_identity(&path), link_identity);
    assert_eq!(fs::read_link(&path).unwrap(), target);
    unchanged(&target, b"protected target", target_identity);

    fs::remove_file(&target).unwrap();
    refuse(
        &root,
        init(&path, voters, owners),
        &[
            "already exists",
            "must not exist",
            "existing catalog",
            "symlink",
        ],
    );
    assert_eq!(file_identity(&path), link_identity);
    assert_eq!(fs::read_link(&path).unwrap(), target);
    assert_absent(&target);
}

#[derive(Clone, prost::Message)]
struct Empty {}

// Only the membership API needed to get past valid discovery. This server
// cannot manufacture successful metadata reads or writes.
mod membership {
    use std::{
        convert::Infallible,
        future::Ready,
        net::Ipv4Addr,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };
    use tokio::{net::TcpListener, task::JoinSet};
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{
        Request, Response, Status,
        body::Body,
        codegen::{BoxFuture, Service, http},
        server::{Grpc, NamedService, UnaryService},
        transport::Server,
    };

    #[derive(Clone, prost::Message)]
    struct ListRequest {
        #[prost(bool, tag = "1")]
        linearizable: bool,
    }

    #[derive(Clone, prost::Message)]
    struct Header {
        #[prost(uint64, tag = "1")]
        cluster: u64,
        #[prost(uint64, tag = "2")]
        voter: u64,
        #[prost(int64, tag = "3")]
        revision: i64,
        #[prost(uint64, tag = "4")]
        term: u64,
    }

    #[derive(Clone, prost::Message)]
    struct Voter {
        #[prost(uint64, tag = "1")]
        id: u64,
    }

    #[derive(Clone, prost::Message)]
    struct ListReply {
        #[prost(message, optional, tag = "1")]
        header: Option<Header>,
        #[prost(message, repeated, tag = "2")]
        voters: Vec<Voter>,
    }

    #[derive(Clone, prost::Message)]
    pub(super) struct Txn {
        #[prost(message, repeated, tag = "2")]
        pub(super) ops: Vec<Operation>,
    }

    #[derive(Clone, prost::Message)]
    pub(super) struct Operation {
        #[prost(oneof = "Kind", tags = "1,2,3")]
        pub(super) kind: Option<Kind>,
    }

    #[derive(Clone, prost::Oneof)]
    pub(super) enum Kind {
        #[prost(message, tag = "1")]
        Read(super::Empty),
        #[prost(message, tag = "2")]
        Put(Put),
        #[prost(message, tag = "3")]
        Delete(super::Empty),
    }

    #[derive(Clone, prost::Message)]
    pub(super) struct Put {
        #[prost(bytes = "vec", tag = "1")]
        pub(super) key: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        pub(super) value: Vec<u8>,
    }

    #[derive(Default)]
    pub(super) struct Traffic {
        pub(super) calls: usize,
        pub(super) txns: Vec<Txn>,
    }

    #[derive(Clone)]
    struct VoterService<const KV: bool> {
        id: u64,
        observed: Arc<Mutex<Traffic>>,
    }

    // Tonic dispatches by service prefix before inspecting the method.
    // Register both paths against the same per-voter observation log.
    impl<const KV: bool> NamedService for VoterService<KV> {
        const NAME: &'static str = if KV {
            "etcdserverpb.KV"
        } else {
            "etcdserverpb.Cluster"
        };
    }

    impl<const KV: bool> UnaryService<ListRequest> for VoterService<KV> {
        type Response = ListReply;
        type Future = Ready<Result<Response<ListReply>, Status>>;

        fn call(&mut self, request: Request<ListRequest>) -> Self::Future {
            if !request.into_inner().linearizable {
                return std::future::ready(Err(Status::failed_precondition(
                    "expected linearizable membership",
                )));
            }
            std::future::ready(Ok(Response::new(ListReply {
                header: Some(Header {
                    cluster: 101,
                    voter: self.id,
                    revision: 1,
                    term: 2,
                }),
                voters: [11, 12, 13].into_iter().map(|id| Voter { id }).collect(),
            })))
        }
    }

    impl<const KV: bool> UnaryService<Txn> for VoterService<KV> {
        type Response = super::Empty;
        type Future = Ready<Result<Response<Self::Response>, Status>>;

        fn call(&mut self, request: Request<Txn>) -> Self::Future {
            let mut observed = self.observed.lock().unwrap();
            assert!(observed.txns.len() < 8, "unexpected KV attempt loop");
            observed.txns.push(request.into_inner());
            // This endpoint observes attempts only. It never applies an
            // operation, including a correctly formed enrollment.
            std::future::ready(Err(Status::data_loss("fixture refuses all KV operations")))
        }
    }

    impl<const KV: bool> Service<http::Request<Body>> for VoterService<KV> {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let voter = self.clone();
            Box::pin(async move {
                voter.observed.lock().unwrap().calls += 1;
                match request.uri().path() {
                    "/etcdserverpb.Cluster/MemberList" => {
                        let mut grpc =
                            Grpc::new(tonic_prost::ProstCodec::<ListReply, ListRequest>::default())
                                .max_decoding_message_size(64);
                        Ok(grpc.unary(voter, request).await)
                    }
                    "/etcdserverpb.KV/Txn" => {
                        let mut grpc =
                            Grpc::new(tonic_prost::ProstCodec::<super::Empty, Txn>::default())
                                .max_decoding_message_size(16 << 10);
                        Ok(grpc.unary(voter, request).await)
                    }
                    _ => Ok(Status::unimplemented("unexpected membership operation").into_http()),
                }
            })
        }
    }

    pub(super) async fn start() -> ([u16; 3], JoinSet<()>, Arc<Mutex<Traffic>>) {
        let mut tasks = JoinSet::new();
        let mut ports = [0; 3];
        let observed = Arc::new(Mutex::new(Traffic::default()));
        for (port, id) in ports.iter_mut().zip([11, 12, 13]) {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let voter = VoterService::<false> {
                id,
                observed: observed.clone(),
            };
            let kv = VoterService::<true> {
                id,
                observed: observed.clone(),
            };
            tasks.spawn(async move {
                Server::builder()
                    .add_service(voter)
                    .add_service(kv)
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
        }
        (ports, tasks, observed)
    }

    // Verify our synthetic peer fixture through the actual wire rather than
    // treating a bound socket as proof of membership.
    pub(super) async fn check(ports: [u16; 3]) {
        for (port, id) in ports.into_iter().zip([11, 12, 13]) {
            let response = super::unary::<ListRequest, ListReply>(
                port,
                "/etcdserverpb.Cluster/MemberList",
                ListRequest { linearizable: true },
            )
            .await
            .into_inner();
            let header = response.header.unwrap();
            assert_eq!((header.cluster, header.voter), (101, id));
            assert_eq!(
                response.voters.iter().map(|v| v.id).collect::<Vec<_>>(),
                [11, 12, 13]
            );
        }
    }
}

fn startup_commands(path: &Path, port: u16, target: &str) -> [Command; 8] {
    let growth = |verb| {
        let mut command = command(verb, path);
        command.args(["1", "1", target]);
        if matches!(verb, "quorum-abort" | "quorum-resume") {
            command.arg("42");
        }
        command
    };
    [
        router(path, port),
        command("quorum-status", path),
        command("quorum-health", path),
        command("quorum-capacity", path),
        growth("quorum-prepare"),
        growth("quorum-grow"),
        growth("quorum-abort"),
        growth("quorum-resume"),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_startup_requires_the_immutable_ack_profile_before_peer_contact() {
    let root = TestRoot::new().unwrap();
    let path = root.path().join("quorum.conf");
    let (_held, [o1, o2, o3, d1, d2, d3, occupied]) = offline_ports();
    let target = triple([d1, d2, d3]);
    let (voters, mut peers, observed) = membership::start().await;
    membership::check(voters).await;
    let _ = std::mem::take(&mut *observed.lock().unwrap());

    for two_copy in [false, true] {
        let bytes = profile_bytes(voters, [o1, o2, o3], [[1; 32], [2; 32], [3; 32]], two_copy);
        fs::write(&path, &bytes).unwrap();
        let identity = file_identity(&path);
        let mismatches: &[_] = if two_copy {
            &[None, Some("3")]
        } else {
            &[Some("2")]
        };
        for (acks, reason) in mismatches
            .iter()
            .copied()
            .map(|acks| (acks, ACK_MISMATCH))
            .chain([(Some("1"), ACK_RANGE), (Some("4"), ACK_RANGE)])
        {
            for child in startup_commands(&path, occupied, &target) {
                refuse(&root, with_acks(child, acks), &[reason]);
                unchanged(&path, &bytes, identity);
                assert_eq!(observed.lock().unwrap().calls, 0, "contacted metadata");
            }
        }
        let matching: &[_] = if two_copy {
            &[Some("2")]
        } else {
            &[None, Some("3")]
        };
        for &acks in matching {
            for child in startup_commands(&path, 0, &target) {
                refuse(
                    &root,
                    with_acks(child, acks),
                    &["invalid metadata quorum response"],
                );
                unchanged(&path, &bytes, identity);
                let traffic = std::mem::take(&mut *observed.lock().unwrap());
                assert_eq!(traffic.txns.len(), 1, "expected one catalog preflight");
                let ops = &traffic.txns[0].ops;
                assert!(!ops.is_empty());
                assert!(
                    ops.iter()
                        .all(|op| matches!(&op.kind, Some(membership::Kind::Read(_))))
                );
            }
            #[cfg(feature = "guest-lab")]
            {
                // The same loopback catalog accepts standard discovery
                // above. The guest alias must reject its layout locally.
                refuse(
                    &root,
                    with_acks(command("guest-quorum-health", &path), acks),
                    &["expected one guest owner triple and three fixed guest voters"],
                );
                unchanged(&path, &bytes, identity);
                assert_eq!(
                    observed.lock().unwrap().calls,
                    0,
                    "guest alias dialed loopback"
                );
            }
        }
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }

    let fresh = root.path().join("invalid-enrollment.conf");
    for acks in ["1", "4"] {
        refuse(
            &root,
            with_acks(init(&fresh, voters, [o1, o2, o3]), Some(acks)),
            &[ACK_RANGE],
        );
        assert_absent(&fresh);
        assert_eq!(observed.lock().unwrap().calls, 0);
    }
    peers.shutdown().await;
}

async fn unary<I, O>(port: u16, rpc: &'static str, message: I) -> tonic::Response<O>
where
    I: prost::Message + Send + Sync + 'static,
    O: prost::Message + Default + Send + Sync + 'static,
{
    use tonic::{client::Grpc, codegen::http::uri::PathAndQuery, transport::Channel};
    tokio::time::timeout(Duration::from_secs(3), async {
        let channel = Channel::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut grpc = Grpc::new(channel).max_decoding_message_size(4096);
        grpc.ready().await.unwrap();
        grpc.unary(
            tonic::Request::new(message),
            PathAndQuery::from_static(rpc),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap()
    })
    .await
    .unwrap()
}

async fn owner_pin(port: u16) -> Option<[u8; 32]> {
    unary::<_, Empty>(
        port,
        "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities",
        Empty {},
    )
    .await
    .metadata()
    .get("x-forge-static-replica-v1")
    .map(|id| {
        let hex = id.to_str().unwrap();
        assert_eq!(hex.len(), 64);
        std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_refuses_an_unknown_owner_and_startup_needs_metadata() {
    let root = TestRoot::new().unwrap();
    let mut owners = ["a", "b", "c"].map(|name| {
        let dir = root.store(name).unwrap();
        root.start(root.owner(&dir, 0), START).unwrap()
    });
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut pins = [[0; 32]; 3];
    for (pin, port) in pins.iter_mut().zip(ports) {
        *pin = owner_pin(port)
            .await
            .expect("live standard owner must report identity");
    }
    assert_ne!(pins[0], pins[1]);
    assert_ne!(pins[0], pins[2]);
    assert_ne!(pins[1], pins[2]);

    let (_closed, absent) = offline_ports();
    let path = root.path().join("quorum.conf");
    refuse(
        &root,
        init(&path, absent, ports),
        &["metadata quorum unavailable"],
    );
    assert_absent(&path);

    let bytes = checksummed(v1_body(absent, ports, pins));
    fs::write(&path, &bytes).unwrap();
    let identity = file_identity(&path);
    refuse(&root, router(&path, 0), &["metadata quorum unavailable"]);
    refuse(
        &root,
        command("quorum-health", &path),
        &["metadata quorum unavailable"],
    );
    unchanged(&path, &bytes, identity);

    let (voters, mut peers, observed) = membership::start().await;
    membership::check(voters).await;
    let unknown = root.path().join("unknown-owner.conf");
    let mut frontend = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    frontend
        .env_clear()
        .args(["frontend", &ports[2].to_string(), "0"]);
    let mut frontend = root.start(frontend, START).unwrap();
    let alias = frontend.ready.address.port();
    assert_eq!(owner_pin(alias).await, None);
    refuse(
        &root,
        init(&unknown, voters, [ports[0], ports[1], alias]),
        &["standard storage member", "owner identity", "owner pin"],
    );
    assert_absent(&unknown);

    // Inspect the exact proposed bootstrap bytes from the live owner pins.
    // The fake rejects the transaction before any catalog or file exists.
    let fresh = root.path().join("observed-bootstrap.conf");
    for (acks, two_copy) in [(None, false), (Some("3"), false), (Some("2"), true)] {
        let _ = std::mem::take(&mut *observed.lock().unwrap());
        refuse(
            &root,
            with_acks(init(&fresh, voters, ports), acks),
            &["invalid metadata quorum response"],
        );
        assert_absent(&fresh);
        let traffic = std::mem::take(&mut *observed.lock().unwrap());
        assert_eq!(traffic.txns.len(), 1);
        let config_puts: Vec<_> = traffic.txns[0]
            .ops
            .iter()
            .filter_map(|op| match &op.kind {
                Some(membership::Kind::Put(put)) if put.key == b"/forge/v1/config" => {
                    Some(put.value.as_slice())
                }
                _ => None,
            })
            .collect();
        let expected = profile_bytes(voters, ports, pins, two_copy);
        assert_eq!(config_puts, [expected.as_slice()]);
    }

    let bytes = checksummed(v1_body(voters, ports, pins));
    fs::write(&path, &bytes).unwrap();
    let identity = file_identity(&path);
    refuse(
        &root,
        with_acks(router(&path, 0), Some("2")),
        &[ACK_MISMATCH],
    );
    unchanged(&path, &bytes, identity);

    assert!(frontend.terminate(START).unwrap().status.success());
    for owner in &mut owners {
        assert!(owner.terminate(START).unwrap().status.success());
    }
    peers.shutdown().await;
}
