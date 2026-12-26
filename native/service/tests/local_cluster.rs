//! Process contract for `local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3`.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "local_cluster/capacity.rs"]
mod capacity;
#[path = "local_cluster/config.rs"]
mod config;
#[path = "local_cluster/delayed_return.rs"]
mod delayed_return;
#[path = "local_cluster/drain.rs"]
mod drain;
#[path = "local_cluster/growth.rs"]
mod growth;
#[allow(dead_code)]
#[path = "telemetry/http.rs"]
mod http;
#[path = "local_cluster/inventory.rs"]
mod inventory;
#[path = "local_cluster/large.rs"]
mod large;
#[path = "local_cluster/large_lease.rs"]
mod large_lease;
#[path = "local_cluster/large_pressure.rs"]
mod large_pressure;
#[path = "local_cluster/large_restart.rs"]
mod large_restart;
#[path = "local_cluster/lifecycle.rs"]
mod lifecycle;
#[allow(dead_code)]
#[path = "../examples/growth-load/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[path = "local_cluster/ram.rs"]
mod ram;
#[path = "local_cluster/recover_missing.rs"]
mod recover_missing;
#[path = "local_cluster/recover_owner.rs"]
mod recover_owner;
#[path = "local_cluster/restart_budget.rs"]
mod restart_budget;
#[path = "local_cluster/simultaneous_loss.rs"]
mod simultaneous_loss;
#[allow(dead_code)]
mod support;
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use rustix::{
    io::Errno,
    process::{Pid, Signal, kill_process_group, test_kill_process_group},
};
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream},
    os::unix::{fs::MetadataExt, process::CommandExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};
use support::{Service, StartError, TestRoot};
use tokio::time::timeout;
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    self as api, capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient as Cas,
};

const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(5);
const ROLES: [&str; 4] = ["actions", "owner-1", "owner-2", "owner-3"];
const PAYLOAD: &[u8] = b"local-cluster acknowledgements survive a strict reopen";
static PORT_FIXTURE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct Launch {
    pid_file: PathBuf,
    reaped: bool,
}

impl Launch {
    fn new(root: &TestRoot, label: &str) -> Self {
        Self {
            pid_file: root.path().join(format!("launcher-{label}.pid")),
            reaped: false,
        }
    }

    fn command(&self, dir: &Path, ports: [u16; 4], strict: bool) -> Command {
        // The shell records the group leader before exec, so TestRoot still
        // supervises the command directly. The fixture owns this fresh group.
        let mut command = Command::new("/bin/sh");
        command
            .env_clear()
            .process_group(0)
            .args([
                "-c",
                r#"printf '%s\n' "$$" > "$1" || exit 1
                   shift
                   if [ "${LOCAL_CLUSTER_TEST_BLOCK_STDERR:-0}" = 1 ]; then exec 2>&1; fi
                   exec "$@""#,
                "local-cluster-test",
            ])
            .arg(&self.pid_file)
            .arg(env!("CARGO_BIN_EXE_forge-service"))
            .arg("local-cluster")
            .arg(dir)
            .args(ports.map(|port| port.to_string()))
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096")
            .env("TOKIO_WORKER_THREADS", "2");
        if strict {
            command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        }
        command
    }

    fn group(&self) -> Option<Pid> {
        let id = fs::read_to_string(&self.pid_file)
            .ok()?
            .trim()
            .parse()
            .ok()?;
        Pid::from_raw(id)
    }

    fn assert_reaped(&mut self) {
        let group = self
            .group()
            .expect("launcher did not record its process group");
        assert_eq!(
            test_kill_process_group(group),
            Err(Errno::SRCH),
            "local-cluster left a process in group {group:?}"
        );
        self.reaped = true;
    }

    async fn stop(&mut self, mut service: Service) {
        // A dropped gRPC client can still have an HTTP/2 connection task
        // waiting to process GOAWAY. Keep its runtime live during shutdown.
        let exit = tokio::task::spawn_blocking(move || service.terminate(STOP))
            .await
            .expect("join the launcher shutdown wait")
            .expect("SIGTERM to stop the cluster");
        assert!(exit.status.success(), "{exit:?}");
        self.assert_reaped();
    }
}

impl Drop for Launch {
    fn drop(&mut self) {
        if !self.reaped
            && let Some(group) = self.group()
        {
            let _ = kill_process_group(group, Signal::KILL);
        }
    }
}

fn address(port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)
}

fn reserve() -> ([TcpListener; 4], [u16; 4]) {
    let listeners = std::array::from_fn(|_| TcpListener::bind(address(0)).unwrap());
    let ports = listeners
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    (listeners, ports)
}

#[track_caller]
fn closed(port: u16) {
    check_closed(port, |budget| {
        TcpStream::connect_timeout(&address(port).into(), budget)
    });
}

#[track_caller]
fn check_closed(port: u16, mut connect: impl FnMut(Duration) -> io::Result<TcpStream>) {
    let deadline = Instant::now() + RPC;
    let remaining_budget = || {
        let remaining = deadline.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "port {port}: closure probe deadline");
        remaining
    };
    let result = match connect(RPC) {
        Ok(stream) if stream.local_addr().unwrap() == stream.peer_addr().unwrap() => {
            // Linux may pick the just-freed destination as the ephemeral source
            // and connect to itself. Keep that tuple occupied while requiring a
            // real refusal within the original probe budget.
            let result = connect(remaining_budget());
            drop(stream);
            result
        }
        // A reset racing owner teardown proves neither closure nor a live
        // listener. Demand a refusal on one fresh connection, with no new
        // deadline. Any success or second reset still fails the check.
        Err(error) if error.kind() == io::ErrorKind::ConnectionReset => connect(remaining_budget()),
        result => result,
    };
    match result {
        Ok(stream) => panic!(
            "listener remained on port {port}: local {:?}, peer {:?}",
            stream.local_addr(),
            stream.peer_addr()
        ),
        Err(error) => assert_eq!(
            error.kind(),
            io::ErrorKind::ConnectionRefused,
            "port {port}: {error}"
        ),
    }
}

#[test]
fn reset_during_shutdown_still_requires_a_real_refusal() {
    let mut attempts = 0;
    check_closed(8123, |budget| {
        attempts += 1;
        assert!(budget <= RPC);
        Err(match attempts {
            1 => io::ErrorKind::ConnectionReset.into(),
            2 => io::ErrorKind::ConnectionRefused.into(),
            _ => panic!("unexpected additional probe"),
        })
    });
    assert_eq!(attempts, 2);
}

#[test]
#[should_panic(expected = "port 8123:")]
fn repeated_resets_are_not_proof_of_closure() {
    let mut attempts = 0;
    check_closed(8123, |_| {
        attempts += 1;
        assert!(attempts <= 2, "unexpected additional probe");
        Err(io::ErrorKind::ConnectionReset.into())
    });
}

#[tokio::test]
async fn a_tcp_self_connection_is_not_a_live_listener() {
    let _ports = PORT_FIXTURE.lock().await;
    // Linux can establish a loopback connection with identical endpoints.
    // Explicitly bind the source to reproduce it without guessing what the
    // next automatic ephemeral port will be.
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind(address(0).into()).unwrap();
    let endpoint = socket.local_addr().unwrap();
    let self_connected = timeout(RPC, socket.connect(endpoint))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(self_connected.local_addr().unwrap(), endpoint);
    assert_eq!(self_connected.peer_addr().unwrap(), endpoint);
    let mut self_connected = Some(self_connected.into_std().unwrap());
    let mut attempts = 0;
    check_closed(endpoint.port(), |budget| {
        attempts += 1;
        match self_connected.take() {
            Some(stream) => Ok(stream),
            None => TcpStream::connect_timeout(&endpoint, budget),
        }
    });
    assert_eq!(attempts, 2, "requires a real connection-refusal probe");
}

#[tokio::test]
#[should_panic(expected = "listener remained on port")]
async fn a_real_listener_fails_the_closed_port_check() {
    let _ports = PORT_FIXTURE.lock().await;
    let listener = TcpListener::bind(address(0)).unwrap();
    closed(listener.local_addr().unwrap().port());
}

fn ready(root: &TestRoot, command: Command, ports: [u16; 4]) -> Service {
    let service = root.start(command, START).expect("local cluster readiness");
    assert_eq!(service.ready.address, address(ports[0]));
    assert_eq!(service.ready.inventory, None);
    for port in ports {
        TcpStream::connect_timeout(&address(port).into(), RPC)
            .unwrap_or_else(|error| panic!("port {port} was not listening at readiness: {error}"));
    }
    service
}

fn refused(result: Result<Service, StartError>) -> String {
    let Err(error) = result else {
        panic!("local-cluster reported readiness despite a startup refusal");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("launcher must exit on its own before the readiness deadline");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        !exit.stderr.is_empty(),
        "startup refusal omitted its diagnostic"
    );
    exit.stderr.to_ascii_lowercase()
}

fn persistent_files(dir: &Path) -> Vec<(u64, u64)> {
    profile_files(dir, "index.v1.redb")
}

fn profile_files(dir: &Path, owner_index: &str) -> Vec<(u64, u64)> {
    let mut files = Vec::new();
    for role in ROLES {
        let path = dir.join(role);
        let meta = fs::symlink_metadata(&path).unwrap();
        assert!(meta.is_dir(), "expected a real role directory at {path:?}");
        files.push((meta.dev(), meta.ino()));
        let index = if role == "actions" {
            "index.v1.redb"
        } else {
            owner_index
        };
        for name in ["payload.v1.seg", index] {
            let path = path.join(name);
            let meta = fs::symlink_metadata(&path).unwrap();
            assert!(meta.is_file(), "expected a regular store file at {path:?}");
            files.push((meta.dev(), meta.ino()));
        }
    }
    files
}

async fn connect(port: u16) -> Channel {
    timeout(
        RPC,
        Endpoint::from_shared(format!("http://{}", address(port)))
            .unwrap()
            .connect(),
    )
    .await
    .expect("loopback connection deadline")
    .unwrap()
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn owner_id(channel: &Channel) -> String {
    let reply = timeout(
        RPC,
        CapabilitiesClient::new(channel.clone())
            .get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await
    .unwrap()
    .unwrap();
    let all = reply.metadata().get_all("x-forge-static-replica-v1");
    let mut pins = all.iter();
    let pin = pins
        .next()
        .expect("owner must return a member identity")
        .to_str()
        .unwrap();
    assert!(pins.next().is_none());
    assert!(pin.len() == 64 && pin != "0".repeat(64));
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    pin.to_owned()
}

async fn put(channel: &Channel, digest: &api::Digest, bytes: &[u8]) {
    let result = timeout(
        RPC,
        Cas::new(channel.clone()).batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(digest.clone()),
                data: bytes.to_vec(),
                compressor: 0,
            }],
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = result.responses.as_slice() else {
        panic!("expected one write result");
    };
    assert_eq!(item.digest.as_ref(), Some(digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
}

async fn exact(channel: &Channel, digest: &api::Digest, expected: &[u8]) {
    let result = timeout(
        RPC,
        Cas::new(channel.clone()).batch_read_blobs(request(api::BatchReadBlobsRequest {
            digests: vec![digest.clone()],
            ..Default::default()
        })),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let [item] = result.responses.as_slice() else {
        panic!("expected one read result");
    };
    assert_eq!(item.digest.as_ref(), Some(digest));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data.as_ref(), expected);
}

async fn verify_owners(ports: [u16; 3], digest: &api::Digest) -> [String; 3] {
    let mut pins = Vec::new();
    for port in ports {
        let owner = connect(port).await;
        let pin = owner_id(&owner).await;
        assert!(
            !pins.contains(&pin),
            "owner ports must have distinct stores"
        );
        pins.push(pin);
        exact(&owner, digest, PAYLOAD).await;
    }
    pins.try_into().unwrap()
}

#[tokio::test]
async fn local_cluster_serves_reaps_and_strictly_reopens_the_same_stores() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("cluster").unwrap();
    let (listeners, ports) = reserve();
    let [router, a, b, c] = ports;
    drop(listeners);
    let digest = api::Digest {
        hash: format!("{:x}", Sha256::digest(PAYLOAD)),
        size_bytes: PAYLOAD.len() as i64,
    };

    let mut first = Launch::new(&root, "fresh");
    let service = ready(&root, first.command(&dir, ports, false), ports);
    let client = connect(router).await;
    put(&client, &digest, PAYLOAD).await;
    exact(&client, &digest, PAYLOAD).await;
    let pins = verify_owners([a, b, c], &digest).await;
    let files_before = persistent_files(&dir);
    let layout = || {
        ["placement.v1", "members.v1"].map(|name| fs::read(dir.join("actions").join(name)).unwrap())
    };
    let layout_before = layout();
    drop(client);
    let bytes = drain::payload();
    let upload = api::Digest {
        hash: format!("{:x}", Sha256::digest(&bytes)),
        size_bytes: bytes.len() as i64,
    };
    drain::finish_upload(service, &upload, &bytes).await;
    first.assert_reaped();
    ports.into_iter().for_each(closed);

    let mut second = Launch::new(&root, "strict");
    let service = ready(&root, second.command(&dir, ports, true), ports);
    let client = connect(router).await;
    exact(&client, &digest, PAYLOAD).await;
    assert_eq!(verify_owners([a, b, c], &digest).await, pins);
    exact(&client, &upload, &bytes).await;
    for owner in [a, b, c] {
        exact(&connect(owner).await, &upload, &bytes).await;
    }
    assert_eq!(persistent_files(&dir), files_before);
    assert_eq!(layout(), layout_before);
    drop(client);
    second.stop(service).await;
    ports.into_iter().for_each(closed);

    // Losing one directory must not turn strict reopen into a fresh owner
    // initialization, even when every other role has its original files.
    let owner = dir.join("owner-2");
    let retained = root.path().join("retained-owner-2");
    fs::rename(&owner, &retained).unwrap();
    let mut missing = Launch::new(&root, "strict-missing-owner");
    refused(root.start(missing.command(&dir, ports, true), START));
    missing.assert_reaped();
    ports.into_iter().for_each(closed);
    assert_eq!(
        fs::symlink_metadata(&owner).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    config::refuse_replacement(&root, &dir, ports, &pins).await;
    assert_eq!(layout(), layout_before);
    fs::rename(retained, owner).unwrap();
    assert_eq!(persistent_files(&dir), files_before);
    assert_eq!(layout(), layout_before);
}

#[tokio::test]
async fn local_cluster_validates_duplicate_ports_before_initializing() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let (_listeners, [router, a, b, _]) = reserve();
    for (label, ports) in [
        ("duplicate-owner", [router, a, b, b]),
        ("duplicate-router", [router, a, b, router]),
    ] {
        let dir = root.store(label).unwrap();
        let mut launch = Launch::new(&root, label);
        let error = refused(root.start(launch.command(&dir, ports, false), START));
        assert!(
            error.contains("duplicate") || error.contains("distinct"),
            "{error}"
        );
        launch.assert_reaped();
        assert!(fs::read_dir(dir).unwrap().next().is_none());
    }
}

#[tokio::test]
async fn local_cluster_cleans_up_when_an_owner_or_router_port_is_busy() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    for (label, blocked_slot) in [("busy-last-owner", 3), ("busy-router", 0)] {
        let dir = root.store(label).unwrap();
        let (listeners, ports) = reserve();
        let mut listeners = listeners.map(Some);
        let blocked = listeners[blocked_slot].take().unwrap();
        drop(listeners);
        let mut launch = Launch::new(&root, label);
        let error = refused(root.start(launch.command(&dir, ports, false), START));
        // Match the actual OS diagnostic. Linux glibc and musl use different
        // descriptions for EADDRINUSE. Check the exact disputed endpoint too.
        let endpoint = address(ports[blocked_slot]);
        let expected = std::net::TcpListener::bind(endpoint).unwrap_err();
        assert_eq!(expected.kind(), std::io::ErrorKind::AddrInUse);
        assert!(
            error.contains(&format!("bind {endpoint}: {expected}").to_ascii_lowercase()),
            "{error}"
        );
        launch.assert_reaped();
        for (slot, port) in ports.into_iter().enumerate() {
            if slot != blocked_slot {
                closed(port);
            }
        }
        drop(blocked);
    }
}

#[tokio::test]
async fn local_cluster_strict_reopen_refuses_to_bootstrap_an_empty_directory() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("empty").unwrap();
    let (listeners, ports) = reserve();
    drop(listeners);
    let mut launch = Launch::new(&root, "strict-empty");
    refused(root.start(launch.command(&dir, ports, true), START));
    launch.assert_reaped();
    assert!(fs::read_dir(dir).unwrap().next().is_none());
    ports.into_iter().for_each(closed);
}
