//! Compare dependency proof RPCs on two real edges of one fixed layout.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use hyper::{body::Incoming, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, task::JoinSet, time::timeout};
use tonic::{Code, body::Body, transport::Endpoint};
use tower::ServiceExt as _;
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);
const PIN: &str = "x-forge-static-replica-v1";

fn command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear().env("TOKIO_WORKER_THREADS", "2");
    cmd
}

fn setup(cmd: &mut Command) -> String {
    let result = process::output(cmd, START, 4096).expect("bounded setup command");
    assert!(result.status.success(), "{cmd:?}: {result:?}");
    String::from_utf8(result.stdout).unwrap()
}

fn prepare(dir: &Path) -> String {
    let output = setup(command().arg("prepare-member").arg(dir));
    let pin = output.strip_suffix('\n').expect("prepared member pin");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    pin.to_owned()
}

fn member_list(ports: [u16; 2], pins: &[String; 2]) -> String {
    format!("{}={},{}={}", ports[0], pins[0], ports[1], pins[1])
}

fn cas_owner(root: &TestRoot, dir: &Path) -> Service {
    let mut cmd = command();
    cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_LOCAL_VERIFY", "1")
        .arg(dir)
        .arg("0");
    root.start(cmd, START)
        .expect("existing standard CAS owner with pinned verifier")
}

fn edge(root: &TestRoot, layout: &Path, local_verify: bool) -> Service {
    let mut cmd = command();
    cmd.arg("disposable-edge").arg(layout).arg("0");
    if local_verify {
        cmd.env("FORGE_LOCAL_VERIFY", "1");
    }
    root.start(cmd, START).expect("disposable edge")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn lose(mut owner: Service) {
    let address = owner.ready.address;
    let exit = owner.crash(START).expect("kill and reap CAS owner");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let error = timeout(RPC, TcpStream::connect(address))
        .await
        .expect("fresh dial deadline")
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConnectionRefused, "{error}");
}

#[derive(Debug, PartialEq, Eq)]
enum Method {
    Read,
    Verify,
}

type Calls = Arc<Mutex<Vec<Method>>>;

/// Observe method and pin without answering or decoding the RPC. Bodies and
/// trailers stream between the edge and the one real CAS owner.
fn observe_owner(
    listener: tokio::net::TcpListener,
    owner: SocketAddrV4,
    pin: &str,
) -> (Calls, JoinSet<()>) {
    let channel = Endpoint::from_shared(format!("http://{owner}"))
        .unwrap()
        .connect_timeout(RPC)
        .buffer_size(4)
        .concurrency_limit(4)
        .connect_lazy();
    let calls = Calls::default();
    let recorded = calls.clone();
    let pin = hyper::header::HeaderValue::from_str(pin).unwrap();
    let mut observer = JoinSet::new();
    observer.spawn(async move {
        let mut sessions = JoinSet::new();
        loop {
            tokio::select! {
                finished = sessions.join_next(), if !sessions.is_empty() => {
                    finished.expect("owner relay session").expect("owner relay task");
                }
                accepted = listener.accept(), if sessions.len() < 4 => {
                    let (socket, _) = accepted.expect("accept loopback relay");
                    let channel = channel.clone();
                    let pin = pin.clone();
                    let recorded = recorded.clone();
                    sessions.spawn(async move {
                        let forward = service_fn(move |request: hyper::Request<Incoming>| {
                            let method = match request.uri().path() {
                                "/google.bytestream.ByteStream/Read" => Method::Read,
                                "/forge.migration.v1.ContentVerifier/Verify" => Method::Verify,
                                path => panic!("unexpected CAS owner method {path}"),
                            };
                            let pins = request.headers().get_all(PIN);
                            let mut pins = pins.iter();
                            assert_eq!(pins.next(), Some(&pin), "request must carry the layout pin");
                            assert!(pins.next().is_none(), "duplicate replica pin");
                            {
                                let mut calls = recorded.lock().unwrap();
                                assert!(calls.len() < 8, "unexpected owner requests");
                                calls.push(method);
                            }
                            channel.clone().oneshot(request.map(Body::new))
                        });
                        // Closing an edge can interrupt an otherwise idle HTTP/2
                        // session. Active RPC failures surface at the client.
                        let _ = http2::Builder::new(TokioExecutor::new())
                            .max_concurrent_streams(4)
                            .serve_connection(TokioIo::new(socket), forward)
                            .await;
                    });
                }
            }
        }
    });
    (calls, observer)
}

fn trace(calls: &Calls, expected: &[Method]) {
    let actual = std::mem::take(&mut *calls.lock().unwrap());
    assert_eq!(actual.as_slice(), expected);
}

fn slot(key: &str) -> u8 {
    // Fixed two-way layout uses the first little-endian 16-bit hash word.
    u8::from_str_radix(&key[..2], 16).unwrap() & 1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn opted_in_edge_uses_owner_receipt_and_keeps_downloads_and_outage_semantics() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("disposable edge verification deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let cas_dirs = ["cas-0", "cas-1"].map(|name| root.store(name).unwrap());
    let action_dirs = ["actions-0", "actions-1"].map(|name| root.store(name).unwrap());
    let cas_pins = cas_dirs.each_ref().map(|dir| prepare(dir));
    let action_pins = action_dirs.each_ref().map(|dir| prepare(dir));
    let owners = cas_dirs.each_ref().map(|dir| cas_owner(&root, dir));
    let [healthy_owner, lost_owner] = owners;

    // Only the healthy owner uses a relay. Loss of the other owner must be
    // a real opening refusal, with no proxy in that path.
    let relay = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let cas_ports = [
        relay.local_addr().unwrap().port(),
        lost_owner.ready.address.port(),
    ];
    let (calls, mut relay_tasks) = observe_owner(relay, healthy_owner.ready.address, &cas_pins[0]);
    let reservations: [TcpListener; 2] =
        std::array::from_fn(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let action_ports = reservations
        .each_ref()
        .map(|s| s.local_addr().unwrap().port());
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(member_list(cas_ports, &cas_pins))
            .arg(member_list(action_ports, &action_pins)),
    );
    let mut records = Vec::with_capacity(action_ports.len());
    for ((socket, port), dir) in reservations.into_iter().zip(action_ports).zip(&action_dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
        drop(socket);
        let mut cmd = command();
        cmd.arg("disposable-actions")
            .arg(&layout)
            .arg(port.to_string())
            .arg(dir);
        let record = root.start(cmd, START).expect("bound record shard");
        assert_eq!(record.ready.address.port(), port);
        records.push(record);
    }

    let healthy = Blob::new(&vec![0; 64 << 10]);
    let lost = Blob::new(&vec![1; 64 << 10]);
    let mixed_key = digest(b"mixed action 1");
    let healthy_key = digest(b"healthy action 0");
    assert_eq!(slot(&digest(&healthy.data).hash), 0);
    assert_eq!(slot(&digest(&lost.data).hash), 1);
    assert_eq!((slot(&mixed_key.hash), slot(&healthy_key.hash)), (1, 1));
    Client::new(&healthy_owner).put(&[&healthy]).await;
    Client::new(&lost_owner).put(&[&lost]).await;

    let default = edge(&root, &layout, false);
    let opted_in = edge(&root, &layout, true);
    let ordinary = Client::new(&default);
    let compact = Client::new(&opted_in);
    let mixed = action_result(&[&healthy, &lost], None);
    let surviving = action_result(&[&healthy], None);

    // Each record written via one edge is reused by the other edge, with the
    // same record shard online in both modes. Publication still streams.
    assert_eq!(compact.update(&mixed_key, &mixed).await.unwrap(), mixed);
    trace(&calls, &[Method::Read]);
    assert_eq!(
        ordinary.update(&healthy_key, &surviving).await.unwrap(),
        surviving
    );
    trace(&calls, &[Method::Read]);
    assert_eq!(ordinary.action(&mixed_key).await.unwrap(), mixed);
    trace(&calls, &[Method::Read]);
    assert_eq!(compact.action(&mixed_key).await.unwrap(), mixed);
    trace(&calls, &[Method::Verify]);

    compact.stream(&healthy, 0, 0, Code::Ok).await;
    trace(&calls, &[Method::Read]);

    lose(lost_owner).await;
    // Use a new edge transport so the miss specifically exercises opening
    // disconnect classification instead of a reset on a warm channel.
    drop(compact);
    stop(opted_in);
    let opted_in = edge(&root, &layout, true);
    let compact = Client::new(&opted_in);
    assert_eq!(
        compact.action(&mixed_key).await.unwrap_err().code(),
        Code::NotFound
    );
    trace(&calls, &[Method::Verify]);
    assert_eq!(compact.action(&healthy_key).await.unwrap(), surviving);
    trace(&calls, &[Method::Verify]);
    compact.stream(&healthy, 0, 0, Code::Ok).await;
    trace(&calls, &[Method::Read]);

    drop((ordinary, compact));
    stop(default);
    stop(opted_in);
    for record in records {
        stop(record);
    }
    relay_tasks.shutdown().await;
    stop(healthy_owner);
}
