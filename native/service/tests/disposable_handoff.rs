//! Verify a one-copy action handoff after the sole owner is killed.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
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

use std::{
    ffi::OsString,
    fs::{self, File},
    io::{ErrorKind, Read},
    net::Ipv4Addr,
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpSocket, TcpStream},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use tonic::{Code, Request, transport::Endpoint};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);
const HANDOFF: Duration = Duration::from_secs(5);
const MAX_FILE: u64 = 8 << 20;

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn setup(command: &mut Command) {
    let output = process::output(command, START, 4096).expect("bounded setup command");
    assert!(output.status.success(), "{command:?}: {output:?}");
}

fn owner(root: &TestRoot, store: &Path) -> Service {
    setup(cli().arg("prepare-member").arg(store));
    let mut command = root.owner(store, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    root.start(command, START)
        .expect("prepared owner readiness")
}

fn on_slot(slot: usize, variant: u8, size: usize) -> Blob {
    let mut bytes: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
    bytes[1] = variant;
    for nonce in 0..=u8::MAX {
        bytes[0] = nonce;
        let hash = digest(&bytes).hash;
        // For two owners, the low bit of the little-endian partition selects
        // the owner. The expected slot comes from the fixture bytes.
        if usize::from(u8::from_str_radix(&hash[..2], 16).unwrap()) % 2 == slot {
            return Blob::new(&bytes);
        }
    }
    panic!("no digest for fixture slot {slot}");
}

fn disk_state(dir: &Path) -> Vec<(OsString, String, i64)> {
    let mut files = Vec::new();
    for file in fs::read_dir(dir).expect("read fixture store").take(9) {
        let file = file.expect("store entry");
        let meta = file.metadata().expect("store metadata");
        assert!(file.file_type().unwrap().is_file(), "{file:?}");
        assert!(meta.len() <= MAX_FILE, "{file:?}");
        let mut bytes = Vec::new();
        File::open(file.path())
            .unwrap()
            .take(MAX_FILE + 1)
            .read_to_end(&mut bytes)
            .unwrap();
        assert!(bytes.len() as u64 <= MAX_FILE && bytes.len() as u64 == meta.len());
        let value = digest(&bytes);
        files.push((file.file_name(), value.hash, value.size_bytes));
    }
    assert!(!files.is_empty() && files.len() <= 8, "{dir:?}");
    files.sort_unstable();
    files
}

async fn stop_and_reserve(owner: &mut Service) -> TcpSocket {
    let address = owner.ready.address;
    let exit = owner.crash(START).expect("kill and reap owner");
    assert_eq!(
        exit.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );

    // Reserve the old port without listening, including if TIME_WAIT from
    // the verified action proof is still present.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket
        .bind((Ipv4Addr::LOCALHOST, address.port()).into())
        .unwrap();
    socket.set_reuseaddr(false).unwrap();
    assert_eq!(
        timeout(RPC, TcpStream::connect(address))
            .await
            .expect("listener refusal deadline")
            .expect_err("stopped owner accepted a new connection")
            .kind(),
        ErrorKind::ConnectionRefused,
    );
    socket
}

async fn observe_disconnect(client: &Client, unheld: &Blob, deadline: Instant) {
    // Allow only connection retirement on a separate unheld witness. The
    // subsequent payload verdicts are one-shot and never retried.
    timeout_at(deadline, async {
        loop {
            match client.find(&[unheld]).await {
                Ok(missing) => {
                    assert_eq!(missing, [digest(&unheld.data)]);
                    break;
                }
                Err(error) if error.code() == Code::Unavailable => {
                    sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("unexpected disconnect witness: {error}"),
            }
        }
    })
    .await
    .expect("router did not observe the owner's refused connection");
}

async fn wrong_size_is_absent(router: &Service, blob: &Blob) {
    let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy();
    let mut client = ByteStreamClient::new(channel);
    let hash = digest(&blob.data).hash;
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{hash}/{}", blob.data.len() + 1),
        ..Default::default()
    });
    request.set_timeout(RPC);
    let error = timeout(RPC, client.read(request))
        .await
        .expect("wrong-size read deadline")
        .expect_err("a handoff for one size answered a different digest pair");
    assert_eq!(error.code(), Code::NotFound);
}

async fn exercise(enabled: bool) {
    let root = TestRoot::new().unwrap();
    let stores = ["offline", "healthy", "authority"].map(|name| root.store(name).unwrap());
    let mut offline = owner(&root, &stores[0]);
    let mut healthy = owner(&root, &stores[1]);
    setup(
        cli()
            .arg("disposable-init")
            .arg(&stores[2])
            .args([&offline, &healthy].map(|owner| owner.ready.address.port().to_string())),
    );

    let no_scratch = root.path().join("no-scratch");
    let mut command = cli();
    command
        .arg("disposable-router")
        .arg(&stores[2])
        .arg("0")
        .env("TMPDIR", &no_scratch);
    if enabled {
        command.env("FORGE_DISPOSABLE_HANDOFF", "1");
    }
    let mut router = root
        .start(command, START)
        .expect("disposable router readiness");
    let client = Client::new(&router);

    let held = on_slot(0, 1, 80 << 10);
    let stdout = on_slot(0, 2, 143);
    let surviving = on_slot(1, 3, 257);
    let unheld = on_slot(0, 4, 193);
    let action = digest(b"handoff after terminal action success");
    let unpublished_hit = digest(b"published but never looked up");
    let result = action_result(&[&held, &surviving], Some(&stdout));
    let never_read_action = action_result(&[&unheld], None);

    client.put(&[&held, &stdout, &surviving, &unheld]).await;
    assert_eq!(client.update(&action, &result).await.unwrap(), result);
    assert_eq!(
        client
            .update(&unpublished_hit, &never_read_action)
            .await
            .unwrap(),
        never_read_action
    );
    client.read(&[&unheld], &[Code::Ok]).await;
    let direct = Client::new(&healthy);
    direct
        .read(
            &[&held, &stdout, &surviving],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    let before = stores.each_ref().map(|store| disk_state(store));

    // Await the completed ActionCache result before touching the owner.
    // No download of the held objects has been issued to the router yet.
    assert_eq!(client.action(&action).await.unwrap(), result);
    let hit_seen = Instant::now();
    let _port = stop_and_reserve(&mut offline).await;
    let handoff_end = hit_seen + HANDOFF;
    let early_deadline = if enabled {
        handoff_end
    } else {
        Instant::now() + START
    };
    observe_disconnect(&client, &unheld, early_deadline).await;
    let held_code = if enabled { Code::Ok } else { Code::NotFound };

    timeout_at(early_deadline, async {
        // Cross a 64 KiB frame boundary and require exact data and completion.
        client.stream(&held, (64 << 10) - 11, 33, held_code).await;
        client
            .read(
                &[&held, &unheld, &surviving, &stdout],
                &[held_code, Code::NotFound, Code::Ok, held_code],
            )
            .await;

        // Neither stale action proof nor write-status confirmation may use RAM.
        assert_eq!(
            client.action(&action).await.unwrap_err().code(),
            Code::NotFound
        );
        client.missing(&[&held, &surviving], &[&held]).await;
        assert_eq!(
            client.query(&held).await.unwrap_err().code(),
            Code::NotFound
        );
        wrong_size_is_absent(&router, &held).await;
        if enabled {
            // Establish that the fresh proof miss did not end the handoff.
            client.stream(&held, 0, 0, Code::Ok).await;
        }
    })
    .await
    .expect("post-hit assertions exceeded their deadline");

    if enabled {
        // Publication preceded the completed hit, so the lower bound is
        // derived from observed completion and is independent of proof time.
        sleep_until(handoff_end).await;
        assert!(hit_seen.elapsed() >= HANDOFF);
        client.stream(&held, 0, 0, Code::NotFound).await;
        client
            .read(
                &[&held, &stdout, &surviving],
                &[Code::NotFound, Code::NotFound, Code::Ok],
            )
            .await;
    }

    direct
        .read(
            &[&held, &stdout, &surviving],
            &[Code::NotFound, Code::NotFound, Code::Ok],
        )
        .await;
    assert_eq!(stores.each_ref().map(|store| disk_state(store)), before);
    assert!(
        !no_scratch.exists(),
        "read path created a scratch directory"
    );
    assert!(router.terminate(START).unwrap().status.success());
    assert!(healthy.terminate(START).unwrap().status.success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_handoff_serves_after_owner_death_only_until_expiry() {
    timeout(Duration::from_secs(75), exercise(true))
        .await
        .expect("handoff trial deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_handoff_disabled_keeps_the_post_hit_owner_miss() {
    timeout(Duration::from_secs(75), exercise(false))
        .await
        .expect("default trial deadline");
}
