//! Exercise durable edge repair debt with real loopback owners and authority.
//! Run on Linux with cargo test --offline --locked --test edge_debt_live in native/service.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const STOP: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(50);

#[tokio::test]
async fn edge_degraded_acknowledgement_survives_authority_loss_and_repairs_only_owed_bytes() {
    timeout(Duration::from_secs(100), exercise_debt())
        .await
        .expect("edge repair fixture deadline");
}

async fn exercise_debt() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let dirs: [PathBuf; 3] = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
    let [owner0, owner1, mut owner2] = dirs.each_ref().map(|dir| start(&root, root.owner(dir, 0)));
    let ports = [&owner0, &owner1, &owner2].map(|owner| owner.ready.address.port());
    let mut authority = start_authority(&root, &actions, 0, ports);
    let authority_port = authority.ready.address.port();
    let edge_service = start_edge(&root, &actions, authority_port);
    let edge = Client::new(edge_service.ready.address.port());
    let [first, second, third] = ports.map(Client::new);

    let seed = Blob::new("seed", b"known three-replica reconnect probe");
    let owed = Blob::new(
        "owed",
        b"acknowledged by the edge with a durable obligation",
    );
    let refused = Blob::new(
        "refused",
        b"two owner commits without authority acknowledgement",
    );
    let strict = Blob::new("strict", b"three owner commits while the authority is down");
    edge.upload(&seed)
        .await
        .expect("initial fully replicated upload");
    third
        .read_exact(&seed)
        .await
        .expect("seed at the member that will stop");
    crash(&mut owner2);

    edge.upload(&owed)
        .await
        .expect("degraded upload with live authority");
    edge.confirm(&owed)
        .await
        .expect("degraded status reads authority debt");
    for owner in [&first, &second] {
        owner
            .read_exact(&owed)
            .await
            .expect("acknowledged survivor bytes");
    }

    crash(&mut authority);
    assert_debt(&actions, &[owed.obligation()]);
    assert_no_authority(edge.confirm(&owed).await);
    assert_no_authority(edge.upload(&refused).await);
    assert_no_authority(edge.confirm(&refused).await);
    for owner in [&first, &second] {
        // Check the refusal happened after two actual owner commits.
        owner
            .read_exact(&refused)
            .await
            .expect("unacknowledged survivor bytes");
    }
    edge.read_exact(&owed)
        .await
        .expect("CAS read without authority");
    assert_debt(&actions, &[owed.obligation()]);

    authority = start_authority(&root, &actions, authority_port, ports);
    assert_eq!(authority.ready.address.port(), authority_port);
    // Keep the third owner offline so completion still depends on the debt
    // query. Both digests exist on the same two owners with different outcomes.
    await_confirmation(&edge, &owed).await;
    assert_missing(edge.confirm(&refused).await);
    crash(&mut authority);
    assert_debt(&actions, &[owed.obligation()]);

    owner2 = start(&root, root.owner(&dirs[2], ports[2]));
    assert_eq!(owner2.ready.address.port(), ports[2]);
    assert_missing(third.read_exact(&owed).await);
    assert_missing(third.read_exact(&refused).await);
    // Status can now succeed without consulting the absent authority only
    // once all three owners respond. Probe read-only, without retrying a write.
    await_confirmation(&edge, &seed).await;
    edge.upload(&strict)
        .await
        .expect("strict write while authority is down");
    edge.confirm(&strict)
        .await
        .expect("strict status without authority");
    for owner in [&first, &second, &third] {
        owner
            .read_exact(&strict)
            .await
            .expect("fully replicated outage write");
    }
    assert_debt(&actions, &[owed.obligation()]);

    authority = start_authority(&root, &actions, authority_port, ports);
    assert_eq!(authority.ready.address.port(), authority_port);
    let metrics = authority
        .ready
        .inventory
        .expect("authority metrics address");
    // The completion counter advances after verified copy and durable debt
    // removal. Waiting for the copy alone would race the stopped-store check.
    timeout(Duration::from_secs(20), async {
        loop {
            match completions(metrics).await {
                0 => sleep(POLL).await,
                1 => break,
                count => panic!("unexpected repair completion count: {count}"),
            }
        }
    })
    .await
    .expect("restarted authority never completed the owed repair");
    for owner in [&first, &second, &third] {
        for blob in [&seed, &owed, &strict] {
            owner
                .read_exact(blob)
                .await
                .expect("exact acknowledged replica bytes");
        }
    }
    for owner in [&first, &second] {
        owner
            .read_exact(&refused)
            .await
            .expect("unacknowledged survivor bytes remain");
    }
    assert_missing(third.read_exact(&refused).await);
    edge.confirm(&owed)
        .await
        .expect("repaired upload triply confirmed");
    assert_missing(edge.confirm(&refused).await);
    crash(&mut authority);
    assert_debt(&actions, &[]);
}

fn start(root: &TestRoot, command: Command) -> Service {
    root.start(command, START)
        .expect("fixture service readiness")
}

fn enable_repair(command: &mut Command) {
    command
        .env("FORGE_EDGE_REPAIR", "1")
        .env("FORGE_MIRROR_ACKS", "2");
}

fn start_authority(root: &TestRoot, actions: &Path, port: u16, owners: [u16; 3]) -> Service {
    let mut command = root.router(actions, port, &[owners]);
    enable_repair(&mut command);
    command.env("FORGE_INVENTORY_PORT", "0");
    start(root, command)
}

fn start_edge(root: &TestRoot, actions: &Path, authority: u16) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("cluster-edge")
        .arg(actions)
        .arg("0")
        .arg(authority.to_string());
    enable_repair(&mut command);
    start(root, command)
}

fn crash(service: &mut Service) {
    let exit = service.crash(STOP).expect("reap fixture process");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn assert_debt(actions: &Path, expected: &[([u8; 32], u64)]) {
    // Read the real durable index after collecting the authority's exit.
    // Use the same store bounds as TestRoot::router.
    let store = Store::open(actions, 16 << 20, 1024, 4096).expect("open stopped authority");
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

async fn completions(address: SocketAddrV4) -> u64 {
    timeout(Duration::from_secs(2), async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        socket
            .take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        response
            .lines()
            .find_map(|line| {
                line.strip_prefix("forge_mirror_repair_completions_total{group=\"0\"} ")
            })
            .expect("group 0 repair completions metric")
            .parse()
            .unwrap()
    })
    .await
    .expect("metrics RPC deadline")
}

fn transient(error: &Status) -> bool {
    matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded)
}

fn assert_no_authority(reply: Result<(), Status>) {
    let error = reply.expect_err("degraded request succeeded without a live authority");
    assert!(transient(&error), "{error}");
}

fn assert_missing(reply: Result<(), Status>) {
    let error = reply.expect_err("unexpected blob or acknowledgement");
    assert_eq!(error.code(), Code::NotFound, "{error}");
}

async fn await_confirmation(edge: &Client, blob: &Blob) {
    timeout(Duration::from_secs(20), async {
        loop {
            match edge.confirm(blob).await {
                Ok(()) => return,
                Err(error) if transient(&error) => sleep(POLL).await,
                Err(error) => panic!("reconnect probe for {} failed: {error}", blob.upload),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("edge failed to resume status for {}", blob.upload));
}

struct Blob {
    bytes: &'static [u8],
    key: [u8; 32],
    resource: String,
    upload: String,
}

impl Blob {
    fn new(label: &str, bytes: &'static [u8]) -> Self {
        let digest = Sha256::digest(bytes);
        let resource = format!("blobs/{digest:x}/{}", bytes.len());
        Self {
            bytes,
            key: digest.into(),
            upload: format!("uploads/{label}/{resource}"),
            resource,
        }
    }

    fn obligation(&self) -> ([u8; 32], u64) {
        (self.key, self.bytes.len() as u64)
    }
}

struct Client(Channel);

impl Client {
    fn new(port: u16) -> Self {
        Self(
            Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
                .unwrap()
                .connect_timeout(Duration::from_secs(2))
                .timeout(RPC)
                .connect_lazy(),
        )
    }

    async fn upload(&self, blob: &Blob) -> Result<(), Status> {
        let mut rpc = ByteStreamClient::new(self.0.clone());
        let body = tokio_stream::iter([WriteRequest {
            resource_name: blob.upload.clone(),
            data: blob.bytes.to_vec(),
            finish_write: true,
            ..Default::default()
        }]);
        let result = rpc.write(request(body)).await?.into_inner();
        assert_eq!(result.committed_size, blob.bytes.len() as i64);
        Ok(())
    }

    async fn confirm(&self, blob: &Blob) -> Result<(), Status> {
        let mut rpc = ByteStreamClient::new(self.0.clone());
        let result = rpc
            .query_write_status(request(QueryWriteStatusRequest {
                resource_name: blob.upload.clone(),
            }))
            .await?
            .into_inner();
        assert!(result.complete);
        assert_eq!(result.committed_size, blob.bytes.len() as i64);
        Ok(())
    }

    async fn read_exact(&self, blob: &Blob) -> Result<(), Status> {
        timeout(RPC, async {
            let mut rpc = ByteStreamClient::new(self.0.clone()).max_decoding_message_size(4096);
            let mut frames = rpc
                .read(request(ReadRequest {
                    resource_name: blob.resource.clone(),
                    ..Default::default()
                }))
                .await?
                .into_inner();
            let mut received = 0;
            while let Some(frame) = frames.message().await? {
                let end = received + frame.data.len();
                assert!(end > received && end <= blob.bytes.len());
                assert_eq!(frame.data.as_ref(), &blob.bytes[received..end]);
                received = end;
            }
            assert_eq!(received, blob.bytes.len());
            Ok(())
        })
        .await
        .expect("ByteStream read deadline")
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}
