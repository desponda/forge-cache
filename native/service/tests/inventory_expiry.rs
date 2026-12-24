#![cfg(target_os = "linux")]
//! Cross-process inventory checks using real HTTP/1.1 requests to the owner.
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

use cas_dir::Dir;
use forge_service::store::Store;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, BufRead, BufReader, Read},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::{fs::PermissionsExt, process::ExitStatusExt},
    process::{Child, Command, ExitStatus, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::oneshot,
    time::{sleep, sleep_until, timeout, timeout_at},
};
use tonic::{Request, client::Grpc, codegen::http::uri::PathAndQuery, transport::Endpoint};
use tonic_prost::ProstCodec;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const IO_TIMEOUT: Duration = Duration::from_secs(4);
const MAX_HTTP_BYTES: usize = 64 << 10;
const LEASE: Duration = Duration::from_secs(30);
const CURSOR_USE: Duration = Duration::from_secs(10);
const SCHEDULING_ALLOWANCE: Duration = Duration::from_secs(8);
const SEEDED: u8 = 70;
const NEW_BLOB: &[u8] = b"written while inventory is pinned";

struct Owner {
    child: Option<Child>,
    grpc: SocketAddr,
    http: SocketAddr,
}

fn loopback(text: &str) -> SocketAddr {
    let address: SocketAddr = text.parse().expect("parse owner startup address");
    assert_eq!(address.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_ne!(address.port(), 0);
    address
}

impl Owner {
    async fn start(dir: &Dir) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_forge-service"))
            .env_clear()
            .env("FORGE_INVENTORY_PORT", "0")
            .arg(&dir.0)
            .arg("0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start inventory owner");
        let unset = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let mut owner = Self {
            child: Some(child),
            grpc: unset,
            http: unset,
        };
        let stdout = owner.child.as_mut().unwrap().stdout.take().unwrap();
        let (send, line) = oneshot::channel();
        thread::spawn(move || {
            let mut line = String::new();
            let result = BufReader::new(stdout.take(128))
                .read_line(&mut line)
                .map(|_| line);
            let _ = send.send(result);
        });
        let line = timeout(STARTUP_TIMEOUT, line)
            .await
            .expect("inventory owner did not announce listeners")
            .unwrap()
            .unwrap();
        let (grpc, http) = line
            .strip_suffix('\n')
            .and_then(|line| line.split_once(" inventory="))
            .expect("owner startup must advertise both listeners");
        owner.grpc = loopback(grpc);
        owner.http = loopback(http);
        owner
    }

    fn stop(&mut self) -> io::Result<ExitStatus> {
        let mut child = self.child.take().expect("owner already stopped");
        let _ = child.kill();
        let (send, stopped) = mpsc::channel();
        thread::spawn(move || {
            let _ = send.send(child.wait());
        });
        stopped.recv_timeout(IO_TIMEOUT).map_err(io::Error::other)?
    }

    async fn get(&self, path: &str) -> (u16, String) {
        timeout(IO_TIMEOUT, async {
            let socket = TcpStream::connect(self.http).await.unwrap();
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
            let response = async {
                let request = HttpRequest::builder()
                    .uri(path)
                    .header("host", self.http.to_string())
                    .header("connection", "close")
                    .body(Empty::<Bytes>::new())
                    .unwrap();
                let response = sender.send_request(request).await.unwrap();
                let code = response.status().as_u16();
                let bytes = Limited::new(response.into_body(), MAX_HTTP_BYTES)
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes();
                (code, String::from_utf8(bytes.to_vec()).unwrap())
            };
            let (closed, reply) = tokio::join!(connection, response);
            closed.expect("inventory HTTP connection");
            reply
        })
        .await
        .expect("inventory HTTP request timed out")
    }

    async fn json(&self, path: &str) -> Value {
        let (status, body) = self.get(path).await;
        assert_eq!(status, 200, "{path}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    async fn idle_pins(&self) -> u8 {
        let (status, body) = self.get("/metrics").await;
        assert_eq!(status, 200);
        let gauge = body
            .lines()
            .find_map(|line| line.strip_prefix("forge_cache_inventory_idle_pins "))
            .expect("missing idle inventory pin gauge");
        let value = gauge.parse().unwrap();
        assert!(value <= 1, "more than one parked inventory snapshot");
        value
    }

    async fn write_new_blob(&self) {
        timeout(IO_TIMEOUT, async {
            let channel = Endpoint::from_shared(format!("http://{}", self.grpc))
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut client = Grpc::new(channel);
            client.ready().await.unwrap();
            let frame = WriteRequest {
                resource_name: format!(
                    "uploads/pin-coverage/blobs/{:x}/{}",
                    Sha256::digest(NEW_BLOB),
                    NEW_BLOB.len()
                ),
                finish_write: true,
                data: NEW_BLOB.to_vec(),
            };
            let reply = client
                .client_streaming(
                    Request::new(tokio_stream::iter([frame])),
                    PathAndQuery::from_static("/google.bytestream.ByteStream/Write"),
                    ProstCodec::<WriteRequest, WriteReply>::default(),
                )
                .await
                .unwrap()
                .into_inner();
            assert_eq!(reply.committed_size, NEW_BLOB.len() as i64);
        })
        .await
        .expect("foreground write timed out");
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        if self.child.is_some() {
            let _ = self.stop();
        }
    }
}

// Only the ByteStream fields needed to make a real write while a cursor is
// parked. Field numbers come from google/bytestream/bytestream.proto.
#[derive(Clone, PartialEq, Message)]
struct WriteRequest {
    #[prost(string, tag = "1")]
    resource_name: String,
    #[prost(bool, tag = "3")]
    finish_write: bool,
    #[prost(bytes = "vec", tag = "10")]
    data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct WriteReply {
    #[prost(int64, tag = "1")]
    committed_size: i64,
}

fn seed(dir: &Dir) -> Vec<String> {
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    let mut store = Store::open(&dir.0, 1 << 30, 65_536, 262_144).unwrap();
    let payloads: Vec<_> = (0..SEEDED).map(|byte| [byte]).collect();
    let hashes: Vec<_> = payloads.iter().map(Sha256::digest).collect();
    let batch: Vec<_> = hashes
        .iter()
        .zip(&payloads)
        .map(|(&hash, data)| (hash.into(), data.as_slice()))
        .collect();
    assert!(store.put_batch(&batch).unwrap().iter().all(Result::is_ok));
    let mut expected: Vec<_> = hashes.iter().map(|hash| format!("{hash:x}")).collect();
    expected.sort_unstable();
    expected
}

fn continuation(page: &Value) -> String {
    let cursor = page["nextCursor"].as_str().expect("missing continuation");
    assert!(
        cursor
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    );
    format!("/api/inventory?cursor={cursor}")
}

fn assert_rows(page: &Value, expected: &[String]) {
    let items = page["items"].as_array().unwrap();
    let hashes: Vec<_> = items
        .iter()
        .map(|item| {
            assert_eq!(item["kind"], "cas");
            assert_eq!(item["sizeBytes"], 1);
            item["hash"].as_str().unwrap()
        })
        .collect();
    assert_eq!(hashes, expected);
}

#[tokio::test]
async fn parked_cursor_is_lost_on_owner_restart() {
    let dir = Dir::new();
    let expected = seed(&dir);
    let mut old = Owner::start(&dir).await;
    let first = old.json("/api/inventory").await;
    assert_rows(&first, &expected[..32]);
    let stale = continuation(&first);
    assert_eq!(old.idle_pins().await, 1);
    assert_eq!(old.stop().unwrap().signal(), Some(9));

    let owner = Owner::start(&dir).await;
    assert_eq!(owner.idle_pins().await, 0);
    assert_eq!(owner.get(&stale).await, (410, String::new()));
    let fresh = owner.json("/api/inventory").await;
    assert_ne!(fresh["snapshot"], first["snapshot"]);
    assert_eq!(fresh["totals"], first["totals"]);
    assert_rows(&fresh, &expected[..32]);
    let second = owner.json(&continuation(&fresh)).await;
    assert_rows(&second, &expected[32..64]);
    let last = owner.json(&continuation(&second)).await;
    assert_rows(&last, &expected[64..]);
    assert!(last["nextCursor"].is_null());
    assert_eq!(owner.idle_pins().await, 0);
}

#[tokio::test]
#[ignore = "slow: waits for the real 30-second inventory deadline"]
async fn idle_inventory_expires_without_a_followup_request() {
    let dir = Dir::new();
    let expected = seed(&dir);
    let owner = Owner::start(&dir).await;
    let opened = Instant::now();
    let first = owner.json("/api/inventory").await;
    assert_rows(&first, &expected[..32]);
    assert_eq!(owner.idle_pins().await, 1);
    owner.write_new_blob().await;
    let live = owner.json("/api/capacity").await;
    assert_eq!(live["counts"]["casObjects"], (SEEDED + 1).to_string());

    // Use the continuation ten seconds into the lease. A renewed deadline
    // would fall outside the eight-second allowance on the original lease.
    sleep_until((opened + CURSOR_USE).into()).await;
    let second = owner.json(&continuation(&first)).await;
    assert_rows(&second, &expected[32..64]);
    assert_eq!(second["snapshot"], first["snapshot"]);
    assert_eq!(second["capacity"], first["capacity"]);
    assert_eq!(owner.idle_pins().await, 1);

    timeout_at((opened + LEASE + SCHEDULING_ALLOWANCE).into(), async {
        while owner.idle_pins().await != 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("idle cursor remained pinned beyond the original deadline");
    assert!(opened.elapsed() >= LEASE, "idle cursor expired early");
    assert_eq!(
        owner.get(&continuation(&second)).await,
        (410, String::new())
    );
    let fresh = owner.json("/api/inventory").await;
    assert_ne!(fresh["snapshot"], first["snapshot"]);
    assert_eq!(fresh["totals"]["objects"], SEEDED + 1);
    assert_eq!(fresh["capacity"]["admission"], live["admission"]);

    let hash = format!("{:x}", Sha256::digest(NEW_BLOB));
    let position = expected.binary_search(&hash).unwrap_err();
    let mut page = fresh;
    for _ in 0..position / 32 {
        page = owner.json(&continuation(&page)).await;
    }
    let entry = &page["items"][position % 32];
    assert_eq!(entry["hash"], hash);
    assert_eq!(entry["sizeBytes"], NEW_BLOB.len());
}
