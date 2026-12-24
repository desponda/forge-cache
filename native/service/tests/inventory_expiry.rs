#![cfg(target_os = "linux")]
//! Cross-process inventory checks using real HTTP/1.1 requests to the owner.
#[allow(dead_code)] // Each integration target uses a subset of the shared harness.
mod support;
use forge_service::store::Store;
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    os::unix::process::ExitStatusExt,
    path::Path,
    time::{Duration, Instant},
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpStream,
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
const SIGKILL: i32 = 9;
const SEEDED: u8 = 70;
const NEW_BLOB: &[u8] = b"written while inventory is pinned";

fn start_owner(root: &TestRoot, dir: &Path) -> Service {
    let mut command = root.owner(dir, 0);
    command.env("FORGE_INVENTORY_PORT", "0");
    root.start(command, STARTUP_TIMEOUT)
        .unwrap_or_else(|error| panic!("start inventory owner: {error}"))
}

impl Service {
    async fn get(&self, path: &str) -> (u16, String) {
        let address = self.ready.inventory.expect("owner inventory address");
        timeout(IO_TIMEOUT, async {
            let socket = TcpStream::connect(address).await.unwrap();
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
            let response = async {
                let request = HttpRequest::builder()
                    .uri(path)
                    .header("host", address.to_string())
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
            let channel = Endpoint::from_shared(format!("http://{}", self.ready.address))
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

fn seed(dir: &Path) -> Vec<String> {
    let mut store = Store::open(dir, 16 << 20, 1024, 4096).unwrap();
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
async fn competing_requests_consume_a_cursor_once_and_restart_clears_the_pin() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let expected = seed(&dir);
    let mut old = start_owner(&root, &dir);
    let first = old.json("/api/inventory").await;
    assert_rows(&first, &expected[..32]);
    let cursor = continuation(&first);
    assert_eq!(old.idle_pins().await, 1);
    let (left, right) = tokio::join!(old.get(&cursor), old.get(&cursor));
    let (winner, loser) = if left.0 == 200 {
        (left, right)
    } else {
        (right, left)
    };
    assert_eq!(winner.0, 200, "{winner:?}");
    assert!(matches!(loser.0, 410 | 503), "{loser:?}");
    assert_eq!(old.get(&cursor).await, (410, String::new()));
    let second: Value = serde_json::from_str(&winner.1).unwrap();
    assert_rows(&second, &expected[32..64]);
    assert_eq!(second["snapshot"], first["snapshot"]);
    assert_eq!(second["capacity"], first["capacity"]);
    let stale = continuation(&second);
    assert_eq!(old.idle_pins().await, 1);
    let exit = old.crash(IO_TIMEOUT).unwrap();
    assert_eq!(exit.status.signal(), Some(SIGKILL), "{exit:?}");

    let mut owner = start_owner(&root, &dir);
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
    let exit = owner.terminate(IO_TIMEOUT).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

#[tokio::test]
#[ignore = "slow: waits for the real 30-second inventory deadline"]
async fn idle_inventory_expires_without_a_followup_request() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("owner").unwrap();
    let expected = seed(&dir);
    let mut owner = start_owner(&root, &dir);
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
    let exit = owner.terminate(IO_TIMEOUT).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}
