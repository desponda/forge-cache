//! Reconcile the public dashboard report with a fixed ledger and file metadata.

use super::{
    EXIT, START,
    rpc::{Blob, Client, digest},
    support::{Service, TestRoot},
    wire::build::bazel::remote::execution::v2::{ActionResult, Digest},
};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Method, Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    net::SocketAddrV4,
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use tokio::{net::TcpStream, time::timeout};
use tonic::Code;

const SEGMENT: &str = "payload.v1.seg";
const INDEX: &str = "index.v1.redb";
const FILE_BOUND: u64 = 16 << 20;
const BLOCK: usize = 4096;
const QUOTA_TOLERANCE: u128 = 16 << 20;
const UNIT: usize = 256 << 10;

#[derive(Clone, Copy)]
struct Limits {
    bytes: u64,
    objects: u64,
    parts: u64,
}

#[derive(Clone, Copy, Default)]
struct Ledger {
    cas: u64,
    parts: u64,
    chunks: u64,
    actions: u64,
    indexed: u64,
    end: u64,
    tail: u64,
    action_bytes: u64,
}

const BOUNDED: Limits = Limits {
    bytes: (2 * UNIT + 40) as u64,
    objects: 37,
    parts: 38,
};
const AFTER_SEED: Ledger = Ledger {
    cas: 35,
    parts: 36,
    chunks: 34,
    actions: 1,
    indexed: (UNIT + 33) as u64,
    end: (UNIT + 33) as u64,
    tail: 0,
    action_bytes: 2,
};
const AT_LIMITS: Ledger = Ledger {
    cas: 36,
    parts: 37,
    chunks: 35,
    actions: 1,
    indexed: (2 * UNIT + 33) as u64,
    end: (2 * UNIT + 33) as u64,
    tail: 0,
    action_bytes: 3,
};

struct Dashboard(SocketAddrV4);

impl Dashboard {
    fn new(service: &Service) -> Self {
        Self(service.ready.inventory.expect("inventory listener"))
    }

    async fn request(&self, method: Method, path: &str, origin: bool) -> (u16, String) {
        timeout(EXIT, async {
            let socket = TcpStream::connect(self.0).await.unwrap();
            let (mut sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
            let receive = async {
                let mut builder = Request::builder()
                    .method(method)
                    .uri(path)
                    .header("host", self.0.to_string())
                    .header("connection", "close");
                if origin {
                    builder = builder.header("origin", "https://example.invalid");
                }
                let reply = sender
                    .send_request(builder.body(Empty::<Bytes>::new()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(reply.headers()["cache-control"], "no-store");
                let status = reply.status().as_u16();
                let payload = Limited::new(reply.into_body(), 128 << 10)
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes();
                (status, String::from_utf8(payload.to_vec()).unwrap())
            };
            let (closed, reply) = tokio::join!(connection, receive);
            closed.unwrap();
            reply
        })
        .await
        .unwrap_or_else(|_| panic!("{path}: dashboard deadline"))
    }

    async fn json(&self, path: &str) -> Value {
        let (code, body) = self.request(Method::GET, path, false).await;
        assert_eq!(code, 200, "{path}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    async fn capacity(&self) -> Value {
        self.json("/api/capacity").await
    }

    async fn page(&self) -> Value {
        self.json("/api/inventory").await
    }
}

fn quota(limit: u64, used: u64) -> Value {
    json!({
        "limit": limit.to_string(), "used": used.to_string(),
        "remaining": (limit - used).to_string()
    })
}

fn accounting(report: &Value) -> Value {
    json!({"admission":report["admission"], "counts":report["counts"], "charges":report["charges"]})
}

fn capacity(report: &Value, dir: &Path, limits: Limits, ledger: Ledger) {
    let segment = dir.join(SEGMENT);
    let index = dir.join(INDEX);
    let Ledger {
        cas,
        parts,
        chunks,
        actions,
        indexed,
        end,
        tail,
        action_bytes,
    } = ledger;
    let mut logical = report.clone();
    let observed = logical
        .as_object_mut()
        .unwrap()
        .remove("observedStorage")
        .unwrap();
    assert_eq!(
        logical,
        json!({
            "admission": {
                "bytes": quota(limits.bytes, end + tail + action_bytes),
                "objects": quota(limits.objects, cas + actions),
                "parts": quota(limits.parts, parts + actions),
                "segmentWritable": true,
            },
            "counts": {
                "casObjects": cas.to_string(), "actions": actions.to_string(),
                "uniqueChunks": chunks.to_string(), "casParts": parts.to_string(),
            },
            "charges": {
                "indexedChunkBytes": indexed.to_string(), "committedEndBytes": end.to_string(),
                "gapBytes": (end - indexed).to_string(), "tailBytes": tail.to_string(),
                "actionResultBytes": action_bytes.to_string(),
            },
            "observedFileLengths": {
                "segmentBytes": fs::metadata(&segment).unwrap().len().to_string(),
                "indexBytes": fs::metadata(&index).unwrap().len().to_string(),
            },
        })
    );
    physical(&observed, &segment, Some(&index));
}

fn check_file(value: &Value, path: &Path) -> u64 {
    let file = File::open(path).unwrap();
    let blocks = file.metadata().unwrap().blocks();
    let allocated = blocks.checked_mul(512).unwrap();
    let available = value["filesystemAvailableBytes"].as_str().unwrap();
    let reported: u64 = available.parse().unwrap();
    assert_eq!(
        available,
        reported.to_string(),
        "noncanonical bytes for {path:?}"
    );
    assert_eq!(
        value,
        &json!({
            "allocatedBytes": allocated.to_string(),
            "filesystemAvailableBytes": available,
        })
    );
    // Take a separate descriptor-based filesystem sample. Allocation is
    // reported in stat's 512-byte units, availability in fragment units.
    let stat = rustix::fs::fstatvfs(&file).unwrap();
    let fragment = u128::from(stat.f_frsize);
    assert_ne!(fragment, 0);
    let expected = u128::from(stat.f_bavail) * fragment;
    let reported = u128::from(reported);
    assert_eq!(reported % fragment, 0, "{path:?}");
    assert!(reported <= u128::from(stat.f_blocks) * fragment, "{path:?}");
    assert!(
        reported.abs_diff(expected) <= QUOTA_TOLERANCE,
        "{path:?}: available {reported}, statvfs {expected}, fragment {fragment}"
    );
    allocated
}

fn physical(value: &Value, segment: &Path, index: Option<&Path>) {
    let segment_bytes = check_file(&value["segment"], segment);
    if let Some(index) = index {
        let index_bytes = check_file(&value["index"], index);
        let combined = segment_bytes.checked_add(index_bytes).unwrap();
        assert_eq!(
            value["totalAllocatedBytes"].as_str().unwrap(),
            combined.to_string()
        );
    } else {
        assert_eq!(
            value["index"],
            json!({"allocatedBytes":null,"filesystemAvailableBytes":null})
        );
        assert_eq!(value["totalAllocatedBytes"], Value::Null);
    }
    assert_eq!(value.as_object().unwrap().len(), 3);
}

fn owner(root: &TestRoot, dir: &Path, limits: Limits, fifo: bool) -> Service {
    let mut cmd = root.owner(dir, 0);
    cmd.env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_MAX_BYTES", limits.bytes.to_string())
        .env("FORGE_MAX_OBJECTS", limits.objects.to_string())
        .env("FORGE_MAX_PARTS", limits.parts.to_string());
    if fifo {
        cmd.env("FORGE_RETENTION", "fifo");
    }
    root.start(cmd, START).unwrap()
}

async fn stop(mut service: Service, client: Client) {
    drop(client);
    let exit = tokio::task::spawn_blocking(move || service.terminate(EXIT))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit.status.code(), Some(0), "{exit:?}");
}

fn cursor(page: &Value) -> String {
    let cursor = page["nextCursor"].as_str().expect("continuation");
    assert!(!cursor.is_empty() && cursor.len() <= 128);
    assert!(
        cursor
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    );
    format!("/api/inventory?cursor={cursor}")
}

fn action(code: i32) -> ActionResult {
    ActionResult {
        exit_code: code,
        ..Default::default()
    }
}

async fn set_action(client: &Client, digest: &Digest, code: i32) {
    assert_eq!(
        client
            .update(digest, &action(code))
            .await
            .unwrap()
            .exit_code,
        code
    );
}

#[tokio::test]
async fn capacity_counts_shared_chunks_and_pins_a_pre_mutation_report() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("capacity").unwrap();
    let service = owner(&root, &dir, BOUNDED, false);
    let client = Client::connect(&service).await.unwrap();
    let http = Dashboard::new(&service);
    for (method, path, origin, code) in [
        (Method::GET, "/api/capacity?cursor=bad", false, 400),
        (Method::POST, "/api/capacity", false, 405),
        (Method::GET, "/api/capacity", true, 403),
    ] {
        assert_eq!(http.request(method, path, origin).await.0, code);
    }

    let prefix = Blob::new(vec![7; UNIT]);
    let repeated = Blob::new([prefix.bytes.as_slice(), &prefix.bytes].concat());
    let small: Vec<_> = (0..33).map(|n| Blob::new(vec![n])).collect();
    let more = Blob::new(vec![8; UNIT]);
    let rejected = Blob::new(b"over capacity".to_vec());
    let key = digest(b"compile");
    let seeded: Vec<_> = [&prefix, &repeated].into_iter().chain(&small).collect();
    client.put(&seeded).await.unwrap();
    set_action(&client, &key, 1).await;
    let first = http.page().await;
    let continuation = cursor(&first);
    assert_eq!(first["items"].as_array().unwrap().len(), 32);
    capacity(&first["capacity"], &dir, BOUNDED, AFTER_SEED);

    client.put(&[&prefix, &repeated]).await.unwrap();
    let duplicate = http.capacity().await;
    capacity(&duplicate, &dir, BOUNDED, AFTER_SEED);
    assert_eq!(accounting(&duplicate), accounting(&first["capacity"]));
    client.put(&[&more]).await.unwrap();
    set_action(&client, &key, 128).await;
    let replies = client.batch(&[&rejected]).await.unwrap();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].digest.as_ref(), Some(&rejected.digest));
    assert_eq!(
        replies[0].status.as_ref().unwrap().code,
        Code::ResourceExhausted as i32
    );
    let live = http.capacity().await;
    capacity(&live, &dir, BOUNDED, AT_LIMITS);
    assert_ne!(accounting(&live), accounting(&first["capacity"]));

    let second = http.json(&continuation).await;
    assert_eq!(second["snapshot"], first["snapshot"]);
    assert_eq!(second["capacity"], first["capacity"]);
    assert_eq!(second["totals"], first["totals"]);
    let saved = second["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "action")
        .unwrap();
    assert_eq!(saved["sizeBytes"], 2);
    assert!(second["nextCursor"].is_null());
    assert_eq!(http.request(Method::GET, &continuation, false).await.0, 410);
    assert_eq!(
        accounting(&http.page().await["capacity"]),
        accounting(&live)
    );
    client
        .verify(&[&prefix, &repeated, &more], &[&rejected])
        .await
        .unwrap();
    stop(service, client).await;

    OpenOptions::new()
        .append(true)
        .open(dir.join(SEGMENT))
        .unwrap()
        .write_all(&[0; 4])
        .unwrap();
    let service = owner(&root, &dir, BOUNDED, false);
    let http = Dashboard::new(&service);
    let client = Client::connect(&service).await.unwrap();
    let tail = Ledger {
        tail: 4,
        ..AT_LIMITS
    };
    capacity(&http.capacity().await, &dir, BOUNDED, tail);
    let refused = client.update(&key, &action(16384)).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(client.action(&key).await.unwrap().exit_code, 128);
    client
        .verify(&[&prefix, &repeated, &more], &[&rejected])
        .await
        .unwrap();
    capacity(&http.capacity().await, &dir, BOUNDED, tail);
    stop(service, client).await;
}

#[tokio::test]
async fn capacity_reports_a_retained_gap_after_fifo_reopen() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("retention").unwrap();
    let limits = Limits {
        bytes: 8192,
        objects: 8,
        parts: 8,
    };
    let retained = Ledger {
        cas: 2,
        parts: 2,
        chunks: 2,
        indexed: 5120,
        end: 8192,
        ..Ledger::default()
    };
    let [old, survivor, replacement] =
        [(4096, 1), (4096, 2), (1024, 3)].map(|(n, fill)| Blob::new(vec![fill; n]));
    let service = owner(&root, &dir, limits, true);
    let client = Client::connect(&service).await.unwrap();
    client.put(&[&old, &survivor]).await.unwrap();
    let http = Dashboard::new(&service);
    capacity(
        &http.capacity().await,
        &dir,
        limits,
        Ledger {
            indexed: 8192,
            ..retained
        },
    );
    client.put(&[&replacement]).await.unwrap();
    client
        .verify(&[&survivor, &replacement], &[&old])
        .await
        .unwrap();
    capacity(&http.capacity().await, &dir, limits, retained);
    stop(service, client).await;

    let service = owner(&root, &dir, limits, true);
    let client = Client::connect(&service).await.unwrap();
    client
        .verify(&[&survivor, &replacement], &[&old])
        .await
        .unwrap();
    capacity(
        &Dashboard::new(&service).capacity().await,
        &dir,
        limits,
        retained,
    );
    stop(service, client).await;
}

struct ParkedFile {
    original: PathBuf,
    parked: PathBuf,
}

impl ParkedFile {
    fn new(original: &Path) -> Self {
        let parked = original.with_extension("redb.hidden");
        assert!(!parked.exists());
        fs::rename(original, &parked).unwrap();
        Self {
            original: original.to_owned(),
            parked,
        }
    }
}

impl Drop for ParkedFile {
    fn drop(&mut self) {
        let result = fs::rename(&self.parked, &self.original);
        if !std::thread::panicking() {
            result.expect("restore the actual file before continuing");
        }
    }
}

fn bounded_index(path: &Path) -> Vec<u8> {
    let source = File::open(path).unwrap();
    let len = source.metadata().unwrap().len();
    assert!(
        (1..=FILE_BOUND).contains(&len),
        "index too large for sparse fixture"
    );
    let mut result = Vec::with_capacity(len as usize);
    source
        .take(FILE_BOUND + 1)
        .read_to_end(&mut result)
        .unwrap();
    assert_eq!(result.len() as u64, len);
    result
}

fn sparse_file(path: &Path, length: u64) -> File {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    file.set_len(length).unwrap();
    file
}

fn sparse_copy(source: &Path, destination: &Path) {
    let bytes = bounded_index(source);
    let file = sparse_file(destination, bytes.len() as u64);
    for (index, page) in bytes.chunks(BLOCK).enumerate() {
        if page.iter().any(|&byte| byte != 0) {
            file.write_all_at(page, (index * BLOCK) as u64).unwrap();
        }
    }
    drop(file);
    assert!(
        bounded_index(destination) == bytes,
        "sparse copy changed index content"
    );
}

#[tokio::test]
async fn capacity_separates_sparse_physical_storage_and_full_width_quotas() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("sparse").unwrap();
    let limits = Limits {
        bytes: u64::MAX,
        objects: u64::MAX,
        parts: u64::MAX,
    };
    let service = owner(&root, &dir, limits, false);
    let client = Client::connect(&service).await.unwrap();
    let http = Dashboard::new(&service);
    let index = dir.join(INDEX);
    let segment = dir.join(SEGMENT);
    let admission = http.capacity().await["admission"].clone();
    for name in ["bytes", "objects", "parts"] {
        assert_eq!(admission[name], quota(u64::MAX, 0));
    }
    let initial = http.capacity().await;
    for path in [&segment, &index] {
        // Swap one pathname while the owner still holds the original inode.
        let parked = ParkedFile::new(path);
        let missing = http.capacity().await;
        assert_eq!(missing["admission"], admission);
        assert_eq!(
            missing["observedFileLengths"],
            initial["observedFileLengths"]
        );
        let placeholder = sparse_file(path, 8 << 20);
        placeholder.write_all_at(&[1], 0).unwrap();
        drop(placeholder);
        let observed = http.capacity().await;
        assert_eq!(observed["admission"], admission);
        assert_eq!(
            observed["observedFileLengths"],
            initial["observedFileLengths"]
        );
        let original_segment = if path == &segment {
            &parked.parked
        } else {
            &segment
        };
        let original_index = if path == &index {
            &parked.parked
        } else {
            &index
        };
        physical(
            &observed["observedStorage"],
            original_segment,
            Some(original_index),
        );
    }
    let seed = Blob::new(b"sparse index fixture".to_vec());
    let key = digest(b"compile");
    client.put(&[&seed]).await.unwrap();
    set_action(&client, &key, 1).await;
    stop(service, client).await;

    let copy = index.with_extension("redb.sparse");
    sparse_copy(&index, &copy);
    fs::rename(copy, &index).unwrap();
    File::options()
        .write(true)
        .open(&segment)
        .unwrap()
        .set_len(FILE_BOUND)
        .unwrap();
    let allocated = fs::metadata(&segment)
        .unwrap()
        .blocks()
        .checked_mul(512)
        .unwrap();
    let service = owner(&root, &dir, limits, false);
    let client = Client::connect(&service).await.unwrap();
    let sample = Dashboard::new(&service).capacity().await;
    let end = seed.bytes.len() as u64;
    assert_eq!(
        sample["observedFileLengths"]["segmentBytes"],
        FILE_BOUND.to_string()
    );
    assert_eq!(
        sample["charges"]["tailBytes"],
        (FILE_BOUND - end).to_string()
    );
    assert_eq!(
        sample["admission"]["bytes"],
        quota(u64::MAX, FILE_BOUND + 2)
    );
    assert_eq!(
        sample["observedStorage"]["segment"]["allocatedBytes"],
        allocated.to_string()
    );
    physical(&sample["observedStorage"], &segment, Some(&index));
    client.verify(&[&seed], &[]).await.unwrap();
    assert_eq!(client.action(&key).await.unwrap().exit_code, 1);
    println!("reopened segment: {FILE_BOUND} apparent bytes, {allocated} allocated");
    println!(
        "reopened sparse index: {} apparent bytes, {} allocated",
        sample["observedFileLengths"]["indexBytes"],
        sample["observedStorage"]["index"]["allocatedBytes"]
    );
    stop(service, client).await;
}
