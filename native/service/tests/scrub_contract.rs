#![cfg(target_os = "linux")]
//! Port of the v1 scrub CLI fixture on disposable, real owner volumes.

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod cli_process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::Read,
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

type Cas = ContentAddressableStorageClient<Channel>;

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(10);
const CLI: Duration = Duration::from_secs(55);
const STOP: Duration = Duration::from_secs(3);
const STDIO_LIMIT: usize = 32 << 10;
const FILE_LIMIT: u64 = 16 << 20;
const SEGMENT: &str = "payload.v1.seg";
const STORE_FILES: [&str; 2] = [SEGMENT, "index.v1.redb"];

struct Blob {
    bytes: Vec<u8>,
    digest: Digest,
}

impl Blob {
    fn new(index: u8) -> Self {
        let bytes = format!("forge-scrub-v1/{index}").into_bytes();
        let digest = Digest {
            hash: format!("{:x}", Sha256::digest(&bytes)),
            size_bytes: bytes.len() as i64,
        };
        Self { bytes, digest }
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

struct Peer {
    service: Service,
    cas: Cas,
}

impl Peer {
    async fn start(root: &TestRoot, command: Command) -> Self {
        let service = root
            .start(command, START)
            .expect("listen on fixture loopback");
        assert!(service.ready.inventory.is_none());
        let address: SocketAddrV4 = service.ready.address;
        let channel = timeout(
            RPC,
            Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect(),
        )
        .await
        .expect("connect within the owner RPC budget")
        .unwrap();
        Self {
            service,
            cas: Cas::new(channel),
        }
    }

    async fn owner(root: &TestRoot, dir: &Path, port: u16) -> Self {
        let mut command = command();
        command
            .arg(dir)
            .arg(port.to_string())
            .env("FORGE_PREFILL_SOURCE", "1");
        let owner = Self::start(root, command).await;
        assert!(port == 0 || owner.port() == port);
        owner
    }

    fn port(&self) -> u16 {
        self.service.ready.address.port()
    }

    fn stop(self) {
        let Self { mut service, cas } = self;
        drop(cas);
        let result = service.crash(STOP).expect("kill and reap fixture process");
        assert_eq!(result.status.signal(), Some(9), "{result:?}");
    }

    async fn put(&mut self, blobs: &[&Blob]) {
        let reply = timeout(
            RPC,
            self.cas
                .batch_update_blobs(request(BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: blobs
                        .iter()
                        .map(|blob| batch_update_blobs_request::Request {
                            digest: Some(blob.digest.clone()),
                            data: blob.bytes.clone(),
                            compressor: 0,
                        })
                        .collect(),
                    ..Default::default()
                })),
        )
        .await
        .expect("put fixture blobs deadline")
        .unwrap()
        .into_inner();
        assert_eq!(reply.responses.len(), blobs.len());
        for (item, blob) in reply.responses.into_iter().zip(blobs) {
            assert_eq!(item.digest.as_ref(), Some(&blob.digest));
            assert_eq!(item.status.map_or(0, |status| status.code), 0);
        }
    }

    async fn expect_blob(&mut self, blob: &Blob, code: Code) {
        let reply = timeout(
            RPC,
            self.cas.batch_read_blobs(request(BatchReadBlobsRequest {
                digest_function: 1,
                digests: vec![blob.digest.clone()],
                ..Default::default()
            })),
        )
        .await
        .expect("verify fixture blob deadline")
        .unwrap()
        .into_inner();
        let [item] = reply.responses.as_slice() else {
            panic!("expected one reply: {reply:?}")
        };
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            code as i32
        );
        assert_eq!(
            item.data.as_ref(),
            if code == Code::Ok {
                blob.bytes.as_slice()
            } else {
                &[]
            }
        );
    }
}

fn request<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(RPC);
    request
}

fn triple([first, second, third]: [u16; 3]) -> String {
    format!("{first},{second},{third}")
}

struct Cli<'a> {
    root: &'a TestRoot,
    actions: &'a Path,
}

impl Cli<'_> {
    fn run(&self, name: &str, args: &[&str], directories: &[PathBuf]) -> Output {
        let mut command = command();
        command
            .current_dir(self.root.path())
            .arg(name)
            .arg(self.actions)
            .args(args)
            .args(directories);
        if name == "scrub"
            && let Some(parallel) = std::env::var_os("FORGE_SCRUB_PARALLEL")
        {
            command.env("FORGE_SCRUB_PARALLEL", parallel);
        }
        cli_process::output(&mut command, CLI, STDIO_LIMIT)
            .unwrap_or_else(|error| panic!("{name} {args:?}: {error}"))
    }

    fn scrub(&self, generation: u64, group: usize, limit: usize, cursor: &str) -> Output {
        self.run(
            "scrub",
            &[
                &generation.to_string(),
                &group.to_string(),
                &limit.to_string(),
                cursor,
            ],
            &[],
        )
    }
}

fn success(output: Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("UTF-8 CLI stdout")
}

fn refusal(output: Output, allowed: &[&str]) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let reason = String::from_utf8(output.stderr).expect("UTF-8 CLI stderr");
    assert!(allowed.iter().any(|part| reason.contains(part)), "{reason}");
}

fn report(output: Output) -> Value {
    serde_json::from_str(&success(output)).expect("complete scrub report")
}

fn replica(port: u16, verified: usize, missing: usize, corrupt: usize) -> Value {
    json!({"port": port, "verified": verified, "missing": missing, "corrupt": corrupt})
}

fn healthy(ports: [u16; 3], verified: usize) -> [Value; 3] {
    ports.map(|port| replica(port, verified, 0, 0))
}

fn page(
    generation: &str,
    group: usize,
    scanned: usize,
    checked: usize,
    logical_bytes: usize,
    replicas: [Value; 3],
) -> Value {
    json!({
        "version": 1, "generation": generation, "group": group,
        "scanned": scanned, "checked": checked, "historical": scanned - checked,
        "logical_bytes": logical_bytes, "replicas": replicas, "findings": [], "next_cursor": "done",
    })
}

fn cursor(report: &Value) -> &str {
    let cursor = report["next_cursor"].as_str().expect("scrub cursor");
    let (scope, digest) = cursor
        .split_once(':')
        .expect("scrub cursor binds scope and digest");
    assert!(
        [scope, digest].iter().all(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        }),
        "{cursor}"
    );
    cursor
}

fn read_file(path: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    File::open(path)
        .unwrap()
        .take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(
        bytes.len() as u64 <= FILE_LIMIT,
        "fixture file exceeded bound: {}",
        path.display()
    );
    bytes
}

fn flip(path: &Path, item: &Blob) -> Vec<u8> {
    let original = read_file(path);
    let mut positions = original
        .windows(item.len())
        .enumerate()
        .filter_map(|(index, bytes)| (bytes == item.bytes).then_some(index));
    let offset = positions.next().expect("exact raw blob in stopped segment");
    assert!(positions.next().is_none(), "raw blob must occur only once");
    let mut corrupt = original.clone();
    corrupt[offset] ^= 1;
    fs::write(path, corrupt).unwrap();
    original
}

fn capture(owners: &[PathBuf; 3], actions: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    owners
        .iter()
        .flat_map(|dir| STORE_FILES.map(|name| dir.join(name)))
        .chain(
            [SEGMENT, "index.v1.redb", "members.v1", "placement.v1"].map(|name| actions.join(name)),
        )
        .map(|path| {
            let bytes = read_file(&path);
            (path, bytes)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scrub_cli_reports_replica_faults_without_writes_and_skips_historical_copies() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let dirs = std::array::from_fn(|index| root.store(&format!("owner{index}")).unwrap());
    let cli = Cli {
        root: &root,
        actions: &actions,
    };
    let [first, damaged, last] = [3, 6, 2].map(Blob::new);
    // Independently pinned digest order and equal-weight growth assignments.
    // Buckets 19969 and 51007 move; bucket 58383 stays in group zero.
    for (item, prefix) in [
        (&first, "014ec30e"),
        (&damaged, "0fe4dfba"),
        (&last, "3fc74205"),
    ] {
        assert_eq!(&item.digest.hash[..8], prefix);
    }

    let (mut left, mut middle, mut right) = tokio::join!(
        Peer::owner(&root, &dirs[0], 0),
        Peer::owner(&root, &dirs[1], 0),
        Peer::owner(&root, &dirs[2], 0),
    );
    let ports = [left.port(), middle.port(), right.port()];
    let mut route_command = command();
    route_command
        .arg("cluster")
        .arg(&actions)
        .args(["0", &triple(ports)]);
    let mut router = Peer::start(&root, route_command).await;

    assert_eq!(
        report(cli.scrub(1, 0, 128, "start")),
        page("1", 0, 0, 0, 0, healthy(ports, 0))
    );
    left.put(&[&first, &damaged, &last]).await;
    middle.put(&[&first, &damaged, &last]).await;
    right.put(&[&first, &last]).await;

    let payload = dirs[0].join(SEGMENT);
    left.stop();
    let original = flip(&payload, &damaged);
    let mut left = Peer::owner(&root, &dirs[0], ports[0]).await;
    let before = capture(&dirs, &actions);
    let head = report(cli.scrub(1, 0, 1, "start"));
    let next = cursor(&head);
    let mut expected_head = page("1", 0, 1, 1, first.len(), healthy(ports, 1));
    expected_head["next_cursor"] = json!(next);
    assert_eq!(head, expected_head);
    let tail = report(cli.scrub(1, 0, 128, next));
    let mut expected_tail = page(
        "1",
        0,
        2,
        2,
        damaged.len() + last.len(),
        [
            replica(ports[0], 1, 0, 1),
            replica(ports[1], 2, 0, 0),
            replica(ports[2], 1, 1, 0),
        ],
    );
    expected_tail["findings"] = json!([{
        "hash": damaged.digest.hash, "size": damaged.len(),
        "missing_ports": [ports[2]], "corrupt_ports": [ports[0]],
    }]);
    assert_eq!(tail, expected_tail);

    for (path, bytes) in before {
        assert!(
            read_file(&path) == bytes,
            "scrub changed {}",
            path.display()
        );
    }
    left.expect_blob(&damaged, Code::DataLoss).await;
    right.expect_blob(&damaged, Code::NotFound).await;
    router.expect_blob(&damaged, Code::Ok).await;

    refusal(
        cli.run("reconcile", &["1", "0", "128", next], &[]),
        &["invalid reconciliation cursor"],
    );
    let other = success(cli.run("reconcile", &["1", "0", "1", "start"], &[]));
    let other_cursor = other
        .trim()
        .strip_prefix("scanned=1 verified=1 repaired=0 logical_bytes=16 next_cursor=")
        .filter(|token| !token.is_empty() && !token.chars().any(char::is_whitespace))
        .unwrap_or_else(|| panic!("unexpected reconciliation page: {other:?}"));
    refusal(
        cli.scrub(1, 0, 128, other_cursor),
        &["invalid scrub cursor"],
    );
    refusal(
        cli.scrub(1, 0, 128, &format!("{next}!")),
        &["digest", "cursor"],
    );
    refusal(cli.scrub(1, 0, 129, next), &["inventory rows"]);

    right.stop();
    refusal(
        cli.scrub(1, 0, 128, next),
        &[
            "scrub inventory RPC failed for group 0",
            "scrub inventory RPC timed out for group 0",
        ],
    );
    let substitute_dir = root.store("substitute").unwrap();
    let substitute = Peer::owner(&root, &substitute_dir, ports[2]).await;
    refusal(
        cli.scrub(1, 0, 128, next),
        &["scrub inventory RPC failed for group 0"],
    );
    substitute.stop();
    let mut right = Peer::owner(&root, &dirs[2], ports[2]).await;
    assert_eq!(report(cli.scrub(1, 0, 128, next)), tail);

    left.stop();
    fs::write(&payload, original).unwrap();
    let left = Peer::owner(&root, &dirs[0], ports[0]).await;
    right.put(&[&damaged]).await;
    assert_eq!(
        report(cli.scrub(1, 0, 128, next)),
        page("1", 0, 2, 2, damaged.len() + last.len(), healthy(ports, 2),)
    );

    let scratch: [PathBuf; 3] =
        std::array::from_fn(|index| root.store(&format!("scratch{index}")).unwrap());
    let targets: [PathBuf; 3] =
        std::array::from_fn(|index| root.store(&format!("target{index}")).unwrap());
    let scratch = tokio::join!(
        Peer::owner(&root, &scratch[0], 0),
        Peer::owner(&root, &scratch[1], 0),
        Peer::owner(&root, &scratch[2], 0),
    );
    let scratch = [scratch.0, scratch.1, scratch.2];
    let new_ports = scratch.each_ref().map(Peer::port);
    router.stop();
    for peer in [left, middle, right].into_iter().chain(scratch) {
        peer.stop();
    }
    let growth_paths: Vec<_> = dirs.into_iter().chain(targets).collect();
    assert_eq!(
        success(cli.run("grow", &["1", &triple(new_ports)], &growth_paths)).trim(),
        format!(
            "generation=2 scanned_entries=9 moved_objects=2 logical_bytes={} copies=3 caught_up=2",
            first.len() + last.len()
        )
    );
    refusal(cli.scrub(2, 0, 128, next), &["invalid scrub cursor"]);
    refusal(cli.scrub(1, 0, 128, next), &["scrub generation changed"]);

    flip(&payload, &first);
    let mut expanded = Vec::with_capacity(6);
    for (dir, port) in growth_paths.iter().zip(ports.into_iter().chain(new_ports)) {
        expanded.push(Peer::owner(&root, dir, port).await);
    }
    let old_head = report(cli.scrub(2, 0, 1, "start"));
    let after_growth = cursor(&old_head);
    let mut expected_old_head = page("2", 0, 1, 0, 0, healthy(ports, 0));
    expected_old_head["next_cursor"] = json!(after_growth);
    assert_eq!(old_head, expected_old_head);
    refusal(
        cli.scrub(2, 1, 128, after_growth),
        &["invalid scrub cursor"],
    );
    assert_eq!(
        report(cli.scrub(2, 0, 128, after_growth)),
        page("2", 0, 2, 1, damaged.len(), healthy(ports, 1))
    );
    assert_eq!(
        report(cli.scrub(2, 1, 128, "start")),
        page(
            "2",
            1,
            2,
            2,
            first.len() + last.len(),
            healthy(new_ports, 2)
        )
    );

    expanded[3].put(&[&damaged]).await;
    refusal(
        cli.scrub(2, 1, 128, "start"),
        &["scrub found unexpected placement in group 1"],
    );
    for peer in expanded {
        peer.stop();
    }
}
