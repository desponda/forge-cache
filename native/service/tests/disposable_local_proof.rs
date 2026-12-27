//! Disposable action hits may verify non-descriptor dependencies at their pinned owners.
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

use prost::Message as _;
use std::{path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2 as api;
use wire::build::bazel::remote::execution::v2::action_cache_client::ActionCacheClient;
use wire_client::{Blob, Client, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);

fn cli(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn run(command: &mut Command) -> String {
    let output = process::output(command, START, 4096).expect("bounded setup command");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("UTF-8 command output")
}

fn prepare(dir: &Path) {
    let pin = run(&mut cli("prepare-member", dir));
    let pin = pin.strip_suffix('\n').expect("one pin line");
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
}

fn owner(root: &TestRoot, dir: &Path, port: u16, verify: bool) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    if verify {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    root.start(command, START)
        .expect("prepared owner readiness")
}

fn router(dir: &Path, port: u16, verify: Option<&str>) -> Command {
    let mut command = cli("disposable-router", dir);
    command.arg(port.to_string());
    command.env("FORGE_DIRECTORY_OUTPUTS", "1");
    if let Some(value) = verify {
        command.env("FORGE_LOCAL_VERIFY", value);
    }
    command
}

fn start_router(root: &TestRoot, dir: &Path, port: u16, verify: Option<&str>) -> Service {
    root.start(router(dir, port, verify), START)
        .expect("disposable router readiness")
}

fn stop(service: &mut Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn rejected(root: &TestRoot, command: Command) {
    let Err(error) = root.start(command, START) else {
        panic!("invalid disposable verification configuration was accepted");
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("configuration must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
}

fn on_slot(slot: usize, label: u8) -> Blob {
    for nonce in 0..256u16 {
        let mut bytes = vec![label; 512];
        bytes[..2].copy_from_slice(&nonce.to_le_bytes());
        let blob = Blob::new(&bytes);
        let hash = digest(&blob.data).hash;
        let leading = [
            u8::from_str_radix(&hash[..2], 16).unwrap(),
            u8::from_str_radix(&hash[2..4], 16).unwrap(),
        ];
        if usize::from(u16::from_le_bytes(leading)) % 2 == slot {
            return blob;
        }
    }
    panic!("fixture found no object for owner slot {slot}");
}

fn slot(blob: &Blob) -> usize {
    let hash = digest(&blob.data).hash;
    let leading = [
        u8::from_str_radix(&hash[..2], 16).unwrap(),
        u8::from_str_radix(&hash[2..4], 16).unwrap(),
    ];
    usize::from(u16::from_le_bytes(leading)) % 2
}

fn action(blob: &Blob) -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(digest(&blob.data)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn tree_action(tree: &Blob) -> api::ActionResult {
    api::ActionResult {
        output_directories: vec![api::OutputDirectory {
            path: "tree".into(),
            tree_digest: Some(digest(&tree.data)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn tree(leaf: &Blob) -> Blob {
    let bytes = api::Tree {
        root: Some(api::Directory {
            files: vec![api::FileNode {
                name: "leaf.bin".into(),
                digest: Some(digest(&leaf.data)),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    Blob::new(&bytes)
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn update(
    client: &mut ActionCacheClient<Channel>,
    key: &api::Digest,
    result: &api::ActionResult,
) -> Result<api::ActionResult, Status> {
    Ok(client
        .update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(key.clone()),
            action_result: Some(result.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner())
}

async fn get(
    client: &mut ActionCacheClient<Channel>,
    key: &api::Digest,
) -> Result<api::ActionResult, Status> {
    Ok(client
        .get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(key.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner())
}

async fn origin_reads(service: &Service) -> u64 {
    let address = service.ready.inventory.expect("owner metrics listener");
    timeout(RPC, async {
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut response = String::new();
        socket
            .take((32 << 10) + 1)
            .read_to_string(&mut response)
            .await?;
        assert!(response.len() <= 32 << 10 && response.starts_with("HTTP/1.1 200 "));
        let name = "forge_cache_bytestream_reads_total{role=\"origin\"} ";
        let mut values = response.lines().filter_map(|line| line.strip_prefix(name));
        let value = values.next().expect("origin read counter").parse().unwrap();
        assert!(values.next().is_none(), "duplicate origin read counter");
        Ok::<_, std::io::Error>(value)
    })
    .await
    .expect("bounded owner metrics read")
    .expect("owner metrics response")
}

fn deltas(before: &[u64; 2], after: &[u64; 2]) -> [u64; 2] {
    std::array::from_fn(|slot| {
        after[slot]
            .checked_sub(before[slot])
            .expect("monotonic reads")
    })
}

fn action_client(router: &Service) -> ActionCacheClient<Channel> {
    ActionCacheClient::new(
        Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_lazy(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_local_verification_is_fresh_and_scoped_to_action_hits() {
    timeout(Duration::from_secs(100), exercise())
        .await
        .expect("disposable local-verification fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().expect("private fixture root");
    let dirs = [
        root.store("owner-0").unwrap(),
        root.store("owner-1").unwrap(),
    ];
    for dir in &dirs {
        prepare(dir);
    }
    let mut owners = [
        owner(&root, &dirs[0], 0, true),
        owner(&root, &dirs[1], 0, true),
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let authority = root.store("authority").unwrap();
    run(cli("disposable-init", &authority).args(ports.map(|port| port.to_string())));

    // Invalid values are rejected, while zero leaves the ordinary streaming path available.
    rejected(&root, router(&authority, 0, Some("2")));
    let mut router = start_router(&root, &authority, 0, Some("0"));
    let mut actions = action_client(&router);
    let routed = Client::new(&router);

    let file0 = on_slot(0, b'a');
    let file1 = on_slot(1, b'b');
    let leaf = on_slot(1, b'c');
    let descriptor = tree(&leaf);
    routed.put(&[&file0, &file1, &leaf, &descriptor]).await;

    let file_result0 = action(&file0);
    let file_result1 = action(&file1);
    let tree_result = tree_action(&descriptor);
    let key0 = digest(b"local proof action owner zero");
    let key1 = digest(b"local proof action owner one");
    let tree_key = digest(b"local proof tree action");

    let before_update = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    assert_eq!(
        update(&mut actions, &key0, &file_result0).await.unwrap(),
        file_result0
    );
    assert_eq!(
        update(&mut actions, &key1, &file_result1).await.unwrap(),
        file_result1
    );
    assert_eq!(
        update(&mut actions, &tree_key, &tree_result).await.unwrap(),
        tree_result
    );
    let after_update = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    let mut expected_update = [0, 0];
    expected_update[slot(&file0)] += 1;
    expected_update[slot(&file1)] += 1;
    expected_update[slot(&descriptor)] += 1;
    expected_update[slot(&leaf)] += 1;
    assert_eq!(deltas(&before_update, &after_update), expected_update);

    let before_get = after_update;
    assert_eq!(get(&mut actions, &key0).await.unwrap(), file_result0);
    assert_eq!(get(&mut actions, &key1).await.unwrap(), file_result1);
    let after_file_get = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    let mut expected_file_get = [0, 0];
    expected_file_get[slot(&file0)] += 1;
    expected_file_get[slot(&file1)] += 1;
    assert_eq!(
        deltas(&before_get, &after_file_get),
        expected_file_get,
        "disabled verification should preserve streamed file proofs"
    );

    let before_tree_get = after_file_get;
    assert_eq!(get(&mut actions, &tree_key).await.unwrap(), tree_result);
    let after_disabled_tree_get = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    let mut expected_disabled_tree_get = [0, 0];
    expected_disabled_tree_get[slot(&descriptor)] += 1;
    expected_disabled_tree_get[slot(&leaf)] += 1;
    assert_eq!(
        deltas(&before_tree_get, &after_disabled_tree_get),
        expected_disabled_tree_get
    );

    // Opt-in removes only the leaf payload stream. The Tree descriptor remains
    // bytes fetched and expanded by the router.
    drop((actions, routed));
    stop(&mut router);
    router = start_router(&root, &authority, 0, Some("1"));
    let mut actions = action_client(&router);
    let routed = Client::new(&router);
    let before_get = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    assert_eq!(get(&mut actions, &key0).await.unwrap(), file_result0);
    assert_eq!(get(&mut actions, &key1).await.unwrap(), file_result1);
    let after_get = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    assert_eq!(
        deltas(&before_get, &after_get),
        [0, 0],
        "file dependencies should be proved by their pinned owner without payload streams"
    );

    let before_tree_get = [after_get[0], after_get[1]];
    assert_eq!(get(&mut actions, &tree_key).await.unwrap(), tree_result);
    let after_tree_get = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    let mut expected_tree_get = [0, 0];
    expected_tree_get[slot(&descriptor)] += 1;
    assert_eq!(deltas(&before_tree_get, &after_tree_get), expected_tree_get);

    // Ordinary ByteStream reads remain full verified downloads.
    let before_download = after_tree_get;
    routed.stream(&leaf, 0, 0, Code::Ok).await;
    let after_download = [
        origin_reads(&owners[0]).await,
        origin_reads(&owners[1]).await,
    ];
    let mut expected_download = [0, 0];
    expected_download[slot(&leaf)] += 1;
    assert_eq!(deltas(&before_download, &after_download), expected_download);

    // Reopen the router with one owner unavailable: only actions whose closure
    // depends on that owner become misses. A returned action proof is not cached.
    drop((actions, routed));
    stop(&mut router);
    stop(&mut owners[0]);
    router = start_router(&root, &authority, 0, Some("1"));
    let mut actions = action_client(&router);
    assert_eq!(
        get(&mut actions, &key0).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(get(&mut actions, &key1).await.unwrap(), file_result1);

    // Rejoin with the original pin after removing its object while stopped.
    let evicted = process::output(
        &mut maintenance_evict(&dirs[0], &digest(&file0.data).hash),
        START,
        4096,
    )
    .expect("bounded isolated eviction");
    assert!(evicted.status.success(), "{evicted:?}");
    assert!(String::from_utf8_lossy(&evicted.stdout).starts_with("evicted=1 invalidations=0 "));
    owners[0] = owner(&root, &dirs[0], ports[0], true);
    assert_eq!(
        get(&mut actions, &key0).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(get(&mut actions, &key1).await.unwrap(), file_result1);
    drop(actions);
    stop(&mut router);
    stop(&mut owners[0]);
    stop(&mut owners[1]);
}

fn maintenance_evict(dir: &Path, hash: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .arg("maintenance")
        .arg("evict")
        .arg(dir)
        .arg(hash);
    command
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_local_verification_rejects_an_owner_without_verifier() {
    let root = TestRoot::new().expect("private fixture root");
    let dirs = [
        root.store("supported-owner").unwrap(),
        root.store("plain-owner").unwrap(),
    ];
    for dir in &dirs {
        prepare(dir);
    }
    let owners = [
        owner(&root, &dirs[0], 0, true),
        owner(&root, &dirs[1], 0, false),
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let authority = root.store("authority").unwrap();
    run(&mut cli("disposable-init", &authority).args(ports.map(|port| port.to_string())));

    // The router dials lazily so an offline owner cannot take other shards down.
    // An owner without the verifier must fail the specific lookup. A full
    // streaming fallback here would silently conceal an incomplete rollout.
    let mut serving = start_router(&root, &authority, 0, Some("1"));
    let mut actions = action_client(&serving);
    let file = on_slot(1, b'p');
    let live = on_slot(0, b'q');
    Client::new(&serving).put(&[&file, &live]).await;
    let key = digest(b"plain owner");
    let live_key = digest(b"proof owner");
    let result = action(&file);
    let ok = action(&live);
    assert_eq!(update(&mut actions, &key, &result).await.unwrap(), result);
    assert_eq!(update(&mut actions, &live_key, &ok).await.unwrap(), ok);
    assert_eq!(
        get(&mut actions, &key).await.unwrap_err().code(),
        Code::Unimplemented
    );
    assert_eq!(get(&mut actions, &live_key).await.unwrap(), ok);
    drop(actions);
    stop(&mut serving);

    let mut plain = start_router(&root, &authority, 0, Some("0"));
    let mut actions = action_client(&plain);
    assert_eq!(get(&mut actions, &key).await.unwrap(), result);
    drop(actions);
    stop(&mut plain);
    for mut owner in owners {
        stop(&mut owner);
    }
}
