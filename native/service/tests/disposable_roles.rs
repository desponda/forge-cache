//! Run on the integration of fixed action shards and offline owner replacement.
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

use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::{Code, transport::Endpoint};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};
use wire_client::{Blob, Client, action_result, digest};

const WAIT: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(5);
const ROSTER: &str = "placement.v1";
const REPLICA: &str = "x-forge-static-replica-v1";

fn cli(verb: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(path);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, WAIT, 8192).expect("bounded disposable CLI")
}

fn success(command: &mut Command) -> String {
    let output = run(command);
    assert!(output.status.success(), "{command:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn refused(command: &mut Command, reason: &str) {
    let output = run(command);
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{command:?}: {output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(reason),
        "{command:?}: {output:?}"
    );
}

fn prepare(path: &Path) -> String {
    let text = success(&mut cli("prepare-member", path));
    let pin = text.strip_suffix('\n').expect("one prepared pin line");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert!(pin.bytes().any(|b| b != b'0'));
    pin.to_owned()
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    root.start(command, WAIT).expect("prepared CAS owner")
}

async fn assert_pin(service: &Service, port: u16, expected: &str) {
    assert_eq!(service.ready.address.port(), port);
    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy();
    let response = CapabilitiesClient::new(channel)
        .get_capabilities(GetCapabilitiesRequest::default())
        .await
        .unwrap();
    assert_eq!(
        response
            .metadata()
            .get_all(REPLICA)
            .iter()
            .map(|pin| pin.to_str().unwrap())
            .collect::<Vec<_>>(),
        [expected]
    );
}

fn shard(verb: &str, layout: &Path, port: u16, dir: &Path) -> Command {
    let mut command = cli(verb, layout);
    command.arg(port.to_string()).arg(dir);
    command
}

fn listen(root: &TestRoot, verb: &str, path: &Path) -> Service {
    let mut command = cli(verb, path);
    command.arg("0");
    root.start(command, WAIT)
        .expect("disposable listener ready")
}

fn stop(mut service: Service) {
    let exit = service.terminate(WAIT).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn identity(dir: &Path) -> [(u64, u64); 3] {
    ["", "index.v1.redb", "payload.v1.seg"].map(|name| {
        let metadata = fs::symlink_metadata(dir.join(name)).unwrap();
        assert!(!metadata.file_type().is_symlink());
        (metadata.dev(), metadata.ino())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_roles_reject_cross_profile_binding_and_replacement() {
    let root = TestRoot::new().unwrap();
    let [standalone, original, candidate, action_a, action_b] = [
        "standalone",
        "original",
        "candidate",
        "action-a",
        "action-b",
    ]
    .map(|name| root.store(name).unwrap());
    let old_pin = prepare(&original);
    let new_pin = prepare(&candidate);
    assert_ne!(old_pin, new_pin);
    let old = owner(&root, &original, 0);
    let cas_port = old.ready.address.port();
    assert_pin(&old, cas_port, &old_pin).await;
    success(cli("disposable-init", &standalone).arg(cas_port.to_string()));

    let [action_port_a, action_port_b] =
        [(); 2].map(|()| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let a = action_port_a.local_addr().unwrap().port();
    let b = action_port_b.local_addr().unwrap().port();
    let layout = root.path().join("fixed.layout");
    success(
        cli("disposable-layout", &layout)
            .arg(format!("{cas_port}={old_pin}"))
            .arg(format!(
                "{a}={},{}={}",
                prepare(&action_a),
                b,
                prepare(&action_b)
            )),
    );
    let layout_bytes = fs::read(&layout).unwrap();
    let shard_key_bytes = b"fixed action record";
    let shard_key = digest(shard_key_bytes);
    let slot = usize::from(Sha256::digest(shard_key_bytes)[0] & 1);
    let [first, second] = [(a, &action_a, action_port_a), (b, &action_b, action_port_b)];
    let ((port, dir, socket), _unused) = if slot == 0 {
        (first, second)
    } else {
        (second, first)
    };
    drop(socket);

    success(&mut shard("disposable-bind", &layout, port, dir));
    let standalone_id = identity(&standalone);
    let shard_id = identity(dir);
    let roster_file = standalone.join(ROSTER);
    let roster = fs::read(&roster_file).unwrap();
    let roster_digest = sha(&roster);
    let replace = |path: &Path| {
        let mut command = cli("disposable-replace", path);
        command.args(["1", &roster_digest, "0", &old_pin, &new_pin]);
        command
    };

    let payload = Blob::new(b"same bytes under both action authorities");
    let record = action_result(&[&payload], None);
    let local_key = digest(b"standalone action record");
    let local = listen(&root, "disposable-router", &standalone);
    let local_client = Client::new(&local);
    local_client.put(&[&payload]).await;
    assert_eq!(
        local_client.update(&local_key, &record).await.unwrap(),
        record
    );
    drop(local_client);
    stop(local);
    for verb in ["disposable-bind", "disposable-actions"] {
        refused(
            &mut shard(verb, &layout, port, &standalone),
            "existing cluster layout",
        );
    }
    assert_eq!(identity(&standalone), standalone_id);
    assert_eq!(fs::read(&roster_file).unwrap(), roster);

    let records = root
        .start(shard("disposable-actions", &layout, port, dir), WAIT)
        .unwrap();
    let edge = listen(&root, "disposable-edge", &layout);
    let edge_client = Client::new(&edge);
    edge_client.read(&[&payload], &[Code::Ok]).await;
    let shard_record = ActionResult {
        exit_code: 19,
        ..Default::default()
    };
    assert_eq!(
        edge_client.update(&shard_key, &shard_record).await.unwrap(),
        shard_record
    );
    assert_eq!(edge_client.action(&shard_key).await.unwrap(), shard_record);
    stop(records);

    // Present a real, checksummed roster to the wrong directory so the
    // negative reaches the authority role gate after roster parsing.
    let planted = dir.join(ROSTER);
    fs::write(&planted, &roster).unwrap();
    stop(old);
    let new = owner(&root, &candidate, cas_port);
    assert_pin(&new, cas_port, &new_pin).await;
    refused(&mut replace(dir), "invalid disposable action authority");
    assert_eq!(fs::read(&planted).unwrap(), roster);
    assert_eq!(identity(dir), shard_id);
    assert_eq!(fs::read(&roster_file).unwrap(), roster);
    fs::remove_file(planted).unwrap();

    let output = success(&mut replace(&standalone));
    let body = format!("forge-disposable-sha256-v2 2\n{cas_port} {new_pin}\nretired 0 {old_pin}\n");
    let next = format!("{body}sha256 {}\n", sha(body.as_bytes()));
    assert_eq!(fs::read(&roster_file).unwrap(), next.as_bytes());
    assert_eq!(
        output,
        format!("generation=2 roster_sha256={}\n", sha(next.as_bytes()))
    );
    assert_eq!(identity(&standalone), standalone_id);

    let local = listen(&root, "disposable-router", &standalone);
    let local_client = Client::new(&local);
    local_client.read(&[&payload], &[Code::NotFound]).await;
    local_client.put(&[&payload]).await;
    assert_eq!(local_client.action(&local_key).await.unwrap(), record);
    Client::new(&new).read(&[&payload], &[Code::Ok]).await;
    let error = edge_client.find(&[&payload]).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(error.message(), "wrong storage member");
    assert_eq!(fs::read(&layout).unwrap(), layout_bytes);

    // The fixed shard binding and its record survive the attempted replace.
    // Observe the record with a graph-free witness so CAS pin refusal cannot
    // stand in for metadata recovery.
    drop(edge_client);
    stop(edge);
    let records = root
        .start(shard("disposable-actions", &layout, port, dir), WAIT)
        .unwrap();
    assert_eq!(identity(dir), shard_id);
    let reopened = listen(&root, "disposable-edge", &layout);
    assert_eq!(
        Client::new(&reopened).action(&shard_key).await.unwrap(),
        shard_record
    );
    drop(local_client);
    stop(reopened);
    stop(records);
    stop(local);
    stop(new);
}
