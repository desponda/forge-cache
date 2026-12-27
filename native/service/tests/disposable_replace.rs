//! Linux process drill for stopped one-slot disposable owner replacement.
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml
//!   --test disposable_replace -- --exact replaces_one_disposable_owner_without_adopting_old_roster
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{Code, transport::Endpoint};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(5);
const PIN: &str = "x-forge-static-replica-v1";

fn command(verb: &str, path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(path);
    command
}

fn run(command: &mut Command) -> Output {
    process::output(command, START, 4096).expect("bounded disposable command")
}

fn succeed(output: Output) -> Vec<u8> {
    assert!(output.status.success(), "{output:?}");
    output.stdout
}

fn refused(output: Output) {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(
        output.stdout.is_empty(),
        "refusal printed a result: {output:?}"
    );
    assert!(
        !output.stderr.is_empty(),
        "refusal did not include a diagnostic"
    );
}

fn prepare(dir: &Path) -> String {
    let text = String::from_utf8(succeed(run(&mut command("prepare-member", dir)))).unwrap();
    let pin = text
        .strip_suffix('\n')
        .expect("single durable identity line");
    assert_eq!(pin.len(), 64);
    assert!(pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_ne!(pin, "0".repeat(64));
    pin.to_owned()
}

fn owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1");
    root.start(command, START).expect("strict prepared owner")
}

async fn check_pin(owner: &Service, port: u16, expected: &str) {
    assert_eq!(owner.ready.address.port(), port);
    let channel = Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy();
    let mut request = tonic::Request::new(GetCapabilitiesRequest::default());
    request.set_timeout(RPC);
    let reply = CapabilitiesClient::new(channel)
        .get_capabilities(request)
        .await
        .unwrap();
    let pins = reply.metadata().get_all(PIN);
    assert_eq!(
        pins.iter()
            .map(|pin| pin.to_str().unwrap())
            .collect::<Vec<_>>(),
        [expected],
    );
}

fn router(root: &TestRoot, dir: &Path) -> Service {
    let mut command = command("disposable-router", dir);
    command.arg("0");
    root.start(command, START).expect("cold router ready")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop and reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn roster(ports: [u16; 2], pins: [&str; 2], retired: &[(usize, &str)]) -> Vec<u8> {
    let mut body = if retired.is_empty() {
        "forge-disposable-sha256-v1\n".to_owned()
    } else {
        format!("forge-disposable-sha256-v2 {}\n", 1 + retired.len())
    };
    for (port, pin) in ports.into_iter().zip(pins) {
        writeln!(body, "{port} {pin}").unwrap();
    }
    for (slot, pin) in retired {
        writeln!(body, "retired {slot} {pin}").unwrap();
    }
    let checksum = hash(body.as_bytes());
    writeln!(body, "sha256 {checksum}").unwrap();
    body.into_bytes()
}

fn try_file_rollback(dir: &Path, predecessor: &[u8], current: &[u8]) {
    let placement = dir.join("placement.v1");
    fs::write(&placement, predecessor).unwrap();
    refused(run(command("disposable-router", dir).arg("0")));
    assert_eq!(fs::read(&placement).unwrap(), predecessor);
    fs::write(&placement, current).unwrap();
}

#[derive(Clone, Copy)]
struct Transition<'a> {
    dir: &'a Path,
    generation: &'a str,
    roster_hash: &'a str,
    slot: &'a str,
    old: &'a str,
    new: &'a str,
}

impl Transition<'_> {
    fn run(self) -> Output {
        run(command("disposable-replace", self.dir).args([
            self.generation,
            self.roster_hash,
            self.slot,
            self.old,
            self.new,
        ]))
    }

    fn reject(self, unchanged: &[u8]) {
        refused(self.run());
        assert_eq!(fs::read(self.dir.join("placement.v1")).unwrap(), unchanged);
    }
}

fn witness(slot: u16, label: &str) -> Blob {
    for nonce in 0..256 {
        let bytes = format!("offline disposable replacement {label} {nonce}").into_bytes();
        let digest = Sha256::digest(&bytes);
        if u16::from_le_bytes([digest[0], digest[1]]) % 2 == slot {
            return Blob::new(&bytes);
        }
    }
    panic!("fixture could not reach owner slot {slot}");
}

struct Actions {
    local: ActionResult,
    survivor: ActionResult,
    spanning: ActionResult,
}

impl Actions {
    fn rows(&self) -> [(&'static [u8], &ActionResult); 3] {
        [
            (b"action-only authority witness", &self.local),
            (b"single surviving dependency witness", &self.survivor),
            (b"cross-owner dependency witness", &self.spanning),
        ]
    }

    async fn publish(&self, client: &Client) {
        for (key, result) in self.rows() {
            assert_eq!(&client.update(&digest(key), result).await.unwrap(), result);
        }
    }

    async fn check(&self, client: &Client, lost: bool) {
        for (index, (key, result)) in self.rows().into_iter().enumerate() {
            let lookup = client.action(&digest(key)).await;
            if lost && index == 2 {
                assert_eq!(lookup.unwrap_err().code(), Code::NotFound);
            } else {
                assert_eq!(&lookup.unwrap(), result);
            }
        }
    }
}

async fn refill(root: &TestRoot, dir: &Path, lost: &Blob, healthy: &Blob, actions: &Actions) {
    let active = router(root, dir);
    let client = Client::new(&active);
    client.missing(&[lost, healthy], &[lost]).await;
    client
        .read(&[lost, healthy], &[Code::NotFound, Code::Ok])
        .await;
    client.stream(lost, 0, 0, Code::NotFound).await;
    actions.check(&client, true).await;
    assert_eq!(client.upload(lost).await.unwrap(), lost.data.len() as i64);
    client.complete(lost).await;
    // Refill only CAS. The original action must become readable again.
    actions.check(&client, false).await;
    drop(client);
    stop(active);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaces_one_disposable_owner_without_adopting_old_roster() {
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("replacement trial deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("router").unwrap();
    let placement = dir.join("placement.v1");
    let original_dir = root.store("original").unwrap();
    let surviving_dir = root.store("surviving").unwrap();
    let nonempty_dir = root.store("nonempty").unwrap();
    let replacement_dir = root.store("replacement").unwrap();
    let second_dir = root.store("second-replacement").unwrap();
    let retired_empty_dir = root.store("retired-empty-control").unwrap();
    let original_pin = prepare(&original_dir);
    let surviving_pin = prepare(&surviving_dir);
    let nonempty_pin = prepare(&nonempty_dir);
    let replacement_pin = prepare(&replacement_dir);
    let second_pin = prepare(&second_dir);
    // Save only the two empty prepared files while the original is stopped.
    // This control offers a retired identity on an empty store, so a
    // nonempty-candidate refusal cannot explain the result.
    for file in ["payload.v1.seg", "index.v1.redb"] {
        fs::copy(original_dir.join(file), retired_empty_dir.join(file)).unwrap();
    }
    assert_eq!(
        [
            &original_pin,
            &surviving_pin,
            &nonempty_pin,
            &replacement_pin,
            &second_pin
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .len(),
        5
    );
    let original = owner(&root, &original_dir, 0);
    let survivor = owner(&root, &surviving_dir, 0);
    let port = original.ready.address.port();
    let survivor_port = survivor.ready.address.port();
    check_pin(&original, port, &original_pin).await;
    check_pin(&survivor, survivor_port, &surviving_pin).await;
    succeed(run(
        command("disposable-init", &dir).args([port, survivor_port].map(|p| p.to_string()))
    ));
    let predecessor = fs::read(&placement).unwrap();
    assert_eq!(
        predecessor,
        roster([port, survivor_port], [&original_pin, &surviving_pin], &[])
    );
    let predecessor_hash = hash(&predecessor);
    let exact = Transition {
        dir: &dir,
        generation: "1",
        roster_hash: &predecessor_hash,
        slot: "0",
        old: &original_pin,
        new: &replacement_pin,
    };

    let lost = witness(0, "replaced slot");
    let healthy = witness(1, "unmoved slot");
    let actions = Actions {
        local: ActionResult {
            exit_code: 7,
            ..Default::default()
        },
        survivor: action_result(&[&healthy], None),
        spanning: action_result(&[&healthy, &lost], None),
    };
    let initial_router = router(&root, &dir);
    let client = Client::new(&initial_router);
    client.put(&[&lost, &healthy]).await;
    actions.publish(&client).await;
    actions.check(&client, false).await;
    Client::new(&original)
        .read(&[&lost, &healthy], &[Code::Ok, Code::NotFound])
        .await;
    Client::new(&survivor)
        .read(&[&lost, &healthy], &[Code::NotFound, Code::Ok])
        .await;
    drop(client);
    stop(initial_router);
    stop(original);

    let nonempty = owner(&root, &nonempty_dir, port);
    check_pin(&nonempty, port, &nonempty_pin).await;
    let unrelated = witness(0, "independently seeded candidate");
    Client::new(&nonempty).put(&[&unrelated]).await;
    Transition {
        new: &nonempty_pin,
        ..exact
    }
    .reject(&predecessor);
    Client::new(&nonempty)
        .read(&[&unrelated], &[Code::Ok])
        .await;
    stop(nonempty);

    let replacement = owner(&root, &replacement_dir, port);
    check_pin(&replacement, port, &replacement_pin).await;
    Client::new(&replacement)
        .missing(&[&lost, &healthy], &[&lost, &healthy])
        .await;
    // Dropping the final LF changes the full-file fence.
    let wrong_hash = hash(predecessor.strip_suffix(b"\n").expect("terminated roster"));
    Transition {
        roster_hash: &wrong_hash,
        ..exact
    }
    .reject(&predecessor);
    Transition { slot: "1", ..exact }.reject(&predecessor);
    let held = router(&root, &dir);
    exact.reject(&predecessor);
    stop(held);

    succeed(exact.run());
    let committed = fs::read(&placement).unwrap();
    assert_eq!(
        committed,
        roster(
            [port, survivor_port],
            [&replacement_pin, &surviving_pin],
            &[(0, &original_pin)],
        )
    );
    succeed(exact.run());
    assert_eq!(fs::read(&placement).unwrap(), committed);
    try_file_rollback(&dir, &predecessor, &committed);
    refill(&root, &dir, &lost, &healthy, &actions).await;
    succeed(exact.run());
    assert_eq!(fs::read(&placement).unwrap(), committed);

    stop(replacement);
    let reopened = owner(&root, &replacement_dir, port);
    check_pin(&reopened, port, &replacement_pin).await;
    Client::new(&reopened)
        .read(&[&lost, &healthy], &[Code::Ok, Code::NotFound])
        .await;
    let cold = router(&root, &dir);
    let client = Client::new(&cold);
    actions.check(&client, false).await;
    drop(client);
    stop(cold);
    stop(reopened);

    // Lose the same slot again. The other owner stays up across both changes.
    let outage = router(&root, &dir);
    let client = Client::new(&outage);
    client.missing(&[&lost, &healthy], &[&lost]).await;
    actions.check(&client, true).await;
    drop(client);
    stop(outage);

    let committed_hash = hash(&committed);
    let second = Transition {
        generation: "2",
        roster_hash: &committed_hash,
        old: &replacement_pin,
        new: &second_pin,
        ..exact
    };
    let retired = owner(&root, &retired_empty_dir, port);
    check_pin(&retired, port, &original_pin).await;
    Client::new(&retired)
        .missing(&[&lost, &healthy], &[&lost, &healthy])
        .await;
    Transition {
        new: &original_pin,
        ..second
    }
    .reject(&committed);
    stop(retired);

    let second_owner = owner(&root, &second_dir, port);
    check_pin(&second_owner, port, &second_pin).await;
    Client::new(&second_owner)
        .missing(&[&lost, &healthy], &[&lost, &healthy])
        .await;
    Transition {
        generation: "1",
        ..second
    }
    .reject(&committed);
    Transition {
        roster_hash: &predecessor_hash,
        ..second
    }
    .reject(&committed);
    succeed(second.run());
    let latest = fs::read(&placement).unwrap();
    assert_eq!(
        latest,
        roster(
            [port, survivor_port],
            [&second_pin, &surviving_pin],
            &[(0, &original_pin), (0, &replacement_pin)],
        )
    );
    succeed(second.run());
    assert_eq!(fs::read(&placement).unwrap(), latest);
    // Only the last exact transition may be retried.
    exact.reject(&latest);
    try_file_rollback(&dir, &committed, &latest);
    refill(&root, &dir, &lost, &healthy, &actions).await;
    succeed(second.run());
    assert_eq!(fs::read(&placement).unwrap(), latest);

    stop(second_owner);
    let reopened = owner(&root, &second_dir, port);
    check_pin(&reopened, port, &second_pin).await;
    Client::new(&reopened)
        .read(&[&lost, &healthy], &[Code::Ok, Code::NotFound])
        .await;
    check_pin(&survivor, survivor_port, &surviving_pin).await;
    Client::new(&survivor)
        .read(&[&lost, &healthy], &[Code::NotFound, Code::Ok])
        .await;
    let cold = router(&root, &dir);
    let client = Client::new(&cold);
    client.read(&[&lost, &healthy], &[Code::Ok, Code::Ok]).await;
    actions.check(&client, false).await;
    drop(client);
    stop(cold);
    stop(reopened);
    stop(survivor);
    assert_eq!(fs::read(&placement).unwrap(), latest);
}
