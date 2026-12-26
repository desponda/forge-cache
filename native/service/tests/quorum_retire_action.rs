//! Real three-voter acceptance for conditional ActionCache retirement.
//! With local Linux binaries in FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL, run
//! `cargo test --offline --locked --test quorum_retire_action -- --ignored`
//! from native/service. The default test covers CLI argument refusal.
#![cfg(target_os = "linux")]

#[path = "quorum_pool/catalog.rs"]
#[allow(dead_code)]
mod catalog;
#[path = "quorum_pool/child.rs"]
#[allow(dead_code)]
mod child;
#[path = "quorum_retire_action/ledger.rs"]
mod ledger;
#[path = "../examples/forge-verify/process.rs"]
#[allow(dead_code)]
mod process;
#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use ledger::Ledger;
use prost::Message;
use rpc::{Blob, Client};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::Code;
use wire::build::bazel::remote::execution::v2 as api;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const CAPTURE: usize = 8192;

fn service(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb);
    command
}

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn retirement(config: &Path, action: &api::Digest, revision: i64) -> Command {
    let mut command = service("quorum-retire-action");
    command.env("FORGE_MIRROR_ACKS", "2").arg(config).args([
        action.hash.clone(),
        action.size_bytes.to_string(),
        revision.to_string(),
    ]);
    command
}

fn retire(config: &Path, action: &api::Digest, revision: i64) -> Output {
    process::output(&mut retirement(config, action, revision), START, CAPTURE)
        .expect("bounded retirement command")
}

fn refused(reply: Output) -> String {
    assert_eq!(reply.status.code(), Some(1), "{reply:?}");
    assert!(
        reply.stdout.is_empty(),
        "refusal produced stdout: {reply:?}"
    );
    let error = String::from_utf8(reply.stderr).unwrap();
    assert!(
        !error.is_empty() && !error.to_ascii_lowercase().contains("usage:"),
        "{error}"
    );
    error
}

#[test]
fn quorum_retire_action_refuses_invalid_selection() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("missing.conf");
    let action = api::Digest {
        hash: "not-a-digest".into(),
        size_bytes: 1,
    };
    refused(retire(&config, &action, 0));
}

fn router(root: &TestRoot, config: &Path, port: u16) -> Service {
    let mut command = service("quorum-router");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(config)
        .arg(port.to_string());
    root.start(command, START).expect("router ready")
}

fn result(path: &str, blob: &Blob) -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: path.to_owned(),
            digest: Some(blob.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn conditional_retirement_preserves_other_actions_and_cas_across_reopen() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let ledger = Ledger::new(&catalog.config);
    let mut first = router(&root, &catalog.config, 0);
    let mut second = router(&root, &catalog.config, 0);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    let prior_blob = Blob::new(b"old result bytes without a live action after overwrite".to_vec());
    let new_blob = Blob::new(b"updated result bytes that survive retirement".to_vec());
    let other_blob = Blob::new(b"independent action output".to_vec());
    let blobs = [&prior_blob, &new_blob, &other_blob];
    a.put(&blobs).await?;
    let receipts = ledger.receipts();
    assert_eq!(receipts.len(), 3);
    assert_eq!(ledger.usage(), [3, 0, 0]);

    let selected = rpc::digest(b"action identity");
    let sibling = api::Digest {
        size_bytes: selected.size_bytes + 1,
        ..selected.clone()
    };
    let prior = result("first.txt", &prior_blob);
    let updated = result("updated-with-a-longer-path.txt", &new_blob);
    let other = result("independent.txt", &other_blob);
    assert_ne!(prior.encoded_len(), updated.encoded_len());

    assert_eq!(a.update(&selected, &prior).await?, prior);
    let initial = ledger.actions();
    let [(key, row)]: [_; 1] = initial.iter().collect::<Vec<_>>().try_into().unwrap();
    let old_revision = row.mod_revision;
    assert!(old_revision > 0);
    assert_eq!(a.update(&sibling, &other).await?, other);
    assert_eq!(b.update(&selected, &updated).await?, updated);
    let both = ledger.actions();
    let revision = both[key].mod_revision;
    assert!(revision > old_revision);
    assert_eq!(both.len(), 2);
    let other_key = both.keys().find(|candidate| *candidate != key).unwrap();
    let total = (other.encoded_len() + updated.encoded_len()) as u64;
    assert_eq!(ledger.usage(), [3, 2, total]);

    refused(retire(&catalog.config, &selected, old_revision));
    assert_eq!(a.action(&selected).await?, updated);
    assert_eq!(ledger.actions(), both);
    assert_eq!(ledger.usage(), [3, 2, total]);

    let foreign = root.path().join("foreign.conf");
    fs::copy(&catalog.config, &foreign)?;
    catalog::perturb(&foreign);
    refused(retire(&foreign, &selected, revision));
    assert_eq!(ledger.actions(), both);
    assert_eq!(ledger.usage(), [3, 2, total]);

    let retired = retire(&catalog.config, &selected, revision);
    assert!(
        retired.status.success(),
        "exact revision retirement failed: {retired:?}"
    );
    assert!(retired.stderr.is_empty(), "{retired:?}");
    for client in [&a, &b] {
        rpc::expect_code(client.action(&selected).await, Code::NotFound)?;
        assert_eq!(client.action(&sibling).await?, other);
        client.verify(&blobs, &[]).await?;
    }
    let remaining = ledger.actions();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[other_key], both[other_key]);
    assert_eq!(ledger.usage(), [3, 1, other.encoded_len() as u64]);
    assert_eq!(ledger.receipts(), receipts);

    // An operator retry after losing a response must never debit the row twice.
    let replay = retire(&catalog.config, &selected, revision);
    if !replay.status.success() {
        refused(replay);
    }
    assert_eq!(ledger.actions(), remaining);
    assert_eq!(ledger.usage(), [3, 1, other.encoded_len() as u64]);

    drop((a, b));
    let ports = [first.ready.address.port(), second.ready.address.port()];
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    for (index, owner) in catalog.owners.iter_mut().enumerate() {
        let port = owner.ready.address.port();
        assert!(owner.terminate(START)?.status.success());
        let path = root.path().join(format!("owner-{index}"));
        let mut command = root.owner(&path, port);
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        *owner = root.start(command, START).expect("strict owner reopen");
        Client::connect(owner).await?.verify(&blobs, &[]).await?;
    }

    let mut first = router(&root, &catalog.config, ports[0]);
    let mut second = router(&root, &catalog.config, ports[1]);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;
    rpc::expect_code(a.action(&selected).await, Code::NotFound)?;
    assert_eq!(b.action(&sibling).await?, other);
    assert_eq!(b.update(&selected, &updated).await?, updated);
    assert_eq!(a.action(&selected).await?, updated);
    assert_eq!(ledger.usage(), [3, 2, total]);
    let republished = ledger.actions();
    assert!(republished[key].mod_revision > revision);
    assert_eq!(republished[other_key], both[other_key]);
    assert_eq!(ledger.receipts(), receipts);

    refused(retire(&catalog.config, &selected, revision));
    assert_eq!(ledger.actions(), republished);
    assert_eq!(ledger.usage(), [3, 2, total]);

    // Close the CLI's report pipe before starting a fresh conditional delete.
    // The caller must be able to resolve the outcome from durable state.
    let new_revision = republished[key].mod_revision;
    let (read, write) = std::io::pipe()?;
    drop(read);
    let command = retirement(&catalog.config, &selected, new_revision);
    root.start_report(command, write)?.wait(START)?;
    rpc::expect_code(a.action(&selected).await, Code::NotFound)?;
    assert_eq!(ledger.actions(), remaining);
    assert_eq!(ledger.usage(), [3, 1, other.encoded_len() as u64]);
    assert_eq!(ledger.receipts(), receipts);
    drop((a, b));
    assert!(first.terminate(START)?.status.success());
    assert!(second.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}
