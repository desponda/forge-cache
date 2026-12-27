//! Verify conditional action retirement against the pool suite's real voter fixture.
use super::*;
use ledger::Ledger;
use prost::Message;
use rpc::{Blob, Client};
use serde_json::Value;
use std::fs;
use support::Service;

use tonic::Code;

#[path = "retire_action/concurrent.rs"]
mod concurrent;
#[path = "retire_action/held_download.rs"]
mod held_download;
#[path = "retire_action/ledger.rs"]
pub(super) mod ledger;
#[path = "retire_action/pressure.rs"]
mod pressure;
#[path = "retire_action/protected.rs"]
mod protected;

fn retirement(config: &Path, action: &api::Digest, revision: i64) -> Command {
    let mut command = service("quorum-retire-action");
    command.env("FORGE_MIRROR_ACKS", "2").arg(config).args([
        action.hash.clone(),
        action.size_bytes.to_string(),
        revision.to_string(),
    ]);
    command
}

fn retire(command: &mut Command) -> Output {
    process::output(command, START, CAPTURE).expect("bounded retirement command")
}

fn list_actions(config: &Path, limit: &str, cursor: &str) -> Value {
    let output = process::output(
        service("quorum-inventory")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config)
            .args(["actions", limit, cursor]),
        Duration::from_secs(25),
        32 * 1024,
    )
    .expect("bounded inventory command");
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    let page: Value = serde_json::from_slice(&output.stdout).expect("inventory page JSON");
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], "actions");
    page
}

fn check_selection(row: &Value, action: &api::Digest, revision: i64) {
    assert_eq!(row["sha256"], action.hash);
    assert_eq!(row["size"], action.size_bytes.to_string());
    assert_eq!(row["mod_revision"], revision.to_string());
}

fn retire_selection(config: &Path, row: &Value) -> Command {
    let mut command = service("quorum-retire-action");
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    for field in ["sha256", "size", "mod_revision"] {
        command.arg(
            row[field]
                .as_str()
                .expect("decimal revision and digest fields"),
        );
    }
    command
}

#[test]
fn quorum_retire_action_refuses_invalid_selection() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("missing.conf");
    let hash = rpc::digest(b"action").hash;
    for (hash, size_bytes, revision, expected) in [
        ("not-a-digest", 1, 1, "invalid SHA-256 digest"),
        (&hash, -1, 1, "nonnegative action digest size"),
        (&hash, 1, 0, "positive action revision"),
    ] {
        let action = api::Digest {
            hash: hash.to_owned(),
            size_bytes,
        };
        let error = refusal(&mut retirement(&config, &action, revision));
        assert!(error.contains(expected), "{error}");
    }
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
async fn quorum_retire_action_checks_exact_revision_and_preserves_cas() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let ledger = Ledger::new(catalog.endpoints);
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

    let sibling = rpc::digest(b"action identity");
    let selected = api::Digest {
        size_bytes: sibling.size_bytes + 1,
        ..sibling.clone()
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
    let before = ledger.actions();
    assert_eq!(before.len(), 2);
    let other_key = before.keys().find(|candidate| *candidate != key).unwrap();
    let first_page = list_actions(&catalog.config, "1", "-");
    let [first_row] = first_page["entries"].as_array().unwrap().as_slice() else {
        panic!("expected one action on the first page");
    };
    check_selection(first_row, &sibling, before[other_key].mod_revision);
    assert_eq!(first_page["remaining"], 1);
    let cursor = first_page["next_cursor"].as_str().expect("continuation");

    assert_eq!(b.update(&selected, &updated).await?, updated);
    let both = ledger.actions();
    let revision = both[key].mod_revision;
    assert!(revision > old_revision);
    assert_eq!(both.len(), 2);
    let total = (other.encoded_len() + updated.encoded_len()) as u64;
    assert_eq!(ledger.usage(), [3, 2, total]);

    let historical = list_actions(&catalog.config, "1", cursor);
    assert_eq!(historical["revision"], first_page["revision"]);
    assert_eq!(
        historical["placement_revision"],
        first_page["placement_revision"]
    );
    assert_eq!(historical["remaining"], 0);
    assert!(historical["next_cursor"].is_null());
    let [stale_row] = historical["entries"].as_array().unwrap().as_slice() else {
        panic!("expected one action on the historical continuation");
    };
    check_selection(stale_row, &selected, old_revision);
    assert_eq!(stale_row["result_bytes"], prior.encoded_len().to_string());
    let stale = refusal(&mut retire_selection(&catalog.config, stale_row));
    assert!(stale.contains("action revision changed"), "{stale}");
    assert_eq!(a.action(&selected).await?, updated);
    assert_eq!(ledger.actions(), both);
    assert_eq!(ledger.usage(), [3, 2, total]);

    let fresh = list_actions(&catalog.config, "2", "-");
    let [sibling_row, current_row] = fresh["entries"].as_array().unwrap().as_slice() else {
        panic!("expected both actions on a fresh inventory cut");
    };
    assert_eq!(sibling_row, first_row);
    check_selection(current_row, &selected, revision);
    assert_eq!(
        current_row["result_bytes"],
        updated.encoded_len().to_string()
    );
    assert!(fresh["revision"].as_i64().unwrap() > historical["revision"].as_i64().unwrap());

    let foreign = root.path().join("foreign.conf");
    fs::copy(&catalog.config, &foreign)?;
    catalog::perturb(&foreign);
    let changed = refusal(&mut retire_selection(&foreign, current_row));
    assert!(
        changed.contains("catalog placement does not match the pinned history"),
        "{changed}"
    );
    assert_eq!(ledger.actions(), both);
    assert_eq!(ledger.usage(), [3, 2, total]);

    let retired = retire(&mut retire_selection(&catalog.config, current_row));
    assert!(
        retired.status.success(),
        "exact revision retirement failed: {retired:?}"
    );
    assert!(retired.stderr.is_empty(), "{retired:?}");
    assert_eq!(
        String::from_utf8(retired.stdout)?,
        format!("retired action revision={revision}\n")
    );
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
    let after = list_actions(&catalog.config, "2", "-");
    assert_eq!(
        after["entries"].as_array().unwrap().as_slice(),
        std::slice::from_ref(sibling_row)
    );
    assert_eq!(after["remaining"], 0);
    assert!(after["next_cursor"].is_null());

    // An operator retry after losing a response must never debit the row twice.
    let replay = refusal(&mut retire_selection(&catalog.config, current_row));
    assert!(replay.contains("missing action"), "{replay}");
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

    let stale = refusal(&mut retirement(&catalog.config, &selected, revision));
    assert!(stale.contains("action revision changed"), "{stale}");
    assert_eq!(ledger.actions(), republished);
    assert_eq!(ledger.usage(), [3, 2, total]);

    // Close the CLI's report pipe before starting a fresh conditional delete.
    // The caller must be able to resolve the outcome from durable state.
    let new_revision = republished[key].mod_revision;
    let (read, write) = std::io::pipe()?;
    drop(read);
    let command = retirement(&catalog.config, &selected, new_revision);
    let lost = root.start_report(command, write)?.wait(START)?;
    assert_eq!(lost.status.code(), Some(1), "{lost:?}");
    assert!(lost.stderr.contains("Broken pipe"), "{lost:?}");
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
