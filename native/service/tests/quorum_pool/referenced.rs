//! Real-voter acceptance for receipt retirement with a live Tree closure.
use super::{Result, START, TestRoot, api, catalog::Catalog, process, rpc, service};
use crate::support::Service;
use prost::Message;
use rpc::{Blob, Client};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{path::Path, process::Output, time::Duration};
use tonic::Code;

const INVENTORY_TIMEOUT: Duration = Duration::from_secs(25);

struct TreeAction {
    action: api::Digest,
    result: api::ActionResult,
    tree: Blob,
    root_file: Blob,
    nested_file: Blob,
    stdout: Blob,
    stderr: Blob,
    direct: Blob,
    embedded_child: Blob,
    independent: Blob,
}

fn blob(bytes: &[u8]) -> Blob {
    Blob::new(bytes.to_vec())
}

fn file(name: &str, blob: &Blob) -> api::FileNode {
    api::FileNode {
        name: name.into(),
        digest: Some(blob.digest.clone()),
        ..Default::default()
    }
}

impl TreeAction {
    fn new() -> Self {
        let root_file = blob(b"bytes of the file immediately under the Tree root");
        let nested_file = blob(b"distinct leaf bytes in the nested directory");
        let stdout = blob(b"receipt retirement stdout fixture");
        let stderr = blob(b"different stderr fixture");
        let direct = blob(b"the same payload at two direct output paths and in the Tree");
        let independent = blob(b"published CAS receipt with no action edge");
        let child = api::Directory {
            files: vec![file("copy.bin", &direct), file("nested.bin", &nested_file)],
            ..Default::default()
        };
        let embedded_child = Blob::new(child.encode_to_vec());
        let root = api::Directory {
            files: vec![file("root.bin", &root_file)],
            directories: vec![api::DirectoryNode {
                name: "child".into(),
                digest: Some(embedded_child.digest.clone()),
            }],
            ..Default::default()
        };
        let tree = Blob::new(
            api::Tree {
                root: Some(root),
                children: vec![child],
            }
            .encode_to_vec(),
        );
        let result = api::ActionResult {
            exit_code: 7,
            stdout_digest: Some(stdout.digest.clone()),
            stderr_digest: Some(stderr.digest.clone()),
            output_files: ["direct-a.bin", "direct-b.bin"]
                .into_iter()
                .map(|path| api::OutputFile {
                    path: path.into(),
                    digest: Some(direct.digest.clone()),
                    ..Default::default()
                })
                .collect(),
            output_directories: vec![api::OutputDirectory {
                path: "tree".into(),
                tree_digest: Some(tree.digest.clone()),
                is_topologically_sorted: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        Self {
            action: rpc::digest(b"referenced CAS receipt fixture input action"),
            result,
            tree,
            root_file,
            nested_file,
            stdout,
            stderr,
            direct,
            embedded_child,
            independent,
        }
    }

    fn dependencies(&self) -> [&Blob; 6] {
        // The child Directory is embedded in the Tree and has no separate
        // receipt. The direct payload appears three times but counts once.
        [
            &self.tree,
            &self.root_file,
            &self.nested_file,
            &self.stdout,
            &self.stderr,
            &self.direct,
        ]
    }

    fn receipts(&self) -> [&Blob; 7] {
        let [tree, root, nested, stdout, stderr, direct] = self.dependencies();
        [
            tree,
            root,
            nested,
            stdout,
            stderr,
            direct,
            &self.independent,
        ]
    }

    fn closure(&self) -> (String, u64) {
        // Independent expectation from fixture payloads and the documented
        // wire fingerprint. No catalog decoder or closure walker is used.
        let mut rows = self.dependencies().map(|blob| {
            let digest: [u8; 32] = Sha256::digest(&blob.bytes).into();
            (digest, blob.bytes.len() as u64)
        });
        rows.sort_unstable();
        assert!(rows.windows(2).all(|pair| pair[0] != pair[1]));
        let mut hash = Sha256::new();
        hash.update(b"forge-quorum-inventory-closure-v1\0");
        for (digest, size) in rows {
            hash.update(digest);
            hash.update(size.to_be_bytes());
        }
        (
            format!("{:x}", hash.finalize()),
            rows.iter().map(|row| row.1).sum(),
        )
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Inventory {
    receipts: Vec<Value>,
    actions: Vec<Value>,
}

fn page(config: &Path, kind: &str) -> Value {
    let output = process::output(
        service("quorum-inventory")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config)
            .args([kind, "16", "-"]),
        INVENTORY_TIMEOUT,
        32 << 10,
    )
    .expect("bounded inventory command");
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    let page: Value = serde_json::from_slice(&output.stdout).expect("inventory page JSON");
    assert_eq!(page["schema"], "forge-quorum-inventory-v1");
    assert_eq!(page["kind"], kind);
    assert_eq!(page["generation"], 1);
    assert_eq!(page["remaining"], 0);
    assert!(page["next_cursor"].is_null());
    let placement = page["placement_revision"].as_i64().unwrap();
    assert!(placement > 0 && page["revision"].as_i64().unwrap() >= placement);
    page
}

fn inventory(config: &Path) -> Inventory {
    let receipts = page(config, "receipts");
    let actions = page(config, "actions");
    assert_eq!(
        receipts["placement_revision"],
        actions["placement_revision"]
    );
    let entries = |mut page: Value| {
        let Value::Array(rows) = page["entries"].take() else {
            panic!("expected inventory entries");
        };
        rows
    };
    Inventory {
        receipts: entries(receipts),
        actions: entries(actions),
    }
}

fn check_row(row: &Value, expected: &api::Digest) {
    assert_eq!(row["sha256"], expected.hash);
    assert_eq!(row["size"], expected.size_bytes.to_string());
    assert!(
        row["mod_revision"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            > 0
    );
}

fn check_receipts(visible: &Inventory, expected: &[&Blob]) {
    let mut keys: Vec<_> = expected.iter().map(|blob| &blob.digest).collect();
    keys.sort_unstable_by(|a, b| a.hash.cmp(&b.hash).then(a.size_bytes.cmp(&b.size_bytes)));
    assert_eq!(visible.receipts.len(), keys.len());
    for (row, key) in visible.receipts.iter().zip(keys) {
        check_row(row, key);
    }
}

fn check_action(row: &Value, key: &api::Digest, expected: &TreeAction) {
    check_row(row, key);
    let (closure, bytes) = expected.closure();
    assert_eq!(row["dependency_count"], 6);
    assert_eq!(row["dependency_bytes"], bytes.to_string());
    assert_eq!(row["closure_sha256"], closure);
    assert_eq!(
        row["result_bytes"],
        expected.result.encoded_len().to_string()
    );
}

fn router(root: &TestRoot, config: &Path, port: u16, directory_writes: bool) -> Result<Service> {
    let mut command = service("quorum-router");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(config)
        .arg(port.to_string());
    if directory_writes {
        command.env("FORGE_DIRECTORY_OUTPUTS", "1");
    }
    Ok(root.start(command, START)?)
}

fn status(config: &Path, objects: u64, actions: u64) -> i64 {
    let output = process::output(
        service("quorum-status")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config),
        INVENTORY_TIMEOUT,
        32 << 10,
    )
    .expect("bounded status command");
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    let value: Value = serde_json::from_slice(&output.stdout).expect("status JSON");
    assert_eq!(value["generation"], 1);
    assert_eq!(value["acks"], 2);
    assert_eq!(value["repairs"], 0);
    assert_eq!(value["objects"], objects);
    assert_eq!(value["actions"], actions);
    let revision = value["revision"].as_i64().expect("CONFIG revision");
    assert!(revision > 0);
    revision
}

fn selection<'a>(visible: &'a Inventory, blob: &Blob) -> &'a Value {
    let row = visible
        .receipts
        .iter()
        .find(|row| row["sha256"] == blob.digest.hash)
        .expect("receipt selected from current inventory");
    check_row(row, &blob.digest);
    row
}

fn turnover(config: &Path, verb: &str, revision: i64, rows: &[&Value]) -> Output {
    let mut command = service("quorum-turnover");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb)
        .arg(config)
        .args(["1", &revision.to_string()]);
    // Receipt rows are immutable. Inventory's mod_revision is their creation
    // revision, independent of the revision supplied to fence CONFIG.
    for row in rows {
        for field in ["sha256", "size", "mod_revision"] {
            command.arg(row[field].as_str().expect("receipt selector field"));
        }
    }
    process::output(&mut command, INVENTORY_TIMEOUT, 32 << 10)
        .unwrap_or_else(|err| panic!("{command:?}: {err}"))
}

fn advance(config: &Path, verb: &str, previous: i64, rows: &[&Value], objects: u64) -> i64 {
    let output = turnover(config, verb, previous, rows);
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{verb}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let next = status(config, objects, 1);
    assert!(next > previous, "{verb} did not advance CONFIG");
    next
}

async fn verify_action(reader: &Client, fixture: &TreeAction, free_visible: bool) -> Result<()> {
    assert_eq!(reader.action(&fixture.action).await?, fixture.result);
    if free_visible {
        reader
            .verify(&fixture.receipts(), &[&fixture.embedded_child])
            .await
    } else {
        reader
            .verify(
                &fixture.dependencies(),
                &[&fixture.embedded_child, &fixture.independent],
            )
            .await
    }
}

async fn verify_owners(catalog: &Catalog, fixture: &TreeAction) -> Result<()> {
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&fixture.receipts(), &[&fixture.embedded_child])
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn referenced_tree_receipt_retirement_refuses_whole_mixed_batch() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let catalog = Catalog::start(&root).await;
    let mut writer = router(&root, &catalog.config, 0, true)?;
    let mut reader = router(&root, &catalog.config, 0, false)?;
    let fixture = TreeAction::new();
    let bootstrap = std::fs::read(&catalog.config)?;
    let a = Client::connect(&writer).await?;
    let b = Client::connect(&reader).await?;

    let empty = inventory(&catalog.config);
    assert!(empty.receipts.is_empty() && empty.actions.is_empty());
    b.verify(&[], &fixture.receipts()).await?;
    rpc::expect_code(b.action(&fixture.action).await, Code::NotFound)?;
    a.put(&fixture.receipts()).await?;
    let only_cas = inventory(&catalog.config);
    check_receipts(&only_cas, &fixture.receipts());
    assert!(only_cas.actions.is_empty());
    rpc::expect_code(b.action(&fixture.action).await, Code::NotFound)?;

    assert_eq!(
        a.update(&fixture.action, &fixture.result).await?,
        fixture.result
    );
    let committed = inventory(&catalog.config);
    assert_eq!(committed.receipts, only_cas.receipts);
    assert_eq!(committed.actions.len(), 1);
    check_action(&committed.actions[0], &fixture.action, &fixture);
    verify_action(&a, &fixture, true).await?;
    verify_action(&b, &fixture, true).await?;

    let config = &catalog.config;
    let enabled = advance(config, "enable", status(config, 7, 1), &[], 7);
    let enabled_inventory = inventory(config);
    assert_eq!(enabled_inventory, committed);
    verify_action(&a, &fixture, true).await?;
    verify_action(&b, &fixture, true).await?;

    // The free receipt sorts first. Only the second candidate is protected,
    // and its digest is reachable through the embedded child Directory alone.
    let free = selection(&enabled_inventory, &fixture.independent);
    let nested = selection(&enabled_inventory, &fixture.nested_file);
    assert!(fixture.independent.digest.hash < fixture.nested_file.digest.hash);
    let marked = advance(config, "mark", enabled, &[free, nested], 7);
    assert_eq!(inventory(config), committed);
    verify_action(&a, &fixture, true).await?;
    verify_action(&b, &fixture, true).await?;

    let late_action = rpc::digest(b"second input action for the same Tree closure");
    let error = a
        .update(&late_action, &fixture.result)
        .await
        .expect_err("a new action may not protect a marked nested leaf");
    assert!(
        matches!(error.code(), Code::FailedPrecondition | Code::Aborted),
        "unexpected action publication failure: {error}"
    );
    rpc::expect_code(b.action(&late_action).await, Code::NotFound)?;

    let refused = turnover(config, "retire", marked, &[]);
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(refused.stdout.is_empty(), "{refused:?}");
    let diagnostic = String::from_utf8(refused.stderr)?;
    assert!(
        diagnostic.contains("referenc") || diagnostic.contains("protect"),
        "expected a protected-receipt refusal: {diagnostic}"
    );
    assert_eq!(status(config, 7, 1), marked);
    assert_eq!(inventory(config), committed);
    verify_action(&a, &fixture, true).await?;
    verify_action(&b, &fixture, true).await?;
    rpc::expect_code(b.action(&late_action).await, Code::NotFound)?;

    let cancelled = advance(config, "cancel", marked, &[], 7);
    let reselected = inventory(config);
    assert_eq!(reselected, committed);
    verify_action(&a, &fixture, true).await?;
    verify_action(&b, &fixture, true).await?;

    let marked_free = advance(
        config,
        "mark",
        cancelled,
        &[selection(&reselected, &fixture.independent)],
        7,
    );
    assert_eq!(inventory(config), reselected);
    verify_action(&b, &fixture, true).await?;
    let retired = advance(config, "retire", marked_free, &[], 6);
    let remaining = inventory(config);
    let mut expected = reselected;
    expected
        .receipts
        .retain(|row| row["sha256"] != fixture.independent.digest.hash);
    assert_eq!(remaining, expected);
    check_receipts(&remaining, &fixture.dependencies());
    verify_action(&a, &fixture, false).await?;
    verify_action(&b, &fixture, false).await?;

    // The same previously refused publication succeeds once the nested leaf
    // is outside the mark. Its result still reaches the unchanged closure.
    assert_eq!(
        a.update(&late_action, &fixture.result).await?,
        fixture.result
    );
    assert_eq!(b.action(&late_action).await?, fixture.result);
    let final_inventory = inventory(config);
    assert_eq!(final_inventory.receipts, remaining.receipts);
    assert_eq!(final_inventory.actions.len(), 2);
    let published = final_inventory
        .actions
        .iter()
        .find(|row| row["sha256"] == late_action.hash)
        .expect("new action inventory row");
    check_action(published, &late_action, &fixture);
    assert!(final_inventory.actions.contains(&remaining.actions[0]));
    assert_eq!(status(config, 6, 2), retired);
    assert_eq!(std::fs::read(config)?, bootstrap);

    // Restart the reader on its original port and check the served action
    // and catalog rows from a fresh process.
    drop((a, b));
    let port = reader.ready.address.port();
    assert!(reader.terminate(START)?.status.success());
    let mut reader = router(&root, &catalog.config, port, false)?;
    let b = Client::connect(&reader).await?;
    verify_action(&b, &fixture, false).await?;
    assert_eq!(b.action(&late_action).await?, fixture.result);
    verify_owners(&catalog, &fixture).await?;
    assert_eq!(inventory(config), final_inventory);

    assert!(writer.terminate(START)?.status.success());
    assert!(reader.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}
