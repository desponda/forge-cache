//! Real local voters and six disposable standard owners. Requires trusted
//! local FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL binaries.

use super::*;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::time::Instant;

const TRIAL: Duration = Duration::from_secs(29);

struct Operator<'a> {
    config: &'a Path,
    deadline: Instant,
}

impl Operator<'_> {
    fn command(&self, verb: &str) -> Command {
        let mut command = service(verb);
        command.env("FORGE_MIRROR_ACKS", "2");
        command
    }

    fn run(&self, command: &mut Command, refusal: Option<&str>) -> Result<String> {
        let limit = self
            .deadline
            .saturating_duration_since(Instant::now())
            .min(CALL);
        if limit.is_zero() {
            return Err("turnover/growth trial expired".into());
        }
        let output = process::output(command, limit, CAPTURE)?;
        let stdout = String::from_utf8(output.stdout)?;
        let stderr = String::from_utf8(output.stderr)?;
        if let Some(expected) = refusal {
            assert_eq!(output.status.code(), Some(1), "{command:?}: {stderr}");
            assert!(stdout.is_empty(), "{command:?}: {stdout}");
            assert!(stderr.contains(expected), "{command:?}: {stderr}");
        } else {
            assert!(output.status.success(), "{command:?}: {stderr}");
            assert!(stderr.is_empty(), "{command:?}: {stderr}");
        }
        Ok(stdout)
    }

    fn observe(&self, verb: &str, tail: &[&str]) -> Result<Value> {
        let data = self.run(self.command(verb).arg(self.config).args(tail), None)?;
        Ok(serde_json::from_str(&data)?)
    }

    fn status(&self) -> Result<Value> {
        self.observe("quorum-status", &[])
    }

    fn append(&self, verb: &str, ports: [u16; 3]) -> Command {
        let mut command = self.command(verb);
        command.arg(self.config).args(["1", "1", &triple(ports)]);
        command
    }

    fn turnover(&self, verb: &str, status: &Value) -> Command {
        let mut command = self.command("quorum-turnover");
        command.arg(verb).arg(self.config).args([
            status["generation"].to_string(),
            revision(status).to_string(),
        ]);
        command
    }

    fn mark(&self, status: &Value, blob: &Blob, created: i64) -> Command {
        let mut command = self.turnover("mark", status);
        command.args([
            &blob.digest.hash,
            &blob.digest.size_bytes.to_string(),
            &created.to_string(),
        ]);
        command
    }

    fn created(&self, status: &Value, count: usize, blob: &Blob) -> Result<i64> {
        let inventory = self.observe("quorum-inventory", &["receipts", "4", "-"])?;
        assert_eq!(inventory["schema"], "forge-quorum-inventory-v1");
        assert_eq!(inventory["kind"], "receipts");
        assert_eq!(inventory["generation"], status["generation"]);
        assert_eq!(inventory["placement_revision"], status["revision"]);
        assert_eq!(inventory["remaining"], 0);
        assert!(inventory["next_cursor"].is_null());
        let rows = inventory["entries"].as_array().unwrap();
        assert_eq!(rows.len(), count);
        let row = rows
            .iter()
            .find(|row| {
                row["sha256"] == blob.digest.hash
                    && row["size"] == blob.digest.size_bytes.to_string()
            })
            .expect("exact receipt in inventory");
        let created = row["mod_revision"].as_str().unwrap().parse()?;
        assert!(created > 0 && created <= revision(&inventory));
        Ok(created)
    }
}

fn revision(status: &Value) -> i64 {
    status["revision"].as_i64().filter(|n| *n > 0).unwrap()
}

fn serial(status: &Value) -> u64 {
    status["receipt_serial"]
        .as_u64()
        .filter(|n| *n > 0)
        .unwrap()
}

fn transition(before: &Value, after: &Value, serial_increment: u64) {
    assert!(revision(after) > revision(before));
    assert_eq!(serial(after), serial(before) + serial_increment);
    assert_eq!(after["acks"], 2);
    assert_eq!(after["actions"], 1);
    assert_eq!(after["repairs"], 0);
}

fn cohort(blob: &Blob, created: i64) -> Value {
    json!([{
        "sha256": blob.digest.hash, "size": blob.digest.size_bytes.to_string(),
        "mod_revision": created.to_string(),
    }])
}

fn pins(group: &Value, ports: [u16; 3], index: usize) {
    assert_eq!(group["group"], index);
    assert_eq!(group["ports"], json!(ports));
    assert_eq!(group["status"], "full");
    assert_eq!(group["responding_members"], 3);
    let owners = group["owners"].as_array().unwrap();
    assert_eq!(owners.len(), 3);
    for (owner, port) in owners.iter().zip(ports) {
        assert_eq!(owner["port"], port);
        assert_eq!(owner["status"], "ok");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn append_preserves_turnover_serial_and_allows_a_new_cohort() -> Result<()> {
    let deadline = Instant::now() + TRIAL;
    tokio::time::timeout(TRIAL, exercise(deadline)).await?
}

async fn exercise(deadline: Instant) -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = catalog::Catalog::start(&root).await;
    let original = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    for i in 3..6 {
        let dir = root.store(&format!("turnover-append-owner-{i}"))?;
        catalog
            .owners
            .push(root.start_until(root.owner(&dir, 0), CALL, deadline)?);
    }
    let destination = std::array::from_fn(|i| catalog.owners[3 + i].ready.address.port());
    let operator = Operator {
        config: &catalog.config,
        deadline,
    };
    let bootstrap = std::fs::read(operator.config)?;
    let open = || {
        let mut command = operator.command("quorum-router");
        command.arg(operator.config).arg("0");
        root.start_until(command, CALL, deadline)
    };
    let mut first = open()?;
    let existing = Client::connect(&first).await?;

    // These three fixture keys belong to the destination after equal-weight
    // append; direct owner readback below independently checks the move.
    let prior_orphan = Blob::new(b"b".to_vec());
    let protected = Blob::new(b"unaffected-seed-0".to_vec());
    let next_orphan = Blob::new(b"unaffected-new-write-0".to_vec());
    existing
        .put(&[&prior_orphan, &protected, &next_orphan])
        .await?;
    let action = rpc::digest(b"turnover-append protected action");
    let result = api::ActionResult {
        stdout_digest: Some(protected.digest.clone()),
        ..Default::default()
    };
    assert_eq!(existing.update(&action, &result).await?, result);

    let legacy = operator.status()?;
    assert_eq!(legacy["state"], "active");
    assert_eq!(legacy["generation"], 1);
    assert_eq!(legacy["groups"], json!([original]));
    let prior_created = operator.created(&legacy, 3, &prior_orphan)?;
    let next_created = operator.created(&legacy, 3, &next_orphan)?;
    assert_eq!(
        operator.run(&mut operator.turnover("enable", &legacy), None)?,
        "enabled\n"
    );
    let enabled = operator.status()?;
    assert!(revision(&enabled) > revision(&legacy));
    assert_eq!(serial(&enabled), 1);
    assert_eq!(
        operator.run(
            &mut operator.mark(&enabled, &prior_orphan, prior_created),
            None
        )?,
        "marked=1\n",
    );
    let marked = operator.status()?;
    transition(&enabled, &marked, 1);
    assert_eq!(
        marked["marked_receipts"],
        cohort(&prior_orphan, prior_created)
    );
    operator.run(
        &mut operator.append("quorum-prepare", destination),
        Some("catalog turnover mark fences append"),
    )?;
    assert_eq!(operator.status()?, marked);
    assert_eq!(
        operator.run(&mut operator.turnover("retire", &marked), None)?,
        "retired=1\n"
    );
    let retired = operator.status()?;
    transition(&marked, &retired, 1);
    assert_eq!(retired["marked_receipts"], json!([]));
    assert_eq!(retired["objects"], 2);
    existing
        .read(&[&protected, &next_orphan], &[&prior_orphan])
        .await?;

    operator.run(&mut operator.append("quorum-prepare", destination), None)?;
    let pending = operator.status()?;
    transition(&retired, &pending, 0);
    assert_eq!(pending["state"], "copying");
    assert_eq!(pending["generation"], 1);
    assert_eq!(pending["groups"], json!([original]));
    assert_eq!(pending["destination"], json!(destination));
    assert_eq!(pending["marked_receipts"], json!([]));
    assert_eq!(pending["objects"], 2);
    operator.run(
        &mut operator.mark(&pending, &next_orphan, next_created),
        Some("expected the current active two-ack generation and CONFIG revision"),
    )?;
    assert_eq!(operator.status()?, pending);
    let health = operator.observe("quorum-health", &[])?;
    assert_eq!(health["schema"], "forge-quorum-health-v1");
    assert_eq!(health["revision"], pending["revision"]);
    pins(&health["groups"][0], original, 0);
    pins(&health["destination"], destination, 1);
    assert_eq!(existing.action(&action).await?, result);

    operator.run(&mut operator.append("quorum-grow", destination), None)?;
    let active = operator.status()?;
    transition(&pending, &active, 0);
    assert_eq!(active["state"], "active");
    assert_eq!(active["generation"], 2);
    assert_eq!(active["groups"], json!([original, destination]));
    assert!(active["destination"].is_null());
    assert_eq!(active["marked_receipts"], json!([]));
    assert_eq!(operator.created(&active, 2, &next_orphan)?, next_created);
    assert_eq!(std::fs::read(operator.config)?, bootstrap);
    let health = operator.observe("quorum-health", &[])?;
    assert_eq!(health["revision"], active["revision"]);
    assert_eq!(health["groups"].as_array().unwrap().len(), 2);
    pins(&health["groups"][0], original, 0);
    pins(&health["groups"][1], destination, 1);
    assert!(health["destination"].is_null());
    for owner in &catalog.owners[3..] {
        Client::connect(owner)
            .await?
            .read(&[&protected, &next_orphan], &[&prior_orphan])
            .await?;
    }

    // A stale active epoch must not be able to mark the same receipt at
    // the new generation; its exact prior revision remains valid as data.
    let mut stale = active.clone();
    stale["revision"] = retired["revision"].clone();
    operator.run(
        &mut operator.mark(&stale, &next_orphan, next_created),
        Some("expected the current active two-ack generation and CONFIG revision"),
    )?;
    assert_eq!(operator.status()?, active);
    assert_eq!(
        operator.run(
            &mut operator.mark(&active, &next_orphan, next_created),
            None
        )?,
        "marked=1\n",
    );
    let renewed = operator.status()?;
    transition(&active, &renewed, 1);
    assert_eq!(
        renewed["marked_receipts"],
        cohort(&next_orphan, next_created)
    );
    existing
        .read(&[&protected, &next_orphan], &[&prior_orphan])
        .await?;
    assert_eq!(
        operator.run(&mut operator.turnover("retire", &renewed), None)?,
        "retired=1\n"
    );
    let final_status = operator.status()?;
    transition(&renewed, &final_status, 1);
    assert_eq!(final_status["groups"], active["groups"]);
    assert_eq!(final_status["generation"], 2);
    assert_eq!(final_status["objects"], 1);
    assert_eq!(final_status["marked_receipts"], json!([]));

    let mut fresh = open()?;
    let reopened = Client::connect(&fresh).await?;
    for client in [&existing, &reopened] {
        client
            .read(&[&protected], &[&prior_orphan, &next_orphan])
            .await?;
        assert_eq!(client.action(&action).await?, result);
    }
    assert_eq!(operator.status()?, final_status);
    drop((existing, reopened));
    assert!(first.terminate(CALL)?.status.success());
    assert!(fresh.terminate(CALL)?.status.success());
    catalog.stop().await;
    assert!(
        Instant::now() < deadline,
        "turnover/growth trial exceeded 29 seconds"
    );
    Ok(())
}
