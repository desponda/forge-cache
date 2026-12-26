//! A rolling reclaim must reclaim real tail bytes without retiring live catalog rows.
use super::{
    CAPTURE, Result, START, api, catalog::Catalog, connect, process, refusal, rpc, service, triple,
    until,
};
use crate::support::{Service, TestRoot};
use rpc::{Blob, Client};
use serde_json::{Value, json};
use std::{
    fs,
    io::Read,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use tonic::Request;

#[path = "../support/full_pipe.rs"]
mod full_pipe;

const COMMAND: Duration = Duration::from_secs(30);

fn command(verb: &str, config: &Path) -> Command {
    let mut cmd = service(verb);
    cmd.env("FORGE_MIRROR_ACKS", "2").arg(config);
    cmd
}

struct Source<'a> {
    config: &'a Path,
    dir: &'a Path,
    port: u16,
    pin: &'a str,
}

impl Source<'_> {
    fn reclaim(&self, mode: &str, victims: u8, pages: u8, cursor: &str) -> Command {
        let mut cmd = service("quorum-reclaim");
        cmd.env("FORGE_MIRROR_ACKS", "2")
            .arg(mode)
            .arg(self.config)
            .args([
                "2",
                &self.port.to_string(),
                self.pin,
                &victims.to_string(),
                &pages.to_string(),
                cursor,
            ])
            .arg(self.dir);
        cmd
    }

    fn report(
        &self,
        mode: &str,
        victims: u8,
        cursor: &str,
        expected: &[&Blob],
        trimmed: u64,
    ) -> Value {
        let report = json_output(&mut self.reclaim(mode, victims, 1, cursor));
        self.check(report, mode, expected, trimmed)
    }

    fn check(&self, report: Value, mode: &str, expected: &[&Blob], trimmed: u64) -> Value {
        assert_eq!(report["schema"], "forge-quorum-reclaim-v1", "{report}");
        assert_eq!(report["mode"], mode, "{report}");
        assert_eq!(report["generation"], 2, "{report}");
        assert_eq!(report["source_port"], self.port, "{report}");
        let pages = report["pages"].as_u64().expect("numeric pages");
        let scanned = report["scanned"].as_u64().expect("numeric scans");
        assert!(
            pages <= 1 && (expected.is_empty() || pages == 1),
            "{report}"
        );
        assert!(
            (expected.len() as u64..=128 * pages).contains(&scanned),
            "{report}"
        );
        assert_eq!(report["victims"], expected.len(), "{report}");
        let logical = expected.iter().map(|blob| blob.bytes.len()).sum::<usize>();
        assert_eq!(report["logical_bytes"], logical.to_string(), "{report}");
        assert_eq!(report["trimmed_bytes"], trimmed.to_string(), "{report}");
        let entries: Vec<_> = expected.iter().map(|blob| {
            json!({"sha256": blob.digest.hash, "size": blob.bytes.len().to_string(), "current_group": 1})
        }).collect();
        assert_eq!(report["entries"], json!(entries), "{report}");
        let next = report.get("next_cursor").expect("continuation field");
        assert!(
            next.is_null() || next.as_str().is_some_and(|s| !s.is_empty() && s != "-"),
            "{report}"
        );
        report
    }
}

#[test]
fn quorum_reclaim_recognizes_valid_form_before_opening_config() {
    let root = TestRoot::new().unwrap();
    let config = root.path().join("missing.conf");
    let pin = "01".repeat(32);
    let owner = root.store("disposable-owner").unwrap();
    let source = Source {
        config: &config,
        dir: &owner,
        port: 19101,
        pin: &pin,
    };
    let message = refusal(&mut source.reclaim("preview", 1, 1, "-"));
    assert!(
        !message.to_ascii_lowercase().contains("usage:"),
        "valid quorum-reclaim arguments returned the CLI usage: {message}"
    );
    assert!(!config.exists());
    assert_eq!(owner.read_dir().unwrap().count(), 0);
}

fn success(cmd: &mut Command) -> Output {
    let output =
        process::output(cmd, COMMAND, CAPTURE).unwrap_or_else(|error| panic!("{cmd:?}: {error}"));
    assert!(
        output.status.success(),
        "{cmd:?}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn json_output(cmd: &mut Command) -> Value {
    let stdout = success(cmd).stdout;
    serde_json::from_slice(&stdout)
        .unwrap_or_else(|error| panic!("{cmd:?}: {error}: {}", String::from_utf8_lossy(&stdout)))
}

fn start_router(root: &TestRoot, config: &Path, port: u16) -> Result<Service> {
    let mut cmd = command("quorum-router", config);
    cmd.arg(port.to_string());
    Ok(root.start(cmd, START)?)
}

fn stop(service: &mut Service) -> Result<()> {
    let exit = service.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

fn strict_owner(root: &TestRoot, dir: &Path, port: u16) -> Result<Service> {
    let mut cmd = root.owner(dir, port);
    cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    Ok(root.start(cmd, START)?)
}

async fn pin(service: &Service) -> Result<String> {
    let mut client =
        api::capabilities_client::CapabilitiesClient::new(connect(service.ready.address).await?);
    let response = rpc::rpc_deadline(
        START,
        client.get_capabilities(Request::new(api::GetCapabilitiesRequest::default())),
    )
    .await?;
    let headers = response.metadata().get_all("x-forge-static-replica-v1");
    let mut values = headers.iter();
    let value = values.next().expect("owner identity").to_str()?;
    assert!(values.next().is_none());
    assert_eq!(value.len(), 64);
    Ok(value.to_owned())
}

async fn write(client: &Client, blob: &Blob) -> Result<()> {
    assert_eq!(client.write(blob).await?, blob.digest.size_bytes);
    Ok(())
}

fn status(config: &Path) -> Value {
    json_output(&mut command("quorum-status", config))
}

fn inventory(config: &Path, kind: &str, count: usize) -> Value {
    let page = json_output(command("quorum-inventory", config).args([kind, "16", "-"]));
    assert_eq!(page["schema"], "forge-quorum-inventory-v1", "{page}");
    assert_eq!(page["kind"], kind, "{page}");
    assert_eq!(page["generation"], 2, "{page}");
    assert!(page["next_cursor"].is_null(), "{page}");
    assert_eq!(page["entries"].as_array().unwrap().len(), count, "{page}");
    page["entries"].clone()
}

fn check_inventory(entries: &Value, keys: &[&api::Digest]) {
    let mut ordered = keys.to_vec();
    ordered.sort_unstable_by(|a, b| a.hash.cmp(&b.hash).then(a.size_bytes.cmp(&b.size_bytes)));
    for (entry, expected) in entries.as_array().unwrap().iter().zip(ordered) {
        assert_eq!(entry["sha256"], expected.hash, "{entry}");
        assert_eq!(entry["size"], expected.size_bytes.to_string(), "{entry}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn rolling_reclaim_trims_only_moved_copies_and_preserves_catalog_and_service() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let bootstrap = fs::read(config)?;
    let source_dir = root.path().join("owner-0");
    let segment = source_dir.join("payload.v1.seg");
    let original = catalog.owners[0].ready.address;
    let source_pin = pin(&catalog.owners[0]).await?;
    let source = Source {
        config,
        dir: &source_dir,
        port: original.port(),
        pin: &source_pin,
    };
    let mut first = start_router(&root, config, 0)?;
    let listener = first.ready.address;
    let mut second = start_router(&root, config, 0)?;
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    // Fixed distinct objects with known groups after an equal append. Write
    // the retained prefix first, then the moved tail in digest order. Read
    // physical owner bytes below to verify the fixture's placement independently.
    let retained = Blob::new(b"affected-seed-1".to_vec());
    let late_retained = Blob::new(b"c".to_vec());
    let late_moved = Blob::new(b"b".to_vec());
    let mut moved = [b"unaffected-seed-0".as_slice(), b"unaffected-new-write-0"]
        .map(|bytes| Blob::new(bytes.to_vec()));
    moved.sort_unstable_by(|left, right| left.digest.hash.cmp(&right.digest.hash));
    let [first_victim, last_victim] = &moved;
    assert!(first_victim.digest.hash < last_victim.digest.hash);
    let action = rpc::digest(b"action depending on retained and moved CAS");
    let expected_action = api::ActionResult {
        stdout_digest: Some(last_victim.digest.clone()),
        stderr_digest: Some(retained.digest.clone()),
        ..Default::default()
    };
    write(&a, &retained).await?;
    let prefix = fs::read(&segment)?;
    assert!(!prefix.is_empty());
    write(&a, first_victim).await?;
    write(&a, last_victim).await?;
    assert_eq!(a.update(&action, &expected_action).await?, expected_action);
    let tail = fs::read(&segment)?;
    let trimmed = (first_victim.bytes.len() + last_victim.bytes.len()) as u64;
    assert_eq!(&tail[..prefix.len()], prefix);
    assert_eq!((tail.len() - prefix.len()) as u64, trimmed);

    for slot in 3..6 {
        let dir = root.store(&format!("owner-{slot}"))?;
        catalog.owners.push(root.start(root.owner(&dir, 0), START)?);
    }
    let groups: [[u16; 3]; 2] = std::array::from_fn(|group| {
        std::array::from_fn(|slot| catalog.owners[group * 3 + slot].ready.address.port())
    });
    success(command("quorum-grow", config).args(["1", "1", &triple(groups[1])]));
    for owner in &catalog.owners[..3] {
        Client::connect(owner)
            .await?
            .verify(
                &[&retained, first_victim, last_victim],
                &[&late_retained, &late_moved],
            )
            .await?;
    }
    for owner in &catalog.owners[3..] {
        Client::connect(owner)
            .await?
            .verify(
                &[first_victim, last_victim],
                &[&retained, &late_retained, &late_moved],
            )
            .await?;
    }
    stop(&mut catalog.owners[0])?;
    // The primary endpoint and both pre-growth client channels stay in use.
    assert_eq!(first.ready.address, listener);
    a.read(&[&retained, first_victim, last_victim], &[]).await?;
    assert_eq!(b.action(&action).await?, expected_action);
    write(&b, &late_moved).await?;
    write(&a, &late_retained).await?;
    b.read(&[&late_retained, &late_moved], &[]).await?;
    assert_eq!(fs::read(&segment)?, tail);

    let before = status(config);
    assert_eq!(before["generation"], 2, "{before}");
    assert_eq!(before["state"], "active", "{before}");
    assert_eq!(before["groups"], json!(groups), "{before}");
    assert_eq!(before["objects"], 5, "{before}");
    assert_eq!(before["actions"], 1, "{before}");
    assert_eq!(before["repairs"], 1, "{before}");
    let receipts = inventory(config, "receipts", 5);
    let actions = inventory(config, "actions", 1);
    let blobs = [
        &retained,
        &late_retained,
        first_victim,
        last_victim,
        &late_moved,
    ];
    check_inventory(&receipts, &blobs.map(|blob| &blob.digest));
    check_inventory(&actions, &[&action]);

    let preview = source.report("preview", 1, "-", &[first_victim], 0);
    let cursor = preview["next_cursor"]
        .as_str()
        .expect("victim limit must leave continuation");
    source.report("preview", 1, cursor, &[last_victim], 0);
    assert_eq!(
        fs::read(&segment)?,
        tail,
        "preview changed the source segment"
    );
    assert_eq!(status(config), before, "preview changed the catalog");

    source.report("apply", 1, "-", &[first_victim], 0);
    assert_eq!(
        fs::read(&segment)?,
        tail,
        "an interior gap was reported as a tail"
    );
    a.read(&blobs, &[]).await?;
    write(&b, &late_moved).await?;
    assert_eq!(b.action(&action).await?, expected_action);

    // Model a lost continuation report: retry the same input cursor. The
    // durable first removal must not get counted or touched again.
    // A stalled collector must not prevent the source from rejoining. The
    // shorter segment proves that the child acquired the store and applied
    // the batch before we look for the release of its exclusive lock.
    let (mut reader, writer, filled) = full_pipe::full_pipe();
    let mut blocked = root.start_report(source.reclaim("apply", 1, 1, "-"), writer)?;
    let payload = fs::File::open(&segment)?;
    until(START, "source lock released before the report", || {
        assert!(blocked.try_wait().unwrap().is_none());
        if payload.metadata().unwrap().len() == prefix.len() as u64 {
            return payload.try_lock().ok();
        }
        None
    })
    .await;
    drop(payload);
    let mut rejoined = strict_owner(&root, &source_dir, source.port)?;
    assert_eq!(pin(&rejoined).await?, source_pin);
    assert!(blocked.try_wait()?.is_none());
    stop(&mut rejoined)?;
    let mut padding = vec![0; filled];
    reader.read_exact(&mut padding)?;
    assert!(padding.iter().all(|&b| b == b'x'));
    let exit = blocked.wait(START)?;
    assert!(exit.status.success(), "{exit:?}");
    let mut out = Vec::new();
    reader.take(CAPTURE as u64 + 1).read_to_end(&mut out)?;
    assert!(out.len() <= CAPTURE);
    source.check(
        serde_json::from_slice(&out)?,
        "apply",
        &[last_victim],
        trimmed,
    );
    source.report("apply", 1, "-", &[], 0);
    assert_eq!(
        fs::read(&segment)?,
        prefix,
        "expected exact original prefix after trim"
    );
    assert_eq!(
        status(config),
        before,
        "reclaim changed the catalog or its repair debt"
    );
    assert_eq!(inventory(config, "receipts", 5), receipts);
    assert_eq!(inventory(config, "actions", 1), actions);

    // Rejoin just the stopped source on its original port. The retained
    // foreground write must repair to that disk. Historical CAS stays absent.
    catalog.owners[0] = strict_owner(&root, &source_dir, source.port)?;
    assert_eq!(pin(&catalog.owners[0]).await?, source_pin);
    let drained = until(
        START,
        "repair of the retained write on the reopened owner",
        || {
            let state = status(config);
            (state["repairs"] == 0).then_some(state)
        },
    )
    .await;
    assert_eq!(drained["revision"], before["revision"]);
    assert_eq!(drained["generation"], 2);
    assert_eq!(inventory(config, "receipts", 5), receipts);
    assert_eq!(inventory(config, "actions", 1), actions);
    Client::connect(&catalog.owners[0])
        .await?
        .verify(
            &[&retained, &late_retained],
            &[first_victim, last_victim, &late_moved],
        )
        .await?;
    for owner in &catalog.owners[1..3] {
        Client::connect(owner)
            .await?
            .verify(
                &[&retained, &late_retained, first_victim, last_victim],
                &[&late_moved],
            )
            .await?;
    }
    for owner in &catalog.owners[3..] {
        Client::connect(owner)
            .await?
            .verify(
                &[first_victim, last_victim, &late_moved],
                &[&retained, &late_retained],
            )
            .await?;
    }
    a.verify(&blobs, &[]).await?;
    assert_eq!(b.action(&action).await?, expected_action);

    drop(a);
    stop(&mut first)?;
    let mut reopened = start_router(&root, config, listener.port())?;
    assert_eq!(reopened.ready.address, listener);
    let cold = Client::connect(&reopened).await?;
    cold.verify(&blobs, &[]).await?;
    assert_eq!(cold.action(&action).await?, expected_action);
    assert_eq!(fs::read(config)?, bootstrap);
    drop((b, cold));
    stop(&mut second)?;
    stop(&mut reopened)?;
    catalog.stop().await;
    Ok(())
}
