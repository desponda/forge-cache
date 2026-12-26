//! Offline sweep on one pinned volume while the rest of the quorum serves.
use super::{
    CAPTURE, Result, START, TestRoot, catalog::Catalog, child::until, process, refusal, rpc,
    service,
};
use crate::support::Service;
use rpc::{Blob, Client};
use serde_json::Value;
use std::{path::Path, process::Command, time::Duration};

fn operator(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn success(command: &mut Command) -> Vec<u8> {
    let output = process::output(command, START, CAPTURE).expect("bounded operator command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    output.stdout
}

fn read_status(config: &Path) -> Value {
    serde_json::from_slice(&success(operator("quorum-status").arg(config))).unwrap()
}

fn status(config: &Path, objects: u64) -> i64 {
    let report = read_status(config);
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], objects, "{report}");
    assert_eq!(report["repairs"], 0, "{report}");
    report["revision"].as_i64().filter(|&n| n > 0).unwrap()
}

fn receipts(config: &Path) -> Vec<Value> {
    let page: Value = serde_json::from_slice(&success(
        operator("quorum-inventory")
            .arg(config)
            .args(["receipts", "16", "-"]),
    ))
    .unwrap();
    assert_eq!(page["generation"], 1, "{page}");
    assert_eq!(page["remaining"], 0, "{page}");
    assert!(page["next_cursor"].is_null(), "{page}");
    page["entries"].as_array().unwrap().clone()
}

fn created(row: &Value, blob: &Blob) -> i64 {
    assert_eq!(row["sha256"], blob.digest.hash);
    assert_eq!(row["size"], blob.digest.size_bytes.to_string());
    row["mod_revision"].as_str().unwrap().parse().unwrap()
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut command = operator("quorum-turnover");
    command
        .arg(verb)
        .arg(config)
        .arg("1")
        .arg(revision.to_string());
    command
}

fn sweep(config: &Path, revision: i64, port: u16, dir: &Path, blobs: &[&Blob]) -> Command {
    let mut command = operator("quorum-sweep");
    command
        .arg(config)
        .arg("1")
        .arg(revision.to_string())
        .arg(port.to_string())
        .arg(dir);
    for blob in blobs {
        command
            .arg(&blob.digest.hash)
            .arg(blob.digest.size_bytes.to_string());
    }
    command
}

fn refuse(command: &mut Command) {
    let diagnostic = refusal(command);
    assert!(
        !diagnostic.is_empty() && !diagnostic.contains("usage:"),
        "{command:?}: {diagnostic}"
    );
}

fn stop(owner: &mut Service) -> Result<()> {
    let exit = owner.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

fn reopen(root: &TestRoot, dir: &Path, port: u16) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    Ok(root.start(command, START)?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn sweep_refusals_preserve_bytes_and_retired_digest_can_be_republished() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let mut router = root.start(
        {
            let mut command = operator("quorum-router");
            command.arg(config).arg("0");
            command
        },
        START,
    )?;
    let client = Client::connect(&router).await?;
    let retired = Blob::new(b"offline sweep target".to_vec());
    let retained = Blob::new(b"retained cache payload that must survive".to_vec());
    // The valid sweep target comes first even if the CLI sorts by digest.
    assert!(retired.digest.hash < retained.digest.hash);
    client.put(&[&retired, &retained]).await?;
    let original = receipts(config);
    let [old, keep] = original.as_slice() else {
        panic!("expected two receipt rows: {original:?}");
    };
    let old_created = created(old, &retired);
    assert!(old_created > 0 && created(keep, &retained) > 0);

    success(&mut turnover(config, "enable", status(config, 2)));
    success(turnover(config, "mark", status(config, 2)).args([
        retired.digest.hash.clone(),
        retired.digest.size_bytes.to_string(),
        old_created.to_string(),
    ]));
    let marked = status(config, 2);
    success(&mut turnover(config, "retire", marked));
    let withdrawn = status(config, 1);
    assert!(withdrawn > marked);
    assert_eq!(receipts(config).as_slice(), std::slice::from_ref(keep));

    // An offline, valid volume with the same bytes but a different identity
    // must not be swept using the stopped member's configured port.
    let foreign_dir = root.store("foreign")?;
    let mut foreign = root.start(root.owner(&foreign_dir, 0), START)?;
    Client::connect(&foreign).await?.put(&[&retired]).await?;
    stop(&mut foreign)?;
    let dir = root.path().join("owner-0");
    let port = catalog.owners[0].ready.address.port();
    stop(&mut catalog.owners[0])?;

    client.verify(&[&retained], &[&retired]).await?;
    refuse(&mut sweep(config, marked, port, &dir, &[&retired]));
    refuse(&mut sweep(
        config,
        status(config, 1),
        port,
        &foreign_dir,
        &[&retired],
    ));
    refuse(&mut sweep(
        config,
        status(config, 1),
        port,
        &dir,
        &[&retained, &retired],
    ));
    assert_eq!(receipts(config).as_slice(), std::slice::from_ref(keep));

    let mut foreign = reopen(&root, &foreign_dir, 0)?;
    Client::connect(&foreign)
        .await?
        .verify(&[&retired], &[])
        .await?;
    stop(&mut foreign)?;
    catalog.owners[0] = reopen(&root, &dir, port)?;
    Client::connect(&catalog.owners[0])
        .await?
        .verify(&[&retired, &retained], &[])
        .await?;
    stop(&mut catalog.owners[0])?;

    let before_sweep = status(config, 1);
    success(&mut sweep(config, before_sweep, port, &dir, &[&retired]));
    let refreshed = status(config, 1);
    assert!(refreshed > before_sweep, "sweep did not publish its fence");
    success(&mut sweep(config, refreshed, port, &dir, &[&retired]));
    assert_eq!(receipts(config).as_slice(), std::slice::from_ref(keep));
    client.verify(&[&retained], &[&retired]).await?;

    catalog.owners[0] = reopen(&root, &dir, port)?;
    Client::connect(&catalog.owners[0])
        .await?
        .verify(&[&retained], &[&retired])
        .await?;
    for owner in &catalog.owners[1..] {
        Client::connect(owner)
            .await?
            .verify(&[&retired, &retained], &[])
            .await?;
    }

    let swept = status(config, 1);
    assert_eq!(client.write(&retired).await?, retired.digest.size_bytes);
    until(START, "any republication repair to drain", || {
        (read_status(config)["repairs"] == 0).then_some(())
    })
    .await;
    assert_eq!(status(config, 2), swept);
    let published = receipts(config);
    let [new, still_here] = published.as_slice() else {
        panic!("expected two new inventory rows: {published:?}");
    };
    assert!(created(new, &retired) > swept);
    assert_eq!(still_here, keep);
    client.verify(&[&retired, &retained], &[]).await?;
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[&retired, &retained], &[])
            .await?;
    }

    stop(&mut router)?;
    catalog.stop().await;
    Ok(())
}
