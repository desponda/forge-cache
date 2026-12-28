//! The standard three-ack catalog retains its pins when one store is lost.
use super::{
    Action, Blob, Client, Result, START, TestRoot, command, fs, pin, rebuild, refusal, replace,
    rpc, run, stop, triple, write,
};
use crate::large_voters::Voters;
use serde_json::Value;
use std::time::Duration;
use tonic::Code;

fn ledger(voters: &Voters) -> Result<(i64, Value)> {
    let mut page: Value = serde_json::from_slice(&voters.snapshot()?)?;
    assert!(page["more"].is_null() || page["more"] == false);
    assert_eq!(page["count"], 4); // CONFIG, usage, one receipt and one action.
    assert_eq!(page["kvs"].as_array().unwrap().len(), 4);
    let revision = page["header"]["revision"].as_i64().unwrap();
    assert!(revision > 0);
    Ok((revision, page["kvs"].take()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn strict_standard_loss_refuses_new_owner() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let mut owners = Vec::new();
    let endpoints: [_; 3] = crate::restart_ports::reserve()?;
    for (slot, endpoint) in endpoints.into_iter().enumerate() {
        let dir = root.store(&format!("owner-{slot}"))?;
        let port = crate::restart_ports::release(endpoint);
        owners.push(root.start(root.owner(&dir, port), START)?);
    }
    let config = &root.path().join("strict.conf");
    let ports = std::array::from_fn(|slot| owners[slot].ready.address.port());
    run(
        command("quorum-init", config)
            .env("FORGE_MIRROR_ACKS", "3")
            .args([voters.ports(), triple(ports)]),
        true,
    );
    let bootstrap = fs::read(config)?;
    let [port, ..] = ports;
    let old = pin(&owners[0], None).await?;
    let mut serving = command("quorum-router", config);
    serving.env("FORGE_MIRROR_ACKS", "3").arg("0");
    let mut router = root.start(serving, START)?;
    let client = Client::connect(&router).await?;
    let accepted = Blob::new(b"three acknowledgements before loss".to_vec());
    let rejected = Blob::new(b"new write after loss".to_vec());
    let action = Action::new(b"action referencing acknowledged bytes", &accepted);
    write(&client, &accepted).await?;
    action.put(&client).await?;
    for owner in &owners {
        Client::connect(owner)
            .await?
            .verify(&[&accepted], &[])
            .await?;
    }
    let before = ledger(&voters)?;

    // Withdraw the original store from its path for the rest of the drill.
    // Leave its files in the private test root for cleanup.
    let mut lost = owners.remove(0);
    stop(&mut lost);
    let original = root.path().join("owner-0");
    fs::rename(&original, root.path().join("withdrawn-owner-0"))?;
    let mut strict_open = root.owner(&original, port);
    strict_open.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    refusal(&mut strict_open);
    assert!(!original.exists());

    let mut candidate = root.start(root.owner(&root.store("blank-candidate")?, port), START)?;
    let new = pin(&candidate, None).await?;
    assert_ne!(old, new);
    rpc::expect_code(pin(&candidate, Some(&old)).await, Code::Unavailable)?;
    assert_eq!(pin(&candidate, Some(&new)).await?, new);
    client.read(&[&accepted], &[]).await?;
    action.verify(&client).await?;
    rpc::expect_code(client.write(&rejected).await, Code::Unavailable)?;
    client.read(&[&accepted], &[&rejected]).await?;

    let strict_refusal = "owner recovery requires two acknowledgements and no pending append";
    let downgrade_refusal = "FORGE_MIRROR_ACKS must match the immutable catalog configuration";
    for mut operator in [
        replace(config, 1, port, &old, &new),
        rebuild(config, 1, port, &new, 0),
    ] {
        let diagnostic = refusal(operator.env("FORGE_MIRROR_ACKS", "3"));
        assert!(diagnostic.contains(strict_refusal), "{diagnostic}");
        let diagnostic = refusal(operator.env("FORGE_MIRROR_ACKS", "2"));
        assert!(diagnostic.contains(downgrade_refusal), "{diagnostic}");
    }
    let diagnostic = refusal(command("quorum-router", config).arg("0"));
    assert!(diagnostic.contains(downgrade_refusal), "{diagnostic}");
    assert_eq!(fs::read(config)?, bootstrap);
    assert_eq!(ledger(&voters)?, before);

    drop(client);
    stop(&mut router);
    let report: Value = serde_json::from_slice(
        &run(
            command("quorum-status", config).env("FORGE_MIRROR_ACKS", "3"),
            true,
        )
        .stdout,
    )?;
    assert_eq!(report["state"], "active");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 3);
    assert_eq!(report["repairs"], 0);
    assert!(report["worker_revision"].is_null());

    let mut cold = command("quorum-router", config);
    cold.env("FORGE_MIRROR_ACKS", "3").arg("0");
    let mut router = root.start(cold, START)?;
    let client = Client::connect(&router).await?;
    client.read(&[&accepted], &[&rejected]).await?;
    action.verify(&client).await?;
    for survivor in &owners {
        Client::connect(survivor)
            .await?
            .verify(&[&accepted], &[])
            .await?;
    }
    Client::connect(&candidate)
        .await?
        .verify(&[], &[&accepted, &rejected])
        .await?;
    assert_eq!(ledger(&voters)?, before);

    drop(client);
    stop(&mut router);
    stop(&mut candidate);
    for mut owner in owners {
        stop(&mut owner);
    }
    voters.stop().await;
    Ok(())
}
