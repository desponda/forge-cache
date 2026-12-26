//! Live append refusal checks with real voters and dedicated large owners.
//! Run the ignored test with trusted absolute FORGE_TEST_ETCD and
//! FORGE_TEST_ETCDCTL paths and at least 1 GiB of disposable Linux scratch.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "quorum_large_loss/cut.rs"]
mod cut;
#[path = "quorum_large_growth/support.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)] // Existing process-group watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[allow(dead_code)]
mod support;
#[path = "quorum_large_loss/voters.rs"]
mod voters;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use cut::Cut;
use fixture::{
    CAPTURE, MAX_CONFIG, Result, START, append, bootstrap, enroll, operator, owner_command,
    record_pin, router, stop, triple,
};
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use std::{os::unix::process::ExitStatusExt as _, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use voters::Voters;
use wire::build::bazel::remote::execution::v2::{
    GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
};

const TRIAL: Duration = Duration::from_secs(180);
const SIZE: usize = (16 << 20) + 37;
const LOST: usize = 2;

fn success(command: &mut Command) -> Result<Vec<u8>> {
    let output = process::output(command, START, CAPTURE)?;
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{command:?}: {output:?}"
    );
    Ok(output.stdout)
}

fn refuse(command: &mut Command, reason: impl FnOnce(&str) -> bool) -> Result<()> {
    let output = process::output(command, START, CAPTURE)?;
    assert_eq!(output.status.code(), Some(1), "{command:?}: {output:?}");
    assert!(output.stdout.is_empty(), "{command:?}: {output:?}");
    let stderr = std::str::from_utf8(&output.stderr)?;
    assert!(
        reason(stderr),
        "unexpected refusal from {command:?}: {stderr}"
    );
    Ok(())
}

fn owner(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Result<Service> {
    let mut command = owner_command(root, dir, port, strict);
    command
        .env("FORGE_MAX_BYTES", (80 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "8192");
    Ok(root.start(command, START)?)
}

fn stop_owner(mut service: Service) -> Result<()> {
    let output = service.crash(START)?;
    assert_eq!(output.status.signal(), Some(9), "{output:?}");
    Ok(())
}

fn active_report(config: &Path, ports: [u16; 3], objects: usize, debt: usize) -> Result<Value> {
    let report: Value = serde_json::from_slice(&success(&mut operator("quorum-status", config))?)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], objects, "{report}");
    assert_eq!(report["actions"], 0, "{report}");
    assert_eq!(report["repairs"], debt, "{report}");
    assert!(report["destination"].is_null(), "{report}");
    assert!(report["worker_revision"].is_null(), "{report}");
    Ok(report)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real local etcd and large owner filesystems"]
async fn shared_large_growth_refusals_preserve_the_exact_catalog() -> Result<()> {
    tokio::time::timeout(TRIAL, exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let mut sources = Vec::new();
    let mut targets = Vec::new();
    for slot in 0..3 {
        sources.push(owner(
            &root,
            &root.store(&format!("source-{slot}"))?,
            0,
            false,
        )?);
        targets.push(owner(
            &root,
            &root.store(&format!("target-{slot}"))?,
            0,
            false,
        )?);
    }
    let ports = std::array::from_fn(|i| sources[i].ready.address.port());
    let target_ports = std::array::from_fn(|i| targets[i].ready.address.port());
    let mut pins = Vec::new();
    for service in sources.iter().chain(&targets) {
        record_pin(connect(service.ready.address).await, &mut pins).await;
    }

    let config = root.path().join("quorum.conf");
    let original_bootstrap = enroll(&config, &voters, ports)?;
    let empty = Cut::read(&voters)?;
    empty.check(&[], None, &[], &original_bootstrap)?;
    let spool = root.store("serving-spool")?.canonicalize()?;
    let serving = router(&root, &config, &spool, 0)?;
    let port = serving.ready.address.port();
    let mut routed = client(connect(serving.ready.address).await);

    let old = Blob::new(1, SIZE);
    write(&mut routed, &old).await;
    let healthy = Cut::read(&voters)?;
    healthy.check(&[&old], None, &[], &original_bootstrap)?;
    assert_eq!(healthy.config(), empty.config());
    let baseline = active_report(&config, ports, 1, 0)?;

    let mut command = root.owner(&root.store("ordinary-target")?, 0);
    command.env("TOKIO_WORKER_THREADS", "2");
    let ordinary = root.start(command, START)?;
    let capabilities = CapabilitiesClient::new(connect(ordinary.ready.address).await)
        .max_decoding_message_size(4096)
        .get_capabilities(GetCapabilitiesRequest::default())
        .await?;
    assert!(
        capabilities
            .metadata()
            .contains_key("x-forge-static-replica-v1")
    );
    assert!(
        !capabilities
            .metadata()
            .contains_key("x-forge-large-replica-v1")
    );
    let mut mixed = target_ports;
    mixed[2] = ordinary.ready.address.port();
    refuse(&mut append("quorum-prepare", &config, "2", mixed), |err| {
        err.contains("dedicated large storage member")
    })?;
    assert_eq!(Cut::read(&voters)?, healthy);
    assert_eq!(active_report(&config, ports, 1, 0)?, baseline);
    read(&mut routed, None, &old).await;
    stop(ordinary).await?;

    // The running router owns the same directory inode and all proposed
    // owners are eligible. Combined grow must fail before publishing prepare.
    refuse(
        append("quorum-grow", &config, "2", target_ports).env("FORGE_CLUSTER_SPOOL_DIR", &spool),
        |err| err.contains("busy") && (err.contains("spool") || err.contains("scratch")),
    )?;
    assert_eq!(Cut::read(&voters)?, healthy);
    assert_eq!(active_report(&config, ports, 1, 0)?, baseline);
    status(&mut routed, None, &old, true).await;
    read(&mut routed, None, &old).await;

    // Leave a real ticket by acknowledging an upload with its third owner
    // reaped. Then stop the router's repair worker and rejoin the exact owner.
    // With all six owners live, owner discovery cannot explain this refusal.
    stop_owner(sources.pop().unwrap())?;
    let new = Blob::new(2, SIZE + 13);
    write(&mut routed, &new).await;
    status(&mut routed, None, &new, true).await;
    read(&mut routed, None, &new).await;
    let degraded = Cut::read(&voters)?;
    degraded.check(&[&old, &new], Some(&new), &[], &original_bootstrap)?;
    assert_eq!(degraded.config(), healthy.config());
    assert_eq!(degraded.receipt(&old), healthy.receipt(&old));
    drop(routed);
    stop(serving).await?;

    let rejoined = owner(&root, &root.path().join("source-2"), ports[LOST], true)?;
    let channel = connect(rejoined.ready.address).await;
    let pin = owner_pin(channel.clone(), Some(&pins[LOST])).await;
    let mut direct = client(channel);
    read(&mut direct, Some(&pin), &old).await;
    status(&mut direct, Some(&pin), &new, false).await;
    let baseline = active_report(&config, ports, 2, 1)?;
    assert_eq!(Cut::read(&voters)?, degraded);
    refuse(
        &mut append("quorum-prepare", &config, "2", target_ports),
        |err| {
            err.contains("debt")
                || err.contains("repair")
                || err.contains("placement transition unconfirmed")
        },
    )?;
    assert_eq!(Cut::read(&voters)?, degraded);
    assert_eq!(active_report(&config, ports, 2, 1)?, baseline);

    // Reopen the serving socket against the unchanged catalog with the
    // indebted owner absent, so repair cannot race the final equality check.
    drop(direct);
    stop_owner(rejoined)?;
    let serving = router(&root, &config, &spool, port)?;
    let mut routed = client(connect(serving.ready.address).await);
    for blob in [&old, &new] {
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
    }
    assert_eq!(Cut::read(&voters)?, degraded);
    assert_eq!(bootstrap(&config)?, original_bootstrap);

    drop(routed);
    stop(serving).await?;
    for service in sources.into_iter().chain(targets) {
        stop(service).await?;
    }
    voters.stop().await;
    Ok(())
}
