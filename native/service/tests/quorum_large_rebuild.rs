//! Opt-in shared-large same-port disk replacement on Linux with real voters.
//! Set FORGE_TEST_QUORUM_LARGE_REBUILD=1 and trusted absolute FORGE_TEST_ETCD
//! and FORGE_TEST_ETCDCTL paths. Use private disposable scratch with >= 1 GiB free.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[path = "quorum_large_rebuild/appended.rs"]
mod appended;
#[path = "../examples/prefill-load/oracle.rs"]
#[allow(dead_code)]
mod placement_oracle;

#[allow(dead_code)]
#[path = "quorum_large/checks.rs"]
mod checks;
#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[path = "quorum_large_loss/cut.rs"]
mod cut;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[path = "replace_recovery/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)] // Reuse the existing subprocess watchdog.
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
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use std::{fs, os::unix::process::ExitStatusExt, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpListener, TcpSocket},
    runtime::{Builder, Runtime},
    time::{Instant, sleep, timeout},
};
use tonic::metadata::{Ascii, MetadataValue};
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;

type Pin = MetadataValue<Ascii>;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_CONFIG: usize = 4096;
const MAX_FILE: usize = 128 << 20; // Used by the shared large protocol checks.
const CAPTURE: usize = 16 << 10;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(25);
const TRIAL: Duration = Duration::from_secs(210);
const SIZE: usize = (16 << 20) + 37;

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn service(verb: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .arg(verb)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2");
    cmd
}

fn owner(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Command {
    let mut cmd = root.owner(dir, port);
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (80_u64 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "8192");
    if strict {
        cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    cmd
}

fn router(config: &Path, spool: &Path, port: u16) -> Command {
    let mut cmd = service("quorum-router");
    cmd.arg(config)
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    cmd
}

fn recover(
    config: &Path,
    spool: &Path,
    generation: u64,
    port: u16,
    first: &str,
    second: &str,
) -> Command {
    let mut cmd = service(if generation == 1 {
        "quorum-replace"
    } else {
        "quorum-rebuild"
    });
    cmd.arg(config)
        .args([generation.to_string(), port.to_string()])
        .args([first, second])
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    cmd
}

fn run(cmd: &mut Command, deadline: Duration) -> Result<Vec<u8>> {
    let result = process::output(cmd, deadline, CAPTURE)?;
    assert!(
        result.status.success() && result.stderr.is_empty(),
        "{cmd:?}: {result:?}"
    );
    Ok(result.stdout)
}

fn refused_start(root: &TestRoot, cmd: Command) -> String {
    let Err(failure) = root.start(cmd, START) else {
        panic!("unsafe start reported readiness");
    };
    assert!(failure.cleanup_error.is_none(), "{failure:?}");
    let exit = failure.exit.expect("explicit startup refusal");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(!exit.stderr.is_empty(), "{exit:?}");
    exit.stderr
}

fn refused_without_change(cmd: &mut Command, voters: &Voters, before: &Cut) -> Result<String> {
    let result = process::output(cmd, START, CAPTURE)?;
    assert_eq!(result.status.code(), Some(1), "{cmd:?}: {result:?}");
    assert!(result.stdout.is_empty(), "{cmd:?}: {result:?}");
    assert!(!result.stderr.is_empty(), "{cmd:?}: {result:?}");
    assert_eq!(&Cut::read(voters)?, before, "{cmd:?} changed the catalog");
    Ok(String::from_utf8(result.stderr)?)
}

async fn stop(mut service: Service) -> Result<()> {
    let result = tokio::task::spawn_blocking(move || service.terminate(START)).await??;
    assert!(result.status.success(), "{result:?}");
    Ok(())
}

// Shutting down the relay runtime also drops any accepted HTTP/2 connections.
// Aborting just the listener would leave stale relay responses possible.
struct RelayRuntime(Option<Runtime>);

impl Drop for RelayRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

fn report(
    config: &Path,
    ports: [u16; 3],
    state: &str,
    generation: u64,
    objects: usize,
) -> Result<Value> {
    let report: Value = serde_json::from_slice(&run(service("quorum-status").arg(config), START)?)?;
    assert_eq!(report["state"], state, "{report}");
    assert_eq!(report["generation"], generation, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], objects, "{report}");
    assert_eq!(report["actions"], 1, "{report}");
    assert_eq!(report["aborts"], 0, "{report}");
    assert!(report["destination"].is_null(), "{report}");
    if state == "rebuilding" {
        assert_eq!(report["rebuilding_slot"], 0, "{report}");
    } else {
        assert!(report.get("rebuilding_slot").is_none(), "{report}");
        assert!(report["worker_revision"].is_null(), "{report}");
    }
    Ok(report)
}

fn revision(report: &Value, field: &str) -> i64 {
    report[field]
        .as_i64()
        .filter(|value| *value > 0)
        .expect("positive revision")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Linux, three local voters, and FORGE_TEST_QUORUM_LARGE_REBUILD=1"]
async fn large_owner_replacement_resumes_and_fences_retired_disk() -> Result<()> {
    assert_eq!(
        std::env::var("FORGE_TEST_QUORUM_LARGE_REBUILD").as_deref(),
        Ok("1")
    );
    timeout(TRIAL, exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let original_dir = root.store("original")?;
    let retired_dir = root.path().join("retired");
    let candidate_dir = root.store("candidate")?;
    let mut original = root.start(owner(&root, &original_dir, 0, false), START)?;
    let survivor_a = root.start(owner(&root, &root.store("survivor-a")?, 0, false), START)?;
    let survivor_b = root.start(owner(&root, &root.store("survivor-b")?, 0, false), START)?;
    let original_addr = original.ready.address;
    let ports = [
        original_addr,
        survivor_a.ready.address,
        survivor_b.ready.address,
    ]
    .map(|a| a.port());
    let original_pin = owner_pin(connect(original_addr).await, None).await;
    let pin_a = owner_pin(connect(survivor_a.ready.address).await, None).await;
    let pin_b = owner_pin(connect(survivor_b.ready.address).await, None).await;
    let config = root.path().join("quorum.conf");
    assert!(
        run(
            service("quorum-init-large")
                .arg(&config)
                .arg(voters.ports())
                .arg(triple(ports)),
            START
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    assert!(bootstrap.len() <= MAX_CONFIG);
    let spool_a = root.store("spool-a")?.canonicalize()?;
    let spool_b = root.store("spool-b")?.canonicalize()?;
    let spool_recovery = root.store("spool-recovery")?.canonicalize()?;
    let first = root.start(router(&config, &spool_a, 0), START)?;
    let second = root.start(router(&config, &spool_b, 0), START)?;
    let a = connect(first.ready.address).await;
    let b = connect(second.ready.address).await;

    let file = Blob::new(75, SIZE);
    let small = (0..64)
        .map(|seed| Blob::new(seed, 97))
        .find(|blob| blob.key < file.key)
        .expect("a receipt before the large file");
    let late = Blob::new(2, SIZE + 22);
    let action_key = Blob::new(83, 43);
    let key = checks::digest(&action_key);
    let action = checks::action(&file, &small);
    for blob in [&small, &file] {
        write(&mut client(a.clone()), blob).await;
    }
    checks::publish(a.clone(), &key, &action).await;
    checks::hit(b.clone(), &key, &action).await;
    let baseline = Cut::read(&voters)?;
    baseline.check(&[&small, &file], None, &[&action_key], &bootstrap)?;
    let initial = report(&config, ports, "active", 1, 2)?;
    assert_eq!(initial["repairs"], 0, "{initial}");

    // The client already accepted this action. Lose the owner's process
    // and data directory before either output is downloaded. Retain the
    // old volume offline only to exercise a stale rejoin later.
    let lost = original.crash(START)?;
    assert_eq!(lost.status.signal(), Some(9), "{lost:?}");
    fs::rename(&original_dir, &retired_dir)?;
    read(&mut client(b.clone()), None, &file).await;
    read(&mut client(b.clone()), None, &small).await;
    checks::hit(a.clone(), &key, &action).await;
    assert_eq!(
        Cut::read(&voters)?,
        baseline,
        "outage reads mutated metadata"
    );
    refused_start(&root, owner(&root, &original_dir, ports[0], true));
    assert!(
        !original_dir.try_exists()?,
        "strict startup fabricated a store"
    );
    // An empty filesystem can appear at the very same path on the next
    // machine. Strict reopen must refuse it before creating any data.
    assert_eq!(root.store("original")?, original_dir);
    refused_start(&root, owner(&root, &original_dir, ports[0], true));
    assert!(fs::read_dir(&original_dir)?.next().is_none());
    assert_eq!(Cut::read(&voters)?, baseline);

    // Present a healthy standard listener and its actual standard pin at the
    // correct address. A capability reply alone cannot enroll a large owner.
    let standard = root.start(root.owner(&root.store("standard")?, ports[0]), START)?;
    let caps =
        api::capabilities_client::CapabilitiesClient::new(connect(standard.ready.address).await)
            .get_capabilities(api::GetCapabilitiesRequest::default())
            .await?;
    assert!(caps.metadata().get("x-forge-large-replica-v1").is_none());
    let standard_pin = caps
        .metadata()
        .get("x-forge-static-replica-v1")
        .expect("standard pin");
    refused_without_change(
        &mut recover(
            &config,
            &spool_recovery,
            1,
            ports[0],
            original_pin.to_str()?,
            standard_pin.to_str()?,
        ),
        &voters,
        &baseline,
    )?;
    stop(standard).await?;

    // A physically present, catalogued sidecar is still pre-existing data
    // on this candidate. Start from an empty dedicated store for selection.
    let occupied = root.start(
        owner(&root, &root.store("occupied")?, ports[0], false),
        START,
    )?;
    let occupied_channel = connect(occupied.ready.address).await;
    let occupied_pin = owner_pin(occupied_channel.clone(), None).await;
    write(&mut client(occupied_channel.clone()), &small).await;
    checks::owner_inventory(occupied_channel.clone(), &occupied_pin, Some(&small)).await;
    refused_without_change(
        &mut recover(
            &config,
            &spool_recovery,
            1,
            ports[0],
            original_pin.to_str()?,
            occupied_pin.to_str()?,
        ),
        &voters,
        &baseline,
    )?;
    read(&mut client(occupied_channel), Some(&occupied_pin), &small).await;
    stop(occupied).await?;

    // Isolate the scratch predicate with an otherwise valid empty candidate.
    let fresh = root.start(owner(&root, &candidate_dir, ports[0], false), START)?;
    let fresh_channel = connect(fresh.ready.address).await;
    let fresh_pin = owner_pin(fresh_channel.clone(), None).await;
    let occupied_scratch = root.store("occupied-scratch")?.canonicalize()?;
    let marker = occupied_scratch.join("zero-byte-marker");
    fs::write(&marker, [])?;
    let recovery = || -> Result<Command> {
        Ok(recover(
            &config,
            &spool_recovery,
            1,
            ports[0],
            original_pin.to_str()?,
            fresh_pin.to_str()?,
        ))
    };
    refused_without_change(
        recovery()?.env_remove("FORGE_CLUSTER_SPOOL_DIR"),
        &voters,
        &baseline,
    )?;
    for bad in [Path::new(""), &marker, &occupied_scratch, &spool_a] {
        refused_without_change(
            recovery()?.env("FORGE_CLUSTER_SPOOL_DIR", bad),
            &voters,
            &baseline,
        )?;
    }
    assert!(fs::read(&marker)?.is_empty());
    checks::owner_inventory(fresh_channel, &fresh_pin, None).await;
    stop(fresh).await?;

    let reserved = TcpSocket::new_v4()?;
    reserved.set_reuseaddr(true)?;
    reserved.bind(original_addr.into())?;
    let candidate = root.start(owner(&root, &candidate_dir, 0, true), START)?;
    let direct = connect(candidate.ready.address).await;
    let new_pin = owner_pin(direct.clone(), None).await;
    assert_eq!(fresh_pin, new_pin);
    assert!(![original_pin.clone(), pin_a.clone(), pin_b.clone()].contains(&new_pin));
    checks::owner_inventory(direct, &new_pin, None).await;

    let no_scratch = process::output(
        recover(
            &config,
            &spool_recovery,
            1,
            ports[0],
            original_pin.to_str()?,
            new_pin.to_str()?,
        )
        .env_remove("FORGE_CLUSTER_SPOOL_DIR"),
        START,
        CAPTURE,
    )?;
    assert_eq!(no_scratch.status.code(), Some(1), "{no_scratch:?}");
    assert!(no_scratch.stdout.is_empty(), "{no_scratch:?}");
    assert!(
        String::from_utf8_lossy(&no_scratch.stderr).contains("require FORGE_CLUSTER_SPOOL_DIR"),
        "{no_scratch:?}"
    );
    assert_eq!(Cut::read(&voters)?, baseline);

    let candidate_port = candidate.ready.address.port();
    stop(candidate).await?;
    let candidate = root.start(owner(&root, &candidate_dir, candidate_port, true), START)?;
    let direct = connect(candidate.ready.address).await;
    owner_pin(direct.clone(), Some(&new_pin)).await;

    // Both initial receipts are in the same shard and there is no repair debt.
    // The relay holds the second ordered copy before it reaches the candidate.
    let listener = reserved.listen(16)?.into_std()?;
    let mut relay = RelayRuntime(Some(
        Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?,
    ));
    let mut gate = {
        let _entered = relay.0.as_ref().unwrap().enter();
        gate::hold_second_write(TcpListener::from_std(listener)?, candidate.ready.address)
    };
    let worker = child::Managed::start(
        root.path(),
        "interrupted-rebuild",
        &mut recover(
            &config,
            &spool_recovery,
            1,
            ports[0],
            original_pin.to_str()?,
            new_pin.to_str()?,
        ),
    );
    let unreleased = timeout(START, &mut gate.arrived)
        .await
        .unwrap_or_else(|_| panic!("second copy did not reach the relay: {:?}", worker.output()))?;
    worker.kill().await;
    drop(unreleased);
    assert!(worker.output().0.is_empty(), "{:?}", worker.output());
    drop(worker);
    checks::owner_inventory(direct.clone(), &new_pin, Some(&small)).await;
    read(&mut client(direct.clone()), Some(&new_pin), &small).await;
    status(&mut client(direct), Some(&new_pin), &file, false).await;
    let selected = report(&config, ports, "rebuilding", 2, 2)?;
    let claim = revision(&selected, "worker_revision");
    let selection = revision(&selected, "revision");
    assert!(claim > selection && selection > revision(&initial, "revision"));
    assert_eq!(selected["repairs"], 0, "{selected}");
    let partial = Cut::read(&voters)?;
    assert_ne!(partial.config(), baseline.config());
    assert_eq!(partial.receipt(&small), baseline.receipt(&small));
    assert_eq!(partial.receipt(&file), baseline.receipt(&file));
    assert_eq!(partial.action(&action_key), baseline.action(&action_key));
    read(&mut client(b.clone()), None, &file).await;

    // No candidate can receive the late put or retire its obligation until the
    // exact debt observation below. The two original serving routers stay up.
    gate.close().await;
    let runtime = relay.0.take().unwrap();
    tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(2))).await?;
    stop(candidate).await?;
    write(&mut client(a.clone()), &late).await;
    let degraded = report(&config, ports, "rebuilding", 2, 3)?;
    assert_eq!(degraded["repairs"], 1, "{degraded}");
    assert_eq!(revision(&degraded, "revision"), selection);
    assert_eq!(revision(&degraded, "worker_revision"), claim);
    let late_cut = Cut::read(&voters)?;
    assert_eq!(late_cut.config(), partial.config());
    assert!(late_cut.publication_revision(&late) > partial.revision);
    read(&mut client(b.clone()), None, &late).await;

    // An exact takeover claim has no authority to use the retired disk. Keep
    // the debt pending while that wrong identity really answers on the port.
    let stale = root.start(owner(&root, &retired_dir, ports[0], true), START)?;
    let stale_channel = connect(stale.ready.address).await;
    owner_pin(stale_channel.clone(), Some(&original_pin)).await;
    let rejection = refused_without_change(
        &mut recover(
            &config,
            &spool_recovery,
            2,
            ports[0],
            new_pin.to_str()?,
            &claim.to_string(),
        ),
        &voters,
        &late_cut,
    )?;
    assert!(
        rejection.contains(&format!("large recovery owner {}:", ports[0])),
        "{rejection}"
    );
    status(
        &mut client(stale_channel),
        Some(&original_pin),
        &late,
        false,
    )
    .await;
    stop(stale).await?;

    let candidate = root.start(owner(&root, &candidate_dir, ports[0], true), START)?;
    owner_pin(connect(candidate.ready.address).await, Some(&new_pin)).await;
    let wrong_claim = (claim + 1).to_string();
    let refusal = process::output(
        &mut recover(
            &config,
            &spool_recovery,
            2,
            ports[0],
            new_pin.to_str()?,
            &wrong_claim,
        ),
        START,
        CAPTURE,
    )?;
    assert_eq!(refusal.status.code(), Some(1), "{refusal:?}");
    assert!(refusal.stdout.is_empty(), "{refusal:?}");
    assert!(
        String::from_utf8_lossy(&refusal.stderr).contains("worker claim differs"),
        "{refusal:?}"
    );
    let still_selected = report(&config, ports, "rebuilding", 2, 3)?;
    assert_eq!(revision(&still_selected, "revision"), selection);
    assert_eq!(revision(&still_selected, "worker_revision"), claim);
    let through_rebuild = run(
        &mut recover(
            &config,
            &spool_recovery,
            2,
            ports[0],
            new_pin.to_str()?,
            &claim.to_string(),
        ),
        Duration::from_secs(65),
    )?;
    assert_eq!(
        String::from_utf8(through_rebuild)?,
        format!(
            "state=active generation=2 covered=3 scanned=3 verified=3 logical_bytes={}\n",
            small.size + file.size + late.size
        ),
    );

    let drain = Instant::now() + Duration::from_secs(35);
    let active = loop {
        let active = report(&config, ports, "active", 2, 3)?;
        match active["repairs"].as_u64() {
            Some(0) => break active,
            Some(1) if Instant::now() < drain => sleep(Duration::from_millis(200)).await,
            _ => panic!("repair did not converge: {active}"),
        }
    };
    assert!(revision(&active, "revision") > selection);
    for (owner, pin) in [
        (&candidate, &new_pin),
        (&survivor_a, &pin_a),
        (&survivor_b, &pin_b),
    ] {
        let channel = connect(owner.ready.address).await;
        owner_pin(channel.clone(), Some(pin)).await;
        let mut direct = client(channel);
        for blob in [&small, &file, &late] {
            read(&mut direct, Some(pin), blob).await;
        }
    }
    checks::hit(b.clone(), &key, &action).await;
    let complete = Cut::read(&voters)?;
    assert_ne!(complete.config(), partial.config());
    assert_eq!(complete.receipt(&small), baseline.receipt(&small));
    assert_eq!(complete.receipt(&file), baseline.receipt(&file));
    assert_eq!(complete.action(&action_key), baseline.action(&action_key));
    assert_eq!(complete.receipt(&late), late_cut.receipt(&late));

    drop(b);
    let second_port = second.ready.address.port();
    stop(second).await?;
    stop(candidate).await?;
    let retired = root.start(owner(&root, &retired_dir, ports[0], true), START)?;
    let old = connect(retired.ready.address).await;
    owner_pin(old.clone(), Some(&original_pin)).await;
    read(&mut client(old.clone()), Some(&original_pin), &file).await;
    status(&mut client(old), Some(&original_pin), &late, false).await;
    // Even after completion the previous slot pin cannot become a candidate.
    refused_without_change(
        service("quorum-replace")
            .arg(&config)
            .args([
                "2",
                &ports[0].to_string(),
                new_pin.to_str()?,
                original_pin.to_str()?,
            ])
            .env("FORGE_CLUSTER_SPOOL_DIR", &spool_recovery),
        &voters,
        &complete,
    )?;
    let rejection = refused_start(&root, router(&config, &spool_b, second_port));
    assert!(rejection.contains("large catalog owner"), "{rejection}");
    assert_eq!(
        Cut::read(&voters)?,
        complete,
        "stale owner startup changed catalog state"
    );
    stop(retired).await?;

    let candidate = root.start(owner(&root, &candidate_dir, ports[0], true), START)?;
    let direct = connect(candidate.ready.address).await;
    owner_pin(direct.clone(), Some(&new_pin)).await;
    for blob in [&small, &file, &late] {
        read(&mut client(direct.clone()), Some(&new_pin), blob).await;
    }
    let cold = root.start(router(&config, &spool_b, second_port), START)?;
    let c = connect(cold.ready.address).await;
    for blob in [&small, &file, &late] {
        read(&mut client(c.clone()), None, blob).await;
    }
    checks::hit(c.clone(), &key, &action).await;
    assert_eq!(report(&config, ports, "active", 2, 3)?, active);
    assert_eq!(Cut::read(&voters)?, complete);
    assert_eq!(fs::read(&config)?, bootstrap);

    drop((a, c, direct));
    stop(cold).await?;
    stop(first).await?;
    for service in [candidate, survivor_a, survivor_b] {
        stop(service).await?;
    }
    voters.stop().await;
    Ok(())
}
