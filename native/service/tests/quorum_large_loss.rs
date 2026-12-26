//! Real-voter two-ack large CAS, dual-loss refusal, and ActionCache recovery.
//! Set FORGE_TEST_QUORUM_LARGE_LOSS=1 and trusted absolute FORGE_TEST_ETCD
//! and FORGE_TEST_ETCDCTL paths. Use disposable Linux scratch with >= 1 GiB free.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[path = "quorum_large_loss/cut.rs"]
mod cut;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)] // Reuse the existing subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[path = "quorum_large_loss/silent_owner.rs"]
mod silent_owner;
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
use forge_service::store::Store;
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use std::{
    fs,
    net::{Ipv4Addr, TcpListener},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{Instant, sleep, timeout};
use tonic::{Code, Request, Status, transport::Channel};
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;
use wire::build::bazel::remote::execution::v2::action_cache_client::ActionCacheClient;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const MAX_CONFIG: usize = 4096;
const CAPTURE: usize = 16 << 10;
const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(25);
const TRIAL: Duration = Duration::from_secs(180);
const REPAIR: Duration = Duration::from_secs(45);
const SIZE: usize = (16 << 20) + 37;
const BYTES: u64 = 80 << 20;
const OBJECTS: u64 = 32;
const PARTS: u64 = 8192;
const LOST: usize = 2;

fn triple(ports: [u16; 3]) -> String {
    ports.map(|port| port.to_string()).join(",")
}

fn command(verb: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    cmd.env_clear()
        .arg(verb)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2");
    cmd
}

fn run(cmd: &mut Command) -> Result<Vec<u8>> {
    let result = process::output(cmd, START, CAPTURE)?;
    assert!(
        result.status.success() && result.stderr.is_empty(),
        "{cmd:?}: {result:?}"
    );
    Ok(result.stdout)
}

fn owner(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Result<Service> {
    let mut cmd = root.owner(dir, port);
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", BYTES.to_string())
        .env("FORGE_MAX_OBJECTS", OBJECTS.to_string())
        .env("FORGE_MAX_PARTS", PARTS.to_string());
    if strict {
        cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(cmd, START)?)
}

fn router(root: &TestRoot, config: &Path, spool: &Path, port: u16) -> Result<Service> {
    let mut cmd = command("quorum-router");
    cmd.arg(config)
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    Ok(root.start(cmd, START)?)
}

fn stop(mut service: Service) -> Result<()> {
    let result = service.terminate(START)?;
    assert!(result.status.success(), "{result:?}");
    Ok(())
}

fn crash(mut service: Service) -> Result<()> {
    let result = service.crash(START)?;
    assert_eq!(result.status.signal(), Some(9), "{result:?}");
    Ok(())
}

fn report(config: &Path, ports: [u16; 3], objects: usize, actions: usize) -> Result<Value> {
    let report: Value = serde_json::from_slice(&run(command("quorum-status").arg(config))?)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], objects, "{report}");
    assert_eq!(report["actions"], actions, "{report}");
    assert!(report["destination"].is_null(), "{report}");
    Ok(report)
}

fn digest(blob: &Blob) -> api::Digest {
    api::Digest {
        hash: format::hex(blob.key),
        size_bytes: blob.size as i64,
    }
}

fn action(blob: &Blob) -> api::ActionResult {
    api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(digest(blob)),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn lookup(channel: &Channel, key: &Blob) -> std::result::Result<api::ActionResult, Status> {
    ActionCacheClient::new(channel.clone())
        .get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(digest(key)),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .map(tonic::Response::into_inner)
}

async fn publish(
    channel: &Channel,
    key: &Blob,
    result: &api::ActionResult,
) -> std::result::Result<api::ActionResult, Status> {
    ActionCacheClient::new(channel.clone())
        .update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(digest(key)),
            action_result: Some(result.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await
        .map(tonic::Response::into_inner)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three local voters, three dedicated owners and FORGE_TEST_QUORUM_LARGE_LOSS=1"]
async fn large_receipt_survives_router_restart_and_repairs_original_owner() -> Result<()> {
    assert!(matches!(
        std::env::var("FORGE_TEST_QUORUM_LARGE_LOSS").as_deref(),
        Ok("1")
    ));
    timeout(TRIAL, exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("owner-0")?,
        root.store("owner-1")?,
        root.store("owner-2")?,
    ];
    let mut owners: [Option<Service>; 3] =
        std::array::from_fn(|i| Some(owner(&root, &dirs[i], 0, false).expect("start large owner")));
    let ports = std::array::from_fn(|i| {
        owners[i]
            .as_ref()
            .expect("owner is present")
            .ready
            .address
            .port()
    });
    let mut pins = Vec::new();
    for service in owners.iter().flatten() {
        let pin = owner_pin(connect(service.ready.address).await, None).await;
        assert!(!pins.contains(&pin), "duplicate owner identity");
        pins.push(pin);
    }

    let config = root.path().join("quorum.conf");
    assert!(!config.exists());
    assert!(
        run(command("quorum-init-large")
            .arg(&config)
            .arg(voters.ports())
            .arg(triple(ports)))?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let empty = Cut::read(&voters)?;
    empty.check(&[], None, &[], &bootstrap)?;
    assert_eq!(report(&config, ports, 0, 0)?["repairs"], 0);

    let spool_a = root.store("spool-a")?.canonicalize()?;
    let spool_b = root.store("spool-b")?.canonicalize()?;
    let first = router(&root, &config, &spool_a, 0)?;
    let a = connect(first.ready.address).await;
    let old = Blob::new(1, SIZE);
    let new = Blob::new(2, SIZE + 22);
    let old_key = Blob::new(3, 37);
    let new_key = Blob::new(4, 43);
    let old_result = action(&old);
    let new_result = action(&new);
    write(&mut client(a.clone()), &old).await;
    assert_eq!(publish(&a, &old_key, &old_result).await?, old_result);
    assert_eq!(lookup(&a, &old_key).await?, old_result);
    read(&mut client(a.clone()), None, &old).await;
    let healthy = Cut::read(&voters)?;
    healthy.check(&[&old], None, &[&old_key], &bootstrap)?;
    assert_eq!(healthy.config(), empty.config());

    // A single surviving copy cannot authorize a receipt or repair ticket.
    // The survivor may have accepted the bytes, so the same digest is retried
    // after one original owner reopens below.
    for index in [LOST, 1] {
        crash(
            owners[index]
                .take()
                .expect("owner available for dual outage"),
        )?;
    }
    let refused = protocol::write_result(&mut client(a.clone()), &new)
        .await
        .expect_err("one physical copy must not satisfy the two-ack policy");
    assert!(
        matches!(refused.code(), Code::Unavailable | Code::DeadlineExceeded),
        "dual owner omission was not refused: {refused:?}"
    );
    status(&mut client(a.clone()), None, &new, false).await;
    assert_eq!(
        Cut::read(&voters)?,
        healthy,
        "failed write changed the catalog"
    );
    assert_eq!(report(&config, ports, 1, 1)?["repairs"], 0);
    assert_eq!(
        lookup(&a, &new_key).await.unwrap_err().code(),
        Code::NotFound
    );

    // Restore one member with its original volume and pin. The second remains
    // offline so the following publication proves exactly-one omission.
    owners[1] = Some(owner(&root, &dirs[1], ports[1], true)?);
    owner_pin(
        connect(owners[1].as_ref().unwrap().ready.address).await,
        Some(&pins[1]),
    )
    .await;

    // A warm router already used the triple. B starts against the exact
    // existing bootstrap after the third owner is reaped. No RAM cache.
    assert!(owners[LOST].is_none(), "third owner remains stopped");
    assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, ports[LOST])).is_ok());
    {
        let stopped = Store::open_large(&dirs[LOST], BYTES, OBJECTS, PARTS, true)?;
        assert!(stopped.verify(old.key, old.size as u64)?);
        assert!(!stopped.verify(new.key, new.size as u64)?);
    }
    read(&mut client(a.clone()), None, &old).await;
    assert_eq!(lookup(&a, &old_key).await?, old_result);
    let second = router(&root, &config, &spool_b, 0)?;
    let port_b = second.ready.address.port();
    let b = connect(second.ready.address).await;
    read(&mut client(b.clone()), None, &old).await;
    assert_eq!(lookup(&b, &old_key).await?, old_result);
    status(&mut client(b.clone()), None, &new, false).await;
    write(&mut client(b.clone()), &new).await;
    let degraded = Cut::read(&voters)?;
    degraded.check(&[&old, &new], Some(&new), &[&old_key], &bootstrap)?;
    assert_eq!(degraded.config(), healthy.config());
    assert_eq!(degraded.receipt(&old), healthy.receipt(&old));
    assert!(degraded.publication_revision(&new) > healthy.revision);
    assert_eq!(report(&config, ports, 2, 1)?["repairs"], 1);

    read(&mut client(a.clone()), None, &new).await;
    status(&mut client(a.clone()), None, &new, true).await;
    for (i, survivor) in owners
        .iter()
        .enumerate()
        .filter_map(|(i, owner)| owner.as_ref().map(|owner| (i, owner)))
    {
        let mut direct = client(connect(survivor.ready.address).await);
        read(&mut direct, Some(&pins[i]), &new).await;
    }
    let refused = publish(&b, &new_key, &new_result)
        .await
        .expect_err("CAS acknowledgement cannot authorize action publication with one owner down");
    assert!(
        matches!(refused.code(), Code::Unavailable | Code::FailedPrecondition),
        "{refused:?}"
    );
    assert_eq!(
        lookup(&a, &new_key).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(Cut::read(&voters)?, degraded);

    // Crash and re-open B on its same socket and scratch directory while A
    // stays live and the absent owner's durable ticket cannot have retired.
    drop(b);
    crash(second)?;
    let second = router(&root, &config, &spool_b, port_b)?;
    let b = connect(second.ready.address).await;
    assert_eq!(Cut::read(&voters)?, degraded);
    assert_eq!(lookup(&b, &old_key).await?, old_result);
    assert_eq!(
        lookup(&b, &new_key).await.unwrap_err().code(),
        Code::NotFound
    );
    status(&mut client(b.clone()), None, &new, true).await;
    read(&mut client(b.clone()), None, &new).await;

    owners[LOST] = Some(owner(&root, &dirs[LOST], ports[LOST], true)?);
    let rejoined = connect(owners[LOST].as_ref().unwrap().ready.address).await;
    owner_pin(rejoined, Some(&pins[LOST])).await;
    let deadline = Instant::now() + REPAIR;
    loop {
        let report = report(&config, ports, 2, 1)?;
        match report["repairs"].as_u64() {
            Some(0) => break,
            Some(1) => {}
            _ => panic!("unexpected repair count: {report}"),
        }
        assert!(Instant::now() < deadline, "large repair failed to converge");
        sleep(Duration::from_millis(200)).await;
    }
    let repaired = Cut::read(&voters)?;
    repaired.check(&[&old, &new], None, &[&old_key], &bootstrap)?;
    assert_eq!(repaired.config(), healthy.config());
    assert_eq!(repaired.receipt(&new), degraded.receipt(&new));
    assert_eq!(repaired.action(&old_key), healthy.action(&old_key));

    for (i, service) in owners
        .iter()
        .enumerate()
        .filter_map(|(i, owner)| owner.as_ref().map(|owner| (i, owner)))
    {
        let mut direct = client(connect(service.ready.address).await);
        read(&mut direct, Some(&pins[i]), &old).await;
        read(&mut direct, Some(&pins[i]), &new).await;
    }
    assert_eq!(publish(&b, &new_key, &new_result).await?, new_result);
    assert_eq!(lookup(&a, &new_key).await?, new_result);
    assert_eq!(lookup(&b, &old_key).await?, old_result);
    let final_cut = Cut::read(&voters)?;
    final_cut.check(&[&old, &new], None, &[&old_key, &new_key], &bootstrap)?;
    assert_eq!(final_cut.config(), healthy.config());
    assert_eq!(final_cut.receipt(&new), degraded.receipt(&new));
    assert_eq!(fs::read(&config)?, bootstrap);

    println!(
        "{}",
        json!({
            "schema":"forge-quorum-large-loss-v1", "generation":1, "acks":2,
            "degraded_bytes":new.size, "receipt_revision":degraded.publication_revision(&new),
            "ticket_survived_router_restart":true, "repairs":0, "verified_pinned_copies":3,
            "refused_action_status":format!("{:?}", refused.code()),
        })
    );
    drop((a, b));
    stop(second)?;
    stop(first)?;
    for service in owners.into_iter().flatten() {
        stop(service)?;
    }
    voters.stop().await;
    Ok(())
}
