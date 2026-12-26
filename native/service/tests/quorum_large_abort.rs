//! Real Linux voter drill for a failed large append, explicit abort and retry.
//! Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute binaries.
//! Use a disposable O_TMPFILE-capable TMPDIR with at least 768 MiB free.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_large/checks.rs"]
mod checks;
#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[path = "quorum_large_growth/support.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code)]
#[path = "live_growth/gate.rs"]
mod gate;
#[path = "quorum_large_abort/ledger.rs"]
mod ledger;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod oracle;
#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[allow(dead_code)]
mod support;
#[path = "quorum_large_loss/voters.rs"]
mod voters;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use fixture::{
    CAPTURE, MAX_CONFIG, Pin, Result, START, append, bootstrap, enroll, owner_command, record_pin,
    router, service, stop, triple,
};
use ledger::Cut;
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use std::{
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::{Command, Output},
    sync::Arc,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;

const MAX_FILE: usize = 128 << 20;
const RPC: Duration = Duration::from_secs(35);
const GROWTH: Duration = Duration::from_secs(65);

fn owner(root: &TestRoot, name: &str) -> Service {
    let dir = root.store(name).unwrap();
    let mut command = owner_command(root, &dir, 0, false);
    command
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "8192");
    root.start(command, START).expect("start fresh large owner")
}

fn owners(root: &TestRoot, label: &str) -> [Service; 3] {
    std::array::from_fn(|index| owner(root, &format!("{label}-{index}")))
}

async fn roster(owners: &[Service; 3], seen: &mut Vec<Pin>) -> Vec<Pin> {
    let mut pins = Vec::with_capacity(3);
    for owner in owners {
        let channel = connect(owner.ready.address).await;
        let pin = record_pin(channel.clone(), seen).await;
        checks::owner_inventory(channel, &pin, None).await;
        pins.push(pin);
    }
    pins
}

fn run(command: &mut Command, budget: Duration) -> Result<Vec<u8>> {
    let output = process::output(command, budget, CAPTURE)?;
    assert!(output.status.success(), "{command:?}: {output:?}");
    Ok(output.stdout)
}

fn refusal(output: Output) -> String {
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.is_empty() && !stderr.contains("usage:"), "{stderr}");
    stderr
}

fn observation(config: &Path, generation: i64, groups: &[[u16; 3]]) -> Result<Value> {
    let report: Value = serde_json::from_slice(&run(service("quorum-status").arg(config), START)?)?;
    assert_eq!(report["generation"], generation, "{report}");
    assert_eq!(report["groups"], json!(groups), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["repairs"], 0, "{report}");
    assert_eq!(report["objects"], 2, "{report}");
    assert_eq!(report["actions"], 0, "{report}");
    assert!(report["revision"].as_i64().is_some_and(|n| n > 0));
    Ok(report)
}

fn copying(report: &Value, destination: [u16; 3], aborts: u64) -> i64 {
    assert_eq!(report["state"], "copying", "{report}");
    assert_eq!(report["destination"], json!(destination), "{report}");
    assert_eq!(report["weight"], 1, "{report}");
    assert_eq!(report["aborts"], aborts, "{report}");
    report["revision"].as_i64().unwrap()
}

fn active(report: &Value, aborts: u64) -> i64 {
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["aborts"], aborts, "{report}");
    assert_eq!(report["destination"], Value::Null, "{report}");
    assert_eq!(report["worker_revision"], Value::Null, "{report}");
    report["revision"].as_i64().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three trusted local voters and 768 MiB disposable Linux scratch"]
async fn failed_large_append_aborts_exact_claim_and_retries_on_fresh_pins() -> Result<()> {
    timeout(Duration::from_secs(170), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = Arc::new(TestRoot::new()?);
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let source = owners(&root, "source");
    let source_ports = source.each_ref().map(|owner| owner.ready.address.port());
    let mut seen = Vec::with_capacity(9);
    roster(&source, &mut seen).await;

    let config = root.path().join("quorum.conf");
    let original_bootstrap = enroll(&config, &voters, source_ports)?;
    let spool_a = root.store("spool-a")?.canonicalize()?;
    let spool_b = root.store("spool-b")?.canonicalize()?;
    let scratch = root.store("copy-spool")?.canonicalize()?;
    let a = router(&root, &config, &spool_a, 0)?;
    let b = router(&root, &config, &spool_b, 0)?;
    let mut left = client(connect(a.ready.address).await);
    let mut right = client(connect(b.ready.address).await);

    let file = Blob::new(75, (16 << 20) + 37);
    let retained = Blob::new(1, 97);
    let placement = oracle::Placement::initial(1)?.append(1)?;
    assert_eq!(
        (placement.route(&file.key), placement.route(&retained.key)),
        (1, 0)
    );
    write(&mut left, &file).await;
    write(&mut right, &retained).await;
    read(&mut right, None, &file).await;
    let initial = active(&observation(&config, 1, &[source_ports])?, 0);
    let seed = Cut::read(&voters)?;
    seed.seed(&original_bootstrap, initial, &[&file, &retained])?;

    let abandoned = owners(&root, "abandoned");
    let pins = roster(&abandoned, &mut seen).await;
    let [partial, mut failed, untouched] = abandoned;
    // Gate the second target. Reaching it requires the first exact copy
    // and its post-write verification to have completed.
    let gate = gate::Gate::start(failed.ready.address).await;
    let attempted = [
        partial.ready.address.port(),
        gate.port,
        untouched.ready.address.port(),
    ];
    let (arrived, release) = gate.arm();
    let mut command = append("quorum-grow", &config, "1", attempted);
    command.env("FORGE_CLUSTER_SPOOL_DIR", &scratch);
    let keep_root = Arc::clone(&root);
    let mut growing = tokio::task::spawn_blocking(move || {
        let _keep_root = keep_root;
        process::output(&mut command, GROWTH, CAPTURE)
    });
    tokio::select! {
        result = &mut growing => panic!("growth exited before the second target upload: {result:?}"),
        event = timeout(Duration::from_secs(35), arrived) => {
            assert_eq!(event.expect("copy dispatch deadline").expect("target write gate"), gate::WriteKind::Stream);
        }
    }
    timeout(
        Duration::from_millis(1500),
        read(&mut right, None, &retained),
    )
    .await
    .expect("routed read while the second destination write is held");
    let crashed = tokio::task::spawn_blocking(move || failed.crash(Duration::from_secs(2)));
    assert_eq!(crashed.await??.status.signal(), Some(9));
    release
        .send(())
        .expect("copy must still be waiting for the failed destination");
    refusal(growing.await??);

    let pending = observation(&config, 1, &[source_ports])?;
    let pending_revision = copying(&pending, attempted, 0);
    let claim = pending["worker_revision"]
        .as_i64()
        .expect("failed worker claim remains recorded");
    assert!(initial < pending_revision && pending_revision < claim);
    let failed_cut = Cut::read(&voters)?;
    failed_cut.configuration(initial, pending_revision, 2);
    failed_cut.worker(&original_bootstrap, pending_revision, 0, claim, 1)?;
    failed_cut.unchanged_data(&seed);
    let channel = connect(partial.ready.address).await;
    owner_pin(channel.clone(), Some(&pins[0])).await;
    checks::owner_inventory(channel.clone(), &pins[0], Some(&file)).await;
    read(&mut client(channel), Some(&pins[0]), &file).await;
    let channel = connect(untouched.ready.address).await;
    checks::owner_inventory(channel, &pins[2], None).await;
    status(&mut left, None, &file, true).await;
    read(&mut left, None, &file).await;
    read(&mut right, None, &retained).await;
    assert_eq!(Cut::read(&voters)?, failed_cut);

    // Keep the failed endpoint absent while fencing the exact attempt.
    let mut abort = append("quorum-abort", &config, "1", attempted);
    abort.arg(pending_revision.to_string());
    let output = String::from_utf8(run(&mut abort, START)?)?;
    let aborted_revision = active(&observation(&config, 1, &[source_ports])?, 1);
    assert!(aborted_revision > claim);
    assert_eq!(
        output.trim_end(),
        format!("state=active generation=1 revision={aborted_revision} aborted={pending_revision}")
    );
    let aborted = Cut::read(&voters)?;
    aborted.configuration(initial, aborted_revision, 3);
    aborted.same_worker(&failed_cut);
    aborted.unchanged_data(&seed);
    read(&mut right, None, &file).await;
    read(&mut left, None, &retained).await;
    stop(partial).await?;
    stop(untouched).await?;

    let retry = owners(&root, "retry");
    let retry_pins = roster(&retry, &mut seen).await;
    let retry_ports = retry.each_ref().map(|owner| owner.ready.address.port());
    run(
        &mut append("quorum-prepare", &config, "1", retry_ports),
        START,
    )?;
    let retry_pending = observation(&config, 1, &[source_ports])?;
    let retry_revision = copying(&retry_pending, retry_ports, 1);
    assert!(retry_revision > aborted_revision);
    assert_eq!(retry_pending["worker_revision"], Value::Null);
    let before_stale = Cut::read(&voters)?;
    before_stale.configuration(initial, retry_revision, 4);
    before_stale.unchanged_data(&seed);
    let error = refusal(process::output(
        append("quorum-abort", &config, "1", retry_ports).arg(pending_revision.to_string()),
        START,
        CAPTURE,
    )?);
    assert!(
        error.contains("abort does not match the prepared placement revision"),
        "{error}"
    );
    assert_eq!(Cut::read(&voters)?, before_stale);

    let output = String::from_utf8(run(
        append("quorum-grow", &config, "1", retry_ports).env("FORGE_CLUSTER_SPOOL_DIR", &scratch),
        GROWTH,
    )?)?;
    assert_eq!(
        output.trim_end(),
        format!(
            "state=active generation=2 covered=2 scanned=2 moving=1 logical_bytes={}",
            file.size
        )
    );
    let final_revision = active(&observation(&config, 2, &[source_ports, retry_ports])?, 1);
    let final_cut = Cut::read(&voters)?;
    let final_claim = final_cut.last_claim();
    assert!(retry_revision < final_claim && final_claim < final_revision);
    final_cut.configuration(initial, final_revision, 5);
    final_cut.worker(&original_bootstrap, retry_revision, claim, final_claim, 2)?;
    final_cut.unchanged_data(&seed);
    assert_eq!(bootstrap(&config)?, original_bootstrap);
    read(&mut left, None, &retained).await;
    for owner in source {
        stop(owner).await?;
    }
    // Original owners are now all down. Both long-lived connections must
    // serve the moving bytes using the newly committed triple.
    for routed in [&mut left, &mut right] {
        read(routed, None, &file).await;
    }
    for (owner, pin) in retry.iter().zip(&retry_pins) {
        let channel = connect(owner.ready.address).await;
        owner_pin(channel.clone(), Some(pin)).await;
        checks::owner_inventory(channel.clone(), pin, Some(&file)).await;
        read(&mut client(channel), Some(pin), &file).await;
    }
    assert_eq!(Cut::read(&voters)?, final_cut);

    drop((left, right));
    stop(a).await?;
    stop(b).await?;
    for owner in retry {
        stop(owner).await?;
    }
    voters.stop().await;
    for dir in [spool_a, spool_b, scratch] {
        assert!(dir.read_dir()?.next().is_none());
    }
    Ok(())
}
