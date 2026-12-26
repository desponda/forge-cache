//! Real-voter regression for owner loss after sealed large replay has begun.
//! Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute binaries.
//! Run the ignored test on disposable Linux scratch with O_TMPFILE and >=1 GiB free.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "quorum_large_loss/cut.rs"]
mod cut;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code, unsafe_code)] // Reuse the existing subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "quorum_large_replay/protocol.rs"]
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
use rustix::process::Signal;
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
use tonic::Code;
use voters::Voters;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(15);
const CAPTURE: usize = 16 << 10;
const MAX_CONFIG: usize = 4096;
const REPAIR: Duration = Duration::from_secs(45);
const SIZE: usize = (16 << 20) + 37;
const STAGING_LIMIT: usize = 8 << 20;
const LOST: usize = 2;
const _: () = assert!(STAGING_LIMIT < SIZE);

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
    let output = process::output(cmd, START, CAPTURE)?;
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{cmd:?}: {output:?}"
    );
    Ok(output.stdout)
}

fn owner_profile(cmd: &mut Command, strict: bool) {
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        );
}

fn owner(root: &TestRoot, dir: &Path, port: u16, strict: bool) -> Result<Service> {
    let mut cmd = root.owner(dir, port);
    owner_profile(&mut cmd, strict);
    Ok(root.start(cmd, START)?)
}

fn faulted_owner(root: &TestRoot, dir: &Path) -> Result<Service> {
    // As in large_router_interruption, calibrate the shell block unit
    // against the byte count in procfs. Only this disposable child has
    // the soft limit. Staging crosses it before the index can be updated.
    let mut cmd = Command::new("/bin/sh");
    cmd.env_clear()
        .args([
            "-ec",
            r#"
            ulimit -S -c 0
            ulimit -S -f 2
            while read -r first second third soft rest; do
                if [ "$first $second $third" = "Max file size" ]; then
                    ulimit -S -f "$((2 * $1 / soft))"
                    trap - XFSZ
                    exec "$2" "$3" 0 </dev/null
                fi
            done </proc/self/limits
            exit 1
        "#,
            "quorum-large-replay-fault",
        ])
        .arg(STAGING_LIMIT.to_string())
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir);
    owner_profile(&mut cmd, false);
    Ok(root.start(cmd, START)?)
}

fn router(root: &TestRoot, config: &Path, spool: &Path, port: u16) -> Result<Service> {
    let mut cmd = command("quorum-router");
    cmd.arg(config)
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    // Default sequential replay commits the first two owners before dispatch
    // reaches the last slot. An observed XFSZ there cannot predate replay.
    Ok(root.start(cmd, START)?)
}

fn stop(mut service: Service) -> Result<()> {
    let exit = service.terminate(START)?;
    assert!(exit.status.success(), "{exit:?}");
    Ok(())
}

fn repairs(config: &Path, ports: [u16; 3], expected_objects: u64) -> Result<u64> {
    let report: Value = serde_json::from_slice(&run(command("quorum-status").arg(config))?)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["objects"], expected_objects, "{report}");
    assert_eq!(report["actions"], 0, "{report}");
    Ok(report["repairs"].as_u64().expect("integer repair count"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires real local voters, three large owners and at least 1 GiB of disposable scratch"]
async fn owner_exit_during_sealed_replay_requires_receipt_or_exact_retry() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 1 << 30);
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("owner-0")?,
        root.store("owner-1")?,
        root.store("owner-2")?,
    ];
    let first = owner(&root, &dirs[0], 0, false)?;
    let second = owner(&root, &dirs[1], 0, false)?;
    let mut faulted = faulted_owner(&root, &dirs[LOST])?;
    let addresses = [
        first.ready.address,
        second.ready.address,
        faulted.ready.address,
    ];
    let ports = addresses.map(|addr| addr.port());
    let mut pins = Vec::with_capacity(3);
    let blob = Blob::new(29, SIZE);
    for addr in addresses {
        let channel = connect(addr).await;
        let pin = owner_pin(channel.clone(), None).await;
        assert!(!pins.contains(&pin));
        status(&mut client(channel), Some(&pin), &blob, false).await;
        pins.push(pin);
    }

    let config = root.path().join("large.conf");
    assert!(
        run(command("quorum-init-large")
            .arg(&config)
            .arg(voters.ports())
            .arg(triple(ports)))?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let initial = Cut::read(&voters)?;
    initial.check(&[], None, &[], &bootstrap)?;

    let spool_a = root.store("spool-a")?.canonicalize()?;
    let spool_b = root.store("spool-b")?.canonicalize()?;
    let a = router(&root, &config, &spool_a, 0)?;
    let a_addr = a.ready.address;
    let result = protocol::interrupted_write(&mut client(connect(a_addr).await), &blob).await;
    // Read the linearizable ledger immediately after the client's outcome,
    // before status probes, restart, repair or a second upload can affect it.
    let interrupted = Cut::read(&voters)?;
    let exit = faulted.wait(START)?;
    assert_eq!(
        exit.status.signal(),
        Some(Signal::XFSZ.as_raw()),
        "{exit:?}"
    );
    drop(faulted);
    assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, ports[LOST])).is_ok());
    assert_eq!(fs::metadata(dirs[LOST].join("payload.v1.seg"))?.len(), 0);

    let published = interrupted != initial;
    match &result {
        Ok(committed) => {
            assert_eq!(*committed, SIZE as i64);
            assert!(
                published,
                "acknowledgement escaped without a catalog receipt"
            );
        }
        Err(error) => assert!(
            matches!(
                error.code(),
                Code::Unavailable | Code::DeadlineExceeded | Code::Aborted
            ),
            "unexpected interrupted write outcome: {error:?}"
        ),
    }
    if published {
        interrupted.check(&[&blob], Some(&blob), &[], &bootstrap)?;
        assert!(interrupted.publication_revision(&blob) > initial.revision);
    } else {
        interrupted.check(&[], None, &[], &bootstrap)?;
    }
    // Even on refusal, two exact physical copies exist. They cannot stand
    // in for the catalog receipt. These reads go to the pinned owners.
    for i in 0..LOST {
        let mut direct = client(connect(addresses[i]).await);
        status(&mut direct, Some(&pins[i]), &blob, true).await;
        read(&mut direct, Some(&pins[i]), &blob).await;
    }

    stop(a)?;
    let a = router(&root, &config, &spool_a, a_addr.port())?;
    assert_eq!(a.ready.address, a_addr);
    let mut routed = client(connect(a_addr).await);
    status(&mut routed, None, &blob, published).await;
    if published {
        read(&mut routed, None, &blob).await;
    }
    assert_eq!(Cut::read(&voters)?, interrupted);
    drop(routed);
    // Keep repair offline long enough to prove the original pin reopens
    // with the interrupted blob absent. Then start two new router processes.
    stop(a)?;
    let restored = owner(&root, &dirs[LOST], ports[LOST], true)?;
    assert_eq!(restored.ready.address, addresses[LOST]);
    let rejoined = connect(restored.ready.address).await;
    owner_pin(rejoined.clone(), Some(&pins[LOST])).await;
    status(&mut client(rejoined), Some(&pins[LOST]), &blob, false).await;

    let a = router(&root, &config, &spool_a, a_addr.port())?;
    let b = router(&root, &config, &spool_b, 0)?;
    assert_ne!(a.ready.address, b.ready.address);
    let mut other = client(connect(b.ready.address).await);
    if !published {
        status(&mut other, None, &blob, false).await;
        write(&mut other, &blob).await;
    }

    let deadline = Instant::now() + REPAIR;
    loop {
        match repairs(&config, ports, 1)? {
            0 => break,
            1 if published => {}
            n => panic!("unexpected repair count {n}"),
        }
        assert!(
            Instant::now() < deadline,
            "outstanding debt failed to converge"
        );
        sleep(Duration::from_millis(200)).await;
    }
    let final_cut = Cut::read(&voters)?;
    final_cut.check(&[&blob], None, &[], &bootstrap)?;
    if published {
        assert_eq!(final_cut.receipt(&blob), interrupted.receipt(&blob));
    }
    for i in 0..addresses.len() {
        let mut direct = client(connect(addresses[i]).await);
        status(&mut direct, Some(&pins[i]), &blob, true).await;
        read(&mut direct, Some(&pins[i]), &blob).await;
    }
    let mut routed = client(connect(a.ready.address).await);
    for client in [&mut routed, &mut other] {
        status(client, None, &blob, true).await;
        read(client, None, &blob).await;
    }
    assert_eq!(Cut::read(&voters)?, final_cut);
    assert_eq!(fs::read(&config)?, bootstrap);

    drop((routed, other));
    for service in [a, b, first, second, restored] {
        stop(service)?;
    }
    for spool in [spool_a, spool_b] {
        assert!(fs::read_dir(spool)?.next().is_none());
    }
    voters.stop().await;
    println!(
        "{}",
        json!({
            "schema": "forge-quorum-large-replay-v1",
            "bytes": SIZE,
            "staging_file_limit": STAGING_LIMIT,
            "first_rpc": result.err().map_or_else(|| "Ok".into(), |err| format!("{:?}", err.code())),
            "receipt_at_first_reply": published,
            "second_router_replayed": !published,
            "final_receipt_revision": final_cut.publication_revision(&blob),
            "verified_pinned_copies": 3,
            "outstanding_repairs": 0,
        })
    );
    Ok(())
}
