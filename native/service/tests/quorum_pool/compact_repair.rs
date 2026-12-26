//! Compare ordinary large ticket repair with and without compact owner proof.
//! ByteStream counters are sampled after foreground reads and before the
//! verification audit. Direct readback independently checks every payload.
use super::super::{
    CALL, CAPTURE, Result, SIZE, SPOOL, START, TestRoot, fs, process, service, timeout, triple,
};
use super::{format, protocol, voters};
use crate::support::Service;
use cut::Cut;
use protocol::{Blob, client, connect, owner_pin, read, status, write};
use serde_json::{Value, json};
use std::{
    io::ErrorKind,
    os::unix::process::ExitStatusExt as _,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::sleep,
};
use voters::Voters;

#[path = "../quorum_large_loss/cut.rs"]
#[allow(dead_code)]
mod cut;

#[path = "compact_pool.rs"]
mod compact_pool;

const LOST: usize = 2;
const PROBE: &str = "FORGE_LOCAL_VERIFY";
const COMPACT: &str = "FORGE_LARGE_REPAIR_VERIFY";

fn catalog(verb: &str, config: &Path) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2").arg(config);
    command
}

fn owner(root: &TestRoot, dir: &Path, port: u16, reopen: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "4096")
        .env("FORGE_INVENTORY_PORT", "0")
        .env(PROBE, "1");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn router(
    root: &TestRoot,
    config: &Path,
    spool: &Path,
    port: u16,
    compact: bool,
) -> Result<Service> {
    let mut command = catalog("quorum-router", config);
    command
        .arg(port.to_string())
        .env(SPOOL, spool)
        .env(PROBE, "1");
    if compact {
        command.env(COMPACT, "1");
    }
    Ok(root.start(command, START)?)
}

fn report(config: &Path, ports: [u16; 3], count: usize) -> Result<u64> {
    let output = process::output(&mut catalog("quorum-status", config), START, CAPTURE)?;
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["state"], "active", "{report}");
    assert_eq!(report["generation"], 1, "{report}");
    assert_eq!(report["acks"], 2, "{report}");
    assert_eq!(report["groups"], json!([ports]), "{report}");
    assert_eq!(report["objects"], count, "{report}");
    assert_eq!(report["actions"], 0, "{report}");
    Ok(report["repairs"].as_u64().expect("exact ticket count"))
}

async fn origin_reads(owners: &[Service; 3]) -> Result<[u64; 3]> {
    let mut counts = [0; 3];
    for (owner, count) in owners.iter().zip(&mut counts) {
        let address = owner.ready.inventory.expect("owner metrics listener");
        let text = timeout(CALL, async {
            let mut socket = TcpStream::connect(address).await?;
            socket
                .write_all(
                    format!(
                        "GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await?;
            let mut body = String::new();
            socket
                .take((32 << 10) + 1)
                .read_to_string(&mut body)
                .await?;
            Ok::<_, std::io::Error>(body)
        })
        .await??;
        assert!(text.len() <= 32 << 10 && text.starts_with("HTTP/1.1 200 "));
        let mut values = text.lines().filter_map(|line| {
            line.strip_prefix(r#"forge_cache_bytestream_reads_total{role="origin"} "#)
        });
        *count = values.next().expect("ByteStream origin count").parse()?;
        assert!(
            values.next().is_none(),
            "duplicate ByteStream origin counter"
        );
    }
    Ok(counts)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn shared_large_compact_ticket_repair_streams_only_the_source() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let capacity = rustix::fs::statvfs(root.path())?;
    assert!(capacity.f_bavail.saturating_mul(capacity.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("compact-owner-0")?,
        root.store("compact-owner-1")?,
        root.store("compact-owner-2")?,
    ];
    let mut owners = [
        owner(&root, &dirs[0], 0, false)?,
        owner(&root, &dirs[1], 0, false)?,
        owner(&root, &dirs[2], 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let pins = [
        owner_pin(connect(owners[0].ready.address).await, None).await,
        owner_pin(connect(owners[1].ready.address).await, None).await,
        owner_pin(connect(owners[2].ready.address).await, None).await,
    ];
    assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);

    let config = root.path().join("compact-repair.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let initial = Cut::read(&voters)?;
    initial.check(&[], None, &[], &bootstrap)?;
    let spool: PathBuf = root.store("compact-repair-spool")?.canonicalize()?;

    let blobs = [Blob::new(31, SIZE), Blob::new(32, SIZE)];
    let mut receipts = Vec::new();
    let mut repaired = initial;
    for (compact, blob) in [false, true].into_iter().zip(&blobs) {
        let mut serving = router(&root, &config, &spool, 0, false)?;
        let address = serving.ready.address;
        let lost_address = owners[LOST].ready.address;
        let exit = owners[LOST].crash(START)?;
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        assert_eq!(
            timeout(CALL, TcpStream::connect(lost_address))
                .await?
                .expect_err("stopped owner still accepts connections")
                .kind(),
            ErrorKind::ConnectionRefused
        );

        let mut routed = client(connect(address).await);
        write(&mut routed, blob).await;
        receipts.push(blob);
        let admitted = Cut::read(&voters)?;
        admitted.check(&receipts, Some(blob), &[], &bootstrap)?;
        assert_eq!(admitted.config(), repaired.config());
        for &earlier in &receipts[..receipts.len() - 1] {
            assert_eq!(admitted.receipt(earlier), repaired.receipt(earlier));
        }
        assert_eq!(report(&config, ports, receipts.len())?, 1);
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
        assert_eq!(Cut::read(&voters)?, admitted);
        drop(routed);

        // Fence all dispatch from the absent-owner router. The rejoined
        // owner and the counters are then observed before any repair starts.
        assert!(serving.terminate(START)?.status.success());
        owners[LOST] = owner(&root, &dirs[LOST], ports[LOST], true)?;
        assert_eq!(owners[LOST].ready.address, lost_address);
        let rejoined = connect(lost_address).await;
        owner_pin(rejoined.clone(), Some(&pins[LOST])).await;
        status(&mut client(rejoined), Some(&pins[LOST]), blob, false).await;
        assert_eq!(Cut::read(&voters)?, admitted);
        let before = origin_reads(&owners).await?;

        serving = router(&root, &config, &spool, address.port(), compact)?;
        assert_eq!(serving.ready.address, address);
        let convergence = timeout(Duration::from_secs(45), async {
            loop {
                match report(&config, ports, receipts.len())? {
                    0 => return Ok::<_, Box<dyn std::error::Error>>(()),
                    1 => sleep(Duration::from_millis(200)).await,
                    count => panic!("unexpected ticket count during repair: {count}"),
                }
            }
        });
        // A connected, empty returning owner legitimately reports NotFound
        // to QueryWriteStatus until the copy commits. Keep foreground calls
        // outside the counter window and require complete status at zero debt.
        convergence.await.expect("large repair did not converge")?;
        let after = origin_reads(&owners).await?;
        // A fresh worker starts at owner 0, a healthy source. The control
        // streams from both survivors, checks absence at the returned owner
        // and verifies its uploaded copy. Compact repair streams only that
        // source. The origin counter also includes a ByteStream miss.
        let reads = std::array::from_fn::<_, 3, _>(|slot| after[slot] - before[slot]);
        assert_eq!(reads, if compact { [1, 0, 0] } else { [1, 1, 2] });

        let mut routed = client(connect(address).await);
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
        repaired = Cut::read(&voters)?;
        repaired.check(&receipts, None, &[], &bootstrap)?;
        assert_eq!(repaired.config(), admitted.config());
        for &item in &receipts {
            assert_eq!(repaired.receipt(item), admitted.receipt(item));
        }
        for (owner, pin) in owners.iter().zip(&pins) {
            read(
                &mut client(connect(owner.ready.address).await),
                Some(pin),
                blob,
            )
            .await;
        }
        assert!(serving.terminate(START)?.status.success());
        assert!(
            spool.read_dir()?.next().is_none(),
            "named repair scratch remains"
        );
    }

    let mut cold = router(&root, &config, &spool, 0, true)?;
    let mut routed = client(connect(cold.ready.address).await);
    for blob in &blobs {
        read(&mut routed, None, blob).await;
    }
    assert_eq!(report(&config, ports, blobs.len())?, 0);
    assert_eq!(Cut::read(&voters)?, repaired);
    assert_eq!(fs::read(config)?, bootstrap);
    assert!(cold.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
