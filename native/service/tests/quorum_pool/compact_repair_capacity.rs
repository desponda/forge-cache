//! A live owner at its configured payload quota refuses compact repair.
//! No raw devices or filesystem exhaustion are needed.
use super::{
    CAPTURE, LOST, Result, START, TestRoot, catalog, crash, format, process, protocol, voters,
};
use crate::{support::Service, triple};
use cut::Cut;
use protocol::{Blob, client, connect, owner_pin, read, status, write, write_result};
use serde_json::{Value, json};
use std::{fs, net::SocketAddrV4, path::Path, process::Command, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::Code;
use voters::Voters;

#[path = "../quorum_large_loss/cut.rs"]
#[allow(dead_code)]
mod cut;

const FULL: usize = 1 << 20;
const ROOM: usize = 64 << 20;
const FAILURE: &[u8] = b"repair remains pending for group 0 (ResourceExhausted)";

fn owner(root: &TestRoot, dir: &Path, port: u16, limit: usize, reopen: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", limit.to_string())
        .env("FORGE_MAX_OBJECTS", "32")
        .env("FORGE_MAX_PARTS", "4096")
        .env("FORGE_LOCAL_VERIFY", "1");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn router(config: &Path, spool: &Path, port: u16, compact: bool) -> Command {
    let mut command = catalog("quorum-router", config);
    command
        .arg(port.to_string())
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_LOCAL_VERIFY", "1");
    if compact {
        command.env("FORGE_LARGE_REPAIR_VERIFY", "1");
    }
    command
}

fn query(verb: &str, config: &Path) -> Result<Value> {
    let output = process::output(&mut catalog(verb, config), START, CAPTURE)?;
    assert!(output.status.success(), "{verb}: {output:?}");
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn report(config: &Path, ports: [[u16; 3]; 2], objects: usize) -> Result<Value> {
    let report = query("quorum-status", config)?;
    assert_eq!(report["state"], "active");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 2);
    assert_eq!(report["groups"], json!(ports));
    assert_eq!(report["objects"], objects);
    assert_eq!(report["actions"], 0);
    Ok(report)
}

// Initial two-group placement uses the low bit of the little-endian bucket.
fn placed_blob(seed: u64, size: usize, group: u8) -> Blob {
    (seed..seed + 16)
        .map(|seed| Blob::new(seed, size))
        .find(|blob| blob.key[0] & 1 == group)
        .expect("bounded fixture seeds contain both placements")
}

async fn counts(address: SocketAddrV4) -> Result<[u64; 4]> {
    let text = timeout(Duration::from_secs(3), async {
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut text = String::new();
        socket
            .take((32 << 10) + 1)
            .read_to_string(&mut text)
            .await?;
        Ok::<_, std::io::Error>(text)
    })
    .await??;
    assert!(text.starts_with("HTTP/1.1 200 ") && text.len() <= 32 << 10);
    let read = |kind: &str, group: usize| -> Result<u64> {
        let label = format!("forge_mirror_repair_{kind}_total{{group=\"{group}\"}} ");
        let mut values = text.lines().filter_map(|line| line.strip_prefix(&label));
        let value = values
            .next()
            .unwrap_or_else(|| panic!("missing metric {label}"))
            .parse()?;
        assert!(values.next().is_none(), "duplicate metric {label}");
        Ok(value)
    };
    Ok([
        read("failures", 0)?,
        read("completions", 0)?,
        read("failures", 1)?,
        read("completions", 1)?,
    ])
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn compact_repair_retries_full_owner_without_blocking_another_group() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let mut dirs = Vec::new();
    let mut owners = Vec::new();
    let mut pins = Vec::new();
    for slot in 0..6 {
        let dir = root.store(&format!("quota-owner-{slot}"))?;
        let limit = if slot == LOST { FULL } else { ROOM };
        let service = owner(&root, &dir, 0, limit, false)?;
        let pin = owner_pin(connect(service.ready.address).await, None).await;
        assert!(!pins.contains(&pin), "duplicate owner identity");
        pins.push(pin);
        owners.push(service);
        dirs.push(dir);
    }
    let ports: [[u16; 3]; 2] =
        std::array::from_fn(|g| std::array::from_fn(|j| owners[g * 3 + j].ready.address.port()));
    let address = owners[LOST].ready.address;
    let segment = dirs[LOST].join("payload.v1.seg");
    let filler = Blob::new(1, FULL);
    write(&mut client(connect(address).await), &filler).await;
    assert_eq!(fs::metadata(&segment)?.len(), FULL as u64);

    let config = root.path().join("capacity.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([
            voters.ports(),
            triple(ports[0]),
            triple(ports[1]),
        ]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let spool = root.store("capacity-router-spool")?.canonicalize()?;
    let debt = placed_blob(31, (16 << 20) + 37, 0);
    let healthy = placed_blob(61, 128 << 10, 1);
    let mut publisher = root.start(router(&config, &spool, 0, false), START)?;
    let router_addr = publisher.ready.address;
    crash(&mut owners[LOST]).await?;
    write(&mut client(connect(router_addr).await), &debt).await;
    assert!(publisher.terminate(START)?.status.success());
    let admitted = Cut::read(&voters)?;
    admitted.check(&[&debt], Some(&debt), &[], &bootstrap)?;
    assert_eq!(report(&config, ports, 1)?["repairs"], 1);

    owners[LOST] = owner(&root, &dirs[LOST], address.port(), FULL, true)?;
    assert_eq!(owners[LOST].ready.address, address);
    let channel = connect(address).await;
    owner_pin(channel.clone(), Some(&pins[LOST])).await;
    let mut direct = client(channel);
    read(&mut direct, Some(&pins[LOST]), &filler).await;
    status(&mut direct, Some(&pins[LOST]), &debt, false).await;
    let refusal = write_result(&mut direct, &Blob::new(81, 17))
        .await
        .unwrap_err();
    assert_eq!(
        (refusal.code(), refusal.message()),
        (Code::ResourceExhausted, "cache full")
    );
    drop(direct);

    let (mut repair, warning) = root.start_watching_stderr(
        router(&config, &spool, router_addr.port(), true),
        START,
        FAILURE,
    )?;
    let meter = repair.ready.inventory.expect("repair metrics listener");
    tokio::task::spawn_blocking(move || warning.recv_timeout(Duration::from_secs(30))).await??;
    let before = counts(meter).await?;
    assert!(before[0] >= 1);
    assert_eq!(&before[1..], &[0, 0, 0]);
    assert_eq!(Cut::read(&voters)?, admitted);

    let health = query("quorum-health", &config)?;
    assert_eq!(health["repairs"], 1);
    assert_eq!(health["groups"][0]["status"], "full");
    assert_eq!(health["groups"][0]["responding_members"], 3);
    let capacity = query("quorum-capacity", &config)?;
    assert_eq!(capacity["complete"], true);
    let full = &capacity["groups"][0]["owners"][LOST];
    assert_eq!(full["port"], address.port());
    assert_eq!(full["status"], "ok");
    assert_eq!(
        full["capacity"]["bytes"],
        json!({"limit": FULL.to_string(), "used": FULL.to_string(), "remaining": "0"})
    );

    let mut routed = client(connect(router_addr).await);
    write(&mut routed, &healthy).await;
    read(&mut routed, None, &healthy).await;
    read(&mut routed, None, &debt).await;
    drop(routed);
    timeout(Duration::from_secs(40), async {
        loop {
            let after = counts(meter).await?;
            assert_eq!(&after[1..], &[0, 0, 0]);
            if after[0] > before[0] {
                return Ok::<_, Box<dyn std::error::Error>>(());
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await??;
    let blocked = Cut::read(&voters)?;
    blocked.check(&[&debt, &healthy], Some(&debt), &[], &bootstrap)?;
    assert_eq!(blocked.config(), admitted.config());
    assert_eq!(blocked.receipt(&debt), admitted.receipt(&debt));
    assert_eq!(report(&config, ports, 2)?["repairs"], 1);
    status(
        &mut client(connect(address).await),
        Some(&pins[LOST]),
        &debt,
        false,
    )
    .await;
    assert_eq!(fs::metadata(&segment)?.len(), FULL as u64);
    assert!(repair.terminate(START)?.status.success());
    assert!(owners[LOST].terminate(START)?.status.success());

    owners[LOST] = owner(&root, &dirs[LOST], address.port(), ROOM, true)?;
    owner_pin(connect(address).await, Some(&pins[LOST])).await;
    status(
        &mut client(connect(address).await),
        Some(&pins[LOST]),
        &debt,
        false,
    )
    .await;
    assert_eq!(Cut::read(&voters)?, blocked);
    let mut recovered = root.start(router(&config, &spool, router_addr.port(), true), START)?;
    timeout(Duration::from_secs(40), async {
        loop {
            match report(&config, ports, 2)?["repairs"].as_u64() {
                Some(0) => return Ok::<_, Box<dyn std::error::Error>>(()),
                Some(1) => sleep(Duration::from_millis(200)).await,
                other => panic!("unexpected repair count: {other:?}"),
            }
        }
    })
    .await??;
    let committed = Cut::read(&voters)?;
    committed.check(&[&debt, &healthy], None, &[], &bootstrap)?;
    assert_eq!(committed.config(), blocked.config());
    for blob in [&debt, &healthy] {
        assert_eq!(committed.receipt(blob), blocked.receipt(blob));
    }
    assert!(recovered.terminate(START)?.status.success());

    // Prove durable repair with the worker stopped and the same owner reopened.
    assert!(owners[LOST].terminate(START)?.status.success());
    owners[LOST] = owner(&root, &dirs[LOST], address.port(), ROOM, true)?;
    let rejoined = connect(address).await;
    owner_pin(rejoined.clone(), Some(&pins[LOST])).await;
    read(&mut client(rejoined), Some(&pins[LOST]), &filler).await;
    for (group, blob) in [&debt, &healthy].into_iter().enumerate() {
        for slot in group * 3..group * 3 + 3 {
            read(
                &mut client(connect(owners[slot].ready.address).await),
                Some(&pins[slot]),
                blob,
            )
            .await;
        }
    }
    assert_eq!(Cut::read(&voters)?, committed);
    assert_eq!(fs::read(config)?, bootstrap);
    assert!(spool.read_dir()?.next().is_none());
    for mut service in owners {
        assert!(service.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
