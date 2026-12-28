//! Real-voter acceptance for optional owner-side file action verification.
#[path = "owner_verify_restart.rs"]
mod restart;

use super::{
    CALL, CAPTURE, Item, LivePool, Result, START, TestRoot, api, catalog::Catalog, connect,
    pool_wire, process, rpc, service, until,
};
use crate::support::Service;
use api::{ActionResult, Digest, action_cache_client::ActionCacheClient};
use rpc::{Blob, Client};
use serde_json::Value;
use std::{
    fs::{self, OpenOptions},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener},
    os::unix::fs::FileExt,
    path::Path,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::{Code, Request, Status, transport::Channel};

const PIN: &str = "x-forge-static-replica-v1";

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(CALL);
    request
}

pub(super) async fn pin(owner: &Service) -> Result<String> {
    let channel = connect(owner.ready.address).await?;
    let reply = rpc::rpc_deadline(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(channel)
            .max_decoding_message_size(4096)
            .get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await?;
    let pins = reply.metadata().get_all(PIN);
    let mut values = pins.iter();
    let pin = values.next().expect("owner pin").to_str()?;
    assert!(values.next().is_none());
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    Ok(pin.to_owned())
}

pub(super) async fn reopen(
    root: &TestRoot,
    owner: &mut Service,
    slot: usize,
    expected: &str,
    enabled: bool,
) -> Result<()> {
    let address = owner.ready.address;
    let dir = root.path().join(format!("owner-{slot}"));
    let mut command = root.owner(&dir, address.port());
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    if enabled {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    *owner = root.start(command, START)?;
    assert_eq!(owner.ready.address, address);
    assert_eq!(pin(owner).await?, expected);
    Ok(())
}

fn router(root: &TestRoot, config: &Path, enabled: bool) -> Result<Service> {
    let mut command = service("quorum-router");
    command.env("FORGE_MIRROR_ACKS", "2").arg(config).arg("0");
    if enabled {
        command.env("FORGE_LOCAL_VERIFY", "1");
    }
    Ok(root.start(command, START)?)
}

async fn metrics(address: SocketAddrV4) -> Result<String> {
    timeout(CALL, async {
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut response = String::new();
        socket
            .take((32 << 10) + 1)
            .read_to_string(&mut response)
            .await?;
        assert!(response.len() <= 32 << 10 && response.starts_with("HTTP/1.1 200 "));
        Ok(response)
    })
    .await?
}

fn sample(text: &str, name: &str) -> u64 {
    let mut lines = text.lines().filter_map(|line| {
        let (field, value) = line.split_once(' ')?;
        (field == name).then_some(value)
    });
    let count = lines.next().unwrap_or_else(|| panic!("missing {name}"));
    assert!(lines.next().is_none(), "duplicate {name}");
    count.parse().unwrap()
}

type Reads = Vec<[u64; 4]>;
const ORIGIN: usize = 2;

async fn owner_reads(owners: &[Service]) -> Result<Reads> {
    const FAMILIES: [&str; 4] = [
        r#"forge_cache_batch_read_blobs_calls_total{outcome="ok"}"#,
        r#"forge_cache_batch_read_blobs_calls_total{outcome="error"}"#,
        r#"forge_cache_bytestream_reads_total{role="origin"}"#,
        r#"forge_cache_bytestream_reads_total{role="joined"}"#,
    ];
    let mut reads = Vec::with_capacity(owners.len());
    for owner in owners {
        let text = metrics(owner.ready.inventory.expect("owner metrics listener")).await?;
        reads.push(FAMILIES.map(|name| sample(&text, name)));
    }
    Ok(reads)
}

fn assert_streams(before: &Reads, after: &Reads, expected: u64) {
    assert_eq!(before.len(), after.len());
    let mut origins = 0;
    for (a, b) in before.iter().zip(after) {
        assert_eq!((a[0], a[1], a[3]), (b[0], b[1], b[3]));
        origins += b[ORIGIN].checked_sub(a[ORIGIN]).unwrap();
    }
    assert_eq!(origins, expected);
}

async fn pool_attempts(addresses: [SocketAddrV4; 2]) -> Result<[u64; 2]> {
    let mut totals = [0; 2];
    for (total, address) in totals.iter_mut().zip(addresses) {
        let text = metrics(address).await?;
        for slot in 0..3 {
            *total += sample(
                &text,
                &format!(r#"forge_mirror_read_attempts_total{{group="0",peer="{slot}"}}"#),
            );
        }
    }
    Ok(totals)
}

async fn pool_channels(
    pool: &LivePool,
    key: &Digest,
    result: &ActionResult,
) -> Result<[Channel; 2]> {
    let addresses = until(START, "two pinned worker metrics listeners", || {
        let pids = pool.workers();
        let mut addresses = [None; 2];
        let (_, stderr) = pool.process.output();
        for line in stderr
            .lines()
            .filter_map(|line| line.strip_prefix("quorum-pool: worker "))
        {
            let Some((worker, address)) = line.split_once(" inventory=") else {
                continue;
            };
            let (slot, pid) = worker
                .split_once(" pid=")
                .expect("worker listener identity");
            let slot = slot.parse::<usize>().unwrap();
            assert!(pids.contains(&pid.parse().unwrap()));
            let address = address.parse::<SocketAddrV4>().unwrap();
            assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
            assert!(address.port() != 0 && address != pool.addr);
            assert!(addresses[slot].replace(address).is_none());
        }
        let [Some(left), Some(right)] = addresses else {
            return None;
        };
        assert_ne!(left, right);
        Some([left, right])
    })
    .await;

    // A successful immutable lookup on a new connection identifies the
    // worker through its own foreground attempt counter.
    let mut channels = [None, None];
    for _ in 0..16 {
        let channel = connect(pool.addr).await?;
        let before = pool_attempts(addresses).await?;
        assert_eq!(&get(&channel, key).await?, result);
        let after = pool_attempts(addresses).await?;
        let slot = match [after[0] - before[0], after[1] - before[1]] {
            [1, 0] => 0,
            [0, 1] => 1,
            delta => panic!("ambiguous pool worker lookup: {delta:?}"),
        };
        channels[slot] = Some(channel);
        if let [Some(left), Some(right)] = &channels {
            return Ok([left.clone(), right.clone()]);
        }
    }
    panic!("both workers did not serve a lookup within 16 connections");
}

pub(super) fn action(blob: &Digest) -> ActionResult {
    ActionResult {
        output_files: vec![api::OutputFile {
            path: "result.bin".into(),
            digest: Some(blob.clone()),
            ..Default::default()
        }],
        ..Default::default()
    }
}

async fn get(channel: &Channel, key: &Digest) -> std::result::Result<ActionResult, Status> {
    Ok(rpc::rpc_deadline(
        CALL,
        ActionCacheClient::new(channel.clone()).get_action_result(request(
            api::GetActionResultRequest {
                action_digest: Some(key.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )),
    )
    .await?
    .into_inner())
}

pub(super) async fn update(
    channel: &Channel,
    key: &Digest,
    result: &ActionResult,
) -> std::result::Result<ActionResult, Status> {
    Ok(rpc::rpc_deadline(
        CALL,
        ActionCacheClient::new(channel.clone()).update_action_result(request(
            api::UpdateActionResultRequest {
                action_digest: Some(key.clone()),
                action_result: Some(result.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )),
    )
    .await?
    .into_inner())
}

fn repairs(config: &Path) -> u64 {
    let output = process::output(
        service("quorum-status")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config),
        START,
        CAPTURE,
    )
    .expect("bounded quorum status");
    assert!(output.status.success(), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).expect("quorum status");
    assert_eq!(report["generation"], 1);
    assert_eq!(report["acks"], 2);
    report["repairs"].as_u64().unwrap()
}

fn replace_byte(path: &Path, offset: u64, expected: u8, replacement: u8) -> Result<()> {
    let segment = OpenOptions::new().read(true).write(true).open(path)?;
    let mut old = [0];
    segment.read_exact_at(&mut old, offset)?;
    assert_eq!(old, [expected]);
    segment.write_all_at(&[replacement], offset)?;
    segment.sync_data()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn shared_owner_verification_skips_action_downloads_but_keeps_verified_reads() -> Result<()> {
    timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    assert_eq!(catalog.owners.len(), 3);
    let mut pins = Vec::new();
    for (slot, owner) in catalog.owners.iter_mut().enumerate() {
        let original = pin(owner).await?;
        assert!(owner.terminate(START)?.status.success());
        reopen(&root, owner, slot, &original, false).await?;
        pins.push(original);
    }
    assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);

    let mut baseline = router(&root, &catalog.config, false)?;
    let base = connect(baseline.ready.address).await?;
    let payload = Item::new(77);
    let blob = Blob::new(payload.bytes.clone());
    let result = action(&blob.digest);
    let original = rpc::digest(b"baseline file action");
    let seed = Client::connect(&baseline).await?;
    seed.put(&[&blob]).await?;
    let segment = root.path().join("owner-1/payload.v1.seg");
    assert_eq!(fs::metadata(&segment)?.len(), blob.bytes.len() as u64);
    assert_eq!(fs::read(&segment)?, blob.bytes);

    let before = owner_reads(&catalog.owners).await?;
    assert_eq!(update(&base, &original, &result).await?, result);
    let published = owner_reads(&catalog.owners).await?;
    assert_streams(&before, &published, 3);
    for (a, b) in before.iter().zip(&published) {
        assert_eq!(b[ORIGIN] - a[ORIGIN], 1);
    }
    assert_eq!(get(&base, &original).await?, result);
    assert_streams(&published, &owner_reads(&catalog.owners).await?, 1);
    let erased = Blob::new(b"receipt whose local copy will later be absent".to_vec());
    seed.put(&[&erased]).await?;
    assert_eq!(repairs(&catalog.config), 0);
    assert!(baseline.terminate(START)?.status.success());

    for (slot, (owner, original)) in catalog.owners.iter_mut().zip(&pins).enumerate() {
        assert!(owner.terminate(START)?.status.success());
        if slot == 1 {
            // Keep the catalog receipt but remove this one local copy while
            // the owner is stopped. It supplies the two-failure control.
            let output = process::output(
                service("maintenance")
                    .arg("evict")
                    .arg(root.path().join("owner-1"))
                    .arg(&erased.digest.hash),
                START,
                CAPTURE,
            )?;
            assert!(output.status.success(), "{output:?}");
            assert!(String::from_utf8(output.stdout)?.starts_with("evicted=1 invalidations=0 "));
        }
        reopen(&root, owner, slot, original, true).await?;
        if slot == 1 {
            Client::connect(owner)
                .await?
                .verify(&[], &[&erased])
                .await?;
        }
    }
    let mut plain = router(&root, &catalog.config, true)?;
    let direct = connect(plain.ready.address).await?;
    let SocketAddr::V4(addr) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()? else {
        unreachable!();
    };
    let pool = LivePool::launch(
        root.path(),
        service("quorum-pool")
            .env("FORGE_MIRROR_ACKS", "2")
            .env("FORGE_LOCAL_VERIFY", "1")
            .env("FORGE_INVENTORY_PORT", "0")
            .arg(&catalog.config)
            .arg(addr.port().to_string()),
        addr,
    )
    .await;
    let before = owner_reads(&catalog.owners).await?;
    let [left, right] = pool_channels(&pool, &original, &result).await?;
    let clients = [&direct, &left, &right];
    for (i, channel) in clients.iter().enumerate() {
        let key = rpc::digest(&[b'h', i as u8]);
        assert_eq!(update(channel, &key, &result).await?, result);
        assert_eq!(get(channel, &key).await?, result);
    }
    assert_eq!(owner_reads(&catalog.owners).await?, before);

    // Both frontends must still fetch the full verified payload on CAS reads.
    pool_wire::cas(&direct, &payload).await?;
    pool_wire::cas(&left, &payload).await?;
    let downloaded = owner_reads(&catalog.owners).await?;
    assert_streams(&before, &downloaded, 2);
    let before = downloaded;
    let original_byte = *blob.bytes.last().unwrap();
    let offset = blob.bytes.len() as u64 - 1;
    replace_byte(&segment, offset, original_byte, original_byte ^ 1)?;
    let refused = rpc::digest(b"corrupt file action");
    for channel in clients {
        rpc::expect_code(update(channel, &refused, &result).await, Code::DataLoss)?;
        rpc::expect_code(get(channel, &refused).await, Code::NotFound)?;
    }
    assert_eq!(owner_reads(&catalog.owners).await?, before);
    assert_eq!(repairs(&catalog.config), 0);
    replace_byte(&segment, offset, original_byte ^ 1, original_byte)?;

    // The repair worker begins with slot zero and keeps probing that failed
    // slot first. With no prior debt, it cannot fetch from an available owner
    // during this window. Any change in survivor RPC counts fails the check.
    assert!(catalog.owners[0].terminate(START)?.status.success());
    assert!(
        timeout(CALL, TcpStream::connect(catalog.owners[0].ready.address))
            .await?
            .is_err()
    );
    let before = owner_reads(&catalog.owners[1..]).await?;
    for (i, channel) in clients.into_iter().enumerate() {
        let rejected = rpc::digest(&[b'm', i as u8]);
        rpc::expect_code(
            update(channel, &rejected, &action(&erased.digest)).await,
            Code::FailedPrecondition,
        )?;
        rpc::expect_code(get(channel, &rejected).await, Code::NotFound)?;
        let accepted = rpc::digest(&[b'd', i as u8]);
        assert_eq!(get(channel, &original).await?, result);
        assert_eq!(update(channel, &accepted, &result).await?, result);
        assert_eq!(get(channel, &accepted).await?, result);
    }
    assert_eq!(repairs(&catalog.config), 1);
    assert_eq!(owner_reads(&catalog.owners[1..]).await?, before);

    // A new CAS write during the outage forces an actual copy on recovery.
    let new = Blob::new(b"two surviving owners receive this fresh payload".to_vec());
    Client::connect(&plain).await?.put(&[&new]).await?;
    assert_eq!(repairs(&catalog.config), 2);
    let before = owner_reads(&catalog.owners[1..]).await?;
    reopen(&root, &mut catalog.owners[0], 0, &pins[0], true).await?;
    until(START, "two retained repair tickets to drain", || {
        (repairs(&catalog.config) == 0).then_some(())
    })
    .await;
    let after = owner_reads(&catalog.owners[1..]).await?;
    assert!(
        before
            .iter()
            .zip(after)
            .any(|(old, new)| new[ORIGIN] > old[ORIGIN]),
        "the repair copy must download verified source bytes"
    );
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[&blob, &new], &[])
            .await?;
    }

    pool.process.stop().await;
    assert!(plain.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}
