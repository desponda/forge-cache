//! A routed unary write refills an interior gap on a full shared-large owner.

use super::{
    ActionResult, GRACE, Instant, RETIRE_LIMIT, RPC, Result, START, TestRoot, Voters, api, channel,
    fs, json, mark, mutation, operator, receipt, receipts, request, rpc, run, status, timeout,
    triple,
};
use crate::support::Service;
use api::{
    capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use forge_service::store::STORE_SEGMENT_FILE;
use rpc::{Blob, Client};
use std::{io::Read, net::TcpStream, path::Path, time::Duration};

#[cfg(feature = "guest-lab")]
use crate::{
    turnover_reuse::{evidence::Cut, gate::SweepGate},
    until,
};
#[cfg(feature = "guest-lab")]
use forge_service::store::Store;
#[cfg(feature = "guest-lab")]
use sha2::{Digest as _, Sha256};
use tonic::{Code, transport::Channel};

const BLOCK: usize = 4096;
const CAPACITY: u64 = (4 * BLOCK) as u64;

enum SweepMode {
    Refill,
    #[cfg(feature = "guest-lab")]
    Republish,
}

fn owner(root: &TestRoot, dir: &Path, port: u16, limit: u64, strict: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", limit.to_string())
        .env("FORGE_MAX_PARTS", "4096");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    Ok(root.start(command, START)?)
}

fn exact_segment(dir: &Path, contents: &[&Blob]) -> Result<()> {
    let size: u64 = contents.iter().map(|blob| blob.bytes.len() as u64).sum();
    let file = fs::File::open(dir.join(STORE_SEGMENT_FILE))?;
    assert_eq!(file.metadata()?.len(), size, "payload length for {dir:?}");
    let mut bytes = Vec::new();
    file.take(size + 1).read_to_end(&mut bytes)?;
    assert!(
        bytes
            .iter()
            .eq(contents.iter().flat_map(|blob| &blob.bytes)),
        "wrong payload layout for {dir:?}"
    );
    Ok(())
}

async fn pin(channel: &Channel) -> Result<String> {
    let reply = rpc::rpc_deadline(
        RPC,
        CapabilitiesClient::new(channel.clone())
            .get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await?;
    let metadata = reply.metadata();
    assert!(!metadata.contains_key("x-forge-static-replica-v1"));
    let values = metadata.get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let id = pins.next().expect("large owner identity").to_str()?;
    assert!(pins.next().is_none());
    assert_eq!(id.len(), 64);
    assert!(
        id.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert!(id.bytes().any(|byte| byte != b'0'));
    Ok(id.to_owned())
}

async fn read_pinned(
    channel: &Channel,
    pin: &str,
    present: &[&Blob],
    absent: &[&Blob],
) -> Result<()> {
    let blobs: Vec<_> = present.iter().chain(absent).copied().collect();
    let mut query = request(api::BatchReadBlobsRequest {
        digest_function: 1,
        digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    query.metadata_mut().insert(
        "x-forge-static-replica-v1",
        format!("large-v1.{pin}").parse()?,
    );
    let mut client =
        ContentAddressableStorageClient::new(channel.clone()).max_decoding_message_size(64 << 10);
    let items = rpc::rpc_deadline(RPC, client.batch_read_blobs(query))
        .await?
        .into_inner()
        .responses;
    assert_eq!(items.len(), blobs.len());
    for (i, (item, blob)) in items.iter().zip(blobs).enumerate() {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(item.compressor, 0);
        let (code, bytes) = if i < present.len() {
            (Code::Ok, blob.bytes.as_slice())
        } else {
            (Code::NotFound, &[][..])
        };
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            code as i32,
            "direct response for {}",
            blob.digest.hash
        );
        assert_eq!(item.data.as_ref(), bytes);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and the protected 60s grace"]
async fn large_sweep_refills_a_full_owner_via_public_batch_update() -> Result<()> {
    timeout(Duration::from_secs(210), exercise(SweepMode::Refill)).await?
}

#[cfg(feature = "guest-lab")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and the protected 60s grace"]
async fn large_sweep_repairs_receipt_republished_after_absence_barrier() -> Result<()> {
    timeout(Duration::from_secs(210), exercise(SweepMode::Republish)).await?
}

async fn exercise(mode: SweepMode) -> Result<()> {
    let root = TestRoot::new()?;
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("small-swept")?,
        root.store("small-survivor-b")?,
        root.store("small-survivor-c")?,
    ];
    let mut owners = [
        owner(&root, &dirs[0], 0, CAPACITY, false)?,
        owner(&root, &dirs[1], 0, CAPACITY + (2 * BLOCK) as u64, false)?,
        owner(&root, &dirs[2], 0, CAPACITY + (2 * BLOCK) as u64, false)?,
    ];
    let addr = owners[0].ready.address;
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let direct = channel(addr).await?;
    let original_pin = pin(&direct).await?;
    let config = root.path().join("small-refill.conf");
    assert!(
        run(
            operator("quorum-init-large")
                .arg(&config)
                .args([voters.ports(), triple(ports)]),
            START,
        )?
        .is_empty()
    );
    let mut command = operator("quorum-router");
    command.arg(&config).arg("0").env(
        "FORGE_CLUSTER_SPOOL_DIR",
        root.store("small-refill-spool")?.canonicalize()?,
    );
    let router = root.start(command, START)?;
    let cas = Client::connect(&router).await?;

    // Each blob is below the minimum CDC chunk length and has distinct bytes.
    let prefix = Blob::new(vec![17; BLOCK]);
    let orphan = Blob::new(vec![29; 2 * BLOCK]);
    let tail = Blob::new(vec![43; BLOCK]);
    let refill = Blob::new(vec![61; 2 * BLOCK]);
    let initial = [&prefix, &orphan, &tail];
    for blob in initial {
        cas.put(&[blob]).await?;
    }
    for dir in &dirs {
        exact_segment(dir, &initial)?;
    }
    let control = Blob::new(vec![71; BLOCK]);
    let refused = Client::connect(&owners[0])
        .await?
        .batch(&[&control])
        .await?;
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].digest.as_ref(), Some(&control.digest));
    assert_eq!(
        refused[0].status.as_ref().map(|status| status.code),
        Some(Code::ResourceExhausted as i32),
    );
    exact_segment(&dirs[0], &initial)?;

    let key = rpc::digest(b"retain both neighbors of a small withdrawn receipt");
    let action = ActionResult {
        stdout_digest: Some(prefix.digest.clone()),
        stderr_digest: Some(tail.digest.clone()),
        ..Default::default()
    };
    assert_eq!(cas.update(&key, &action).await?, action);
    let base = status(&config, ports, 3, 0, json!(null))?;
    assert_eq!(
        run(&mut mutation(&config, "protect", base), START)?,
        b"protected grace_seconds=60\n"
    );
    let protected = status(&config, ports, 3, 1, json!([]))?;
    let rows = receipts(&config, protected)?;
    assert_eq!(rows.len(), 3);
    let victim = receipt(&rows, &orphan.digest);
    mark(&config, protected, victim)?;
    let marked = status(&config, ports, 3, 2, json!([victim]))?;
    let started = Instant::now();
    assert_eq!(
        run(&mut mutation(&config, "retire", marked), RETIRE_LIMIT)?,
        b"retired=1\n"
    );
    assert!(started.elapsed() >= GRACE);
    let retired = status(&config, ports, 2, 3, json!([]))?;
    cas.read(&[&prefix, &tail], &[&orphan, &refill]).await?;
    read_pinned(&direct, &original_pin, &[&orphan], &[&refill]).await?;
    drop(direct);

    assert!(owners[0].terminate(START)?.status.success());
    assert_eq!(
        TcpStream::connect_timeout(&addr.into(), START)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::ConnectionRefused
    );
    let mut sweep = operator("quorum-large-sweep");
    sweep
        .env("FORGE_MAX_BYTES", CAPACITY.to_string())
        .env("FORGE_MAX_PARTS", "4096")
        .arg(&config)
        .args(["1", &retired.to_string(), &ports[0].to_string()])
        .arg(&dirs[0])
        .args([&orphan.digest.hash, &orphan.digest.size_bytes.to_string()]);
    match mode {
        SweepMode::Refill => {}
        #[cfg(feature = "guest-lab")]
        SweepMode::Republish => {
            let pins = [
                original_pin.clone(),
                pin(&channel(owners[1].ready.address).await?).await?,
                pin(&channel(owners[2].ready.address).await?).await?,
            ];
            assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);
            let mut gate = SweepGate::start(sweep)?;
            let barrier = gate.after_absence().await?;
            assert_eq!(status(&config, ports, 2, 4, json!([]))?, barrier);
            assert!(barrier > retired);
            let payload_path = dirs[0].join(STORE_SEGMENT_FILE);
            let payload = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&payload_path)?;
            assert!(matches!(
                payload.try_lock(),
                Err(fs::TryLockError::WouldBlock)
            ));
            drop(payload);
            assert_eq!(
                TcpStream::connect_timeout(&addr.into(), START)
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::ConnectionRefused,
            );
            let before = Cut::parse(&voters.snapshot()?)?;
            before.check(&[&prefix, &tail], &[], 1);
            assert_eq!(before.revision, barrier);
            assert_eq!(cas.action(&key).await?, action);

            // Republish the exact retired digest while the sweep still holds
            // the stopped store. The new receipt and ticket must commit together.
            cas.put(&[&orphan]).await?;
            let republished = Cut::parse(&voters.snapshot()?)?;
            republished.check(&initial, &[&orphan], 1);
            assert!(republished.created(&orphan) > barrier);
            republished.confirm_new_ticket(&orphan, &fs::read(&config)?);
            for kept in [&prefix, &tail] {
                assert_eq!(republished.receipt(kept), before.receipt(kept));
            }

            assert_eq!(gate.release().await?, b"removed=1 trimmed_bytes=0\n");
            assert_eq!(Cut::parse(&voters.snapshot()?)?, republished);
            assert_eq!(fs::metadata(&payload_path)?.len(), CAPACITY);
            // There is no owner listener yet, so repair cannot hide a sweep
            // that failed to remove the original local manifest.
            {
                let stopped = Store::open_large(&dirs[0], CAPACITY, 65_536, 4096, true)?;
                assert!(!stopped.verify(
                    Sha256::digest(&orphan.bytes).into(),
                    orphan.bytes.len() as u64
                )?);
            }

            owners[0] = owner(&root, &dirs[0], ports[0], CAPACITY, true)?;
            assert_eq!(owners[0].ready.address, addr);
            let repaired = until(START, "republished large receipt repair to retire", || {
                let cut = Cut::parse(&voters.snapshot().expect("read repair cut"))
                    .expect("parse repair cut");
                (!cut.has_debt()).then_some(cut)
            })
            .await;
            repaired.check(&initial, &[], 1);
            assert_eq!(status(&config, ports, 3, 4, json!([]))?, barrier);
            for blob in initial {
                assert_eq!(repaired.receipt(blob), republished.receipt(blob));
            }
            for (slot, owner) in owners.iter().enumerate() {
                let direct = channel(owner.ready.address).await?;
                assert_eq!(pin(&direct).await?, pins[slot]);
                read_pinned(&direct, &pins[slot], &initial, &[]).await?;
                exact_segment(&dirs[slot], &initial)?;
            }
            return stop(router, owners, voters).await;
        }
    }
    assert_eq!(run(&mut sweep, START)?, b"removed=1 trimmed_bytes=0\n");
    let barrier = status(&config, ports, 2, 4, json!([]))?;
    assert!(barrier > retired);
    assert_eq!(
        fs::metadata(dirs[0].join(STORE_SEGMENT_FILE))?.len(),
        CAPACITY
    );
    assert_eq!(cas.action(&key).await?, action);

    owners[0] = owner(&root, &dirs[0], ports[0], CAPACITY, true)?;
    assert_eq!(owners[0].ready.address, addr);
    let reopened = channel(addr).await?;
    assert_eq!(pin(&reopened).await?, original_pin);
    read_pinned(
        &reopened,
        &original_pin,
        &[&prefix, &tail],
        &[&orphan, &refill],
    )
    .await?;

    cas.put(&[&refill]).await?;
    assert_eq!(status(&config, ports, 3, 4, json!([]))?, barrier);
    let after = receipts(&config, barrier)?;
    assert_eq!(after.len(), 3);
    assert!(after.iter().all(|row| row["sha256"] != orphan.digest.hash));
    for kept in [&prefix, &tail] {
        assert_eq!(receipt(&after, &kept.digest), receipt(&rows, &kept.digest));
    }
    let revision: i64 = receipt(&after, &refill.digest)["mod_revision"]
        .as_str()
        .unwrap()
        .parse()?;
    assert!(revision > barrier);
    exact_segment(&dirs[0], &[&prefix, &refill, &tail])?;

    let survived = [&prefix, &orphan, &tail, &refill];
    for slot in 1..3 {
        exact_segment(&dirs[slot], &survived)?;
        Client::connect(&owners[slot])
            .await?
            .read(&survived, &[])
            .await?;
    }
    cas.read(&[&prefix, &refill, &tail], &[&orphan]).await?;
    assert_eq!(cas.action(&key).await?, action);

    drop(reopened);
    assert!(owners[0].terminate(START)?.status.success());
    owners[0] = owner(&root, &dirs[0], ports[0], CAPACITY, true)?;
    assert_eq!(owners[0].ready.address, addr);
    let cold = channel(addr).await?;
    assert_eq!(pin(&cold).await?, original_pin);
    read_pinned(&cold, &original_pin, &[&prefix, &refill, &tail], &[&orphan]).await?;
    exact_segment(&dirs[0], &[&prefix, &refill, &tail])?;
    assert_eq!(receipts(&config, barrier)?, after);

    stop(router, owners, voters).await
}

async fn stop(mut router: Service, owners: [Service; 3], voters: Voters) -> Result<()> {
    assert!(router.terminate(START)?.status.success());
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
