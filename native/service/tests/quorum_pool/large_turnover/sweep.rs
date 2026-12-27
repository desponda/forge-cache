//! Real voters and a strictly reopened large owner with one interior extent.
use super::{
    ActionCacheClient, ActionResult, ByteStreamClient, CAPTURE, Digest, FRAME, GRACE, Instant,
    RETIRE_LIMIT, RPC, Result, START, Sha256, TestRoot, Voters, action, api, bs, channel, fs, json,
    mark, mutation, operator, process, receipt, receipts, request, rpc, run, status, timeout,
    triple,
};
use crate::support::Service;
use sha2::Digest as _;
use std::{net::TcpStream, path::Path, time::Duration};
use tonic::Code;
use tonic::transport::Channel;

const CANARY: usize = 8 << 10;
const ORPHAN: usize = (24 << 20) + 37;
const REFILL: usize = (16 << 20) + 53;
const INITIAL_END: u64 = (CANARY + ORPHAN + CANARY) as u64;

fn owner(root: &TestRoot, dir: &Path, port: u16, quota: u64, strict: bool) -> Result<Service> {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", quota.to_string())
        .env("FORGE_MAX_PARTS", "4096")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        );
    Ok(root.start(command, START)?)
}

fn stop(owner: &mut Service) -> Result<()> {
    assert!(owner.terminate(START)?.status.success());
    Ok(())
}

fn segment_end(dir: &Path) -> Result<u64> {
    Ok(fs::metadata(dir.join("payload.v1.seg"))?.len())
}

async fn large_pin(channel: &Channel) -> Result<String> {
    let reply = rpc::rpc_deadline(
        RPC,
        api::capabilities_client::CapabilitiesClient::new(channel.clone())
            .get_capabilities(request(api::GetCapabilitiesRequest::default())),
    )
    .await?;
    let values = reply.metadata().get_all("x-forge-large-replica-v1");
    let mut pins = values.iter();
    let pin = pins.next().expect("large owner pin").to_str()?;
    assert!(pins.next().is_none());
    assert!(!reply.metadata().contains_key("x-forge-static-replica-v1"));
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    );
    assert!(pin.bytes().any(|byte| byte != b'0'));
    assert_eq!(
        reply
            .get_ref()
            .cache_capabilities
            .as_ref()
            .unwrap()
            .max_cas_blob_size_bytes,
        128 << 20
    );
    Ok(pin.to_owned())
}

// Random-access SplitMix64 output avoids storing either large fixture and
// avoids accidental cross-object deduplication from short repeating patterns.
fn frames(size: usize, seed: u64) -> impl Iterator<Item = Vec<u8>> {
    (0..size).step_by(FRAME).map(move |offset| {
        let len = FRAME.min(size - offset);
        let mut data = Vec::with_capacity(len);
        for word in offset / 8..offset / 8 + len.div_ceil(8) {
            let mut value = (word as u64)
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .wrapping_add(seed);
            value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            let bytes = (value ^ (value >> 31)).to_le_bytes();
            data.extend_from_slice(&bytes[..8.min(len - data.len())]);
        }
        data
    })
}

fn digest(size: usize, seed: u64) -> Digest {
    let mut hash = Sha256::new();
    for frame in frames(size, seed) {
        hash.update(frame);
    }
    Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: size as i64,
    }
}

async fn upload(channel: &Channel, digest: &Digest, seed: u64, attempt: &str) -> Result<()> {
    let size = digest.size_bytes as usize;
    let resource = format!("uploads/{attempt}/blobs/{}/{}", digest.hash, size);
    let body = frames(size, seed).enumerate().map(move |(frame, data)| {
        let offset = frame * FRAME;
        bs::WriteRequest {
            resource_name: if offset == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: offset + data.len() == size,
            data,
        }
    });
    let result = rpc::rpc_deadline(
        RPC,
        ByteStreamClient::new(channel.clone()).write(request(tokio_stream::iter(body))),
    )
    .await?;
    assert_eq!(result.into_inner().committed_size, digest.size_bytes);
    Ok(())
}

async fn check(channel: &Channel, pin: Option<&str>, digest: &Digest, present: bool) -> Result<()> {
    let mut read = request(bs::ReadRequest {
        resource_name: format!("blobs/{}/{}", digest.hash, digest.size_bytes),
        ..Default::default()
    });
    if let Some(pin) = pin {
        read.metadata_mut().insert(
            "x-forge-static-replica-v1",
            format!("large-v1.{pin}").parse()?,
        );
    }
    timeout(RPC, async {
        let mut client =
            ByteStreamClient::new(channel.clone()).max_decoding_message_size((64 << 10) + 128);
        let reply = client.read(read).await;
        if !present {
            return match reply {
                Err(error) => rpc::expect_code::<()>(Err(error), Code::NotFound),
                Ok(reply) => rpc::expect_code(reply.into_inner().message().await, Code::NotFound),
            };
        }
        let mut body = reply?.into_inner();
        let mut hash = Sha256::new();
        let mut size = 0i64;
        while let Some(frame) = body.message().await? {
            assert!(!frame.data.is_empty());
            size += frame.data.len() as i64;
            assert!(size <= digest.size_bytes);
            hash.update(frame.data);
        }
        assert_eq!(size, digest.size_bytes);
        assert_eq!(format!("{:x}", hash.finalize()), digest.hash);
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux, 768 MiB disposable TMPDIR, and a 60s grace"]
async fn large_sweep_reuses_interior_space_after_strict_reopen() -> Result<()> {
    timeout(Duration::from_secs(240), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let slack = rustix::fs::statvfs(root.path())?;
    assert!(slack.f_bavail.saturating_mul(slack.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let swept_dir = root.store("owner-swept")?;
    let b_dir = root.store("owner-b")?;
    let c_dir = root.store("owner-c")?;
    // The selected owner has no append headroom even after withdrawal.
    let mut swept = owner(&root, &swept_dir, 0, INITIAL_END, false)?;
    let b = owner(&root, &b_dir, 0, 64 << 20, false)?;
    let c = owner(&root, &c_dir, 0, 64 << 20, false)?;
    let addr = swept.ready.address;
    let ports = [addr.port(), b.ready.address.port(), c.ready.address.port()];
    let first = channel(addr).await?;
    let pin = large_pin(&first).await?;
    let config = root.path().join("large.conf");
    assert!(
        run(
            operator("quorum-init-large")
                .arg(&config)
                .args([voters.ports(), triple(ports)]),
            START
        )?
        .is_empty()
    );
    let bootstrap = fs::read(&config)?;
    let mut command = operator("quorum-router");
    command.arg(&config).arg("0").env(
        "FORGE_CLUSTER_SPOOL_DIR",
        root.store("router-spool")?.canonicalize()?,
    );
    let mut router = root.start(command, START)?;
    let routed = channel(router.ready.address).await?;
    let cas = rpc::Client::connect(&router).await?;
    let prefix = rpc::Blob::new(vec![13; CANARY]);
    let tail = rpc::Blob::new(vec![71; CANARY]);
    let orphan = digest(ORPHAN, 17);
    let refill = digest(REFILL, 31);
    cas.put(&[&prefix]).await?;
    assert_eq!(segment_end(&swept_dir)?, CANARY as u64);
    upload(&routed, &orphan, 17, "orphan").await?;
    assert_eq!(segment_end(&swept_dir)?, (CANARY + ORPHAN) as u64);
    cas.put(&[&tail]).await?;
    for dir in [&swept_dir, &b_dir, &c_dir] {
        assert_eq!(segment_end(dir)?, INITIAL_END);
    }

    let key = rpc::digest(b"live action surrounding an interior orphan");
    let result = ActionResult {
        stdout_digest: Some(prefix.digest.clone()),
        stderr_digest: Some(tail.digest.clone()),
        ..Default::default()
    };
    let mut actions = ActionCacheClient::new(routed.clone());
    let update = actions.update_action_result(request(api::UpdateActionResultRequest {
        action_digest: Some(key.clone()),
        action_result: Some(result.clone()),
        digest_function: 1,
        ..Default::default()
    }));
    assert_eq!(rpc::rpc_deadline(RPC, update).await?.into_inner(), result);
    let base = status(&config, ports, 3, 0, json!(null))?;
    assert_eq!(
        run(&mut mutation(&config, "protect", base), START)?,
        b"protected grace_seconds=60\n"
    );
    let protected = status(&config, ports, 3, 1, json!([]))?;
    let rows = receipts(&config, protected)?;
    let orphan_row = receipt(&rows, &orphan);
    let retained = [receipt(&rows, &prefix.digest), receipt(&rows, &tail.digest)];
    mark(&config, protected, orphan_row)?;
    let marked = status(&config, ports, 3, 2, json!([orphan_row]))?;
    let started = Instant::now();
    assert_eq!(
        run(&mut mutation(&config, "retire", marked), RETIRE_LIMIT)?,
        b"retired=1\n"
    );
    assert!(started.elapsed() >= GRACE);
    let retired = status(&config, ports, 2, 3, json!([]))?;
    check(&routed, None, &orphan, false).await?;
    check(&first, Some(&pin), &orphan, true).await?;
    drop(first);
    stop(&mut swept)?;
    assert_eq!(
        TcpStream::connect_timeout(&addr.into(), START)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    let sweep = process::output(
        operator("quorum-large-sweep")
            .env("FORGE_MAX_BYTES", INITIAL_END.to_string())
            .env("FORGE_MAX_PARTS", "4096")
            .arg(&config)
            .args(["1", &retired.to_string(), &addr.port().to_string()])
            .arg(&swept_dir)
            .args([&orphan.hash, &orphan.size_bytes.to_string()]),
        START,
        CAPTURE,
    )?;
    assert!(sweep.status.success(), "sweep status: {}", sweep.status);
    assert_eq!(sweep.stdout, b"removed=1 trimmed_bytes=0\n");
    let barrier = status(&config, ports, 2, 4, json!([]))?;
    assert!(barrier > retired);
    assert_eq!(segment_end(&swept_dir)?, INITIAL_END);
    assert_eq!(action(&routed, &key).await?, result);

    swept = owner(&root, &swept_dir, addr.port(), INITIAL_END, true)?;
    assert_eq!(swept.ready.address, addr);
    let reopened = channel(addr).await?;
    assert_eq!(large_pin(&reopened).await?, pin);
    check(&reopened, Some(&pin), &orphan, false).await?;
    for blob in [&prefix, &tail] {
        check(&reopened, Some(&pin), &blob.digest, true).await?;
    }
    check(&routed, None, &refill, false).await?;
    upload(&routed, &refill, 31, "refill").await?;
    assert_eq!(status(&config, ports, 3, 4, json!([]))?, barrier);
    let updated = receipts(&config, barrier)?;
    assert_eq!(updated.len(), 3);
    assert_eq!(
        [
            receipt(&updated, &prefix.digest),
            receipt(&updated, &tail.digest)
        ],
        retained
    );
    let refill_row = receipt(&updated, &refill);
    assert!(
        refill_row["mod_revision"]
            .as_str()
            .unwrap()
            .parse::<i64>()?
            > barrier
    );
    assert!(updated.iter().all(|row| row["sha256"] != orphan.hash));
    assert_eq!(segment_end(&swept_dir)?, INITIAL_END);
    for (service, dir) in [(&b, &b_dir), (&c, &c_dir)] {
        assert_eq!(segment_end(dir)?, INITIAL_END + REFILL as u64);
        let direct = channel(service.ready.address).await?;
        let member = large_pin(&direct).await?;
        check(&direct, Some(&member), &refill, true).await?;
        check(&direct, Some(&member), &orphan, true).await?;
    }
    check(&reopened, Some(&pin), &refill, true).await?;
    check(&routed, None, &refill, true).await?;
    drop(reopened);
    stop(&mut swept)?;

    swept = owner(&root, &swept_dir, addr.port(), INITIAL_END, true)?;
    let cold = channel(addr).await?;
    assert_eq!(large_pin(&cold).await?, pin);
    for digest in [&prefix.digest, &tail.digest, &refill] {
        check(&cold, Some(&pin), digest, true).await?;
    }
    check(&cold, Some(&pin), &orphan, false).await?;
    check(&routed, None, &orphan, false).await?;
    assert_eq!(action(&routed, &key).await?, result);
    assert_eq!(segment_end(&swept_dir)?, INITIAL_END);
    assert_eq!(receipts(&config, barrier)?, updated);
    assert_eq!(fs::read(config)?, bootstrap);

    stop(&mut router)?;
    for mut owner in [swept, b, c] {
        stop(&mut owner)?;
    }
    voters.stop().await;
    Ok(())
}
