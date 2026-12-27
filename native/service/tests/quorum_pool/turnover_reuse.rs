//! A bounded Linux loopback turnover, stopped-owner sweep, and repair drill.
//! Requires trusted absolute FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL paths.
//! Run with `--features guest-lab` to exercise publication while the
//! sweep holds the owner lock after its final catalog absence check.

use super::{
    CALL, CAPTURE, LivePool, Result, START, TestRoot, api, catalog::Catalog, connect, pool,
    process, refusal, rpc, service, until, wire,
};
use crate::support::Service;
use forge_service::store::Store;
use rpc::{Blob, Client};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    io::Read,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::{Code, Request, transport::Channel};
use wire::google::bytestream as bs;

#[path = "turnover_reuse/evidence.rs"]
pub(crate) mod evidence;
use evidence::Cut;
#[cfg(feature = "guest-lab")]
#[path = "turnover_reuse/gate.rs"]
pub(crate) mod gate;

const BLOCK: usize = 4096;
const CAP: u64 = (5 * BLOCK) as u64;
const SLOTS: u64 = 32;
const TRIAL: Duration = Duration::from_secs(120);

fn command(verb: &str) -> Command {
    let mut command = service(verb);
    command.env("FORGE_MIRROR_ACKS", "2");
    command
}

fn successful(command: &mut Command) -> std::result::Result<Vec<u8>, String> {
    let output = process::output(command, START, CAPTURE)?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(format!("{command:?}: {output:?}"));
    }
    Ok(output.stdout)
}

fn turnover(config: &Path, verb: &str, revision: i64) -> Command {
    let mut cmd = command("quorum-turnover");
    cmd.arg(verb).arg(config).args(["1", &revision.to_string()]);
    cmd
}

fn sweep(config: &Path, revision: i64, port: u16, dir: &Path, victims: [&Blob; 2]) -> Command {
    let mut cmd = command("quorum-sweep");
    cmd.arg(config)
        .args(["1", &revision.to_string(), &port.to_string()])
        .arg(dir);
    for blob in victims {
        cmd.args([&blob.digest.hash, &blob.digest.size_bytes.to_string()]);
    }
    cmd
}

fn status(config: &Path) -> Result<Value> {
    let output = successful(command("quorum-status").arg(config))?;
    Ok(serde_json::from_slice(&output)?)
}

fn revision(status: &Value) -> i64 {
    status["revision"].as_i64().filter(|n| *n > 0).unwrap()
}

fn state(status: &Value, ports: [u16; 3], serial: u64, objects: usize, repairs: usize) {
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(status["generation"], 1, "{status}");
    assert_eq!(status["groups"], json!([ports]), "{status}");
    assert_eq!(status["acks"], 2, "{status}");
    assert_eq!(status["receipt_serial"], serial, "{status}");
    assert_eq!(status["objects"], objects, "{status}");
    assert_eq!(status["actions"], 2, "{status}");
    assert_eq!(status["repairs"], repairs, "{status}");
}

fn stop(owner: &mut Service) -> Result<()> {
    let result = owner.terminate(START)?;
    assert!(result.status.success(), "{result:?}");
    Ok(())
}

fn open_a(root: &TestRoot, dir: &Path, port: u16, reuse: bool) -> Result<Service> {
    let mut cmd = root.owner(dir, port);
    cmd.env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_PREFILL_SOURCE", "1")
        .env("FORGE_REUSE_GAPS", if reuse { "1" } else { "0" })
        .env("FORGE_MAX_BYTES", CAP.to_string())
        .env("FORGE_MAX_OBJECTS", SLOTS.to_string())
        .env("FORGE_MAX_PARTS", SLOTS.to_string());
    Ok(root.start(cmd, START)?)
}

async fn pin(service: &Service) -> Result<[u8; 32]> {
    let reply = rpc::rpc_deadline(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(connect(service.ready.address).await?)
            .get_capabilities(Request::new(api::GetCapabilitiesRequest::default())),
    )
    .await?;
    let values = reply.metadata().get_all("x-forge-static-replica-v1");
    let mut pins = values.iter();
    let hex = pins
        .next()
        .expect("standard owner pin")
        .to_str()?
        .as_bytes();
    assert!(pins.next().is_none());
    assert_eq!(hex.len(), 64);
    Ok(std::array::from_fn(|i| {
        u8::from_str_radix(std::str::from_utf8(&hex[2 * i..2 * i + 2]).unwrap(), 16).unwrap()
    }))
}

fn segment(dir: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    fs::File::open(dir.join("payload.v1.seg"))?
        .take(CAP + 1)
        .read_to_end(&mut bytes)?;
    assert_eq!(bytes.len() as u64, CAP);
    Ok(bytes)
}

fn occupancy(dir: &Path, expected_pin: [u8; 32], live: &[&Blob], absent: &[&Blob]) -> Result<()> {
    let mut store = Store::open_existing(dir, CAP, SLOTS, SLOTS)?;
    assert_eq!(store.member_id()?, Some(expected_pin));
    store.enable_occupancy()?;
    let report = store.inventory_summary()?;
    assert_eq!(report.bytes_quota.used, CAP);
    assert_eq!(report.bytes_quota.remaining, 0);
    assert_eq!(report.committed_end, CAP);
    assert_eq!(report.tail_bytes, 0);
    let indexed = live.iter().map(|blob| blob.bytes.len() as u64).sum();
    assert_eq!(report.indexed_bytes, Some(indexed));
    assert_eq!(report.objects, live.len() as u64);
    assert_eq!(report.cas_parts, live.len() as u64);
    for blob in live {
        let key = Sha256::digest(&blob.bytes).into();
        assert_eq!(
            store.get(key, blob.bytes.len() as u64)?.as_deref(),
            Some(blob.bytes.as_slice())
        );
    }
    for blob in absent {
        let key = Sha256::digest(&blob.bytes).into();
        assert!(store.get(key, blob.bytes.len() as u64)?.is_none());
    }
    assert_eq!(report.actions, 0);
    Ok(())
}

async fn pool_read(channel: &Channel, blob: &Blob, present: bool) -> Result<()> {
    let mut client = bs::byte_stream_client::ByteStreamClient::new(channel.clone());
    let mut req = Request::new(bs::ReadRequest {
        resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
        ..Default::default()
    });
    req.set_timeout(CALL);
    timeout(CALL, async {
        let response = client.read(req).await;
        if !present {
            return match response {
                Err(error) => rpc::expect_code::<()>(Err(error), Code::NotFound),
                Ok(response) => {
                    rpc::expect_code(response.into_inner().message().await, Code::NotFound)
                }
            };
        }
        let mut remaining = blob.bytes.as_slice();
        let mut body = response?.into_inner();
        while let Some(frame) = body.message().await? {
            assert!(!frame.data.is_empty());
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .expect("exact routed bytes");
        }
        assert!(remaining.is_empty());
        Ok(())
    })
    .await?
}

fn action(output: &Blob, exit_code: i32) -> api::ActionResult {
    api::ActionResult {
        stdout_digest: Some(output.digest.clone()),
        exit_code,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable local Linux catalog, three owners and FORGE_TEST_TURNOVER_REUSE=1"]
async fn swept_owner_repairs_and_reuses_interior_space_at_capacity() -> Result<()> {
    run_trial(SweepMode::Complete).await
}

#[cfg(feature = "guest-lab")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable local Linux catalog, three owners and FORGE_TEST_TURNOVER_REUSE=1"]
async fn disconnected_sweep_keeps_manifests_and_requires_a_fresh_revision() -> Result<()> {
    run_trial(SweepMode::DisconnectFirst).await
}

async fn run_trial(mode: SweepMode) -> Result<()> {
    assert!(matches!(
        std::env::var("FORGE_TEST_TURNOVER_REUSE").as_deref(),
        Ok("1")
    ));
    timeout(TRIAL, exercise(mode)).await?
}

enum SweepMode {
    Complete,
    #[cfg(feature = "guest-lab")]
    DisconnectFirst,
}

async fn exercise(mode: SweepMode) -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = catalog.config.clone();
    let bootstrap = fs::read(&config)?;
    let ports = std::array::from_fn(|i| catalog.owners[i].ready.address.port());
    let dir = root.path().join("owner-0");
    let pins = [
        pin(&catalog.owners[0]).await?,
        pin(&catalog.owners[1]).await?,
        pin(&catalog.owners[2]).await?,
    ];
    let original_pin = pins[0];
    stop(&mut catalog.owners[0])?;
    catalog.owners[0] = open_a(&root, &dir, ports[0], false)?;
    assert_eq!(pin(&catalog.owners[0]).await?, original_pin);

    let reserved = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let SocketAddr::V4(address) = reserved.local_addr()? else {
        unreachable!()
    };
    drop(reserved);
    let mut serving = pool(&config, address.port());
    serving.env_remove("FORGE_FRONTEND_RAM_BYTES");
    let pool = LivePool::launch(&root.store("reuse-pool")?, &mut serving, address).await;
    let stable = connect(address).await?;
    let open_router = || {
        let mut cmd = command("quorum-router");
        cmd.arg(&config).arg("0");
        root.start(cmd, START)
    };
    let mut router = open_router()?;
    let client = Client::connect(&router).await?;
    let hold = Blob::new(vec![0x12; BLOCK]);
    let r1 = Blob::new(vec![0x23; BLOCK]);
    let r2 = Blob::new(vec![0x34; 2 * BLOCK]);
    let tail = Blob::new(vec![0x45; BLOCK]);
    let edit = Blob::new(vec![0x56; BLOCK]);
    let final_blob = Blob::new(vec![0x67; BLOCK]);
    let overflow = Blob::new(vec![0x78; BLOCK]);
    let initial = [&hold, &r1, &r2, &tail];
    for blob in initial {
        assert_eq!(client.write(blob).await?, blob.digest.size_bytes);
    }
    let image = initial
        .iter()
        .flat_map(|blob| blob.bytes.iter().copied())
        .collect::<Vec<_>>();
    assert_eq!(segment(&dir)?, image);
    let keep_key = rpc::digest(b"protected action");
    let edit_key = rpc::digest(b"independent edited action");
    let invalid_key = rpc::digest(b"action blocked by retirement mark");
    let keep = action(&hold, 0);
    let old_edit = action(&tail, 0);
    let edited = action(&edit, 17);
    assert_eq!(client.update(&keep_key, &keep).await?, keep);
    assert_eq!(client.update(&edit_key, &old_edit).await?, old_edit);
    let seed = Cut::sample(&catalog)?;
    seed.check(&initial, &[], 2);

    assert_eq!(
        successful(&mut turnover(
            &config,
            "enable",
            revision(&status(&config)?)
        ))?,
        b"enabled\n"
    );
    let enabled = status(&config)?;
    state(&enabled, ports, 1, 4, 0);
    let mut mark = turnover(&config, "mark", revision(&enabled));
    for blob in [&r1, &r2] {
        mark.args([
            &blob.digest.hash,
            &blob.digest.size_bytes.to_string(),
            &seed.created(blob).to_string(),
        ]);
    }
    assert_eq!(successful(&mut mark)?, b"marked=2\n");
    let marked = status(&config)?;
    state(&marked, ports, 2, 4, 0);
    let mut expected_marks = [&r1, &r2].map(|blob| {
        json!({
            "sha256": blob.digest.hash, "size": blob.digest.size_bytes.to_string(),
            "mod_revision": seed.created(blob).to_string(),
        })
    });
    expected_marks.sort_by(|a, b| a["sha256"].as_str().cmp(&b["sha256"].as_str()));
    assert_eq!(marked["marked_receipts"], json!(expected_marks));
    rpc::expect_code(client.write(&r1).await, Code::FailedPrecondition)?;
    rpc::expect_code(
        client.update(&invalid_key, &action(&r2, 0)).await,
        Code::FailedPrecondition,
    )?;
    pool_read(&stable, &r1, true).await?;
    assert_eq!(client.action(&keep_key).await?, keep);

    assert_eq!(
        successful(&mut turnover(&config, "retire", revision(&marked)))?,
        b"retired=2\n"
    );
    let retired = status(&config)?;
    state(&retired, ports, 3, 2, 0);
    assert_eq!(retired["marked_receipts"], json!([]));
    assert!(revision(&retired) > revision(&marked));
    let withdrawn = Cut::sample(&catalog)?;
    withdrawn.check(&[&hold, &tail], &[], 2);
    for owner in &catalog.owners {
        Client::connect(owner).await?.read(&initial, &[]).await?;
    }
    for blob in [&r1, &r2] {
        pool_read(&stable, blob, false).await?;
    }

    stop(&mut catalog.owners[0])?;
    assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, ports[0])).is_ok());
    let error = refusal(&mut sweep(
        &config,
        revision(&marked),
        ports[0],
        &dir,
        [&r1, &r2],
    ));
    assert!(error.contains("expected the current active two-ack generation and CONFIG revision"));
    assert_eq!(segment(&dir)?, image);
    assert_eq!(Cut::sample(&catalog)?, withdrawn);

    assert_eq!(client.write(&edit).await?, BLOCK as i64);
    let with_edit = Cut::sample(&catalog)?;
    with_edit.check(&[&hold, &tail, &edit], &[&edit], 2);
    assert_eq!(with_edit.created(&edit), with_edit.debt_revision(&edit));
    assert_eq!(client.update(&edit_key, &edited).await?, edited);
    client.read(&[&hold, &tail, &edit], &[&r1, &r2]).await?;

    let prior_revision = revision(&retired);
    let (retry_revision, sweep_serial, cancelled_revision) = match mode {
        SweepMode::Complete => (prior_revision, 4, None::<i64>),
        #[cfg(feature = "guest-lab")]
        SweepMode::DisconnectFirst => {
            let before = Cut::sample(&catalog)?;
            let mut gate =
                gate::SweepGate::start(sweep(&config, prior_revision, ports[0], &dir, [&r1, &r2]))?;
            let witnessed = gate.after_absence().await?;
            gate.disconnect().await?;

            let cancelled = status(&config)?;
            state(&cancelled, ports, 4, 3, 1);
            assert_eq!(revision(&cancelled), witnessed);
            assert!(witnessed > before.revision);
            assert_eq!(cancelled["marked_receipts"], json!([]));

            let after = Cut::sample(&catalog)?;
            assert_eq!(after.revision, witnessed);
            after.check(&[&hold, &tail, &edit], &[&edit], 2);
            for blob in [&hold, &tail, &edit] {
                assert_eq!(after.receipt(blob), before.receipt(blob));
            }
            assert_eq!(after.debt_revision(&edit), before.debt_revision(&edit));
            assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, ports[0])).is_ok());
            assert_eq!(segment(&dir)?, image);
            // Strict Store open takes the lock that the cancelled CLI held.
            // The full manifest readback detects deletion even with unchanged
            // segment bytes and capacity.
            occupancy(&dir, original_pin, &initial, &[])?;

            let error = refusal(&mut sweep(
                &config,
                prior_revision,
                ports[0],
                &dir,
                [&r1, &r2],
            ));
            assert!(
                error
                    .contains("expected the current active two-ack generation and CONFIG revision")
            );
            assert_eq!(Cut::sample(&catalog)?, after);
            assert_eq!(segment(&dir)?, image);
            occupancy(&dir, original_pin, &initial, &[])?;
            (witnessed, 5, Some(witnessed))
        }
    };
    // Retry from the observed committed barrier, including a new linearizable
    // absence check. A stays stopped through both attempts.
    let started = Instant::now();
    let cmd = sweep(&config, retry_revision, ports[0], &dir, [&r1, &r2]);
    #[cfg(feature = "guest-lab")]
    let mut gate = gate::SweepGate::start(cmd)?;
    #[cfg(feature = "guest-lab")]
    let paused_revision = gate.after_absence().await?;
    #[cfg(not(feature = "guest-lab"))]
    let completed = {
        let mut cmd = cmd;
        successful(&mut cmd)?
    };

    let swept = status(&config)?;
    state(&swept, ports, sweep_serial, 3, 1);
    assert!(revision(&swept) > retry_revision);
    assert_eq!(segment(&dir)?, image);
    #[cfg(feature = "guest-lab")]
    {
        assert_eq!(paused_revision, revision(&swept));
        let payload = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.join("payload.v1.seg"))?;
        assert!(matches!(
            payload.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        assert!(TcpListener::bind((Ipv4Addr::LOCALHOST, ports[0])).is_ok());
    }
    let swept_cut = Cut::sample(&catalog)?;
    swept_cut.check(&[&hold, &tail, &edit], &[&edit], 2);

    // A has no listener. In the gated run it remains exclusively locked
    // until these foreground reads and the fresh receipt/debt are proven.
    pool_read(&stable, &hold, true).await?;
    assert_eq!(client.action(&edit_key).await?, edited);
    assert_eq!(client.write(&r1).await?, BLOCK as i64);
    let republished = Cut::sample(&catalog)?;
    republished.check(&[&hold, &tail, &edit, &r1], &[&edit, &r1], 2);
    let new_revision = republished.created(&r1);
    assert!(new_revision > swept_cut.revision && new_revision > seed.created(&r1));
    assert_eq!(new_revision, republished.debt_revision(&r1));
    assert_eq!(
        republished.debt_revision(&edit),
        swept_cut.debt_revision(&edit)
    );
    pool_read(&stable, &r1, true).await?;
    pool_read(&stable, &r2, false).await?;

    #[cfg(feature = "guest-lab")]
    let completed = gate.release().await?;
    assert_eq!(completed, b"removed=2 trimmed_bytes=0\n");
    assert_eq!(Cut::sample(&catalog)?, republished);
    assert_eq!(segment(&dir)?, image);
    occupancy(&dir, original_pin, &[&hold, &tail], &[&r1, &r2])?;
    let sweep_elapsed = started.elapsed();

    catalog.owners[0] = open_a(&root, &dir, ports[0], true)?;
    assert_eq!(pin(&catalog.owners[0]).await?, original_pin);
    let repaired = until(START, "both catalog repair tickets to retire", || {
        let report = status(&config).expect("read catalog during repair");
        (report["repairs"] == 0).then_some(report)
    })
    .await;
    state(&repaired, ports, sweep_serial, 4, 0);
    assert_eq!(revision(&repaired), revision(&swept));
    let repaired_cut = Cut::sample(&catalog)?;
    repaired_cut.check(&[&hold, &tail, &edit, &r1], &[], 2);
    assert_eq!(repaired_cut.receipt(&edit), republished.receipt(&edit));
    assert_eq!(repaired_cut.receipt(&r1), republished.receipt(&r1));
    Client::connect(&catalog.owners[0])
        .await?
        .read(&[&r1, &edit], &[&r2])
        .await?;

    assert_eq!(client.write(&final_blob).await?, BLOCK as i64);
    let live = [&hold, &tail, &edit, &r1, &final_blob];
    for (slot, owner) in catalog.owners.iter().enumerate() {
        let direct = Client::connect(owner).await?;
        direct.read(&live, &[]).await?;
        if slot == 0 {
            direct.read(&[], &[&r2]).await?;
        } else {
            direct.read(&[&r2], &[]).await?;
        }
    }
    let final_cut = Cut::sample(&catalog)?;
    final_cut.check(&live, &[], 2);
    for blob in [&hold, &tail] {
        assert_eq!(seed.receipt(blob), final_cut.receipt(blob));
    }

    // B/C may legally acknowledge a routed write, so probe overflow only
    // on A once every hole block is occupied.
    let full = segment(&dir)?;
    assert_eq!(&full[..BLOCK], hold.bytes.as_slice());
    assert_eq!(&full[4 * BLOCK..], tail.bytes.as_slice());
    let middle: &[[u8; BLOCK]; 3] = full[BLOCK..4 * BLOCK]
        .as_chunks::<BLOCK>()
        .0
        .try_into()
        .unwrap();
    let mut middle = middle.each_ref().map(|block| block.as_slice());
    let mut expected = [&r1, &edit, &final_blob].map(|blob| blob.bytes.as_slice());
    middle.sort_unstable();
    expected.sort_unstable();
    assert_eq!(middle, expected);
    rpc::expect_code(
        Client::connect(&catalog.owners[0])
            .await?
            .write(&overflow)
            .await,
        Code::ResourceExhausted,
    )?;
    assert_eq!(segment(&dir)?, full);
    assert_eq!(Cut::sample(&catalog)?, final_cut);

    drop(client);
    let crash = catalog.owners[0].crash(START)?;
    assert_eq!(
        crash.status.signal(),
        Some(rustix::process::Signal::KILL.as_raw())
    );
    pool_read(&stable, &final_blob, true).await?;
    occupancy(&dir, original_pin, &live, &[&r2, &overflow])?;
    catalog.owners[0] = open_a(&root, &dir, ports[0], true)?;
    assert_eq!(pin(&catalog.owners[0]).await?, original_pin);
    stop(&mut router)?;
    let mut reopened = open_router()?;
    let cold = Client::connect(&reopened).await?;
    cold.read(&live, &[&r2, &overflow]).await?;
    assert_eq!(cold.action(&keep_key).await?, keep);
    assert_eq!(cold.action(&edit_key).await?, edited);
    rpc::expect_code(cold.action(&invalid_key).await, Code::NotFound)?;
    for (slot, owner) in catalog.owners.iter().enumerate() {
        assert_eq!(pin(owner).await?, pins[slot]);
        let direct = Client::connect(owner).await?;
        if slot == 0 {
            direct.read(&live, &[&r2, &overflow]).await?;
        } else {
            direct.read(&live, &[&overflow]).await?;
            direct.read(&[&r2], &[]).await?;
        }
    }
    for blob in live {
        pool_read(&stable, blob, true).await?;
    }
    pool_read(&stable, &r2, false).await?;
    assert_eq!(segment(&dir)?, full);
    assert_eq!(fs::read(&config)?, bootstrap);
    assert_eq!(Cut::sample(&catalog)?, final_cut);
    state(&status(&config)?, ports, sweep_serial, 5, 0);
    println!(
        "{}",
        json!({
            "schema":"forge-turnover-reuse-v1", "generation":1, "serial":sweep_serial,
            "cancelled_sweep_revision":cancelled_revision,
            "sweep_revision":revision(&swept), "new_incarnation":new_revision,
            "device": "disposable-local-filesystem", "segment_bytes":CAP,
            "reused_bytes":3 * BLOCK, "trimmed_bytes":0,
            "sweep_and_foreground_ms":sweep_elapsed.as_millis(),
            "post_absence_gate":cfg!(feature = "guest-lab"),
        })
    );
    drop((cold, stable));
    stop(&mut reopened)?;
    pool.process.stop().await;
    catalog.stop().await;
    Ok(())
}
