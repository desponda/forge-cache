//! The opt-in must reach both initial and replacement workers.
use super::super::super::{assert_released, path_identity};
use super::super::{
    ActionResult, CALL, LivePool, Process, Result, SPOOL, START, TestRoot, api, catalog, connect,
    fs, get, owner, pool_command, process, put, reserve, timeout, triple,
};
use super::{
    ACTIVE_CONFIG as CONFIG, CAPTURE, DEBT_COUNT as DEBT, LOST, Rows, Voters, digest, format,
    ledger_key,
    protocol::{Blob, client, read, status, write},
    rows,
};
use crate::child;
use prost::Message as _;
use rustix::process::Signal;
use sha2::{Digest as _, Sha256};
use std::{
    io::ErrorKind,
    net::{SocketAddr, SocketAddrV4},
    path::Path,
    process::Command,
    time::Duration,
};
use tokio::net::TcpStream;
use tonic::Code;

fn pool_args(config: &Path, address: SocketAddrV4, spool: &Path, opt_in: bool) -> Command {
    let mut command = pool_command(config, address);
    command.env(SPOOL, spool);
    if opt_in {
        command.env("FORGE_LARGE_ACTION_ACKS", "2");
    }
    command
}

fn assert_publication(
    ledger: &Rows,
    ticket_key: &[u8],
    action_key: &[u8],
    result: &ActionResult,
    fingerprint: &[u8],
) -> Result<()> {
    let action = &ledger[action_key];
    assert_eq!(action.version, 1);
    assert_eq!(action.created, action.modified);
    assert_eq!(
        format::payload(action_key, &action.bytes)?,
        result.encode_to_vec()
    );
    assert_eq!(
        format::payload(ticket_key, &ledger[ticket_key].bytes)?,
        fingerprint
    );
    assert_eq!(
        format::payload(DEBT, &ledger[DEBT].bytes)?,
        1u64.to_be_bytes()
    );
    assert!(
        ledger[ticket_key].modified < action.created,
        "ticket must be durable before action publication"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn large_pool_replacement_inherits_degraded_action_policy() -> Result<()> {
    timeout(Duration::from_secs(150), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let mut owners = [
        owner(&root, &root.store("owner-0")?, 0, false)?,
        owner(&root, &root.store("owner-1")?, 0, false)?,
        owner(&root, &root.store("owner-2")?, 0, false)?,
    ];
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let config = root.path().join("large.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let fingerprint = Sha256::digest(&bootstrap);

    let spool = root.store("spool")?.canonicalize()?;
    let slots = ["worker-0", "worker-1"].map(|name| spool.join(name));
    for slot in &slots {
        fs::create_dir(slot)?;
    }
    let identities = slots.each_ref().map(|slot| path_identity(slot));
    let SocketAddr::V4(address) = reserve().local_addr()? else {
        unreachable!()
    };
    let strict = LivePool::launch(
        &root.store("strict-logs")?,
        &mut pool_args(&config, address, &spool, false),
        address,
    )
    .await;

    let blob = Blob::new(1, (64 << 10) + 17);
    let first = Blob::new(2, 41);
    let second = Blob::new(3, 43);
    let first_key = ledger_key(b"/forge/v1/a/", &first);
    let second_key = ledger_key(b"/forge/v1/a/", &second);
    let ticket_key = ledger_key(b"/forge/v1/d/", &blob);
    let receipt_key = ledger_key(b"/forge/v1/b/", &blob);
    let original = ActionResult {
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(digest(&blob)),
            ..Default::default()
        }],
        ..Default::default()
    };
    let second_result = ActionResult {
        exit_code: 7,
        ..original.clone()
    };

    let channel = connect(address).await?;
    write(&mut client(channel.clone()), &blob).await;
    status(&mut client(channel), None, &blob, true).await;
    let seeded = rows(&voters)?;
    assert_eq!(seeded[CONFIG].bytes, bootstrap);
    assert_eq!(
        format::payload(&receipt_key, &seeded[&receipt_key].bytes)?,
        &fingerprint[..]
    );
    assert_eq!(
        format::payload(DEBT, &seeded[DEBT].bytes)?,
        0u64.to_be_bytes()
    );
    for new in [&first_key, &second_key, &ticket_key] {
        assert!(
            !seeded.contains_key(new),
            "seed unexpectedly published a test row"
        );
    }

    let lost_address = owners[LOST].ready.address;
    assert!(owners[LOST].terminate(START)?.status.success());
    assert_eq!(
        timeout(CALL, TcpStream::connect(lost_address))
            .await?
            .expect_err("stopped owner still accepts connections")
            .kind(),
        ErrorKind::ConnectionRefused
    );
    let strict_channel = connect(address).await?;
    let refused = put(&strict_channel, &digest(&first), &original)
        .await
        .expect_err("strict pool published with one owner absent");
    assert!(
        matches!(refused.code(), Code::Unavailable | Code::FailedPrecondition),
        "{refused:?}"
    );
    assert_eq!(
        get(&strict_channel, &digest(&first))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(rows(&voters)?, seeded);
    drop(strict_channel);
    strict.process.stop().await;
    drop(strict);
    assert_released(&slots, identities);

    let pool = LivePool::launch(
        &root.store("opt-in-logs")?,
        &mut pool_args(&config, address, &spool, true),
        address,
    )
    .await;
    assert_eq!(pool.addr, address);
    let pids: Vec<_> = pool.workers().into_iter().collect();
    let [victim, survivor] = pids.as_slice() else {
        panic!("expected two workers")
    };
    let (victim, survivor) = (Process::open(*victim)?, Process::open(*survivor)?);

    // The supervisor is stopped and the old sibling has exited. A new TCP
    // connection can be served only by this original worker.
    let parent = pool.loss(&victim, &survivor).await;
    let first_update = async {
        let channel = connect(address).await?;
        assert_eq!(put(&channel, &digest(&first), &original).await?, original);
        assert_eq!(get(&channel, &digest(&first)).await?, original);
        pool.assert_survivor(&survivor, "first opt-in publication");
        rows(&voters)
    }
    .await;
    parent.send(Signal::CONT);
    let published = first_update?;
    assert_publication(&published, &ticket_key, &first_key, &original, &fingerprint)?;
    assert_eq!(published.len(), seeded.len() + 2);
    assert!(!published.contains_key(&second_key));
    assert_eq!(published[CONFIG], seeded[CONFIG]);
    assert_eq!(published[&receipt_key], seeded[&receipt_key]);
    let ticket = &published[&ticket_key];
    assert_eq!(ticket.version, 1);
    assert_eq!(ticket.created, ticket.modified);

    let replacement = pool.replacement(&victim, &survivor).await;
    assert_ne!(replacement.pid, victim.pid);
    {
        let _paused = survivor.pause(CALL).await;
        pool.assert_survivor(&replacement, "before replacement publication");
        let channel = connect(address).await?;
        assert_eq!(
            put(&channel, &digest(&second), &second_result).await?,
            second_result
        );
        assert_eq!(get(&channel, &digest(&second)).await?, second_result);
        assert_eq!(get(&channel, &digest(&first)).await?, original);
        read(&mut client(channel), None, &blob).await;
        assert!(child::stopped(survivor.pid));
        pool.assert_survivor(&replacement, "after replacement publication");
    }

    let final_cut = rows(&voters)?;
    assert_publication(
        &final_cut,
        &ticket_key,
        &second_key,
        &second_result,
        &fingerprint,
    )?;
    assert_eq!(final_cut.len(), published.len() + 1);
    assert_eq!(final_cut[CONFIG], seeded[CONFIG]);
    assert_eq!(final_cut[DEBT], published[DEBT]);
    assert_eq!(final_cut[&receipt_key], seeded[&receipt_key]);
    assert_eq!(final_cut[&first_key], published[&first_key]);
    let renewed = &final_cut[&ticket_key];
    assert_eq!(renewed.created, ticket.created);
    assert_eq!(renewed.version, ticket.version + 1);
    assert!(renewed.modified > ticket.modified);
    assert_eq!(renewed.bytes, ticket.bytes);
    assert_eq!(fs::read(&config)?, bootstrap);
    assert_eq!(pool.process.output().0, format!("{address}\n"));

    pool.process.stop().await;
    drop(pool);
    assert_released(&slots, identities);
    for mut owner in owners.into_iter().take(LOST) {
        assert!(owner.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
