//! Take over an exact large repair ticket from a stopped router using a real pool.
use super::{
    CALL, CAPTURE, COMPACT, Cut, LOST, PROBE, Result, SIZE, SPOOL, START, TestRoot, catalog, fs,
    origin_reads, owner, process,
    protocol::{Blob, client, connect, owner_pin, read, status, write},
    report, router, timeout, triple,
    voters::Voters,
};
use crate::large_workers::{assert_released, path_identity, pool_command, scratch_slot};
use crate::{LivePool, Process};
use std::{collections::BTreeSet, io::ErrorKind, net::SocketAddrV4, time::Duration};
use tokio::{net::TcpStream, time::sleep};

async fn assert_closed(address: SocketAddrV4) -> Result<()> {
    assert_eq!(
        timeout(CALL, TcpStream::connect(address))
            .await?
            .expect_err("stopped fixture listener still accepts new connections")
            .kind(),
        ErrorKind::ConnectionRefused,
        "{address}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl on Linux and 768 MiB of disposable TMPDIR space"]
async fn shared_large_compact_pool_takes_over_pending_repair() -> Result<()> {
    timeout(Duration::from_secs(240), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(space.f_bavail.saturating_mul(space.f_frsize) >= 768 << 20);
    let voters = Voters::start(&root).await?;
    let dirs = [
        root.store("compact-pool-owner-0")?,
        root.store("compact-pool-owner-1")?,
        root.store("compact-pool-owner-2")?,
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

    let config = root.path().join("compact-pool.conf");
    let init = process::output(
        catalog("quorum-init-large", &config).args([voters.ports(), triple(ports)]),
        START,
        CAPTURE,
    )?;
    assert!(init.status.success() && init.stdout.is_empty(), "{init:?}");
    let bootstrap = fs::read(&config)?;
    let initial = Cut::read(&voters)?;
    initial.check(&[], None, &[], &bootstrap)?;

    let single_spool = root.store("single-spool")?.canonicalize()?;
    let mut single = router(&root, &config, &single_spool, 0, false)?;
    let address = single.ready.address;
    let lost_address = owners[LOST].ready.address;
    assert!(owners[LOST].terminate(START)?.status.success());
    assert_closed(lost_address).await?;

    let pending = Blob::new(91, SIZE);
    let mut old = client(connect(address).await);
    write(&mut old, &pending).await;
    let admitted = Cut::read(&voters)?;
    admitted.check(&[&pending], Some(&pending), &[], &bootstrap)?;
    assert_eq!(admitted.config(), initial.config());
    status(&mut old, None, &pending, true).await;
    read(&mut old, None, &pending).await;
    assert_eq!(Cut::read(&voters)?, admitted);

    drop(old);
    assert!(single.terminate(START)?.status.success());
    assert_closed(address).await?;
    assert!(single_spool.read_dir()?.next().is_none());
    fs::File::open(&single_spool)?.try_lock()?;

    owners[LOST] = owner(&root, &dirs[LOST], ports[LOST], true)?;
    assert_eq!(owners[LOST].ready.address, lost_address);
    let returned = connect(lost_address).await;
    owner_pin(returned.clone(), Some(&pins[LOST])).await;
    status(&mut client(returned), Some(&pins[LOST]), &pending, false).await;
    // A reachable original pin can still be missing the data. Check a
    // survivor before starting any process that could retire this ticket.
    read(
        &mut client(connect(owners[0].ready.address).await),
        Some(&pins[0]),
        &pending,
    )
    .await;
    assert_eq!(Cut::read(&voters)?, admitted);

    let spool = root.store("pool-spool")?.canonicalize()?;
    let slots = ["worker-0", "worker-1"].map(|slot| spool.join(slot));
    for slot in &slots {
        fs::create_dir(slot)?;
    }
    let scratch_ids = slots.each_ref().map(|slot| path_identity(slot));
    assert_ne!(scratch_ids[0], scratch_ids[1]);
    let before = origin_reads(&owners).await?;
    let mut command = pool_command(&config, address);
    command.env(SPOOL, &spool).env(PROBE, "1").env(COMPACT, "1");
    let pool = LivePool::launch(&root.store("takeover-logs")?, &mut command, address).await;
    let workers = pool.workers();
    let used_slots = workers
        .iter()
        .map(|&pid| {
            let worker = Process::open(pid).expect("initial pool worker");
            scratch_slot(&worker, &slots).expect("worker's pinned scratch slot")
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(used_slots, BTreeSet::from([0, 1]));

    let mut routed = client(connect(address).await);
    // Start a foreground read without gating it on acknowledged status.
    // The exact repair cut may win the race; the read must work either way.
    let ((), converged) = tokio::join!(
        read(&mut routed, None, &pending),
        timeout(Duration::from_secs(45), async {
            loop {
                match report(&config, ports, 1)? {
                    0 => return Ok::<_, Box<dyn std::error::Error>>(()),
                    1 => sleep(Duration::from_millis(200)).await,
                    count => panic!("unexpected debt during pool takeover: {count}"),
                }
            }
        })
    );
    converged.expect("compact pool repair did not converge")?;
    let recovered = Cut::read(&voters)?;
    recovered.check(&[&pending], None, &[], &bootstrap)?;
    assert_eq!(recovered.config(), admitted.config());
    assert_eq!(recovered.receipt(&pending), admitted.receipt(&pending));
    assert!(recovered.revision > admitted.revision);
    let after = origin_reads(&owners).await?;
    // One foreground replay can try the returned member at most once.
    // Compact workers use owner-local checks there. The full-stream
    // control needs both a miss and a readback on that member. This
    // bound does not depend on how many workers sealed the source.
    let returned_reads = after[LOST]
        .checked_sub(before[LOST])
        .expect("returning owner restarted");
    assert!(
        returned_reads <= 1,
        "unexpected returning-owner reads: {before:?} -> {after:?}"
    );
    assert_eq!(
        pool.workers(),
        workers,
        "worker changed during the takeover"
    );
    status(&mut routed, None, &pending, true).await;

    let healthy = Blob::new(92, SIZE);
    write(&mut routed, &healthy).await;
    status(&mut routed, None, &healthy, true).await;
    let completed = Cut::read(&voters)?;
    completed.check(&[&pending, &healthy], None, &[], &bootstrap)?;
    assert_eq!(completed.config(), recovered.config());
    assert_eq!(completed.receipt(&pending), recovered.receipt(&pending));
    assert!(completed.publication_revision(&healthy) > recovered.revision);
    let mut returned = client(connect(lost_address).await);
    for blob in [&pending, &healthy] {
        read(&mut returned, Some(&pins[LOST]), blob).await;
    }
    drop(returned);
    assert_eq!(Cut::read(&voters)?, completed);

    drop(routed);
    pool.process.stop().await;
    drop(pool);
    assert_closed(address).await?;
    assert_released(&slots, scratch_ids);
    for service in &mut owners {
        assert!(service.terminate(START)?.status.success());
    }
    for (slot, service) in owners.iter_mut().enumerate() {
        *service = owner(&root, &dirs[slot], ports[slot], true)?;
        assert_eq!(service.ready.address.port(), ports[slot]);
        let channel = connect(service.ready.address).await;
        owner_pin(channel.clone(), Some(&pins[slot])).await;
        let mut direct = client(channel);
        for blob in [&pending, &healthy] {
            status(&mut direct, Some(&pins[slot]), blob, true).await;
            read(&mut direct, Some(&pins[slot]), blob).await;
        }
    }

    let cold = LivePool::launch(&root.store("reopen-logs")?, &mut command, address).await;
    let mut routed = client(connect(address).await);
    for blob in [&pending, &healthy] {
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
    }
    assert_eq!(report(&config, ports, 2)?, 0);
    assert_eq!(Cut::read(&voters)?, completed);
    assert_eq!(fs::read(&config)?, bootstrap);
    drop(routed);
    cold.process.stop().await;
    drop(cold);
    assert_released(&slots, scratch_ids);
    for mut service in owners {
        assert!(service.terminate(START)?.status.success());
    }
    voters.stop().await;
    Ok(())
}
