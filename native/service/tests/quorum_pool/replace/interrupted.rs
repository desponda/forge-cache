//! Kill a real rebuild worker after its first durable copy and before its second.
use super::{
    Action, Blob, Catalog, Client, Result, START, TestRoot, check_status, fs, pin, rebuild, reopen,
    replace, revision, router, run, status, stop, worker, write,
};
use crate::child::Managed;
use std::time::Duration;
use tokio::{net::TcpSocket, time::timeout};

#[path = "../../replace_recovery/gate.rs"]
mod gate;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn killed_worker_leaves_partial_copies_and_requires_exact_takeover() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let config = &catalog.config;
    let bootstrap = fs::read(config)?;
    let groups = [std::array::from_fn(|slot| {
        catalog.owners[slot].ready.address.port()
    })];
    let retired = catalog.owners[0].ready.address;
    let mut expected_pins = Vec::new();
    for owner in &catalog.owners {
        expected_pins.push(pin(owner, None).await?);
    }
    let old = &expected_pins[0];
    let mut first = router(&root, config);
    let mut second = router(&root, config);
    let a = Client::connect(&first).await?;
    let b = Client::connect(&second).await?;

    let mut seeds = [b"durable seed A", b"durable seed B"].map(|bytes| Blob::new(bytes.to_vec()));
    seeds.sort_unstable_by(|left, right| left.digest.hash.cmp(&right.digest.hash));
    let [copied, held] = &seeds;
    assert!(copied.digest.hash < held.digest.hash);
    let late = Blob::new(b"foreground after worker SIGKILL".to_vec());
    let action = Action::new(b"kept through worker interruption", held);
    let late_action = Action::new(b"published after worker interruption", &late);
    a.put(&[copied, held]).await?;
    action.put(&a).await?;
    check_status(&status(config), &groups, "active", 1, 0);
    for owner in &catalog.owners {
        Client::connect(owner)
            .await?
            .verify(&[copied, held], &[&late])
            .await?;
    }

    stop(&mut catalog.owners[0]);
    let reserved = TcpSocket::new_v4()?;
    reserved.set_reuseaddr(true)?;
    reserved.bind(retired.into())?;
    let candidate_dir = root.store("interrupted-candidate")?;
    let mut candidate = root.start(root.owner(&candidate_dir, 0), START)?;
    let new = pin(&candidate, None).await?;
    assert!(!expected_pins.contains(&new));
    let direct = Client::connect(&candidate).await?;
    direct.verify(&[], &[copied, held, &late]).await?;

    // There is no debt and nobody else is writing. The second Write on the
    // candidate is the second receipt copy. Hold it before dispatch, with the
    // first acknowledged copy left in the real backing store.
    let mut gate = gate::hold_second_write(reserved.listen(16)?, candidate.ready.address);
    let copy_worker = Managed::start(
        root.path(),
        "interrupted-worker",
        &mut replace(config, 1, retired.port(), old, &new),
    );
    let withheld = timeout(START, &mut gate.arrived)
        .await
        .unwrap_or_else(|_| panic!("second copy did not arrive: {:?}", copy_worker.output()))?;
    direct.verify(&[copied], &[held, &late]).await?;
    b.read(&[copied, held], &[]).await?;
    let in_flight = status(config);
    check_status(&in_flight, &groups, "rebuilding", 2, 0);
    assert_eq!(in_flight["objects"], 2);
    assert_eq!(in_flight["actions"], 1);
    let claim = worker(&in_flight);
    assert!(claim > revision(&in_flight), "{in_flight}");
    copy_worker.kill().await;
    drop(withheld);
    assert!(
        copy_worker.output().0.is_empty(),
        "worker reported completion despite the held copy: {:?}",
        copy_worker.output()
    );
    drop(copy_worker);
    assert_eq!(status(config), in_flight, "SIGKILL changed catalog state");
    direct.verify(&[copied], &[held, &late]).await?;

    // Exercise the existing router connections after the kill, before takeover.
    b.read(&[held], &[]).await?;
    action.verify(&b).await?;
    write(&a, &late).await?;
    late_action.put(&a).await?;
    late_action.verify(&b).await?;
    b.verify(&[&late], &[]).await?;
    direct.verify(&[copied, &late], &[held]).await?;
    let before_resume = status(config);
    check_status(&before_resume, &groups, "rebuilding", 2, 0);
    assert_eq!(revision(&before_resume), revision(&in_flight));
    assert_eq!(worker(&before_resume), claim);
    assert_eq!(before_resume["objects"], 3);
    assert_eq!(before_resume["actions"], 2);

    for (member, expected) in [(&new, 0), (&new, claim + 1), (old, claim)] {
        run(
            &mut rebuild(config, 2, retired.port(), member, expected),
            false,
        );
        assert_eq!(
            status(config),
            before_resume,
            "rejected takeover changed catalog state"
        );
        direct.verify(&[copied, &late], &[held]).await?;
    }
    run(&mut rebuild(config, 2, retired.port(), &new, claim), true);
    let completed = status(config);
    check_status(&completed, &groups, "active", 2, 0);
    assert!(revision(&completed) > revision(&in_flight));
    assert_eq!(worker(&completed), 0);
    assert_eq!(completed["objects"], 3);
    assert_eq!(completed["actions"], 2);
    direct.verify(&[copied, held, &late], &[]).await?;
    drop((a, b, direct));
    stop(&mut first);
    stop(&mut second);
    gate.close().await;
    stop(&mut candidate);

    // Remove the test relay. Strictly reopen the same physical candidate
    // directory at the real published port, as well as both original disks.
    expected_pins[0] = new;
    catalog.owners[0] = reopen(&root, &candidate_dir, retired.port());
    for slot in 1..3 {
        let owner = &mut catalog.owners[slot];
        stop(owner);
        *owner = reopen(
            &root,
            &root.path().join(format!("owner-{slot}")),
            groups[0][slot],
        );
    }
    for (owner, expected) in catalog.owners.iter().zip(&expected_pins) {
        assert_eq!(pin(owner, Some(expected)).await?, *expected);
        Client::connect(owner)
            .await?
            .verify(&[copied, held, &late], &[])
            .await?;
    }
    let mut cold = router(&root, config);
    let c = Client::connect(&cold).await?;
    c.verify(&[copied, held, &late], &[]).await?;
    action.verify(&c).await?;
    late_action.verify(&c).await?;
    assert_eq!(status(config), completed);
    assert_eq!(fs::read(config)?, bootstrap);
    drop(c);
    stop(&mut cold);
    catalog.stop().await;
    Ok(())
}
