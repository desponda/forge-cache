//! A real-voter, live 3-to-6 shared-large append on disposable Linux storage.
//! Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute paths and
//! give TMPDIR at least 1 GiB free on an O_TMPFILE-capable filesystem.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "quorum_large/checks.rs"]
mod checks;
#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "quorum_large_loss/cut.rs"]
mod cut;
#[path = "quorum_large_growth/evidence.rs"]
mod evidence;
#[path = "quorum_large_growth/support.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../examples/quorum-audit/format.rs"]
mod format;
#[allow(dead_code)]
#[path = "live_growth/gate.rs"]
mod gate;
#[allow(dead_code, unsafe_code)] // Reuse the bounded subprocess watchdog.
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod reference;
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
use fixture::{
    CAPTURE, MAX_CONFIG, Pin, Result, START, append, bootstrap, enroll, owner_command, router,
    service, stop, triple,
};
use protocol::{Blob, client, connect, read, status, write};
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::transport::Channel;
use voters::Voters;
use wire::build::bazel::remote::execution::v2 as api;

const RPC: Duration = Duration::from_secs(35);
const MAX_FILE: usize = 128 << 20;
const STANDARD_LIMIT: usize = 16 << 20;

fn owner(root: &TestRoot, volume: &Path, port: u16, strict: bool) -> Service {
    let mut command = owner_command(root, volume, port, strict);
    command
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "4096");
    root.start(command, START)
        .expect("open dedicated large owner")
}

async fn connect_pair(routers: &[Service; 2]) -> [Channel; 2] {
    let (left, right) = tokio::join!(
        connect(routers[0].ready.address),
        connect(routers[1].ready.address),
    );
    [left, right]
}

fn released(paths: &[PathBuf; 3]) -> Result<()> {
    for path in paths {
        assert!(path.read_dir()?.next().is_none(), "named scratch: {path:?}");
        File::open(path)?.try_lock()?;
    }
    Ok(())
}

async fn moving_outputs(
    channels: &[Channel; 2],
    action_key: &api::Digest,
    action: &api::ActionResult,
    blobs: [&Blob; 3],
) {
    checks::hit(channels[0].clone(), action_key, action).await;
    let [file, sidecar, late] = blobs;
    let mut left = client(channels[0].clone());
    let mut right = client(channels[1].clone());
    read(&mut right, None, file).await;
    read(&mut right, None, sidecar).await;
    read(&mut left, None, late).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires three real Linux voters and 1 GiB disposable scratch"]
async fn large_append_preserves_prepared_writes_and_cold_cross_router_reads() -> Result<()> {
    timeout(Duration::from_secs(210), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let space = rustix::fs::statvfs(root.path())?;
    assert!(
        space.f_bavail.saturating_mul(space.f_frsize) >= 1 << 30,
        "use disposable TMPDIR with at least 1 GiB free"
    );
    let voters = Voters::start(&root).await?;
    let [file, sidecar, late, stationary, during_copy] = evidence::corpus()?;
    assert!(sidecar.key < file.key && file.key < late.key);
    let action_key = Blob::new(23, 89);
    let action_digest = checks::digest(&action_key);
    let action = checks::action(&file, &sidecar);

    let volumes = [[0, 1, 2], [3, 4, 5]]
        .map(|triple| triple.map(|slot| root.store(&format!("owner-{slot}")).unwrap()));
    let [sources, destinations] = volumes
        .each_ref()
        .map(|group| group.each_ref().map(|path| owner(&root, path, 0, false)));
    let original = sources.each_ref().map(|member| member.ready.address.port());
    let relay = gate::Gate::start(destinations[2].ready.address).await;
    let mut target = destinations
        .each_ref()
        .map(|member| member.ready.address.port());
    target[2] = relay.port;
    let source_pins = evidence::pins(&sources).await;
    let target_pins = evidence::pins(&destinations).await;
    let observed_groups = [(original, &source_pins), (target, &target_pins)];
    assert!(source_pins.iter().all(|pin| !target_pins.contains(pin)));

    let config = root.path().join("large.conf");
    let original_bootstrap = enroll(&config, &voters, original)?;
    let spools = ["router-a", "router-b", "coordinator"]
        .map(|slot| root.store(slot).unwrap().canonicalize().unwrap());
    let routers = [0, 1].map(|i| router(&root, &config, &spools[i], 0).expect("start router"));
    let addresses = routers.each_ref().map(|service| service.ready.address);
    assert_ne!(addresses[0], addresses[1]);
    let channels = connect_pair(&routers).await;
    for channel in &channels {
        checks::limits(channel.clone()).await;
    }

    write(&mut client(channels[0].clone()), &file).await;
    write(&mut client(channels[0].clone()), &sidecar).await;
    checks::publish(channels[1].clone(), &action_digest, &action).await;
    checks::hit(channels[0].clone(), &action_digest, &action).await;
    read(&mut client(channels[1].clone()), None, &file).await;

    let (active, idle) = evidence::placement(&config, 1, &[original], None, 2)?;
    assert_eq!(idle, None);
    let old_cut = Cut::read(&voters)?;
    old_cut.check(
        &[&file, &sidecar],
        None,
        &[&action_key],
        &original_bootstrap,
    )?;

    let prepared = process::run_with_limit(
        &mut append("quorum-prepare", &config, "1", target),
        START,
        CAPTURE,
    )?;
    let (pending, idle) = evidence::placement(&config, 1, &[original], Some(target), 2)?;
    assert_eq!(idle, None);
    assert!(pending > active);
    assert_eq!(
        String::from_utf8(prepared)?.trim(),
        format!("state=copying generation=1 weight=1 revision={pending}")
    );

    evidence::observe(&config, pending, observed_groups, true, None)?;

    // There is no copy worker yet. Verify the earlier action and its file
    // through the preexisting router channels while the target is still empty.
    for (member, pin) in destinations.iter().zip(&target_pins) {
        checks::owner_inventory(connect(member.ready.address).await, pin, None).await;
    }
    checks::hit(channels[0].clone(), &action_digest, &action).await;
    read(&mut client(channels[1].clone()), None, &file).await;
    status(&mut client(channels[1].clone()), None, &file, true).await;
    status(&mut client(channels[1].clone()), None, &late, false).await;

    // Submit one moving sealed write and one stationary write from independent
    // routers in the same prepared epoch, before the copy worker can publish.
    let mut left = client(channels[0].clone());
    let mut right = client(channels[1].clone());
    tokio::join!(write(&mut left, &late), write(&mut right, &stationary));
    status(&mut right, None, &late, true).await;
    read(&mut left, None, &stationary).await;
    for (member, pin) in destinations.iter().zip(&target_pins) {
        let channel = connect(member.ready.address).await;
        checks::owner_inventory(channel.clone(), pin, Some(&late)).await;
        read(&mut client(channel), Some(pin), &late).await;
    }
    for (member, pin) in sources.iter().zip(&source_pins) {
        let mut direct = client(connect(member.ready.address).await);
        read(&mut direct, Some(pin), &late).await;
        read(&mut direct, Some(pin), &stationary).await;
    }
    drop((left, right));
    assert_eq!(
        evidence::placement(&config, 1, &[original], Some(target), 4)?,
        (pending, None)
    );
    let pending_cut = Cut::read(&voters)?;
    assert!(pending_cut.publication_revision(&late) > pending);
    assert!(pending_cut.publication_revision(&stationary) > pending);

    // The relay is last in the target triple. Let the ordered sidecar copy
    // through, then hold the next payload write before it reaches that owner.
    let (sidecar_sent, release_sidecar) = relay.arm();
    let interrupted = child::Managed::start(
        root.path(),
        "interrupted-append",
        append("quorum-grow", &config, "1", target).env("FORGE_CLUSTER_SPOOL_DIR", &spools[2]),
    );
    let unreachable = |stage: &str| -> ! {
        panic!(
            "{stage} copy never reached the relay: {:?}",
            interrupted.output()
        );
    };
    assert_eq!(
        timeout(START, sidecar_sent)
            .await
            .unwrap_or_else(|_| unreachable("sidecar"))?,
        gate::WriteKind::Stream
    );
    let (file_sent, hold_file) = relay.arm();
    release_sidecar.send(()).expect("release sidecar copy");
    assert_eq!(
        timeout(START, file_sent)
            .await
            .unwrap_or_else(|_| unreachable("large file"))?,
        gate::WriteKind::Stream
    );

    let mut writer = client(channels[1].clone());
    timeout(Duration::from_secs(3), write(&mut writer, &during_copy))
        .await
        .expect("stationary write acknowledged while the large copy is held");
    assert!(
        !hold_file.is_closed(),
        "large upload stopped waiting before the acknowledgement"
    );
    interrupted.kill().await;
    drop(hold_file);
    assert!(
        interrupted.output().0.is_empty(),
        "interrupted worker claimed success"
    );
    drop(interrupted);

    let (still_pending, claim) = evidence::placement(&config, 1, &[original], Some(target), 5)?;
    assert_eq!(still_pending, pending);
    let claim = claim.expect("interrupted worker claim");
    assert!(claim > pending);
    let interrupted_cut = Cut::read(&voters)?;
    assert_eq!(interrupted_cut.config(), pending_cut.config());
    assert!(interrupted_cut.publication_revision(&during_copy) > claim);
    let mut other = client(channels[0].clone());
    read(&mut other, None, &during_copy).await;
    for (member, pin) in destinations[..2].iter().zip(&target_pins) {
        let mut direct = client(connect(member.ready.address).await);
        status(&mut direct, Some(pin), &file, true).await;
    }
    let channel = connect(destinations[2].ready.address).await;
    evidence::inventory(channel, &target_pins[2], &[&sidecar, &late]).await;

    let grown = process::run_with_limit(
        append("quorum-resume", &config, "1", target)
            .arg(claim.to_string())
            .env("FORGE_CLUSTER_SPOOL_DIR", &spools[2]),
        Duration::from_secs(65),
        CAPTURE,
    )?;
    evidence::coverage(&grown, file.size + sidecar.size + late.size)?;
    let (committed, worker) = evidence::placement(&config, 2, &[original, target], None, 5)?;
    assert!(committed > interrupted_cut.publication_revision(&during_copy));
    assert_eq!(worker, None);
    let after = Cut::read(&voters)?;
    for blob in [&file, &sidecar] {
        assert_eq!(old_cut.receipt(blob), after.receipt(blob));
    }
    for blob in [&late, &stationary] {
        assert_eq!(pending_cut.receipt(blob), after.receipt(blob));
    }
    assert_eq!(
        interrupted_cut.receipt(&during_copy),
        after.receipt(&during_copy)
    );
    assert_eq!(old_cut.action(&action_key), after.action(&action_key));
    read(&mut other, None, &during_copy).await;
    drop((writer, other));
    let moving = [&file, &sidecar, &late];
    for (member, pin) in destinations.iter().zip(&target_pins) {
        let channel = connect(member.ready.address).await;
        evidence::inventory(channel.clone(), pin, &moving).await;
        let mut direct = client(channel);
        for blob in moving {
            read(&mut direct, Some(pin), blob).await;
        }
    }

    evidence::observe(&config, committed, observed_groups, false, None)?;
    let [left, offlined, right] = destinations;
    stop(offlined).await?;
    evidence::observe(&config, committed, observed_groups, false, Some(target[1]))?;
    assert_eq!(bootstrap(&config)?, original_bootstrap);

    let middle = owner(&root, &volumes[1][1], target[1], true);
    assert_eq!(middle.ready.address.port(), target[1]);
    let destinations = [left, middle, right];
    assert_eq!(evidence::pins(&destinations).await, target_pins);
    evidence::observe(&config, committed, observed_groups, false, None)?;
    assert_eq!(
        Cut::read(&voters)?,
        after,
        "owner observations changed the catalog"
    );

    // Prove the original live routers use the installed target, with all
    // three former sources gone and no router RAM configured.
    for member in sources {
        stop(member).await?;
    }
    moving_outputs(&channels, &action_digest, &action, moving).await;
    drop(channels);
    for router in routers {
        stop(router).await?;
    }
    released(&spools)?;
    assert_eq!(bootstrap(&config)?, original_bootstrap);

    // Reopen the original pins to exercise cold startup with a healthy
    // roster, then remove them again before the cold clients fetch bytes.
    let reopened =
        std::array::from_fn::<_, 3, _>(|i| owner(&root, &volumes[0][i], original[i], true));
    assert_eq!(evidence::pins(&reopened).await, source_pins);
    for (member, pin) in reopened.iter().zip(&source_pins) {
        let mut direct = client(connect(member.ready.address).await);
        read(&mut direct, Some(pin), &during_copy).await;
    }
    let restarted = [0, 1]
        .map(|i| router(&root, &config, &spools[i], addresses[i].port()).expect("reopen router"));
    let cold = connect_pair(&restarted).await;
    let mut cold_reader = client(cold[0].clone());
    read(&mut cold_reader, None, &stationary).await;
    read(&mut cold_reader, None, &during_copy).await;
    drop(cold_reader);
    for member in reopened {
        stop(member).await?;
    }
    moving_outputs(&cold, &action_digest, &action, moving).await;
    assert_eq!(
        evidence::placement(&config, 2, &[original, target], None, 5)?,
        (committed, None)
    );
    assert_eq!(
        Cut::read(&voters)?,
        after,
        "read and restart changed catalog rows"
    );
    assert_eq!(bootstrap(&config)?, original_bootstrap);
    drop(cold);
    for router in restarted {
        stop(router).await?;
    }
    for member in destinations {
        stop(member).await?;
    }
    released(&spools)?;
    voters.stop().await;
    Ok(())
}
