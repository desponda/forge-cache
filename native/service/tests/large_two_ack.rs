//! Recover acknowledged large CAS writes and their repair debt on loopback.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "large_two_ack/ledger.rs"]
mod ledger;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use protocol::{Blob, client, connect, owner_pin, read, status, write};
use std::{
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};

const START: Duration = Duration::from_secs(10);
const LARGE: usize = (16 << 20) + 37;
const MAX: usize = 128 << 20;

fn owner(root: &TestRoot, dir: &Path, port: u16, max_bytes: usize) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", max_bytes.to_string())
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if port == 0 { "0" } else { "1" },
        );
    root.start(command, START)
        .expect("start pinned large owner")
}

fn router(
    root: &TestRoot,
    dir: &Path,
    spool: &Path,
    port: u16,
    owners: [u16; 3],
    acks: &str,
) -> Command {
    let mut command = root.router(dir, port, &[owners]);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool)
        .env("FORGE_MIRROR_ACKS", acks)
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if port == 0 { "0" } else { "1" },
        );
    command
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("gracefully reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn crash(mut service: Service) {
    let exit = service.crash(START).expect("SIGKILL and reap service");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

fn placement(dir: &Path) -> [Vec<u8>; 2] {
    ["placement.v1", "members.v1"].map(|name| fs::read(dir.join(name)).expect("placement evidence"))
}

async fn exercise(first_size: usize) {
    let root = TestRoot::new().unwrap();
    let actions = root.store("actions").unwrap();
    let spool = root.store("spool").unwrap().canonicalize().unwrap();
    let dirs: [PathBuf; 3] =
        std::array::from_fn(|slot| root.store(&format!("owner-{slot}")).unwrap());
    let max_bytes = if first_size == MAX {
        192 << 20
    } else {
        64 << 20
    };
    let members = dirs.each_ref().map(|dir| owner(&root, dir, 0, max_bytes));
    let [first, second, third] = members;
    let addresses = [&first, &second, &third].map(|owner| owner.ready.address);
    let ports = addresses.map(|addr| addr.port());
    let pins = [
        owner_pin(connect(addresses[0]).await, None).await,
        owner_pin(connect(addresses[1]).await, None).await,
        owner_pin(connect(addresses[2]).await, None).await,
    ];
    assert!(pins[0] != pins[1] && pins[0] != pins[2] && pins[1] != pins[2]);

    let start = |port, acks| {
        root.start(router(&root, &actions, &spool, port, ports, acks), START)
            .expect("start large authority")
    };
    let authority = start(0, "2");
    let address = authority.ready.address;
    let committed_placement = placement(&actions);
    let control = Blob::new(0, 37);
    let before = Blob::new(1, first_size);
    let after = Blob::new(2, LARGE + 1);
    let mut cas = client(connect(address).await);
    write(&mut cas, &control).await;
    status(&mut cas, None, &control, true).await;
    ledger::wait_for(&root, &actions, 0, &[], 0).await;

    // Use a real connection refusal. The owner's original volume stays
    // untouched until strict reopen, and it cannot receive either upload.
    crash(third);
    write(&mut cas, &before).await;
    status(&mut cas, None, &before, true).await;
    status(&mut cas, None, &control, false).await;
    ledger::wait_for(&root, &actions, 1, &[], before.size as u64).await;
    read(&mut cas, None, &before).await;
    drop(cas);
    crash(authority);

    let authority = start(address.port(), "2");
    assert_eq!(authority.ready.address, address);
    assert_eq!(placement(&actions), committed_placement);
    let mut cas = client(connect(address).await);
    ledger::wait_for(&root, &actions, 1, &[], before.size as u64).await;
    status(&mut cas, None, &before, true).await;
    read(&mut cas, None, &before).await;
    write(&mut cas, &after).await;
    status(&mut cas, None, &after, true).await;
    read(&mut cas, None, &after).await;
    let total = (before.size + after.size) as u64;
    ledger::wait_for(&root, &actions, 2, &[], total).await;
    for slot in [0, 1] {
        let mut direct = client(connect(addresses[slot]).await);
        for blob in [&before, &after] {
            status(&mut direct, Some(&pins[slot]), blob, true).await;
        }
    }
    drop(cas);
    stop(authority);
    assert_eq!(placement(&actions), committed_placement);
    ledger::check_disk(&root, &actions, &[&before, &after]);

    // Bind the original third owner before the strict-policy attempt. All
    // three identities and volumes are now available, with two debts pending.
    let third = owner(&root, &dirs[2], ports[2], max_bytes);
    assert_eq!(third.ready.address, addresses[2]);
    owner_pin(connect(addresses[2]).await, Some(&pins[2])).await;
    let mut direct = client(connect(addresses[2]).await);
    for blob in [&before, &after] {
        status(&mut direct, Some(&pins[2]), blob, false).await;
    }
    drop(direct);
    let error = match root.start(
        router(&root, &actions, &spool, address.port(), ports, "3"),
        START,
    ) {
        Ok(service) => {
            stop(service);
            panic!("strict rollback accepted outstanding large repair obligations");
        }
        Err(error) => error,
    };
    assert!(error.cleanup_error.is_none(), "{error}");
    let exit = error
        .exit
        .expect("strict rollback must exit before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    assert!(
        exit.stderr
            .contains("large cluster cannot admit pending repairs"),
        "{exit:?}"
    );
    assert_eq!(placement(&actions), committed_placement);
    ledger::check_disk(&root, &actions, &[&before, &after]);

    let authority = start(address.port(), "2");
    ledger::wait_for(
        &root,
        &actions,
        0,
        &[(2, total), (1, before.size as u64), (1, after.size as u64)],
        0,
    )
    .await;
    stop(authority);
    ledger::check_disk(&root, &actions, &[]);
    assert_eq!(placement(&actions), committed_placement);
    assert!(fs::read_dir(&spool).unwrap().next().is_none());

    // Observe all replicas directly after a strict reopen of each store.
    [first, second, third].into_iter().for_each(stop);
    let owners =
        std::array::from_fn::<_, 3, _>(|slot| owner(&root, &dirs[slot], ports[slot], max_bytes));
    for (slot, service) in owners.iter().enumerate() {
        assert_eq!(service.ready.address, addresses[slot]);
        let direct = connect(addresses[slot]).await;
        owner_pin(direct.clone(), Some(&pins[slot])).await;
        let mut direct = client(direct);
        for blob in [&control, &before, &after] {
            status(&mut direct, Some(&pins[slot]), blob, true).await;
            read(&mut direct, Some(&pins[slot]), blob).await;
        }
    }

    let authority = start(address.port(), "3");
    assert_eq!(authority.ready.address, address);
    let mut cas = client(connect(address).await);
    for blob in [&before, &after] {
        status(&mut cas, None, blob, true).await;
        read(&mut cas, None, blob).await;
    }
    drop(cas);
    stop(authority);
    assert_eq!(placement(&actions), committed_placement);
    ledger::check_disk(&root, &actions, &[]);
    assert!(fs::read_dir(spool).unwrap().next().is_none());
    owners.into_iter().for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn acknowledged_large_writes_survive_authority_loss_and_strict_rollback() {
    tokio::time::timeout(Duration::from_secs(180), exercise(LARGE))
        .await
        .expect("large two-ack process fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual release drill for the 128 MiB scratch and replica path"]
async fn maximum_large_acknowledgement_survives_and_repairs() {
    tokio::time::timeout(Duration::from_secs(240), exercise(MAX))
        .await
        .expect("maximum large two-ack process fixture deadline");
}
