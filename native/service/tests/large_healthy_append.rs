//! Exercise weighted online growth of a local large two-ack authority on loopback.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "large_healthy_append/control.rs"]
mod control;
#[allow(dead_code)]
#[path = "large_two_ack/ledger.rs"]
mod ledger;
#[allow(dead_code)]
#[path = "../examples/prefill-load/oracle.rs"]
mod oracle;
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
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::SocketAddrV4,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    time::Duration,
};
use support::{Service, TestRoot};
use tonic::metadata::{Ascii, MetadataValue};

const START: Duration = Duration::from_secs(10);
const LARGE: usize = (16 << 20) + 37;
const WEIGHT: u16 = 2;

type Pin = MetadataValue<Ascii>;

struct Member {
    dir: PathBuf,
    address: SocketAddrV4,
    pin: Pin,
    process: Option<Service>,
}

impl Member {
    async fn enroll(root: &TestRoot, slot: usize) -> Self {
        let dir = root.store(&format!("owner-{slot}")).unwrap();
        let process = start_owner(root, &dir, 0);
        let address = process.ready.address;
        let pin = owner_pin(connect(address).await, None).await;
        Self {
            dir,
            address,
            pin,
            process: Some(process),
        }
    }

    fn crash(&mut self) {
        let exit = self.process.take().unwrap().crash(START).unwrap();
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    }

    async fn reopen(&mut self, root: &TestRoot) {
        assert!(self.process.is_none());
        let process = start_owner(root, &self.dir, self.address.port());
        assert_eq!(process.ready.address, self.address);
        owner_pin(connect(self.address).await, Some(&self.pin)).await;
        self.process = Some(process);
    }

    async fn check(&self, blob: &Blob, present: bool) {
        assert!(self.process.is_some());
        let mut direct = client(connect(self.address).await);
        status(&mut direct, Some(&self.pin), blob, present).await;
        if present {
            read(&mut direct, Some(&self.pin), blob).await;
        }
    }
}

fn start_owner(root: &TestRoot, dir: &Path, port: u16) -> Service {
    let mut command = root.owner(dir, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if port == 0 { "0" } else { "1" },
        );
    root.start(command, START)
        .expect("start pinned large owner")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("gracefully reap service");
    assert!(exit.status.success(), "{exit:?}");
}

fn placement(dir: &Path) -> [Vec<u8>; 2] {
    assert!(!dir.join("members.serving.pending").exists());
    ["placement.v1", "members.v1"].map(|name| fs::read(dir.join(name)).unwrap())
}

fn receipt(dir: &Path) -> (u64, [u8; 32]) {
    forge_service::store::Store::open_existing(dir, 16 << 20, 1024, 4096)
        .unwrap()
        .placement_receipt()
        .unwrap()
        .expect("published authority receipt")
}

fn corpus() -> (Blob, Blob, Blob) {
    let before = oracle::Placement::initial(1).unwrap();
    let after = before.append(WEIGHT).unwrap();
    let mut moving = (1..=16)
        .map(|seed| Blob::new(seed, LARGE + seed as usize))
        .filter(|blob| {
            assert_eq!(before.route(&blob.key), 0);
            after.route(&blob.key) == 1
        });
    let first = moving
        .next()
        .expect("large fixture assigned to appended group");
    let late = moving
        .next()
        .expect("distinct late fixture assigned to appended group");
    let retained = (1..=64)
        .map(|seed| Blob::new(seed, 37))
        .find(|blob| after.route(&blob.key) == 0)
        .expect("small fixture retained on original group");
    assert_ne!(first.key, late.key);
    (first, retained, late)
}

async fn exercise() {
    let (moving, retained, late) = corpus();
    let root = TestRoot::new().unwrap();
    let dir = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let mut members = Vec::with_capacity(6);
    for slot in 0..6 {
        let member = Member::enroll(&root, slot).await;
        assert!(members.iter().all(|other: &Member| other.pin != member.pin));
        members.push(member);
    }
    let (old, new) = members.split_at_mut(3);
    let ports = [&*old, &*new].map(|group| std::array::from_fn(|slot| group[slot].address.port()));
    let start = |port, groups: &[[u16; 3]]| {
        let mut command = root.router(&dir, port, groups);
        command
            .env("TOKIO_WORKER_THREADS", "2")
            .env("FORGE_CLUSTER_SPOOL_DIR", &spool)
            .env("FORGE_MIRROR_ACKS", "2")
            .env(
                "FORGE_REQUIRE_EXISTING_STORE",
                if port == 0 { "0" } else { "1" },
            );
        root.start(command, START)
            .expect("start local two-ack authority")
    };

    let authority = start(0, &ports[..1]);
    let address = authority.ready.address;
    let initial = placement(&dir);
    let mut routed = client(connect(address).await);
    write(&mut routed, &retained).await;

    old[2].crash();
    write(&mut routed, &moving).await;
    status(&mut routed, None, &moving, true).await;
    read(&mut routed, None, &moving).await;
    // Completion with the third owner offline depends on the exact repair ticket.
    let old_debt = [(1, moving.size as u64)];
    control::wait_debt(&root, &dir, 1, &old_debt, None).await;
    control::refuse_growth(&root, &dir, ports[1]).await;
    assert_eq!(placement(&dir), initial);
    control::wait_debt(&root, &dir, 1, &old_debt, None).await;
    for member in &*new {
        member.check(&moving, false).await;
    }

    old[2].reopen(&root).await;
    control::wait_debt(&root, &dir, 1, &[(0, 0)], Some(&old_debt)).await;
    for member in &*old {
        member.check(&moving, true).await;
    }

    // Keep this client and the original authority process alive through cutover.
    control::append(&root, &dir, ports[1], moving.size).await;
    let committed = placement(&dir);
    assert_eq!(committed[0], initial[0]);
    assert_ne!(committed[1], initial[1]);
    control::wait_debt(&root, &dir, 2, &[(0, 0), (0, 0)], None).await;
    for blob in [&moving, &retained] {
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
    }
    for member in &*new {
        member.check(&moving, true).await;
        member.check(&retained, false).await;
    }

    drop(routed);
    stop(authority);
    let fingerprint: [u8; 32] = Sha256::digest(&committed[1]).into();
    assert_eq!(receipt(&dir), (2, fingerprint));
    ledger::check_disk(&root, &dir, &[]);

    let authority = start(address.port(), &ports);
    assert_eq!(authority.ready.address, address);
    assert_eq!(placement(&dir), committed);
    let mut routed = client(connect(address).await);
    for blob in [&moving, &retained] {
        status(&mut routed, None, blob, true).await;
        read(&mut routed, None, blob).await;
    }

    new[2].crash();
    write(&mut routed, &late).await;
    status(&mut routed, None, &late, true).await;
    read(&mut routed, None, &late).await;
    let new_debt = [(0, 0), (1, late.size as u64)];
    control::wait_debt(&root, &dir, 2, &new_debt, None).await;
    for member in &new[..2] {
        member.check(&late, true).await;
    }
    for member in &*old {
        member.check(&late, false).await;
    }

    // Inspect the exact persisted generation-2 ticket on a stopped index,
    // then verify it still authorizes status while the same owner is absent.
    drop(routed);
    stop(authority);
    assert_eq!(placement(&dir), committed);
    ledger::check_disk(&root, &dir, &[&late]);
    let authority = start(address.port(), &ports);
    assert_eq!(authority.ready.address, address);
    let mut routed = client(connect(address).await);
    control::wait_debt(&root, &dir, 2, &new_debt, None).await;
    status(&mut routed, None, &late, true).await;
    read(&mut routed, None, &late).await;

    new[2].reopen(&root).await;
    control::wait_debt(&root, &dir, 2, &[(0, 0), (0, 0)], Some(&new_debt)).await;
    for member in &*new {
        member.check(&late, true).await;
    }

    drop(routed);
    stop(authority);
    assert_eq!(placement(&dir), committed);
    assert_eq!(receipt(&dir), (2, fingerprint));
    ledger::check_disk(&root, &dir, &[]);
    assert!(fs::read_dir(&spool).unwrap().next().is_none());
    for member in members {
        stop(member.process.unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_two_ack_growth_requires_repair_and_preserves_two_ack_after_cutover() {
    tokio::time::timeout(Duration::from_secs(240), exercise())
        .await
        .expect("large online append fixture deadline");
}
