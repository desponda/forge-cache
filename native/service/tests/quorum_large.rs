//! Fixed-roster large two-copy catalog acceptance with real Linux voters.
//! Use O_TMPFILE-capable disposable TMPDIR with at least 1.5 GiB free.
//! Set FORGE_TEST_ETCD and FORGE_TEST_ETCDCTL to trusted absolute paths.
//! cargo test --offline --locked --manifest-path native/service/Cargo.toml --test quorum_large -- --ignored --test-threads=1
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "quorum_large/checks.rs"]
mod checks;
#[allow(dead_code)]
#[path = "quorum_pool/child.rs"]
mod child;
#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[path = "large_two_ack/protocol.rs"]
mod protocol;
#[allow(dead_code)]
mod support;
#[path = "quorum_large/voters.rs"]
mod voters;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use protocol::{Blob, client, connect, owner_pin};
use std::{fs, io::Read as _, path::Path, process::Command, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::metadata::{Ascii, MetadataValue};
use wire::build::bazel::remote::execution::v2 as api;

const START: Duration = Duration::from_secs(15);
const RPC: Duration = Duration::from_secs(35);
const CAPTURE: usize = 8192;
const BOOTSTRAP_MAX: u64 = 4096;
const MAX_FILE: usize = 128 << 20;
const COMPANION: usize = 97;
type Pin = MetadataValue<Ascii>;

fn service(verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(verb);
    command
}

fn owner(root: &TestRoot, volume: &Path, port: u16, strict: bool) -> Service {
    let mut command = root.owner(volume, port);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", "1")
        .env("FORGE_MAX_BYTES", (160 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if strict { "1" } else { "0" },
        );
    root.start(command, START)
        .expect("start dedicated large owner")
}

fn router(root: &TestRoot, config: &Path, port: u16, spool: &Path) -> Service {
    let mut command = router_command(config, port);
    command.env("FORGE_CLUSTER_SPOOL_DIR", spool);
    root.start(command, START)
        .expect("start large quorum router")
}

fn router_command(config: &Path, port: u16) -> Command {
    let mut command = service("quorum-router");
    command.arg(config).arg(port.to_string());
    command
}

fn enroll(verb: &str, config: &Path, voters: [u16; 3], groups: [[u16; 3]; 2]) -> Command {
    let triple = |ports: [u16; 3]| ports.map(|p| p.to_string()).join(",");
    let mut command = service(verb);
    command
        .arg(config)
        .arg(triple(voters))
        .args(groups.map(triple));
    command
}

fn bootstrap_bytes(path: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .expect("durable bootstrap")
        .take(BOOTSTRAP_MAX + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(!bytes.is_empty() && bytes.len() as u64 <= BOOTSTRAP_MAX);
    bytes
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(START))
        .await
        .expect("join fixture stop")
        .expect("reap fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

fn empty_spools(spools: &[std::path::PathBuf; 2]) {
    for spool in spools {
        assert!(fs::read_dir(spool).unwrap().next().is_none(), "{spool:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl and 1.5 GiB disposable Linux scratch"]
async fn fixed_large_quorum_preserves_a_max_file_and_exact_shared_action() {
    timeout(Duration::from_secs(240), exercise())
        .await
        .expect("fixed-roster large quorum fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let space = rustix::fs::statvfs(root.path()).expect("measure disposable TMPDIR");
    assert!(
        space.f_bavail.saturating_mul(space.f_frsize) >= 1536 << 20,
        "set TMPDIR to a disposable O_TMPFILE-capable Linux volume with at least 1.5 GiB free"
    );
    let voters = voters::Voters::start(&root).await;
    let files = [Blob::new(75, MAX_FILE), Blob::new(1, COMPANION)];
    let [file, sidecar] = files.each_ref();
    assert_eq!(
        checks::digest(file).hash,
        "544dc04c22c02e0234e33a1bc7ce2c1f9ec793e6dcad8556e575f0590d856d86"
    );
    assert_eq!(
        checks::digest(sidecar).hash,
        "ebce63001090b3359667c051e56447eb8d3f497e9fc74a9ae259705301d73dee"
    );
    // With two initial groups the low bucket bit selects the triple.
    assert_eq!(files.each_ref().map(|blob| blob.key[0] & 1), [0, 1]);
    let action_key = checks::digest(&Blob::new(12, 83));
    let result = checks::action(file, sidecar);
    let volumes = [[0, 1, 2], [3, 4, 5]]
        .map(|group| group.map(|i| root.store(&format!("owner-{i}")).unwrap()));
    let owners = volumes.each_ref().map(|group| {
        group
            .each_ref()
            .map(|volume| owner(&root, volume, 0, false))
    });
    let groups = owners
        .each_ref()
        .map(|group| group.each_ref().map(|owner| owner.ready.address.port()));
    let mut pin_roster = Vec::with_capacity(6);
    for member in owners.iter().flatten() {
        let channel = connect(member.ready.address).await;
        let pin = owner_pin(channel.clone(), None).await;
        assert!(
            !pin_roster.contains(&pin),
            "reuse of a large member identity"
        );
        checks::owner_inventory(channel, &pin, None).await;
        pin_roster.push(pin);
    }

    // Exercise the standard bootstrap against live, pinned large owners.
    // Reusing these voters for large init also detects stray standard metadata.
    let standard = root.path().join("standard.conf");
    let refusal = process::output(
        &mut enroll("quorum-init", &standard, voters.ports, groups),
        START,
        CAPTURE,
    )
    .expect("standard bootstrap refusal deadline");
    assert_eq!(refusal.status.code(), Some(1), "{refusal:?}");
    assert!(refusal.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&refusal.stderr).contains("expected a standard storage member"),
        "{refusal:?}"
    );
    assert!(!standard.try_exists().unwrap());

    let config = root.path().join("large.conf");
    let initialized = process::output(
        &mut enroll("quorum-init-large", &config, voters.ports, groups),
        START,
        CAPTURE,
    )
    .expect("large bootstrap deadline");
    assert!(initialized.status.success(), "{initialized:?}");
    assert!(initialized.stdout.is_empty(), "{initialized:?}");
    let bootstrap = bootstrap_bytes(&config);
    let refused = root.start(router_command(&config, 0), START);
    let Err(refused) = refused else {
        panic!("large bootstrap reached readiness without a spool");
    };
    assert!(refused.cleanup_error.is_none(), "{refused}");
    let exit = refused.exit.expect("large router refusal before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stdout.is_empty(), "{exit:?}");
    let spools = [0, 1].map(|slot| {
        root.store(&format!("spool-{slot}"))
            .unwrap()
            .canonicalize()
            .unwrap()
    });
    let routers = spools
        .each_ref()
        .map(|spool| router(&root, &config, 0, spool));
    let addresses = routers.each_ref().map(|router| router.ready.address);
    assert_ne!(addresses[0], addresses[1]);

    let left = connect(addresses[0]).await;
    let right = connect(addresses[1]).await;
    for channel in [&left, &right] {
        checks::limits(channel.clone()).await;
    }
    checks::missing(right.clone(), &files, false).await;
    protocol::status(&mut client(right.clone()), None, file, false).await;
    checks::over_limit(left.clone(), file).await;
    protocol::write(&mut client(left.clone()), file).await;
    protocol::write(&mut client(right.clone()), sidecar).await;
    checks::missing(right.clone(), &files, true).await;
    protocol::status(&mut client(right.clone()), None, file, true).await;
    protocol::status(&mut client(left.clone()), None, sidecar, true).await;

    checks::publish(right.clone(), &action_key, &result).await;
    checks::hit(left.clone(), &action_key, &result).await;
    checks::range(right.clone(), file).await;
    let before = checks::ledger(&config, groups, &files, &action_key, &result);
    drop((left, right));

    for router in routers {
        stop(router).await;
    }
    empty_spools(&spools);
    for member in owners.into_iter().flatten() {
        stop(member).await;
    }
    assert_eq!(bootstrap_bytes(&config), bootstrap);

    // The quorum-router command always consumes an existing bootstrap.
    // Strict store reopening applies to the original owner volumes.
    let owners = std::array::from_fn::<_, 2, _>(|group| {
        std::array::from_fn::<_, 3, _>(|slot| {
            owner(&root, &volumes[group][slot], groups[group][slot], true)
        })
    });
    let routers =
        std::array::from_fn::<_, 2, _>(|i| router(&root, &config, addresses[i].port(), &spools[i]));
    assert_eq!(
        routers.each_ref().map(|router| router.ready.address),
        addresses
    );
    assert_eq!(bootstrap_bytes(&config), bootstrap);
    let left = connect(addresses[0]).await;
    let right = connect(addresses[1]).await;
    for channel in [&left, &right] {
        checks::hit(channel.clone(), &action_key, &result).await;
        checks::missing(channel.clone(), &files, true).await;
        let mut stream = client(channel.clone());
        for blob in &files {
            protocol::status(&mut stream, None, blob, true).await;
        }
    }
    checks::range(right.clone(), file).await;
    protocol::read(&mut client(left.clone()), None, file).await;
    protocol::read(&mut client(right.clone()), None, sidecar).await;
    drop((left, right));

    let after = checks::ledger(&config, groups, &files, &action_key, &result);
    assert_eq!(after, before, "reopen changed the published rows");
    for router in routers {
        stop(router).await;
    }
    empty_spools(&spools);

    // With both routers stopped, each direct proof must come from that
    // exact pinned volume. The other triple must have no row for the blob.
    for (group, members) in owners.iter().enumerate() {
        for (slot, member) in members.iter().enumerate() {
            let pin = &pin_roster[3 * group + slot];
            let channel = connect(member.ready.address).await;
            owner_pin(channel.clone(), Some(pin)).await;
            checks::owner_inventory(channel.clone(), pin, Some(&files[group])).await;
            let mut direct = client(channel);
            protocol::status(&mut direct, Some(pin), &files[group], true).await;
            protocol::status(&mut direct, Some(pin), &files[1 - group], false).await;
            protocol::read(&mut direct, Some(pin), &files[group]).await;
        }
    }
    for member in owners.into_iter().flatten() {
        stop(member).await;
    }
    voters.stop().await;
}
