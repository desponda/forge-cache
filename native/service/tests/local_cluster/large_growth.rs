//! Linux opt-in drill with six dedicated owners and disposable spool storage.
//! cargo test --offline --locked --test local_cluster supervised_large_live_append -- --ignored

use super::super::process::Process;
use super::super::{
    Launch, PORT_FIXTURE, START, Service, TestRoot, address, closed, ready, request, reserve, wire,
};
use super::{cli, connect_once, run};
use std::{fs, path::Path, process::Command, time::Duration};
use tokio::time::timeout;
use tonic::{
    metadata::{Ascii, MetadataValue},
    transport::Channel,
};
use wire::forge::migration::v1::{ListRequest, migration_client::MigrationClient};

#[allow(dead_code)]
#[path = "../live_growth/gate.rs"]
mod gate;
#[allow(dead_code)]
#[path = "../../examples/prefill-load/oracle.rs"]
mod oracle;
#[allow(clippy::duplicate_mod)]
#[path = "../large_two_ack/protocol.rs"]
mod protocol;

use protocol::Blob;

const SIZE: usize = (16 << 20) + 37;
const QUOTA: &str = "67108864";
const MIGRATION: Duration = Duration::from_secs(75);
const INVENTORY: &str = "x-forge-large-inventory-v1";
type Pin = MetadataValue<Ascii>;

fn command(launch: &Launch, cache: &Path, spool: &Path, ports: [u16; 4], strict: bool) -> Command {
    let mut command = launch.command(cache, ports, strict);
    command
        .env("FORGE_MAX_BYTES", QUOTA)
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_SPOOL_DIR", spool);
    if !strict {
        command.env("FORGE_LOCAL_CREATE_NEW", "1");
    }
    command
}

async fn inventory(channel: Channel, pin: &Pin, blobs: &[&Blob]) {
    let mut query = request(ListRequest::default());
    query.metadata_mut().insert(
        "x-forge-static-replica-v1",
        format!("large-v1.{}", pin.to_str().unwrap())
            .parse()
            .unwrap(),
    );
    query
        .metadata_mut()
        .insert(INVENTORY, Pin::from_static("1"));
    let page = MigrationClient::new(channel)
        .max_decoding_message_size(8192)
        .list_cas(query)
        .await
        .expect("pinned large inventory page");
    assert_eq!(page.metadata().get(INVENTORY), Some(&Pin::from_static("1")));

    let page = page.into_inner();
    assert!(!page.more);
    let mut expected: Vec<_> = blobs
        .iter()
        .map(|blob| (blob.key.to_vec(), blob.size as u64))
        .collect();
    expected.sort_unstable();
    let actual: Vec<_> = page
        .entries
        .into_iter()
        .map(|entry| (entry.digest, entry.size))
        .collect();
    assert_eq!(actual, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "manual Linux drill with six dedicated large owners and spool storage"]
async fn supervised_large_live_append() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(180), exercise())
        .await
        .expect("supervised large growth deadline");
}

async fn exercise() {
    let moved = Blob::new(75, SIZE);
    let retained = Blob::new(1, 97);
    let concurrent = Blob::new(2, 97);
    let next = oracle::Placement::initial(1).unwrap().append(1).unwrap();
    assert_eq!(next.route(&moved.key), 1);
    assert_eq!(next.route(&retained.key), 0);
    assert_eq!(next.route(&concurrent.key), 0);

    let root = TestRoot::new().unwrap();
    let cache = root.path().join("large cache");
    let actions = cache.join("actions");
    let spool = root.store("large-spool").unwrap().canonicalize().unwrap();
    let (held, ports) = reserve();
    let [router_port, a, b, c] = ports;
    let external: [Service; 3] = std::array::from_fn(|slot| {
        let dir = root.store(&format!("external-{slot}")).unwrap();
        let mut command = root.owner(&dir, 0);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", QUOTA)
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(command, START)
            .expect("start external large owner")
    });
    let [_, e, f] = external.each_ref().map(|owner| owner.ready.address.port());
    let gate = gate::Gate::start(external[0].ready.address).await;
    let d = gate.port;
    drop(held);

    let mut fresh = Launch::new(&root, "large-growth-fresh");
    let serving = ready(&root, command(&fresh, &cache, &spool, ports, false), ports);
    let mut client = protocol::client(connect_once(router_port).await);
    protocol::write(&mut client, &moved).await;
    protocol::status(&mut client, None, &moved, true).await;
    protocol::write(&mut client, &retained).await;

    let mut base_pins = Vec::with_capacity(3);
    for port in [a, b, c] {
        let channel = protocol::connect(address(port)).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(!base_pins.contains(&pin), "base member identity reused");
        inventory(channel, &pin, &[&moved, &retained]).await;
        base_pins.push(pin);
    }
    let mut added_pins = Vec::with_capacity(3);
    for owner in &external {
        let channel = protocol::connect(owner.ready.address).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        assert!(
            !base_pins.contains(&pin) && !added_pins.contains(&pin),
            "appended member identity reused"
        );
        inventory(channel, &pin, &[]).await;
        added_pins.push(pin);
    }

    let membership = actions.join("members.v1");
    let old_members = fs::read(&membership).unwrap();
    let (arrived, release) = gate.arm();
    let mut grow = cli(&actions, "grow-live");
    grow.args(["1", "1"]).arg(format!("{d},{e},{f}"));
    let migration = run(&root, grow, MIGRATION);
    tokio::pin!(migration);
    tokio::select! {
        result = &mut migration => panic!("growth exited before dispatching the large copy: {result}"),
        event = timeout(Duration::from_secs(45), arrived) => {
            assert_eq!(event.expect("copy dispatch deadline").expect("destination gate"), gate::WriteKind::Stream);
        }
    }

    // The inventory page is already fixed when the owner gate sees the copy.
    // Exercise the same HTTP/2 connection while generation 1 is still durable.
    timeout(Duration::from_secs(3), async {
        protocol::read(&mut client, None, &retained).await;
        protocol::write(&mut client, &concurrent).await;
    })
    .await
    .expect("retained traffic while destination is held");
    assert_eq!(fs::read(&membership).unwrap(), old_members);
    release
        .send(())
        .expect("destination must still hold the copy");
    let report = migration.await;
    assert_eq!(
        report.trim_end(),
        format!("generation=2 scanned=2 moved=1 bytes={SIZE} writes=3 actions=0")
    );

    let committed_members = fs::read(&membership).unwrap();
    assert_ne!(committed_members, old_members);
    for blob in [&moved, &retained, &concurrent] {
        protocol::read(&mut client, None, blob).await;
    }
    drop(client);
    fresh.stop(serving).await;
    ports.into_iter().for_each(closed);

    // Read every destination directly while the original triple is down.
    for (owner, pin) in external.iter().zip(&added_pins) {
        let channel = protocol::connect(owner.ready.address).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        inventory(channel.clone(), pin, &[&moved]).await;
        protocol::read(&mut protocol::client(channel), Some(pin), &moved).await;
    }

    let mut reopened = Launch::new(&root, "large-growth-reopen");
    let serving = ready(
        &root,
        command(&reopened, &cache, &spool, ports, true),
        ports,
    );
    assert_eq!(fs::read(&membership).unwrap(), committed_members);
    // A stale command checks the reopened serving generation through the
    // control socket. The static inspect CLI does not load the large profile.
    let mut stale = cli(&actions, "grow-live");
    stale.args(["1", "1"]).arg(format!("{d},{e},{f}"));
    let mut stale = Process::start(&mut stale, root.path()).unwrap();
    let error = timeout(START, stale.wait())
        .await
        .expect("stale live append deadline")
        .expect_err("reopened authority accepted generation 1");
    assert!(
        error
            .to_string()
            .contains("expected generation differs from serving generation"),
        "{error}"
    );
    let mut client = protocol::client(connect_once(router_port).await);
    for blob in [&moved, &retained, &concurrent] {
        protocol::read(&mut client, None, blob).await;
    }
    for (port, pin) in [a, b, c].into_iter().zip(&base_pins) {
        let channel = protocol::connect(address(port)).await;
        protocol::owner_pin(channel.clone(), Some(pin)).await;
        let mut direct = protocol::client(channel);
        for blob in [&retained, &concurrent] {
            protocol::read(&mut direct, Some(pin), blob).await;
        }
    }
    drop(client);
    reopened.stop(serving).await;
    ports.into_iter().for_each(closed);
    assert!(spool.read_dir().unwrap().next().is_none());
}
