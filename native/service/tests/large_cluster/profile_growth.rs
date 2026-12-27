//! A reachable source must prove the inventory profile before live publication.
use super::*;
use crate::restart_ports::{release, reserve};
use std::process::Command;
use tonic::Response;
use wire::forge::migration::v1::{ListRequest, ListResponse, migration_client::MigrationClient};

const INVENTORY: &str = "x-forge-large-inventory-v1";
const WITNESS_BYTES: usize = 37;

fn inventory_owner(root: &TestRoot, name: &str, inventory: bool) -> Service {
    let dir = root.store(name).unwrap();
    let mut command = root.owner(&dir, 0);
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_LARGE_INVENTORY", if inventory { "1" } else { "0" });
    root.start(command, START).expect("start dedicated owner")
}

async fn inventory(
    channel: Channel,
    pin: &Pin,
    large_pin: bool,
    marker: bool,
) -> Result<Response<ListResponse>, tonic::Status> {
    let mut query = request(ListRequest::default(), large_pin.then_some(pin));
    if !large_pin {
        query.metadata_mut().insert(PIN_HEADER, pin.clone());
    }
    if marker {
        query
            .metadata_mut()
            .insert(INVENTORY, Pin::from_static("1"));
    }
    MigrationClient::new(channel)
        .max_decoding_message_size(8192)
        .list_cas(query)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_live_growth_refuses_a_reachable_source_without_inventory() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let spool = root.store("scratch").unwrap().canonicalize().unwrap();
    let sources: [Service; 3] =
        std::array::from_fn(|i| inventory_owner(&root, &format!("source-{i}"), i != 2));
    let destinations: [Service; 3] =
        std::array::from_fn(|i| inventory_owner(&root, &format!("destination-{i}"), true));
    let old = sources.each_ref().map(|owner| owner.ready.address.port());
    let [a, b, c] = destinations
        .each_ref()
        .map(|owner| owner.ready.address.port());
    let cluster = router(&root, &authority, &spool, 0, old, false);
    let channel = connect(cluster.ready.address).await;
    check_router_limit(channel.clone()).await;
    let mut client = Streams::new(channel);
    let digest = large_digest(WITNESS_BYTES);
    let blob = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
    let receipt = client
        .write(request(
            upload_frames(format!("uploads/growth-source/{blob}"), WITNESS_BYTES),
            None,
        ))
        .await
        .expect("fixed cluster must acknowledge all three owners")
        .into_inner();
    assert_eq!(receipt.committed_size, digest.size_bytes);

    let healthy = connect(sources[0].ready.address).await;
    let pin = owner_pin(healthy.clone(), None).await;
    let error = inventory(healthy.clone(), &pin, false, true)
        .await
        .expect_err("a raw standard pin cannot name the large source");
    assert_eq!(
        (error.code(), error.message()),
        (Code::Unavailable, "wrong storage member")
    );
    let error = inventory(healthy.clone(), &pin, true, false)
        .await
        .expect_err("the typed pin alone does not select the inventory protocol");
    assert_eq!(
        (error.code(), error.message()),
        (Code::FailedPrecondition, "inventory profile mismatch")
    );
    let mut witness = [0; WITNESS_BYTES];
    fill(0, &mut witness);
    let page = inventory(healthy, &pin, true, true).await.unwrap();
    assert_eq!(page.metadata().get(INVENTORY), Some(&Pin::from_static("1")));
    let page = page.into_inner();
    assert!(!page.more);
    assert_eq!(page.entries.len(), 1);
    assert_eq!(
        page.entries[0].digest.as_slice(),
        &<Sha256 as sha2::Digest>::digest(witness)[..]
    );
    assert_eq!(page.entries[0].size, WITNESS_BYTES as u64);

    let incapable = connect(sources[2].ready.address).await;
    let pin = owner_pin(incapable.clone(), None).await;
    check_presence(incapable.clone(), Some(&pin), &digest, true).await;
    assert_eq!(
        inventory(incapable, &pin, true, true)
            .await
            .unwrap_err()
            .code(),
        Code::Unimplemented,
    );

    let mut targets = Vec::with_capacity(3);
    for owner in &destinations {
        let channel = connect(owner.ready.address).await;
        let pin = owner_pin(channel.clone(), None).await;
        let page = inventory(channel.clone(), &pin, true, true).await.unwrap();
        assert_eq!(page.metadata().get(INVENTORY), Some(&Pin::from_static("1")));
        let page = page.into_inner();
        assert!(page.entries.is_empty() && !page.more);
        targets.push((channel, pin));
    }

    let names = ["placement.v1", "members.v1"];
    let before = names.map(|name| fs::read(authority.join(name)).unwrap());
    let mut grow = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    grow.env_clear()
        .arg("grow-live")
        .arg(&authority)
        .args(["1", "1"])
        .arg(format!("{a},{b},{c}"));
    let (_stdout, writer) = std::io::pipe().unwrap();
    let exit = root.start_report(grow, writer).unwrap().wait(RPC).unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(
        exit.stderr.contains("live growth refused")
            && exit
                .stderr
                .contains("live growth requires inventory on every owner")
            && exit.stderr.contains("FORGE_LARGE_INVENTORY=1"),
        "growth must reach the live authority and surface the absent source inventory: {exit:?}",
    );
    assert_eq!(
        names.map(|name| fs::read(authority.join(name)).unwrap()),
        before
    );
    for (channel, pin) in targets {
        check_presence(channel, Some(&pin), &digest, false).await;
    }
    read_exact(&mut client, None, &blob, 0, 0, WITNESS_BYTES).await;
    assert_empty_spool(&spool);

    drop(client);
    stop(cluster);
    let store =
        forge_service::store::Store::open_existing(&authority, 16 << 20, 1024, 4096).unwrap();
    assert_eq!(
        store
            .placement_receipt()
            .unwrap()
            .map(|(generation, _)| generation),
        Some(1),
    );
    sources.into_iter().chain(destinations).for_each(stop);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_lookup_verifier_is_required_on_responding_members_before_use() {
    let root = TestRoot::new().unwrap();
    let [offline_owner, router_listener] =
        reserve::<2>().expect("reserve the offline owner and restartable router ports");
    let owner = |name: &str, port: u16, verify: bool| {
        let dir = root.store(name).unwrap();
        let mut command = root.owner(&dir, port);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_LOCAL_VERIFY", if verify { "1" } else { "0" });
        root.start(command, START)
            .expect("start pinned fixture owner")
    };
    let sources = [
        owner("source-0", 0, true),
        owner("source-1", 0, true),
        owner("source-2", release(offline_owner), true),
    ];
    let targets: [Service; 3] = std::array::from_fn(|i| owner(&format!("target-{i}"), 0, i != 2));
    let ports = sources.each_ref().map(|owner| owner.ready.address.port());
    let next = targets.each_ref().map(|owner| owner.ready.address.port());
    let spool = root.store("verify-spool").unwrap().canonicalize().unwrap();
    let command = |dir: &Path, listen, group, existing| {
        let mut job = root.router(dir, listen, &[group]);
        job.env("FORGE_CLUSTER_SPOOL_DIR", &spool)
            .env("FORGE_LOCAL_VERIFY", "1")
            .env(
                "FORGE_REQUIRE_EXISTING_STORE",
                if existing { "1" } else { "0" },
            );
        job
    };

    let refused = root.store("refused-authority").unwrap();
    let error = match root.start(command(&refused, 0, next, false), START) {
        Err(error) => error,
        Ok(_) => panic!("startup accepted a responding large owner without Verify"),
    };
    let exit = error.exit.expect("refused router exits before readiness");
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stderr.contains("cannot verify content"), "{exit:?}");
    assert!(!refused.join("index.v1.redb").exists());

    let authority = root.store("verify-authority").unwrap();
    let cluster = root
        .start(
            command(&authority, release(router_listener), ports, false),
            START,
        )
        .unwrap();
    let router_port = cluster.ready.address.port();
    let membership = fs::read(authority.join("members.v1")).unwrap();
    let mut grow = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    grow.env_clear()
        .arg("grow-live")
        .arg(&authority)
        .args(["1", "1"])
        .arg(next.map(|port| port.to_string()).join(","));
    let (_stdout, writer) = std::io::pipe().unwrap();
    let exit = root.start_report(grow, writer).unwrap().wait(RPC).unwrap();
    assert_eq!(exit.status.code(), Some(1), "{exit:?}");
    assert!(exit.stderr.contains("cannot verify content"), "{exit:?}");
    assert_eq!(fs::read(authority.join("members.v1")).unwrap(), membership);
    check_router_limit(connect(cluster.ready.address).await).await;
    stop(cluster);

    // A pinned but disconnected owner is still allowed on strict reopen.
    let [first, second, offline] = sources;
    stop(offline);
    let reopened = root
        .start(command(&authority, router_port, ports, true), START)
        .expect("strict resume allows one disconnected owner");
    check_router_limit(connect(reopened.ready.address).await).await;
    stop(reopened);
    [first, second].into_iter().chain(targets).for_each(stop);
    assert_empty_spool(&spool);
}
