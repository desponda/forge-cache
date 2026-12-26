//! A replacement pooled worker must verify an action with an owner still offline.
use super::super::{
    CALL, Item, LivePool, Result, START, TestRoot, catalog::Catalog, child::Process, connect,
    pool_wire, rpc, service, until,
};
use super::{
    action, assert_streams, get, metrics, owner_reads, pin, reopen, repairs, sample, update,
};
use rustix::process::Signal;
use std::{
    collections::BTreeSet,
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener},
    time::Duration,
};
use tokio::{net::TcpStream, time::timeout};
use tonic::Code;

async fn replacement_inventory(pool: &LivePool, replacement: &Process) -> SocketAddrV4 {
    let marker = format!(" pid={} inventory=", replacement.pid);
    until(START, "replacement worker metrics listener", || {
        pool.process.alive();
        let (_, stderr) = pool.process.output();
        let mut addresses = stderr
            .split_inclusive('\n')
            .filter_map(|line| line.strip_suffix('\n'))
            .filter_map(|line| line.strip_prefix("quorum-pool: worker "))
            .filter_map(|line| line.split_once(&marker).map(|(_, address)| address));
        let addr: SocketAddrV4 = addresses.next()?.parse().expect("worker metrics address");
        assert!(
            addresses.next().is_none(),
            "duplicate readiness for replacement"
        );
        assert_eq!(*addr.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(addr.port(), 0);
        assert_ne!(addr, pool.addr);
        Some(addr)
    })
    .await
}

async fn owner_offline(lost: SocketAddrV4) -> Result<()> {
    match timeout(CALL, TcpStream::connect(lost)).await? {
        // Linux can choose the just-freed endpoint as the ephemeral source.
        // A self-connection has no server and cannot serve an owner RPC.
        Ok(socket) => assert_eq!(
            socket.local_addr()?,
            socket.peer_addr()?,
            "lost owner still listens"
        ),
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused, "{error}"),
    }
    Ok(())
}

async fn selected_dependencies(inventory: SocketAddrV4) -> Result<u64> {
    let text = metrics(inventory).await?;
    Ok((0..3)
        .map(|peer| {
            sample(
                &text,
                &format!(r#"forge_mirror_read_selected_items_total{{group="0",peer="{peer}"}}"#),
            )
        })
        .sum())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn replacement_worker_verifies_degraded_action_without_payload_fetch() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let mut pins = Vec::new();
    for (slot, owner) in catalog.owners.iter_mut().enumerate() {
        let original = pin(owner).await?;
        assert!(owner.terminate(START)?.status.success());
        reopen(&root, owner, slot, &original, true).await?;
        pins.push(original);
    }

    let SocketAddr::V4(address) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()? else {
        unreachable!()
    };
    let pool = LivePool::launch(
        root.path(),
        service("quorum-pool")
            .env("FORGE_MIRROR_ACKS", "2")
            .env("FORGE_LOCAL_VERIFY", "1")
            .env("FORGE_INVENTORY_PORT", "0")
            .arg(&catalog.config)
            .arg(address.port().to_string()),
        address,
    )
    .await;
    let workers: Vec<_> = pool.workers().into_iter().collect();
    let [victim, survivor] = workers.as_slice() else {
        panic!("expected two ready workers");
    };
    let (victim, survivor) = (Process::open(*victim)?, Process::open(*survivor)?);
    let payload = Item::new(119);
    let key = rpc::digest(b"publish while owner and original worker are absent");
    let result = action(&payload.digest);
    pool_wire::seed(&connect(pool.addr).await?, &payload).await?;
    assert_eq!(repairs(&catalog.config), 0);

    // The repair scanner probes the missing slot zero first. An unavailable
    // destination must not generate any survivor payload reads in this window.
    let owner = &mut catalog.owners[0];
    let lost = owner.ready.address;
    assert!(owner.terminate(START)?.status.success());
    owner_offline(lost).await?;

    let parent = pool.loss(&victim, &survivor).await;
    let before = owner_reads(&catalog.owners[1..]).await?;
    let published_on_survivor = connect(pool.addr).await?;
    rpc::expect_code(get(&published_on_survivor, &key).await, Code::NotFound)?;
    assert_eq!(update(&published_on_survivor, &key, &result).await?, result);
    assert_eq!(
        repairs(&catalog.config),
        1,
        "two-ack publication must leave durable debt"
    );
    assert_eq!(owner_reads(&catalog.owners[1..]).await?, before);
    drop(published_on_survivor);
    parent.send(Signal::CONT);

    let replacement = pool.replacement(&victim, &survivor).await;
    let inventory = replacement_inventory(&pool, &replacement).await;
    {
        // The old worker still owns the listener. Pause it so a successful
        // new connection unambiguously belongs to the replacement.
        let _paused = survivor.pause(CALL).await;
        let reader = connect(pool.addr).await?;
        let selected = selected_dependencies(inventory).await?;
        assert_eq!(get(&reader, &key).await?, result);
        assert_eq!(selected_dependencies(inventory).await?, selected + 1);
        assert_eq!(owner_reads(&catalog.owners[1..]).await?, before);
        owner_offline(lost).await?;
        assert_eq!(repairs(&catalog.config), 1);

        // A plain CAS read on that same worker still downloads exactly one
        // full origin stream. This also proves the owner counters are live.
        pool_wire::cas(&reader, &payload).await?;
        assert_streams(&before, &owner_reads(&catalog.owners[1..]).await?, 1);
    }
    assert_eq!(
        pool.workers(),
        BTreeSet::from([survivor.pid, replacement.pid])
    );

    reopen(&root, &mut catalog.owners[0], 0, &pins[0], true).await?;
    until(START, "retained repair ticket to drain", || {
        (repairs(&catalog.config) == 0).then_some(())
    })
    .await;
    pool_wire::cas(&connect(lost).await?, &payload).await?;
    pool.process.stop().await;
    catalog.stop().await;
    Ok(())
}
