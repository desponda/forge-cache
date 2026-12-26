//! Prove which pool worker served each measured read and compare real owner
//! request counters across cold, hot, eviction, outage, and reopen samples.
use super::{
    CALL, Item, Managed, Result, START, TestRoot, api, catalog::Catalog, child, connect, pool,
};
use crate::pool_wire::{cas, seed};
use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener},
    path::Path,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::{Code, Request, Status, transport::Channel};

const ITEM_BYTES: u64 = (32 << 10) + 31;
const BUDGET: u64 = 2 * ITEM_BYTES;
const DOWN: [usize; 2] = [0, 3];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Ram {
    bytes: u64,
    keys: u64,
    hits: u64,
    misses: u64,
    fills: u64,
    evictions: u64,
}

async fn metrics(address: SocketAddrV4) -> String {
    timeout(CALL, async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        socket
            .take(16385)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(
            response.len() <= 16384 && response.starts_with("HTTP/1.1 200 "),
            "{response}"
        );
        response
    })
    .await
    .expect("bounded metrics scrape")
}

fn sample(text: &str, name: &str) -> u64 {
    let mut rows = text.lines().filter_map(|line| {
        let (key, value) = line.split_once(' ')?;
        (key == name).then_some(value)
    });
    let value = rows.next().unwrap_or_else(|| panic!("missing {name}"));
    assert!(rows.next().is_none(), "duplicate {name}");
    value.parse().unwrap()
}

async fn router_ram(address: SocketAddrV4) -> Ram {
    let text = metrics(address).await;
    let read = |suffix| sample(&text, &format!("forge_cache_frontend_ram_{suffix}"));
    let ram = Ram {
        bytes: read("resident_bytes"),
        keys: read("resident_keys"),
        hits: read("hits_total"),
        misses: read("misses_total"),
        fills: read("verified_fills_total"),
        evictions: read("evictions_total"),
    };
    assert!(ram.bytes <= BUDGET && ram.keys <= 2, "{ram:?}");
    assert_eq!(ram.bytes, ram.keys * ITEM_BYTES);
    ram
}

type OwnerReads = [Option<[u64; 4]>; 6];

async fn owner_reads(catalog: &Catalog, down: &[usize]) -> OwnerReads {
    let mut result = [None; 6];
    for (i, owner) in catalog.owners.iter().enumerate() {
        if !down.contains(&i) {
            let text = metrics(owner.ready.inventory.unwrap()).await;
            result[i] = Some([
                sample(
                    &text,
                    r#"forge_cache_batch_read_blobs_calls_total{outcome="ok"}"#,
                ),
                sample(
                    &text,
                    r#"forge_cache_batch_read_blobs_calls_total{outcome="error"}"#,
                ),
                sample(
                    &text,
                    r#"forge_cache_bytestream_reads_total{role="origin"}"#,
                ),
                sample(
                    &text,
                    r#"forge_cache_bytestream_reads_total{role="joined"}"#,
                ),
            ]);
        }
    }
    result
}

fn assert_cold_stream(before: OwnerReads, after: OwnerReads, group: usize) {
    let mut reads = 0;
    for (i, (before, after)) in before.into_iter().zip(after).enumerate() {
        match (before, after) {
            (Some(a), Some(b)) if i / 3 == group => {
                assert_eq!([a[0], a[1], a[3]], [b[0], b[1], b[3]]);
                reads += b[2].checked_sub(a[2]).unwrap();
            }
            (a, b) => assert_eq!(a, b, "unexpected owner {i} read"),
        }
    }
    assert_eq!(reads, 1, "expected one origin read from group {group}");
}

struct Pool {
    process: Managed,
    inventory: [SocketAddrV4; 2],
}

impl Pool {
    async fn start(root: &Path, label: &str, config: &Path, public: SocketAddrV4) -> Self {
        let process = Managed::start(
            root,
            label,
            pool(config, public.port())
                .env("FORGE_FRONTEND_RAM_BYTES", BUDGET.to_string())
                .env("FORGE_FRONTEND_RAM_ADMISSION", "second-hit")
                .env("FORGE_INVENTORY_PORT", "0"),
        );
        let inventory = child::until(START, "pool and both worker inventory listeners", || {
            process.alive();
            let (stdout, stderr) = process.output();
            if !stdout.contains('\n') {
                return None;
            }
            assert_eq!(stdout, format!("{public}\n"));
            let mut entries = [None; 2];
            for line in stderr.split_inclusive('\n').filter_map(|line| {
                line.strip_suffix('\n')?
                    .strip_prefix("quorum-pool: worker ")
            }) {
                let Some((worker, address)) = line.split_once(" inventory=") else {
                    continue;
                };
                let (slot, pid) = worker.split_once(" pid=").unwrap();
                let slot: usize = slot.parse().unwrap();
                let pid: u32 = pid.parse().unwrap();
                let address: SocketAddrV4 = address.parse().unwrap();
                assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
                assert_ne!(address.port(), 0);
                assert_ne!(address, public);
                assert!(entries[slot].replace((pid, address)).is_none());
            }
            let [Some(a), Some(b)] = entries else {
                return None;
            };
            let socket = child::listener(public.port());
            assert_eq!(
                child::workers(process.pid(), &socket),
                [a.0, b.0].into_iter().collect()
            );
            assert_ne!(a.1, b.1);
            Some([a.1, b.1])
        })
        .await;
        Self { process, inventory }
    }

    async fn ram(&self) -> [Ram; 2] {
        self.process.alive();
        [
            router_ram(self.inventory[0]).await,
            router_ram(self.inventory[1]).await,
        ]
    }

    async fn channel_workers(&self, address: SocketAddrV4, item: &Item) -> Result<[Channel; 2]> {
        let mut found = [None, None];
        for _ in 0..16 {
            let client = connect(address).await?;
            let before = self.ram().await;
            cas(&client, item).await?;
            let after = self.ram().await;
            let worker = changed_worker(before, after);
            found[worker] = Some(client);
            if let [Some(a), Some(b)] = &found {
                return Ok([a.clone(), b.clone()]);
            }
        }
        panic!("could not obtain a client channel for each worker within 16 connections")
    }
}

fn changed_worker(before: [Ram; 2], after: [Ram; 2]) -> usize {
    let lookups = |ram: Ram| ram.hits + ram.misses;
    let delta = [0, 1].map(|i| lookups(after[i]).checked_sub(lookups(before[i])).unwrap());
    match delta {
        [1, 0] => 0,
        [0, 1] => 1,
        _ => panic!("expected one worker to handle the read, got {delta:?}"),
    }
}

async fn batch(channel: &Channel, items: [&Item; 2]) -> Result<()> {
    let mut request = Request::new(api::BatchReadBlobsRequest {
        digest_function: 1,
        digests: items.map(|item| item.digest.clone()).to_vec(),
        ..Default::default()
    });
    request.set_timeout(CALL);
    let mut client = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
        channel.clone(),
    );
    let reply = client.batch_read_blobs(request).await?.into_inner();
    assert_eq!(reply.responses.len(), items.len());
    for (row, item) in reply.responses.iter().zip(items) {
        assert_eq!(row.digest.as_ref(), Some(&item.digest));
        assert_eq!(row.status.as_ref().map_or(0, |status| status.code), 0);
        assert_eq!(row.compressor, 0);
        assert_eq!(row.data.as_ref(), item.bytes);
    }
    Ok(())
}

async fn direct(catalog: &Catalog, fixtures: [&Item; 3]) -> Result<()> {
    // Fixed tags 1 and 4 have even low bucket bits and tag 0 has an odd
    // bit in the equal-weight initial layout. Demand absent on every peer
    // outside the expected triple as well as exact bytes inside.
    for (index, owner) in catalog.owners.iter().enumerate() {
        let channel = connect(owner.ready.address).await?;
        for (item, group) in fixtures.into_iter().zip([0, 1, 0]) {
            let read = cas(&channel, item).await;
            if index / 3 == group {
                read?;
            } else {
                let error = read.expect_err("blob was present on an unassigned owner");
                assert_eq!(
                    error.downcast_ref::<Status>().map(Status::code),
                    Some(Code::NotFound)
                );
            }
        }
    }
    Ok(())
}

async fn hot(
    pool: &Pool,
    catalog: &Catalog,
    clients: &[(usize, &Channel)],
    items: [&Item; 2],
    down: &[usize],
) -> Result<()> {
    let owners = owner_reads(catalog, down).await;
    let mut expected = pool.ram().await;
    for &(worker, channel) in clients {
        for _ in 0..2 {
            batch(channel, items).await?;
            cas(channel, items[0]).await?;
            cas(channel, items[1]).await?;
        }
        expected[worker].hits += 8;
        assert_eq!(
            pool.ram().await,
            expected,
            "expected eight exclusive RAM hits on worker {worker}"
        );
    }
    assert_eq!(
        owner_reads(catalog, down).await,
        owners,
        "warm reads reached an owner"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn quorum_pool_ram_serves_two_groups_without_owner_reads() -> Result<()> {
    timeout(Duration::from_secs(120), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start_for_ram(&root).await;
    let SocketAddr::V4(address) = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?.local_addr()? else {
        unreachable!()
    };
    let pool = Pool::start(root.path(), "ram-pool", &catalog.config, address).await;
    let [a, b, extra] = [1, 0, 4].map(Item::new);
    let items = [&a, &b];
    let writer = connect(address).await?;
    for item in [&a, &b, &extra] {
        seed(&writer, item).await?;
    }
    drop(writer);
    assert_eq!(
        pool.ram().await,
        [Ram::default(); 2],
        "writes populated RAM"
    );
    direct(&catalog, [&a, &b, &extra]).await?;

    let clients = pool.channel_workers(address, &a).await?;
    for (i, client) in clients.iter().enumerate() {
        // Complete admission of group 0 after the channel-attribution
        // reads, then require an independently counted cold pair in group 1.
        for _ in 0..2 {
            cas(client, &a).await?;
        }
        let before = pool.ram().await;
        assert_eq!((before[i].bytes, before[i].keys), (ITEM_BYTES, 1));
        let owners = owner_reads(&catalog, &[]).await;
        cas(client, &b).await?;
        let middle = pool.ram().await;
        let mut expected = before;
        expected[i].misses += 1;
        expected[i].fills += 1;
        assert_eq!(middle, expected, "first fill admitted the group 1 object");
        let between = owner_reads(&catalog, &[]).await;
        assert_cold_stream(owners, between, 1);
        cas(client, &b).await?;
        expected[i].misses += 1;
        expected[i].fills += 1;
        expected[i].keys += 1;
        expected[i].bytes += ITEM_BYTES;
        assert_eq!(pool.ram().await, expected);
        assert_cold_stream(between, owner_reads(&catalog, &[]).await, 1);
    }
    hot(
        &pool,
        &catalog,
        &[(0, &clients[0]), (1, &clients[1])],
        items,
        &[],
    )
    .await?;

    let mut expected = pool.ram().await;
    for _ in 0..2 {
        cas(&clients[0], &extra).await?;
    }
    expected[0].misses += 2;
    expected[0].fills += 2;
    expected[0].evictions += 1;
    assert_eq!(
        pool.ram().await,
        expected,
        "one worker must evict within its own budget"
    );

    let ports = DOWN.map(|i| catalog.owners[i].ready.address.port());
    for i in DOWN {
        assert!(catalog.owners[i].terminate(START)?.status.success());
    }
    hot(&pool, &catalog, &[(1, &clients[1])], items, &DOWN).await?;
    drop(clients);
    pool.process.stop().await;
    drop(pool);

    let reopened = Pool::start(root.path(), "ram-reopen", &catalog.config, address).await;
    assert_eq!(reopened.ram().await, [Ram::default(); 2]);
    let cold = connect(address).await?;
    let mut worker = None;
    for (group, item) in items.into_iter().enumerate() {
        let owners = owner_reads(&catalog, &DOWN).await;
        let before = reopened.ram().await;
        cas(&cold, item).await?;
        let after = reopened.ram().await;
        let active = changed_worker(before, after);
        assert_eq!(*worker.get_or_insert(active), active);
        let mut expected = before;
        expected[active].misses += 1;
        expected[active].fills += 1;
        assert_eq!(
            after, expected,
            "first read after reopen must fetch from storage"
        );
        assert_cold_stream(owners, owner_reads(&catalog, &DOWN).await, group);
    }

    for (i, port) in DOWN.into_iter().zip(ports) {
        let directory = root.path().join(format!("owner-{i}"));
        let mut command = root.owner(&directory, port);
        command
            .env("FORGE_REQUIRE_EXISTING_STORE", "1")
            .env("FORGE_INVENTORY_PORT", "0");
        catalog.owners[i] = root.start(command, START)?;
    }
    direct(&catalog, [&a, &b, &extra]).await?;
    eprintln!(
        "pool RAM accepted: two worker budgets, two owner groups, 16 warm hits, eight outage hits, zero owner read deltas on hits, one cold owner origin per group after reopen"
    );
    drop(cold);
    reopened.process.stop().await;
    drop(reopened);
    catalog.stop().await;
    Ok(())
}
