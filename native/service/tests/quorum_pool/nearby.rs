//! Exercise the public read hint against live pinned owners and three voters.
use super::{
    CALL, CAPTURE, Item, LivePool, Result, START, TestRoot, api, catalog::Catalog, connect, pool,
    pool_wire, process, service, until,
};
use crate::support::Service;
use serde_json::{Value, json};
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
use tonic::transport::Channel;

const NEAR: usize = 1;
const READS: u64 = 6;
const PIN: &str = "x-forge-static-replica-v1";

fn router(root: &TestRoot, config: &Path, nearby: Option<&str>) -> Result<Service> {
    let mut command = service("quorum-router");
    command
        .arg(config)
        .arg("0")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0");
    if let Some(ids) = nearby {
        command.env("FORGE_NEAR_OWNER_IDS", ids);
    }
    Ok(root.start(command, START)?)
}

async fn pin(address: SocketAddrV4) -> Result<String> {
    let response = timeout(
        CALL,
        api::capabilities_client::CapabilitiesClient::new(connect(address).await?)
            .max_decoding_message_size(4096)
            .get_capabilities(api::GetCapabilitiesRequest::default()),
    )
    .await??;
    let all = response.metadata().get_all(PIN);
    let mut values = all.iter();
    let pin = values.next().expect("standard owner identity").to_str()?;
    assert!(values.next().is_none());
    assert_eq!(pin.len(), 64);
    assert!(
        pin.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    assert!(pin.bytes().any(|b| b != b'0'));
    Ok(pin.to_owned())
}

async fn pool_inventory(pool: &LivePool) -> [SocketAddrV4; 2] {
    until(START, "both nearby pool metrics listeners", || {
        pool.process.alive();
        let mut slots = [None; 2];
        let pids = pool.workers();
        let (_, stderr) = pool.process.output();
        for line in stderr.split_inclusive('\n').filter_map(|line| {
            line.strip_suffix('\n')?
                .strip_prefix("quorum-pool: worker ")
        }) {
            let Some((worker, address)) = line.split_once(" inventory=") else {
                continue;
            };
            let (slot, pid) = worker.split_once(" pid=").unwrap();
            let slot: usize = slot.parse().unwrap();
            let address: SocketAddrV4 = address.parse().unwrap();
            assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
            assert!(address.port() != 0 && address != pool.addr);
            assert!(pids.contains(&pid.parse().unwrap()));
            assert!(slots[slot].replace(address).is_none());
        }
        let [Some(first), Some(second)] = slots else {
            return None;
        };
        assert_ne!(first, second);
        Some([first, second])
    })
    .await
}

async fn metrics(addr: SocketAddrV4) -> Result<String> {
    timeout(CALL, async {
        let mut socket = TcpStream::connect(addr).await?;
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let mut text = String::new();
        socket.take(16_385).read_to_string(&mut text).await?;
        assert!(text.len() <= 16_384 && text.starts_with("HTTP/1.1 200 "));
        Ok(text)
    })
    .await?
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Reads {
    attempts: [u64; 3],
    selected: [u64; 3],
}

impl Reads {
    async fn sample(addresses: &[SocketAddrV4]) -> Result<Self> {
        let mut totals = Self::default();
        for &address in addresses {
            let text = metrics(address).await?;
            for (metric, counts) in [
                ("read_attempts", &mut totals.attempts),
                ("read_selected_items", &mut totals.selected),
            ] {
                for (slot, count) in counts.iter_mut().enumerate() {
                    let prefix =
                        format!(r#"forge_mirror_{metric}_total{{group="0",peer="{slot}"}} "#);
                    let mut samples = text.lines().filter_map(|line| line.strip_prefix(&prefix));
                    *count += samples
                        .next()
                        .unwrap_or_else(|| panic!("missing {prefix}"))
                        .parse::<u64>()?;
                    assert!(samples.next().is_none(), "duplicate {prefix}");
                }
            }
        }
        Ok(totals)
    }
}

async fn read_wave(
    client: &Channel,
    item: &Item,
    inventory: &[SocketAddrV4],
    count: u64,
) -> Result<Reads> {
    let before = Reads::sample(inventory).await?;
    for _ in 0..count {
        pool_wire::cas(client, item).await?;
    }
    let after = Reads::sample(inventory).await?;
    Ok(Reads {
        attempts: std::array::from_fn(|slot| {
            after.attempts[slot]
                .checked_sub(before.attempts[slot])
                .unwrap()
        }),
        selected: std::array::from_fn(|slot| {
            after.selected[slot]
                .checked_sub(before.selected[slot])
                .unwrap()
        }),
    })
}

fn assert_health(config: &Path, addresses: [SocketAddrV4; 3], near_down: bool) -> Result<()> {
    let output = process::output(
        service("quorum-health")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config),
        START,
        CAPTURE,
    )?;
    assert_eq!(
        output.status.code(),
        Some(i32::from(near_down)),
        "{output:?}"
    );
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["generation"], 1);
    assert_eq!(report["state"], "active");
    assert_eq!(report["acks"], 2);
    assert_eq!(report["repairs"], 0);
    let [group] = report["groups"].as_array().unwrap().as_slice() else {
        panic!("expected the original single owner group");
    };
    assert_eq!(group["ports"], json!(addresses.map(|addr| addr.port())));
    assert_eq!(group["responding_members"], 3 - usize::from(near_down));
    let members = group["owners"].as_array().unwrap();
    assert_eq!(members.len(), 3);
    for (slot, owner) in members.iter().enumerate() {
        assert_eq!(owner["port"], addresses[slot].port());
        assert_eq!(
            owner["status"] == "ok",
            !near_down || slot != NEAR,
            "{owner}"
        );
    }
    Ok(())
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let mut catalog = Catalog::start(&root).await;
    let addresses: [_; 3] = catalog
        .owners
        .iter()
        .map(|owner| owner.ready.address)
        .collect::<Vec<_>>()
        .try_into()
        .expect("original owner triple");
    let mut pins = Vec::new();
    for address in addresses {
        pins.push(pin(address).await?);
    }
    let unmatched = [
        "01".repeat(32),
        "02".repeat(32),
        "03".repeat(32),
        "04".repeat(32),
    ]
    .into_iter()
    .find(|candidate| !pins.contains(candidate))
    .unwrap();
    let hint = format!("{unmatched},{}", pins[NEAR]);
    let item = Item::new(81);
    let mut near = router(&root, &catalog.config, Some(&hint))?;
    let near_client = connect(near.ready.address).await?;
    let near_inventory = [near.ready.inventory.unwrap()];
    pool_wire::seed(&near_client, &item).await?;

    let mut plain = router(&root, &catalog.config, None)?;
    let plain_client = connect(plain.ready.address).await?;
    let plain_inventory = [plain.ready.inventory.unwrap()];
    assert_eq!(
        read_wave(&plain_client, &item, &plain_inventory, 3).await?,
        Reads {
            attempts: [1; 3],
            selected: [1; 3]
        }
    );
    assert!(plain.terminate(START)?.status.success());
    for address in addresses {
        pool_wire::cas(&connect(address).await?, &item).await?;
    }
    assert_health(&catalog.config, addresses, false)?;

    let reservation = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let SocketAddr::V4(public) = reservation.local_addr()? else {
        unreachable!();
    };
    drop(reservation);
    let live_pool = LivePool::launch(
        root.path(),
        pool(&catalog.config, public.port())
            .env_remove("FORGE_FRONTEND_RAM_BYTES")
            .env("FORGE_NEAR_OWNER_IDS", &hint)
            .env("FORGE_INVENTORY_PORT", "0"),
        public,
    )
    .await;
    let pool_client = connect(public).await?;
    let pool_inventory = pool_inventory(&live_pool).await;
    let targets: [(&Channel, &[SocketAddrV4]); 2] = [
        (&near_client, &near_inventory),
        (&pool_client, &pool_inventory),
    ];
    let near_only = std::array::from_fn(|slot| if slot == NEAR { READS } else { 0 });
    for (client, metrics) in targets {
        assert_eq!(
            read_wave(client, &item, metrics, READS).await?,
            Reads {
                attempts: near_only,
                selected: near_only
            },
            "an ignored hint would rotate through all three ready owners"
        );
    }

    assert!(catalog.owners[NEAR].terminate(START)?.status.success());
    assert!(
        timeout(CALL, TcpStream::connect(addresses[NEAR]))
            .await?
            .is_err()
    );
    for (client, metrics) in targets {
        let fallback = read_wave(client, &item, metrics, READS).await?;
        assert_eq!(fallback.selected[NEAR], 0);
        assert_eq!(fallback.selected.iter().sum::<u64>(), READS);
        for slot in [0, 2] {
            assert!(fallback.selected[slot] > 0, "{fallback:?}");
            assert_eq!(fallback.attempts[slot], fallback.selected[slot]);
        }
    }
    assert_health(&catalog.config, addresses, true)?;
    for slot in [0, 2] {
        assert_eq!(pin(addresses[slot]).await?, pins[slot]);
        pool_wire::cas(&connect(addresses[slot]).await?, &item).await?;
    }

    // Replace only the test process, preserving the volume and pin.
    let volume = root.path().join(format!("owner-{NEAR}"));
    let mut command = root.owner(&volume, addresses[NEAR].port());
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    catalog.owners[NEAR] = root.start(command, START)?;
    assert_eq!(pin(addresses[NEAR]).await?, pins[NEAR]);
    assert_health(&catalog.config, addresses, false)?;
    live_pool.process.stop().await;
    assert!(near.terminate(START)?.status.success());
    catalog.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn nearby_owner_is_preferred_until_loss() -> Result<()> {
    timeout(Duration::from_secs(90), exercise()).await?
}
