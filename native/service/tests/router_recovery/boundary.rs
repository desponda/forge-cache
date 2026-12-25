//! Read accounting at the configured frontend RAM admission boundary.
use super::{
    Blob, CONNECT, Client, Digest, Service, Sha256, TestRoot, await_action, call,
    check_persisted_actions, crash, frontend, key, start, stop, strict, unavailable,
};
use sha2::Digest as _;
use std::{net::SocketAddrV4, path::Path, process::Command, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const RAM_BUDGET: usize = 2 << 20;
const ORIGIN: &str = "forge_cache_bytestream_reads_total{role=\"origin\"} ";
const REPORT_LIMIT: u64 = 16 << 10;

fn payload(label: &'static str, size: usize, mut state: u64) -> Blob {
    let data: Vec<_> = (0..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 32) as u8
        })
        .collect();
    let digest = Digest {
        hash: format!("{:x}", Sha256::digest(&data)),
        size_bytes: size as i64,
    };
    Blob {
        label,
        group: 0,
        data,
        digest,
    }
}

fn owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut command = root.owner(path, port);
    command.env("FORGE_INVENTORY_PORT", "0");
    if port != 0 {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = start(root, command);
    if port != 0 {
        assert_eq!(service.ready.address.port(), port);
    }
    service
}

fn reopen_authority(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    strict(
        command
            .env_clear()
            .arg("cluster-current")
            .arg(path)
            .arg(port.to_string()),
    );
    let service = start(root, command);
    assert_eq!(service.ready.address.port(), port);
    service
}

async fn origin_reads(address: SocketAddrV4) -> u64 {
    timeout(CONNECT, async {
        let mut socket = TcpStream::connect(address)
            .await
            .expect("connect to owner metrics");
        socket
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .expect("scrape owner metrics");
        let mut report = String::new();
        socket
            .take(REPORT_LIMIT + 1)
            .read_to_string(&mut report)
            .await
            .expect("read owner metrics");
        assert!(
            report.len() as u64 <= REPORT_LIMIT,
            "oversized owner metrics"
        );
        let (headers, body) = report
            .split_once("\r\n\r\n")
            .expect("parse metrics HTTP response");
        assert_eq!(headers.split_whitespace().nth(1), Some("200"), "{headers}");
        let mut values = body.lines().filter_map(|line| line.strip_prefix(ORIGIN));
        let count = values
            .next()
            .expect("origin counter")
            .parse()
            .expect("counter value");
        assert!(values.next().is_none(), "duplicate owner origin counter");
        count
    })
    .await
    .expect("owner metrics deadline")
}

async fn total_origins(owners: &[Service; 3]) -> u64 {
    let mut total = 0;
    for owner in owners {
        total += origin_reads(owner.ready.inventory.expect("owner metrics listener")).await;
    }
    total
}

async fn read_with_charge(
    owners: &[Service; 3],
    client: &Client,
    blob: &Blob,
    range: (usize, usize),
    charge: u64,
) {
    let before = total_origins(owners).await;
    call(blob.label, client.stream(blob, range.0, range.1)).await;
    assert_eq!(
        total_origins(owners).await - before,
        charge,
        "{} origin reads at offset {} with limit {}",
        blob.label,
        range.0,
        range.1,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ram_admission_boundary_survives_two_owner_and_authority_restarts() {
    timeout(Duration::from_secs(70), exercise())
        .await
        .expect("RAM boundary fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let paths = std::array::from_fn::<_, 3, _>(|slot| {
        root.store(&format!("boundary-owner-{slot}")).unwrap()
    });
    let mut owners = paths.each_ref().map(|path| owner(&root, path, 0));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let action_path = root.store("boundary-authority").unwrap();
    let mut command = root.router(&action_path, 0, &[ports]);
    strict(&mut command);
    let mut authority = start(&root, command);
    let port = authority.ready.address.port();
    let mut cache_frontend = frontend(&root, port, RAM_BUDGET);
    let original_client = Client::connect_once(cache_frontend.ready.address).await;

    let fit = payload("at the RAM budget", RAM_BUDGET, 0x4f3a_8201_ac18_517c);
    let bypass = payload(
        "one byte over the RAM budget",
        RAM_BUDGET + 1,
        0x327c_d1b3_54fe_0192,
    );
    call(
        "acknowledge the exact-fit object",
        original_client.put_stream(&fit),
    )
    .await;
    call(
        "acknowledge the bypass object",
        original_client.put_stream(&bypass),
    )
    .await;
    let (action_digest, action_key) = key("RAM boundary action");
    let original_action = fit.action(11);
    call(
        "acknowledge the boundary action",
        original_client.update(&action_digest, &original_action),
    )
    .await;

    let full = (0, 0);
    let crossing = ((64 << 10) - 7, 19);
    read_with_charge(&owners, &original_client, &fit, full, 1).await;
    for _ in 0..2 {
        read_with_charge(&owners, &original_client, &bypass, full, 1).await;
        read_with_charge(&owners, &original_client, &fit, crossing, 0).await;
    }

    for slot in 0..2 {
        crash(&mut authority);
        crash(&mut owners[slot]);
        let fresh = Client::connect_once(cache_frontend.ready.address).await;
        // A separate client opened during the outage sees the process-local
        // immutable cache. Neither connection can read the bypass object.
        call(
            "warm hit on original connection",
            original_client.stream(&fit, crossing.0, crossing.1),
        )
        .await;
        call("warm hit on fresh connection", fresh.stream(&fit, 0, 0)).await;
        unavailable(
            "uncached object while authority is dead",
            fresh.stream(&bypass, 0, 0),
        )
        .await;

        owners[slot] = owner(&root, &paths[slot], ports[slot]);
        assert_eq!(
            origin_reads(
                owners[slot]
                    .ready
                    .inventory
                    .expect("reopened owner metrics")
            )
            .await,
            0,
            "reopened owner must start with zero origin reads"
        );
        authority = reopen_authority(&root, &action_path, port);
        // Observe a read-only authoritative operation before starting any
        // measured read. The reconnect probe itself can read owner data.
        await_action(&original_client, &action_digest, &original_action).await;
        await_action(&fresh, &action_digest, &original_action).await;
        for client in [&fresh, &original_client] {
            read_with_charge(&owners, client, &fit, full, 0).await;
            read_with_charge(&owners, client, &bypass, full, 1).await;
            read_with_charge(&owners, client, &fit, crossing, 0).await;
        }

        // Check the restarted owner directly, outside the isolated deltas,
        // so another replica or the frontend cannot hide a lost payload.
        let direct = Client::connect(owners[slot].ready.address).await;
        call("reopened owner exact-fit bytes", direct.stream(&fit, 0, 0)).await;
        call("reopened owner bypass bytes", direct.stream(&bypass, 0, 0)).await;
    }

    for member in &owners {
        let direct = Client::connect(member.ready.address).await;
        call(
            "exact-fit bytes on every assigned owner",
            direct.stream(&fit, 0, 0),
        )
        .await;
        call(
            "bypass bytes on every assigned owner",
            direct.stream(&bypass, 0, 0),
        )
        .await;
    }
    drop(original_client);
    stop(&mut cache_frontend);
    stop(&mut authority);
    check_persisted_actions(
        &action_path,
        &[(&action_key, &action_digest, Some(&original_action))],
    );
    for member in &mut owners {
        stop(member);
    }
}
