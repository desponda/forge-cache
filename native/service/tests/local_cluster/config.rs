use super::{
    Launch, PAYLOAD, PORT_FIXTURE, RPC, START, STOP, TestRoot, api, closed, connect, exact,
    owner_id, put, refused, reserve,
};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    path::Path,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

#[tokio::test]
async fn inventory_serves_router_counters_with_owner_only_disk_floor() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.store("inventory").unwrap();
    let (listeners, ports) = reserve();
    let inventory = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let inventory_port = inventory.local_addr().unwrap().port();
    let inventory_address = super::address(inventory_port);
    drop((listeners, inventory));

    // Sharing this fixed inventory port with even one owner would make the
    // router bind fail. The router also rejects the owner's disk-floor flag.
    let mut launch = Launch::new(&root, "inventory");
    let mut command = launch.command(&dir, ports, false);
    command
        .env("FORGE_INVENTORY_PORT", inventory_port.to_string())
        .env("FORGE_MIN_FREE_BYTES", "1")
        .env("FORGE_MIRROR_ACKS", "3");
    let service = root
        .start(command, START)
        .expect("configured cluster readiness");
    assert_eq!(service.ready.address, super::address(ports[0]));
    assert_eq!(service.ready.inventory, Some(inventory_address));
    let client = connect(ports[0]).await;
    let digest = digest(PAYLOAD);
    assert_eq!(read_attempts(inventory_address).await, 0);
    put(&client, &digest, PAYLOAD).await;
    exact(&client, &digest, PAYLOAD).await;
    assert_eq!(read_attempts(inventory_address).await, 1);
    drop(client);

    launch.stop(service).await;
    ports.into_iter().chain([inventory_port]).for_each(closed);
}

async fn read_attempts(address: SocketAddrV4) -> u64 {
    let response = timeout(RPC, async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream
            .write_all(
                format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        const LIMIT: u64 = 20 << 10;
        let n = stream
            .take(LIMIT)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!((n as u64) < LIMIT, "metrics response exceeded test limit");
        response
    })
    .await
    .expect("router metrics HTTP deadline");
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(headers.starts_with("HTTP/1.1 200 "), "{headers}");
    (0..3)
        .map(|peer| {
            let prefix =
                format!("forge_mirror_read_attempts_total{{group=\"0\",peer=\"{peer}\"}} ");
            let mut lines = body.lines().filter_map(|line| line.strip_prefix(&prefix));
            let value = lines.next().unwrap().parse::<u64>().unwrap();
            assert!(lines.next().is_none(), "duplicate counter {prefix}");
            value
        })
        .sum()
}

#[tokio::test]
async fn fresh_claim_survives_port_conflict_and_never_accepts_an_existing_root() {
    use std::os::unix::fs::PermissionsExt;
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let dir = root.path().join("private cache");
    let (listeners, ports) = reserve();
    let mut busy = Launch::new(&root, "fresh-busy");
    let mut command = busy.command(&dir, ports, false);
    command.env("FORGE_LOCAL_CREATE_NEW", "1");
    let error = refused(root.start(command, START));
    assert!(error.contains("bind"), "{error}");
    busy.assert_reaped();
    assert!(!dir.try_exists().unwrap());
    drop(listeners);

    let mut create = Launch::new(&root, "fresh-create");
    let mut command = create.command(&dir, ports, false);
    command.env("FORGE_LOCAL_CREATE_NEW", "1");
    let service = root.start(command, START).expect("retry on the same root");
    assert_eq!(
        fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let client = connect(ports[0]).await;
    let digest = digest(PAYLOAD);
    put(&client, &digest, PAYLOAD).await;
    drop(client);
    create.stop(service).await;

    let empty = root.store("already empty").unwrap();
    for (label, path) in [("exists", &dir), ("empty", &empty)] {
        let mut launch = Launch::new(&root, label);
        let mut command = launch.command(path, ports, false);
        command.env("FORGE_LOCAL_CREATE_NEW", "1");
        let error = refused(root.start(command, START));
        assert!(error.contains("fresh local-cluster directory"), "{error}");
        launch.assert_reaped();
    }
    assert!(fs::read_dir(empty).unwrap().next().is_none());
    let mut resume = Launch::new(&root, "fresh-resume");
    let service = root
        .start(resume.command(&dir, ports, true), START)
        .unwrap();
    let client = connect(ports[0]).await;
    exact(&client, &digest, PAYLOAD).await;
    drop(client);
    resume.stop(service).await;
}

#[tokio::test]
async fn unsupported_role_settings_and_bad_inventory_refuse_before_store_creation() {
    let _ports = PORT_FIXTURE.lock().await;
    let root = TestRoot::new().unwrap();
    let (listeners, ports) = reserve();
    for (label, key, value, diagnostic) in [
        (
            "ram",
            "FORGE_FRONTEND_RAM_BYTES",
            "268435457",
            "must be between 0 and 268435456",
        ),
        (
            "admission",
            "FORGE_FRONTEND_RAM_ADMISSION",
            "third-hit",
            "must be first-hit or second-hit",
        ),
        (
            "coalescing",
            "FORGE_FRONTEND_RAM_COALESCE",
            "true",
            "must be 0 or 1",
        ),
        (
            "role",
            "FORGE_RETENTION",
            "fifo",
            "unsupported by local-cluster",
        ),
        (
            "acks",
            "FORGE_MIRROR_ACKS",
            "1",
            "unsupported by local-cluster",
        ),
        (
            "inventory-invalid",
            "FORGE_INVENTORY_PORT",
            "65536",
            "invalid forge_inventory_port",
        ),
    ] {
        let dir = root.store(label).unwrap();
        let mut launch = Launch::new(&root, label);
        let mut command = launch.command(&dir, ports, false);
        command.env(key, value);
        let error = refused(root.start(command, START));
        assert!(
            error.contains(&key.to_ascii_lowercase()) && error.contains(diagnostic),
            "{error}"
        );
        launch.assert_reaped();
        assert!(fs::read_dir(dir).unwrap().next().is_none());
    }

    let dir = root.store("inventory-conflict").unwrap();
    let mut launch = Launch::new(&root, "inventory-conflict");
    let mut command = launch.command(&dir, ports, false);
    command.env("FORGE_INVENTORY_PORT", ports[2].to_string());
    let error = refused(root.start(command, START));
    assert!(error.contains("ports must be distinct"), "{error}");
    launch.assert_reaped();
    assert!(fs::read_dir(dir).unwrap().next().is_none());
    drop(listeners);
}

pub(super) async fn refuse_replacement(
    root: &TestRoot,
    dir: &Path,
    ports: [u16; 4],
    pins: &[String; 3],
) {
    let owner = dir.join("owner-2");
    fs::create_dir(&owner).unwrap();
    let mut blank = Launch::new(root, "strict-blank-replacement");
    let error = refused(root.start(blank.command(dir, ports, true), START));
    assert!(
        error.contains("requires either four existing stores"),
        "{error}"
    );
    blank.assert_reaped();
    assert!(fs::read_dir(&owner).unwrap().next().is_none());
    ports.into_iter().for_each(closed);

    // Initialize a valid, foreign owner on the same port. Startup must
    // reject the wrong identity even though the directory and files exist.
    let payload = b"independent volume with a distinct replica identity";
    let digest = digest(payload);
    let port = ports[2];
    let service = root.start(root.owner(&owner, port), START).unwrap();
    let client = connect(port).await;
    let pin = owner_id(&client).await;
    assert!(!pins.contains(&pin));
    put(&client, &digest, payload).await;
    drop(client);
    stop_owner(service).await;

    let replacement_files = super::persistent_files(dir);
    let mut foreign = Launch::new(root, "strict-foreign-replacement");
    let error = refused(root.start(foreign.command(dir, ports, true), START));
    assert!(
        error.contains("requires all committed owner identities"),
        "{error}"
    );
    foreign.assert_reaped();
    ports.into_iter().for_each(closed);
    assert_eq!(super::persistent_files(dir), replacement_files);

    let mut command = root.owner(&owner, port);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    let service = root.start(command, START).unwrap();
    let client = connect(port).await;
    assert_eq!(owner_id(&client).await, pin);
    exact(&client, &digest, payload).await;
    drop(client);
    stop_owner(service).await;
    closed(port);

    fs::rename(owner, root.path().join("foreign-owner-2")).unwrap();
}

async fn stop_owner(mut service: super::Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(STOP))
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

fn digest(payload: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(payload)),
        size_bytes: payload.len() as i64,
    }
}
