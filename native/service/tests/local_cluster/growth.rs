//! A supervised base triple can reopen an expanded, externally owned layout.
#[path = "large_growth.rs"]
mod large_growth;

use super::{
    Cas, Launch, PORT_FIXTURE, RPC, START, Service, TestRoot, address, api, closed, connect, exact,
    put, refused, request, reserve,
};
use hyper_util::rt::TokioIo;
use sha2::{Digest as _, Sha256};
use std::{fs, io, net::TcpListener, path::Path, process::Command, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};
use tower::service_fn;

use super::process;

const MIGRATION: Duration = Duration::from_secs(20);

struct Blob {
    bytes: &'static [u8],
    digest: api::Digest,
}

impl Blob {
    fn new(bytes: &'static [u8], bucket: u16) -> Self {
        let key: [u8; 32] = Sha256::digest(bytes).into();
        assert_eq!(u16::from_le_bytes([key[0], key[1]]), bucket);
        Self {
            digest: api::Digest {
                hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                size_bytes: bytes.len() as i64,
            },
            bytes,
        }
    }

    async fn put(&self, client: &Channel) {
        put(client, &self.digest, self.bytes).await;
    }

    async fn exact(&self, client: &Channel) {
        exact(client, &self.digest, self.bytes).await;
    }

    async fn missing(&self, client: &Channel) {
        let reply = timeout(
            RPC,
            Cas::new(client.clone()).batch_read_blobs(request(api::BatchReadBlobsRequest {
                digests: vec![self.digest.clone()],
                ..Default::default()
            })),
        )
        .await
        .unwrap()
        .unwrap()
        .into_inner();
        let [item] = reply.responses.as_slice() else {
            panic!("expected one missing result")
        };
        assert_eq!(item.digest.as_ref(), Some(&self.digest));
        assert_eq!(
            item.status.as_ref().map(|s| s.code),
            Some(Code::NotFound as i32)
        );
        assert!(item.data.is_empty());
    }
}

#[tokio::test]
async fn supervised_cluster_reopens_live_growth_with_original_ordered_triple() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(90), exercise(true))
        .await
        .expect("supervised growth fixture deadline");
}

#[tokio::test]
async fn default_supervisor_supports_growth_without_an_http_listener() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(90), exercise(false))
        .await
        .expect("default supervisor growth deadline");
}

async fn exercise(dashboard: bool) {
    let root = TestRoot::new().unwrap();
    let dir = root.store("base").unwrap();
    let actions = dir.join("actions");
    let (held, ports) = reserve();
    let alternate = TcpListener::bind(address(0)).unwrap();
    let wrong_port = alternate.local_addr().unwrap().port();

    // For a 1:1 append, the upper half of the published two-group bucket
    // ranks move. These fixed buckets were classified by sorting all ranks.
    let old_moving = Blob::new(b"supervised fixture 0", 58926);
    let old_retained = Blob::new(b"supervised fixture 1", 56059);
    let new_added = Blob::new(b"supervised fixture 2", 8436);
    let new_base = Blob::new(b"supervised fixture 3", 33342);
    let post_restart = Blob::new(b"supervised fixture 5", 42362);

    let external: [Service; 3] = std::array::from_fn(|slot| {
        let path = root.store(&format!("external-{slot}")).unwrap();
        let mut cmd = root.owner(&path, 0);
        cmd.env("FORGE_PREFILL_SOURCE", "1")
            .env("TOKIO_WORKER_THREADS", "2");
        root.start(cmd, START).expect("start independent owner")
    });
    let added = external.each_ref().map(|owner| owner.ready.address.port());
    let added_clients = [
        connect_once(added[0]).await,
        connect_once(added[1]).await,
        connect_once(added[2]).await,
    ];
    drop(held);

    let mut fresh = Launch::new(&root, "growth-fresh");
    let service = start(&root, &fresh, &dir, ports, false, dashboard);
    let router = connect_once(ports[0]).await;
    old_moving.put(&router).await;
    old_retained.put(&router).await;
    old_moving.exact(&router).await;
    old_retained.exact(&router).await;

    let [a, b, c] = added;
    let mut grow = cli(&actions, "grow-live");
    grow.args(["1", "1"]).arg(format!("{a},{b},{c}"));
    let result = run(&root, grow, MIGRATION).await;
    assert_eq!(
        result.trim_end(),
        format!(
            "generation=2 scanned=2 moved=1 bytes={} writes=3 actions=0",
            old_moving.bytes.len()
        )
    );
    let [_, a, b, c] = ports;
    let [d, e, f] = added;
    let committed = format!(
        "generation=2\ngroup=0 ports={a},{b},{c} weight=1 buckets=32768\ngroup=1 ports={d},{e},{f} weight=1 buckets=32768\n"
    );
    assert_eq!(
        run(&root, cli(&actions, "inspect-cluster"), START).await,
        committed
    );

    // Reuse the original client connection. After publication the fresh
    // writes go only to their assigned groups, while historical copies stay.
    new_added.put(&router).await;
    new_base.put(&router).await;
    let ledger = [&old_moving, &old_retained, &new_added, &new_base];
    for blob in ledger {
        blob.exact(&router).await;
    }
    placement(ports, &added_clients, ledger).await;
    let files = super::persistent_files(&dir);
    let metadata =
        || ["placement.v1", "members.v1"].map(|name| fs::read(actions.join(name)).unwrap());
    let committed_metadata = metadata();

    drop(router);
    fresh.stop(service).await;
    ports.into_iter().for_each(closed);
    for owner in &added_clients {
        old_moving.exact(owner).await;
        new_added.exact(owner).await;
    }

    drop(alternate);
    for (label, wrong_ports) in [
        ("swapped-base", [ports[0], ports[2], ports[1], ports[3]]),
        (
            "wrong-base-port",
            [ports[0], wrong_port, ports[2], ports[3]],
        ),
    ] {
        let mut wrong = Launch::new(&root, label);
        let error = refused(root.start(command(&wrong, &dir, wrong_ports, true, dashboard), START));
        assert!(
            [
                "port",
                "triple",
                "order",
                "placement",
                "membership",
                "identit"
            ]
            .into_iter()
            .any(|term| error.contains(term)),
            "{error}"
        );
        wrong.assert_reaped();
        wrong_ports.into_iter().for_each(closed);
        assert_eq!(metadata(), committed_metadata);
        assert_eq!(super::persistent_files(&dir), files);
    }

    let mut reopened = Launch::new(&root, "growth-strict");
    let service = start(&root, &reopened, &dir, ports, true, dashboard);
    let router = connect_once(ports[0]).await;
    assert_eq!(
        run(&root, cli(&actions, "inspect-cluster"), START).await,
        committed
    );
    for blob in ledger {
        blob.exact(&router).await;
    }
    placement(ports, &added_clients, ledger).await;
    assert_eq!(metadata(), committed_metadata);
    assert_eq!(super::persistent_files(&dir), files);

    post_restart.put(&router).await;
    post_restart.exact(&router).await;
    for owner in &added_clients {
        post_restart.exact(owner).await;
    }
    for port in &ports[1..] {
        post_restart.missing(&connect(*port).await).await;
    }

    drop(router);
    reopened.stop(service).await;
    ports.into_iter().for_each(closed);
    for owner in &added_clients {
        post_restart.exact(owner).await;
    }
}

async fn placement(
    ports: [u16; 4],
    added: &[Channel; 3],
    [old_moving, old_retained, new_added, new_base]: [&Blob; 4],
) {
    for port in &ports[1..] {
        let owner = connect(*port).await;
        old_moving.exact(&owner).await;
        old_retained.exact(&owner).await;
        new_base.exact(&owner).await;
        new_added.missing(&owner).await;
    }
    for owner in added {
        old_moving.exact(owner).await;
        new_added.exact(owner).await;
        old_retained.missing(owner).await;
        new_base.missing(owner).await;
    }
}

fn command(launch: &Launch, dir: &Path, ports: [u16; 4], strict: bool, dashboard: bool) -> Command {
    let mut command = launch.command(dir, ports, strict);
    if dashboard {
        command
            .env("FORGE_INVENTORY_PORT", "0")
            .env("FORGE_CLUSTER_DASHBOARD", "1");
    }
    command
}

fn start(
    root: &TestRoot,
    launch: &Launch,
    dir: &Path,
    ports: [u16; 4],
    strict: bool,
    dashboard: bool,
) -> Service {
    let service = root
        .start(command(launch, dir, ports, strict, dashboard), START)
        .expect("supervisor readiness");
    assert_eq!(service.ready.address, address(ports[0]));
    assert_eq!(service.ready.inventory.is_some(), dashboard);
    if let Some(address) = service.ready.inventory {
        assert!(address.ip().is_loopback());
    }
    service
}

async fn connect_once(port: u16) -> Channel {
    let address = address(port);
    let mut socket = Some(
        timeout(RPC, TcpStream::connect(address))
            .await
            .unwrap()
            .unwrap(),
    );
    let connector = service_fn(move |_| {
        let next = socket.take();
        async move {
            next.map(TokioIo::new)
                .ok_or_else(|| io::Error::other("fixture reconnect would hide a process restart"))
        }
    });
    timeout(
        RPC,
        Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_with_connector(connector),
    )
    .await
    .unwrap()
    .unwrap()
}

fn cli(dir: &Path, verb: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg(verb).arg(dir);
    command
}

async fn run(root: &TestRoot, mut command: Command, budget: Duration) -> String {
    let mut process = process::Process::start(&mut command, root.path()).unwrap();
    timeout(budget, process.wait())
        .await
        .expect("native command deadline")
        .unwrap()
}
