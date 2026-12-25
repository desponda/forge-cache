#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Check exact repair progress across two groups and multiple durable pages.
//! Run with cargo test --locked --offline --test recovery_progress in native/service.

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated upstream bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    net::SocketAddrV4,
    path::{Path, PathBuf},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const PER_GROUP: usize = 20;
const PAGE: usize = 16;
const STARTUP: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const CLEANUP: Duration = Duration::from_secs(2);
const RECOVERY: Duration = Duration::from_secs(25);
type Item = ([u8; 32], u64);
type Cas = ContentAddressableStorageClient<Channel>;

struct Blob {
    key: [u8; 32],
    wire: Digest,
    data: Vec<u8>,
}

impl Blob {
    fn item(&self) -> Item {
        (self.key, self.data.len() as u64)
    }
}

fn ledger() -> [Vec<Blob>; 2] {
    let mut groups = [Vec::new(), Vec::new()];
    for id in 0..256u32 {
        let mut data = vec![id as u8; 64 + id as usize % 29];
        data[..4].copy_from_slice(&id.to_le_bytes());
        let hash = Sha256::digest(&data);
        let key: [u8; 32] = hash.into();
        // Two initial equal groups route by the parity of the low digest byte.
        let group = &mut groups[usize::from(key[0] & 1)];
        if group.len() < PER_GROUP {
            let wire = Digest {
                hash: format!("{hash:x}"),
                size_bytes: data.len() as i64,
            };
            group.push(Blob { key, wire, data });
        }
    }
    assert!(groups.iter().all(|group| group.len() == PER_GROUP));
    groups
}

struct Group {
    paths: [PathBuf; 3],
    addresses: [SocketAddrV4; 3],
    owners: [Option<Service>; 3],
}

impl Group {
    fn start(root: &TestRoot, group: usize) -> Self {
        let paths =
            std::array::from_fn(|i| root.store(&format!("group-{group}-owner-{i}")).unwrap());
        let owners = paths
            .each_ref()
            .map(|path| Some(start_owner(root, path, 0)));
        let addresses = owners
            .each_ref()
            .map(|owner| owner.as_ref().unwrap().ready.address);
        Self {
            paths,
            addresses,
            owners,
        }
    }

    fn ports(&self) -> [u16; 3] {
        self.addresses.map(|address| address.port())
    }

    fn lose_member(&mut self) {
        crash(&mut self.owners[2].take().unwrap());
    }

    fn rejoin(&mut self, root: &TestRoot) {
        assert!(self.owners[2].is_none());
        let owner = start_owner(root, &self.paths[2], self.addresses[2].port());
        assert_eq!(owner.ready.address, self.addresses[2]);
        self.owners[2] = Some(owner);
    }
}

fn start_owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut command = root.owner(path, port);
    command.env("TOKIO_WORKER_THREADS", "2");
    root.start(command, STARTUP)
        .expect("start repair fixture owner")
}

fn start_router(root: &TestRoot, path: &Path, port: u16, groups: &[[u16; 3]; 2]) -> Service {
    let mut command = root.router(path, port, groups);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0");
    root.start(command, STARTUP)
        .expect("start repair fixture router")
}

fn crash(process: &mut Service) {
    use std::os::unix::process::ExitStatusExt;
    let exit = process.crash(CLEANUP).expect("kill and reap fixture child");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn client(address: SocketAddrV4) -> Cas {
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(CLEANUP)
        .timeout(RPC)
        .connect()
        .await
        .expect("connect to fixture CAS");
    Cas::new(channel)
}

fn bounded<T>(input: T) -> Request<T> {
    let mut request = Request::new(input);
    request.set_timeout(RPC);
    request
}

async fn acknowledge(router: &mut Cas, blobs: &[Blob]) {
    let reply = router
        .batch_update_blobs(bounded(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: blobs
                .iter()
                .map(|blob| batch_update_blobs_request::Request {
                    digest: Some(blob.wire.clone()),
                    data: blob.data.clone(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        }))
        .await
        .expect("two-ack batch")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, blob) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.wire));
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            0,
            "{item:?}"
        );
    }
}

async fn verify(cas: &mut Cas, blobs: &[Blob]) {
    let reply = cas
        .batch_read_blobs(bounded(BatchReadBlobsRequest {
            digest_function: 1,
            digests: blobs.iter().map(|blob| blob.wire.clone()).collect(),
            ..Default::default()
        }))
        .await
        .expect("read acknowledged ledger")
        .into_inner();
    assert_eq!(reply.responses.len(), blobs.len());
    for (item, blob) in reply.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.wire));
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            0,
            "{item:?}"
        );
        assert_eq!(item.compressor, 0);
        assert_eq!(
            item.data.as_ref(),
            blob.data.as_slice(),
            "{}",
            blob.wire.hash
        );
    }
}

fn expected(items: impl Iterator<Item = Item>) -> Vec<Item> {
    let mut items: Vec<_> = items.collect();
    items.sort_unstable();
    assert!(items.windows(2).all(|pair| pair[0].0 < pair[1].0));
    items
}

fn assert_debt(path: &Path, expected: &[Item]) {
    let store = Store::open(path, 16 << 20, 1024, 4096).expect("reopen stopped authority");
    let mut after = None;
    for entries in expected.chunks(PAGE) {
        let observed = store
            .pending_repairs(after)
            .expect("read durable repair page");
        assert_eq!(observed, entries);
        after = observed.last().map(|item| item.0);
    }
    assert!(
        store.pending_repairs(after).unwrap().is_empty(),
        "unexpected repair entries"
    );
}

async fn counts(address: SocketAddrV4, counter: &str) -> [usize; 2] {
    timeout(CLEANUP, async {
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
            .take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        std::array::from_fn(|group| {
            let prefix = format!("forge_mirror_{counter}_total{{group=\"{group}\"}} ");
            response
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .expect("group counter")
                .parse()
                .expect("integer counter")
        })
    })
    .await
    .expect("repair metrics deadline")
}

async fn wait_for_completions(address: SocketAddrV4, wanted: [usize; 2]) {
    timeout(RECOVERY, async {
        loop {
            let observed = counts(address, "repair_completions").await;
            assert!(
                observed.iter().zip(wanted).all(|(&n, target)| n <= target),
                "{observed:?}"
            );
            if observed == wanted {
                return;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("did not reach committed repair counts {wanted:?}"));
}

#[tokio::test]
async fn returning_group_drains_its_pages_without_retiring_an_offline_groups_debt() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let mut groups = [Group::start(&root, 0), Group::start(&root, 1)];
    let ports = groups.each_ref().map(Group::ports);
    let mut router = start_router(&root, &actions, 0, &ports);
    let address = router.ready.address;
    let members = std::fs::read(actions.join("members.v1")).unwrap();
    let ledger = ledger();
    let both = expected(ledger.iter().flatten().map(Blob::item));
    let blocked = expected(ledger[0].iter().map(Blob::item));
    // Confirm mixed-group debt in each page so surviving one page is insufficient.
    assert!(both.chunks(PAGE).all(|page| {
        page.iter().any(|item| item.0[0] & 1 == 0) && page.iter().any(|item| item.0[0] & 1 == 1)
    }));

    for group in &mut groups {
        group.lose_member();
    }
    let mut route = client(address).await;
    for (group, blobs) in groups.iter().zip(&ledger) {
        acknowledge(&mut route, blobs).await;
        verify(&mut route, blobs).await;
        for &survivor in &group.addresses[..2] {
            verify(&mut client(survivor).await, blobs).await;
        }
    }
    let metrics = router.ready.inventory.unwrap();
    assert_eq!(
        counts(metrics, "degraded_write_items").await,
        [PER_GROUP; 2]
    );
    assert_eq!(counts(metrics, "repair_completions").await, [0; 2]);
    crash(&mut router);
    drop(route);
    assert_debt(&actions, &both);

    let mut router = start_router(&root, &actions, address.port(), &ports);
    assert_eq!(router.ready.address, address);
    let mut route = client(address).await;
    for blobs in &ledger {
        verify(&mut route, blobs).await;
    }
    groups[1].rejoin(&root);
    wait_for_completions(router.ready.inventory.unwrap(), [0, PER_GROUP]).await;
    verify(&mut client(groups[1].addresses[2]).await, &ledger[1]).await;
    verify(&mut route, &ledger[0]).await;
    crash(&mut router);
    drop(route);
    assert_debt(&actions, &blocked);

    let mut router = start_router(&root, &actions, address.port(), &ports);
    groups[0].rejoin(&root);
    wait_for_completions(router.ready.inventory.unwrap(), [PER_GROUP, 0]).await;
    let mut route = client(address).await;
    for (group, blobs) in groups.iter().zip(&ledger) {
        verify(&mut route, blobs).await;
        for owner in group.addresses {
            verify(&mut client(owner).await, blobs).await;
        }
    }
    crash(&mut router);
    assert_debt(&actions, &[]);
    assert_eq!(std::fs::read(actions.join("members.v1")).unwrap(), members);
    for group in groups {
        for mut owner in group.owners.into_iter().flatten() {
            crash(&mut owner);
        }
    }
}
