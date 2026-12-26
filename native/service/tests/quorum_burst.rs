//! Linux loopback regression for brief catalog overlap and bounded saturation.
//! Run with `cargo test --offline --locked --manifest-path native/service/Cargo.toml --test quorum_burst`.
//! The fixture uses three scripted voters and disposable pinned owner stores.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "support/catalog_rpc.rs"]
mod catalog_rpc;
#[path = "../src/frontend/cluster/catalog/wire.rs"]
#[allow(dead_code)]
mod etcd;
#[allow(dead_code)]
mod support;
#[path = "quorum_burst/voters.rs"]
mod voters;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use api::content_addressable_storage_client::ContentAddressableStorageClient as Cas;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, process::Command, sync::Arc, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    sync::Barrier,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tonic::{Code, Request, Status, transport::Channel};
use voters::{Hold, Kind, Lab};
use wire::{build::bazel::remote::execution::v2 as api, google::bytestream as bs};

const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(5);
const OVERLAP: Duration = Duration::from_millis(100);
const OVERFLOW: Duration = Duration::from_millis(200);
const PRESSURE: Duration = Duration::from_millis(650);
const LIVE: usize = 4;
const WAITERS: usize = 16;

#[derive(Clone)]
struct Blob {
    bytes: Vec<u8>,
    digest: api::Digest,
    key: Vec<u8>,
}

impl Blob {
    fn new(tag: u8) -> Self {
        let bytes = [b"independent quorum admission witness: ".as_slice(), &[tag]].concat();
        let hash = Sha256::digest(&bytes);
        let size = (bytes.len() as u64).to_be_bytes();
        Self {
            digest: api::Digest {
                hash: format!("{hash:x}"),
                size_bytes: bytes.len() as i64,
            },
            key: [voters::OBJECT, hash.as_slice(), &size].concat(),
            bytes,
        }
    }

    fn resource(&self) -> String {
        format!("blobs/{}/{}", self.digest.hash, self.digest.size_bytes)
    }
}

fn request<T>(r: T) -> Request<T> {
    let mut request = Request::new(r);
    request.set_timeout(RPC);
    request
}

async fn connect(addr: SocketAddrV4) -> Channel {
    timeout(
        RPC,
        Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect(),
    )
    .await
    .expect("client connect deadline")
    .unwrap()
}

async fn pin(owner: &Service) -> (u16, [u8; 32]) {
    let channel = connect(owner.ready.address).await;
    let mut client = api::capabilities_client::CapabilitiesClient::new(channel);
    let response = client
        .get_capabilities(request(api::GetCapabilitiesRequest::default()))
        .await
        .unwrap();
    let pins = response.metadata().get_all("x-forge-static-replica-v1");
    let mut values = pins.iter();
    let pin = values.next().unwrap().to_str().unwrap();
    assert!(values.next().is_none());
    assert_eq!(pin.len(), 64);
    let id = std::array::from_fn(|i| u8::from_str_radix(&pin[2 * i..2 * i + 2], 16).unwrap());
    (owner.ready.address.port(), id)
}

async fn missing(channel: &Channel, object: &Blob) -> Result<Vec<api::Digest>, Status> {
    Ok(Cas::new(channel.clone())
        .find_missing_blobs(request(api::FindMissingBlobsRequest {
            blob_digests: vec![object.digest.clone()],
            ..Default::default()
        }))
        .await?
        .into_inner()
        .missing_blob_digests)
}

async fn batch_upload(channel: &Channel, object: &Blob) -> Result<(), Status> {
    let reply = Cas::new(channel.clone())
        .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(object.digest.clone()),
                data: object.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await?
        .into_inner();
    let [item]: [_; 1] = reply.responses.try_into().expect("one item");
    assert_eq!(item.digest, Some(object.digest.clone()));
    // The router elides the default OK status. Every explicit failure must
    // still fail here even if the top-level gRPC response succeeded.
    assert_eq!(item.status.unwrap_or_default().code, Code::Ok as i32);
    Ok(())
}

async fn write(channel: &Channel, object: &Blob) -> Result<i64, Status> {
    let frame = bs::WriteRequest {
        resource_name: format!("uploads/quorum-burst/{}", object.resource()),
        write_offset: 0,
        finish_write: true,
        data: object.bytes.clone(),
    };
    Ok(
        bs::byte_stream_client::ByteStreamClient::new(channel.clone())
            .write(request(tokio_stream::iter([frame])))
            .await?
            .into_inner()
            .committed_size,
    )
}

async fn read(channel: &Channel, object: &Blob) -> Result<(), Status> {
    let mut stream = bs::byte_stream_client::ByteStreamClient::new(channel.clone())
        .read(request(bs::ReadRequest {
            resource_name: object.resource(),
            ..Default::default()
        }))
        .await?
        .into_inner();
    let mut offset = 0;
    while let Some(frame) = stream.message().await? {
        assert!(!frame.data.is_empty());
        let end = offset + frame.data.len();
        assert_eq!(object.bytes.get(offset..end), Some(frame.data.as_ref()));
        offset = end;
    }
    assert_eq!(offset, object.bytes.len());
    Ok(())
}

struct Fixture {
    router: Service,
    owners: [Channel; 3],
    lab: Lab,
    _owner_processes: [Service; 3],
}

impl Fixture {
    async fn start(root: &TestRoot, holds: Vec<(Vec<u8>, Kind)>) -> Self {
        let owners: [Service; 3] = std::array::from_fn(|i| {
            let dir = root.store(&format!("owner-{i}")).unwrap();
            root.start(root.owner(&dir, 0), START).unwrap()
        });
        let (first, second, third) =
            tokio::join!(pin(&owners[0]), pin(&owners[1]), pin(&owners[2]));
        let lab = Lab::start(root, [first, second, third], holds).await;
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .env_clear()
            .arg("quorum-router")
            .arg(&lab.config)
            .arg("0");
        let router = root.start(command, START).expect("strict router ready");
        let (a, b, c) = tokio::join!(
            connect(owners[0].ready.address),
            connect(owners[1].ready.address),
            connect(owners[2].ready.address)
        );
        Self {
            router,
            owners: [a, b, c],
            lab,
            _owner_processes: owners,
        }
    }

    async fn channel(&self) -> Channel {
        connect(self.router.ready.address).await
    }

    async fn copies(&self, routed: &Channel, object: &Blob) {
        let (router, a, b, c) = tokio::join!(
            read(routed, object),
            read(&self.owners[0], object),
            read(&self.owners[1], object),
            read(&self.owners[2], object)
        );
        for result in [router, a, b, c] {
            result.expect("exact streamed copy");
        }
    }
}

fn start_missing(client: &Channel, keys: &[Blob]) -> JoinSet<()> {
    let mut tasks = JoinSet::new();
    for blob in keys.iter().cloned() {
        let client = client.clone();
        tasks.spawn(async move {
            assert_eq!(missing(&client, &blob).await.unwrap(), [blob.digest]);
        });
    }
    tasks
}

async fn release_all(holds: Vec<Hold>, tasks: JoinSet<()>) {
    for hold in holds {
        hold.resume();
    }
    timeout(RPC, tasks.join_all())
        .await
        .expect("released reads must complete");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fifth_request_waits_for_a_voter_slot_then_publishes() {
    let root = TestRoot::new().unwrap();
    let held = (0..LIVE as u8).map(Blob::new).collect::<Vec<_>>();
    let upload = Blob::new(10);
    let mut fixture = Fixture::start(
        &root,
        held.iter()
            .map(|blob| (blob.key.clone(), Kind::Read))
            .collect(),
    )
    .await;
    let client = fixture.channel().await;
    let reads = start_missing(&client, &held);
    let mut holds = fixture.lab.held(&held, Kind::Read).await;
    let mut fifth = std::pin::pin!(batch_upload(&client, &upload));
    if let Ok(result) = timeout(OVERLAP, &mut fifth).await {
        panic!("the fifth upload completed while all four transactions were held: {result:?}");
    }
    assert_eq!(fixture.lab.calls(&upload, Kind::Read), 0);
    holds.pop().unwrap().resume();
    timeout(RPC, &mut fifth)
        .await
        .unwrap()
        .expect("queued upload must publish");
    assert_eq!(fixture.lab.calls(&upload, Kind::Write), 1);
    release_all(holds, reads).await;
    fixture.copies(&client, &upload).await;
}

fn metadata_pressure(error: Status) {
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert!(
        error.message().contains("metadata"),
        "refused outside metadata admission: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_saturation_bounds_waiters_and_recovers_without_replaying_mutations() {
    let root = TestRoot::new().unwrap();
    let uploads = (20..20 + LIVE as u8).map(Blob::new).collect::<Vec<_>>();
    let recovery = (70..70 + LIVE as u8).map(Blob::new).collect::<Vec<_>>();
    let mut fixture = Fixture::start(
        &root,
        uploads
            .iter()
            .map(|blob| (blob.key.clone(), Kind::Write))
            .chain(recovery.iter().map(|blob| (blob.key.clone(), Kind::Read)))
            .collect(),
    )
    .await;
    let client = fixture.channel().await;
    // The transport limits each HTTP/2 connection to eight streams too.
    let (unary, streaming) = tokio::join!(fixture.channel(), fixture.channel());
    let mut writes = JoinSet::new();
    for object in &uploads {
        let object = object.clone();
        let client = client.clone();
        writes.spawn(async move {
            let failure = write(&client, &object)
                .await
                .expect_err("uncertain metadata reply");
            assert_eq!(failure.code(), Code::Unavailable, "{failure}");
        });
    }
    // These uploads have passed owner persistence and are holding catalog
    // slots only. Reads and a fresh upload can therefore overlap their waits.
    let holds = fixture.lab.held(&uploads, Kind::Write).await;

    let sole = Blob::new(30);
    let until = Instant::now() + PRESSURE;
    let mut probe = std::pin::pin!(missing(&client, &sole));
    if let Ok(reply) = timeout(OVERLAP, &mut probe).await {
        panic!("a sole metadata waiter did not wait: {reply:?}");
    }
    metadata_pressure(
        timeout_at(until, &mut probe)
            .await
            .expect("sole wait has a bounded deadline")
            .expect_err("voters are still stalled"),
    );

    // Each transport family has its own ingress pool. Use both eight-slot
    // read pools and one fresh upload to exceed the sixteen catalog waiters.
    let contenders = (40..40 + WAITERS as u8 + 1)
        .map(Blob::new)
        .collect::<Vec<_>>();
    let start = Arc::new(Barrier::new(contenders.len() + 1));
    let mut burst = JoinSet::new();
    for (index, object) in contenders.iter().cloned().enumerate() {
        let connection = match index {
            0..=7 => unary.clone(),
            8..=15 => streaming.clone(),
            _ => client.clone(),
        };
        let start = start.clone();
        burst.spawn(async move {
            start.wait().await;
            let response = match index {
                0..=7 => missing(&connection, &object).await.map(|_| ()),
                8..=15 => read(&connection, &object).await,
                _ => write(&connection, &object).await.map(|_| ()),
            };
            metadata_pressure(response.expect_err("stalled metadata cannot admit this operation"));
        });
    }
    timeout(RPC, start.wait()).await.unwrap();
    let started = Instant::now();
    // Observe an overflow before the 250 ms wait expires. Both refusals
    // have the same public status. The client unit test checks the exact
    // number of queued futures without classifying each RPC by wall time.
    timeout_at(started + OVERFLOW, burst.join_next())
        .await
        .expect("burst must produce an early overflow refusal")
        .expect("one of the burst RPCs")
        .expect("overflow must be a metadata capacity error");
    assert_eq!(
        timeout_at(started + PRESSURE, burst.join_all())
            .await
            .expect("all other burst waits are bounded")
            .len(),
        WAITERS
    );
    for object in std::iter::once(&sole).chain(&contenders) {
        assert_eq!(fixture.lab.calls(object, Kind::Read), 0);
        assert_eq!(fixture.lab.calls(object, Kind::Write), 0);
    }

    for hold in holds {
        hold.reject();
    }
    timeout(RPC, writes.join_all())
        .await
        .expect("held uploads return errors");
    for object in &uploads {
        assert_eq!(
            fixture.lab.calls(object, Kind::Write),
            1,
            "mutation was replayed"
        );
        assert_eq!(
            read(&client, object).await.unwrap_err().code(),
            Code::NotFound
        );
        for owner in &fixture.owners {
            read(owner, object)
                .await
                .expect("owner already persisted the object");
        }
    }

    // All four slots must be reusable, even after the overflow and lost replies.
    let reads = start_missing(&client, &recovery);
    let holds = fixture.lab.held(&recovery, Kind::Read).await;
    release_all(holds, reads).await;
    let fresh = contenders.last().unwrap();
    assert_eq!(
        missing(&client, fresh).await.unwrap(),
        std::slice::from_ref(&fresh.digest)
    );
    batch_upload(&client, fresh)
        .await
        .expect("a fresh explicit submission succeeds");
    fixture.copies(&client, fresh).await;
}
