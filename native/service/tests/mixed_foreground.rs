#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Mixed batch traffic against two real mirror groups during an owner restart.
//! Run with cargo test --locked --offline --test mixed_foreground in native/service.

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
use std::{net::SocketAddrV4, os::unix::process::ExitStatusExt, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{
    Code, Request, Status,
    client::Grpc,
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchUpdateBlobsRequest, BatchUpdateBlobsResponse, Digest,
    batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(10);
const HELD: Duration = Duration::from_secs(55);
const STOP: Duration = Duration::from_secs(2);
const RECOVERY: Duration = Duration::from_secs(20);
const UPDATE: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs";
type Writes = JoinSet<(usize, Result<BatchUpdateBlobsResponse, Status>)>;

struct Blob {
    group: usize,
    digest: Digest,
    bytes: Vec<u8>,
}

impl Blob {
    fn new(group: usize, tag: u8) -> Self {
        for nonce in 0..=u8::MAX {
            let mut bytes = vec![tag; 128 + usize::from(tag)];
            bytes[0] = nonce;
            let hash = Sha256::digest(&bytes);
            // Equal initial groups split the low digest byte by parity.
            if usize::from(hash[0] & 1) == group {
                return Self {
                    group,
                    digest: Digest {
                        hash: format!("{hash:x}"),
                        size_bytes: bytes.len() as i64,
                    },
                    bytes,
                };
            }
        }
        panic!("no synthetic blob for group {group}, tag {tag}");
    }
}

fn start_owner(root: &TestRoot, path: &Path, port: u16) -> Service {
    let mut cmd = root.owner(path, port);
    cmd.env("TOKIO_WORKER_THREADS", "2");
    root.start(cmd, START).expect("start mixed fixture owner")
}

fn crash(service: &mut Service) {
    let exit = service.crash(STOP).expect("reap fixture child");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
}

async fn connect(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(STOP)
        .connect()
        .await
        .expect("connect to mixed fixture")
}

fn request<T>(body: T, limit: Duration) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(limit);
    request
}

fn updates(blobs: &[Blob]) -> BatchUpdateBlobsRequest {
    BatchUpdateBlobsRequest {
        digest_function: 1,
        requests: blobs
            .iter()
            .map(|blob| batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                compressor: 0,
            })
            .collect(),
        ..Default::default()
    }
}

fn acknowledged(response: BatchUpdateBlobsResponse, blobs: &[Blob]) {
    assert_eq!(response.responses.len(), blobs.len());
    for (item, blob) in response.responses.iter().zip(blobs) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            item.status.as_ref().map_or(0, |status| status.code),
            0,
            "{item:?}"
        );
    }
}

fn hold_write(
    channel: Channel,
    index: usize,
    blobs: &[Blob],
    writes: &mut Writes,
) -> (oneshot::Receiver<()>, mpsc::Sender<BatchUpdateBlobsRequest>) {
    let update = updates(blobs);
    let (notice, polled) = oneshot::channel();
    let (release, end) = mpsc::channel(1);
    let mut notice = Some(notice);
    let body = tokio_stream::once(update)
        .chain(tokio_stream::once(()).filter_map(move |()| {
            notice
                .take()
                .unwrap()
                .send(())
                .expect("observe request body");
            None::<BatchUpdateBlobsRequest>
        }))
        .chain(ReceiverStream::new(end));
    writes.spawn(async move {
        let mut grpc = Grpc::new(channel);
        grpc.ready().await.expect("fixture gRPC request ready");
        // Send exactly one unary message. The channel supplies no second
        // message and keeps EOS gated independently of the response.
        let response = grpc.client_streaming(
            request(body, HELD), PathAndQuery::from_static(UPDATE),
            tonic_prost::ProstCodec::<BatchUpdateBlobsRequest, BatchUpdateBlobsResponse>::default(),
        ).await.map(tonic::Response::into_inner);
        (index, response)
    });
    (polled, release)
}

async fn take_write(writes: &mut Writes, index: usize, blobs: &[Blob]) {
    let (completed, reply) = timeout(RPC, writes.join_next())
        .await
        .expect("held batch response deadline")
        .unwrap()
        .unwrap();
    assert_eq!(completed, index, "a still-gated batch completed");
    acknowledged(reply.expect("mixed batch update"), blobs);
}

async fn read(channel: &Channel, expected: &[(&Blob, Code)]) {
    let response = ContentAddressableStorageClient::new(channel.clone())
        .batch_read_blobs(request(
            BatchReadBlobsRequest {
                digest_function: 1,
                digests: expected
                    .iter()
                    .map(|(blob, _)| blob.digest.clone())
                    .collect(),
                ..Default::default()
            },
            RPC,
        ))
        .await
        .expect("mixed batch read")
        .into_inner();
    assert_eq!(response.responses.len(), expected.len());
    for (item, (blob, status)) in response.responses.iter().zip(expected) {
        assert_eq!(
            item.digest.as_ref(),
            Some(&blob.digest),
            "out of order batch read"
        );
        assert_eq!(
            Code::from_i32(item.status.as_ref().map_or(0, |value| value.code)),
            *status,
            "{item:?}"
        );
        assert_eq!(item.compressor, 0);
        if *status == Code::Ok {
            assert_eq!(item.data.as_ref(), blob.bytes);
        } else {
            assert!(item.data.is_empty(), "failed item returned payload");
        }
    }
}

async fn verify_group(address: SocketAddrV4, group: usize, ledger: &[&Blob]) {
    let channel = connect(address).await;
    let expected: Vec<_> = ledger
        .iter()
        .copied()
        .filter(|blob| blob.group == group)
        .map(|blob| (blob, Code::Ok))
        .collect();
    read(&channel, &expected).await;
}

async fn group0_completions(address: SocketAddrV4) -> usize {
    timeout(STOP, async {
        let mut conn = TcpStream::connect(address).await.unwrap();
        conn.write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut response = String::new();
        conn.take(16 << 10)
            .read_to_string(&mut response)
            .await
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        response
            .lines()
            .find_map(|line| {
                line.strip_prefix("forge_mirror_repair_completions_total{group=\"0\"} ")
            })
            .expect("group zero repair completions")
            .parse()
            .unwrap()
    })
    .await
    .expect("repair counter deadline")
}

#[tokio::test]
async fn parallel_group_reads_keep_order_and_bytes_through_mixed_writes_and_owner_rejoin() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let paths: [_; 6] = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
    let mut owners = paths.each_ref().map(|path| start_owner(&root, path, 0));
    let addresses = owners.each_ref().map(|owner| owner.ready.address);
    let [a, b, c, d, e, f] = addresses.map(|address| address.port());
    let mut cmd = root.router(&actions, 0, &[[a, b, c], [d, e, f]]);
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    let mut router = root
        .start(cmd, START)
        .expect("start mixed fixture authority");
    let channel = connect(router.ready.address).await;
    let metrics = router.ready.inventory.unwrap();

    let seeds = [Blob::new(0, 1), Blob::new(1, 2)];
    let absent = Blob::new(1, 3); // Match a healthy group for unambiguous misses.
    let degraded = [Blob::new(1, 4), Blob::new(0, 5), Blob::new(0, 6)];
    let returning = [Blob::new(0, 7), Blob::new(1, 8)];
    let stable_read = [
        (&seeds[1], Code::Ok),
        (&absent, Code::NotFound),
        (&seeds[0], Code::Ok),
        (&seeds[1], Code::Ok),
        (&seeds[0], Code::Ok),
        (&absent, Code::NotFound),
    ];
    acknowledged(
        ContentAddressableStorageClient::new(channel.clone())
            .batch_update_blobs(request(updates(&seeds), RPC))
            .await
            .unwrap()
            .into_inner(),
        &seeds,
    );

    let mut writes = JoinSet::new();
    let (first_sent, first_eof) = hold_write(channel.clone(), 0, &degraded, &mut writes);
    let (second_sent, second_eof) = hold_write(channel.clone(), 1, &returning, &mut writes);
    timeout(RPC, async {
        first_sent.await.unwrap();
        second_sent.await.unwrap();
    })
    .await
    .expect("both batch request bodies polled");
    read(
        &channel,
        &[
            (&degraded[1], Code::NotFound),
            (&returning[1], Code::NotFound),
        ],
    )
    .await;

    crash(&mut owners[2]);
    read(&channel, &stable_read).await;
    assert!(
        writes.try_join_next().is_none(),
        "a batch completed before its EOS"
    );
    drop(first_eof);
    tokio::join!(
        take_write(&mut writes, 0, &degraded),
        read(&channel, &stable_read)
    );
    let during: Vec<_> = seeds.iter().chain(&degraded).collect();
    for slot in [0, 1, 3, 4, 5] {
        verify_group(addresses[slot], slot / 3, &during).await;
    }
    assert_eq!(group0_completions(metrics).await, 0);

    owners[2] = start_owner(&root, &paths[2], addresses[2].port());
    assert_eq!(owners[2].ready.address, addresses[2]);
    timeout(RECOVERY, async {
        loop {
            let completed = group0_completions(metrics).await;
            assert!(completed <= 2);
            if completed == 2 {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("acknowledged outage writes repaired after owner rejoin");
    verify_group(addresses[2], 0, &during).await;
    assert!(
        writes.try_join_next().is_none(),
        "second batch completed before its EOS"
    );
    let acknowledged_read = [
        (&degraded[2], Code::Ok),
        (&seeds[1], Code::Ok),
        (&degraded[0], Code::Ok),
        (&degraded[2], Code::Ok),
        (&absent, Code::NotFound),
        (&degraded[0], Code::Ok),
    ];
    drop(second_eof);
    tokio::join!(
        take_write(&mut writes, 1, &returning),
        read(&channel, &acknowledged_read)
    );

    let ledger: Vec<_> = during.into_iter().chain(&returning).collect();
    for (slot, address) in addresses.into_iter().enumerate() {
        verify_group(address, slot / 3, &ledger).await;
    }
    let final_read: Vec<_> = ledger
        .into_iter()
        .rev()
        .chain([&returning[0], &degraded[0]])
        .map(|blob| (blob, Code::Ok))
        .collect();
    read(&channel, &final_read).await;
    crash(&mut router);
    let authority = Store::open(&actions, 16 << 20, 1024, 4096).unwrap();
    assert!(authority.pending_repairs(None).unwrap().is_empty());
    for owner in &mut owners {
        crash(owner);
    }
}
