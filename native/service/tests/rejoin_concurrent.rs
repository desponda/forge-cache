//! Run with cargo test --offline --locked --test rejoin_concurrent in native/service.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)] // Only the shared process supervisor is needed.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Upstream protobuf comments.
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
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest,
        batch_update_blobs_request::Request as Put,
        batch_update_blobs_response::Response as PutResult,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{QueryWriteStatusRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(12);
const STOP: Duration = Duration::from_secs(5);
const RPC: Duration = Duration::from_secs(8);
const CONVERGE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(50);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_edges_preserve_the_exact_degraded_union_across_authority_restart() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("concurrent rejoin fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let actions = root.store("authority").unwrap();
    let dirs: [PathBuf; 3] = std::array::from_fn(|i| root.store(&format!("owner-{i}")).unwrap());
    let mut owners = dirs.each_ref().map(|dir| start(&root, root.owner(dir, 0)));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut authority = authority_at(&root, &actions, 0, ports);
    let authority_port = authority.ready.address.port();
    let mut edges = [(); 2].map(|()| edge_at(&root, &actions, authority_port));
    let (edge0, edge1) = tokio::join!(Client::connect(&edges[0]), Client::connect(&edges[1]));
    let (owner0, owner1, owner2) = tokio::join!(
        Client::connect(&owners[0]),
        Client::connect(&owners[1]),
        Client::connect(&owners[2]),
    );

    let seed = Blob::new(b"three complete copies before the outage");
    let shared = Blob::new(b"overlapping write acknowledged by both edges");
    let left = Blob::new(b"distinct left");
    let right = Blob::new(b"distinct right with another size");
    let refused_left = Blob::new(b"left edge work without a debt authority");
    let refused_right = Blob::new(b"right edge work without a debt authority");

    let healthy = [&seed];
    assert_written(edge0.write(&healthy).await.unwrap(), &healthy);
    owner2.assert_reads(&healthy, &[]).await;
    drop(owner2);
    stop(&mut owners[2]);

    // The same group serves both ready connections. Poll both writes together
    // so neither client waits for the other's acknowledgement before sending.
    // Duplicates on each edge and across edges must use one durable row.
    let left_batch = [&shared, &left, &shared];
    let right_batch = [&right, &shared, &right];
    let (left_ack, right_ack) = tokio::join!(edge0.write(&left_batch), edge1.write(&right_batch));
    assert_written(left_ack.unwrap(), &left_batch);
    assert_written(right_ack.unwrap(), &right_batch);
    let owed = [&shared, &left, &right];
    let all = [&seed, &shared, &left, &right];
    tokio::join!(
        owner0.assert_reads(&all, &[]),
        owner1.assert_reads(&all, &[])
    );

    stop(&mut authority);
    assert_debt(&actions, &owed);
    let [refused0, refused1] = [[&refused_left], [&refused_right]];
    let (unack0, unack1) = tokio::join!(edge0.write(&refused0), edge1.write(&refused1));
    for response in [unack0, unack1] {
        assert_unavailable(
            response.expect_err("degraded write acknowledged without its authority"),
        );
    }
    let unacknowledged = [&refused_left, &refused_right];
    tokio::join!(
        owner0.assert_reads(&unacknowledged, &[]),
        owner1.assert_reads(&unacknowledged, &[]),
        edge0.assert_reads(&all, &[]),
        edge1.assert_reads(&all, &[]),
    );
    assert_debt(&actions, &owed);

    // Restart the original authority on the same port while both edges and
    // the two survivors remain live. Leave the failed owner down to prove
    // completion queries recover from the ledger, not from a third copy.
    authority = authority_at(&root, &actions, authority_port, ports);
    assert_eq!(authority.ready.address.port(), authority_port);
    tokio::join!(edge0.confirm_all(&owed), edge1.confirm_all(&owed));
    for edge in [&edge0, &edge1] {
        for blob in unacknowledged {
            let error = edge
                .confirm(blob)
                .await
                .expect_err("refused key has durable completion");
            assert_eq!(error.code(), Code::NotFound, "{error}");
        }
    }

    owners[2] = start(&root, root.owner(&dirs[2], ports[2]));
    assert_eq!(owners[2].ready.address.port(), ports[2]);
    let returned = Client::connect(&owners[2]).await;
    let metrics = authority
        .ready
        .inventory
        .expect("authority metrics endpoint");
    timeout(CONVERGE, async {
        loop {
            let completed = completions(metrics).await;
            assert!(
                completed <= owed.len() as u64,
                "unexpected repair count: {completed}"
            );
            if completed == owed.len() as u64 {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("authority did not converge after owner rejoin");
    // The metric increments after durable debt removal. Each exact read,
    // including at the rejoined owner, now has a committed copy to verify.
    tokio::join!(
        owner0.assert_reads(&all, &[]),
        owner1.assert_reads(&all, &[]),
        returned.assert_reads(&all, &unacknowledged),
        edge0.assert_reads(&all, &[]),
        edge1.assert_reads(&all, &[]),
    );
    stop(&mut authority);
    assert_debt(&actions, &[]);
    drop((edge0, edge1, owner0, owner1, returned));
    for service in edges.iter_mut().chain(&mut owners) {
        stop(service);
    }
}

fn start(root: &TestRoot, command: Command) -> Service {
    root.start(command, START)
        .expect("fixture service readiness")
}

fn stop(service: &mut Service) {
    // Continue driving client HTTP/2 while the supervisor waits for drain.
    let exit = tokio::task::block_in_place(|| service.terminate(STOP))
        .unwrap_or_else(|error| panic!("clean shutdown of {}: {error}", service.ready.address));
    assert!(exit.status.success(), "{exit:?}");
}

fn enable_repair(command: &mut Command) {
    command
        .env("FORGE_EDGE_REPAIR", "1")
        .env("FORGE_MIRROR_ACKS", "2");
}

fn authority_at(root: &TestRoot, actions: &Path, port: u16, owners: [u16; 3]) -> Service {
    let mut command = root.router(actions, port, &[owners]);
    enable_repair(&mut command);
    command.env("FORGE_INVENTORY_PORT", "0");
    start(root, command)
}

fn edge_at(root: &TestRoot, actions: &Path, authority_port: u16) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_CLUSTER_PARALLEL", "1")
        .arg("cluster-edge")
        .arg(actions)
        .arg("0")
        .arg(authority_port.to_string());
    enable_repair(&mut command);
    start(root, command)
}

fn assert_debt(actions: &Path, blobs: &[&Blob]) {
    let store = Store::open(actions, 16 << 20, 1024, 4096).expect("open stopped authority");
    let mut expected: Vec<_> = blobs
        .iter()
        .map(|blob| (blob.key, blob.bytes.len() as u64))
        .collect();
    expected.sort_unstable();
    // The ledger reader returns as many as 16 entries and our expected union
    // contains three. Equality checks the whole sorted ledger in this fixture.
    assert_eq!(store.pending_repairs(None).unwrap(), expected);
}

async fn completions(address: SocketAddrV4) -> u64 {
    timeout(Duration::from_secs(2), async {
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
        response
            .lines()
            .find_map(|line| {
                line.strip_prefix("forge_mirror_repair_completions_total{group=\"0\"} ")
            })
            .expect("missing group 0 completion metric")
            .parse()
            .expect("invalid completion count")
    })
    .await
    .expect("metrics deadline")
}

struct Blob {
    bytes: &'static [u8],
    key: [u8; 32],
    digest: Digest,
    upload: String,
}

impl Blob {
    fn new(bytes: &'static [u8]) -> Self {
        let hash = Sha256::digest(bytes);
        let size = bytes.len();
        Self {
            bytes,
            key: hash.into(),
            digest: Digest {
                hash: format!("{hash:x}"),
                size_bytes: size as i64,
            },
            upload: format!("uploads/rejoin/blobs/{hash:x}/{size}"),
        }
    }
}

struct Client(Channel);

impl Client {
    async fn connect(service: &Service) -> Self {
        let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
            .unwrap()
            .connect_timeout(STOP)
            .timeout(RPC)
            .connect()
            .await
            .expect("connect to fixture service");
        Self(channel)
    }

    async fn write(&self, blobs: &[&Blob]) -> Result<Vec<PutResult>, Status> {
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(8192);
        let reply = client
            .batch_update_blobs(request(BatchUpdateBlobsRequest {
                digest_function: 1,
                requests: blobs
                    .iter()
                    .map(|blob| Put {
                        digest: Some(blob.digest.clone()),
                        data: blob.bytes.to_vec(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }))
            .await?;
        Ok(reply.into_inner().responses)
    }

    async fn assert_reads(&self, present: &[&Blob], missing: &[&Blob]) {
        let expected = present
            .iter()
            .map(|&blob| (blob, Code::Ok, blob.bytes))
            .chain(missing.iter().map(|&blob| (blob, Code::NotFound, &[][..])))
            .collect::<Vec<_>>();
        let mut client =
            ContentAddressableStorageClient::new(self.0.clone()).max_decoding_message_size(8192);
        let result = client
            .batch_read_blobs(request(BatchReadBlobsRequest {
                digest_function: 1,
                digests: expected
                    .iter()
                    .map(|(blob, _, _)| blob.digest.clone())
                    .collect(),
                ..Default::default()
            }))
            .await
            .expect("exact read")
            .into_inner()
            .responses;
        assert_eq!(result.len(), expected.len());
        for (item, (blob, status, bytes)) in result.iter().zip(expected) {
            assert_eq!(item.digest.as_ref(), Some(&blob.digest));
            assert_eq!(item.compressor, 0);
            assert_eq!(
                code(item.status.as_ref().map(|status| status.code)),
                status,
                "{item:?}"
            );
            assert_eq!(item.data.as_ref(), bytes);
        }
    }

    async fn confirm(&self, blob: &Blob) -> Result<(), Status> {
        let mut client = ByteStreamClient::new(self.0.clone());
        let reply = client
            .query_write_status(request(QueryWriteStatusRequest {
                resource_name: blob.upload.clone(),
            }))
            .await?
            .into_inner();
        assert!(reply.complete);
        assert_eq!(reply.committed_size, blob.bytes.len() as i64);
        Ok(())
    }

    async fn confirm_all(&self, blobs: &[&Blob]) {
        timeout(CONVERGE, async {
            for blob in blobs {
                loop {
                    match self.confirm(blob).await {
                        Ok(()) => break,
                        Err(error) => {
                            assert_unavailable(error);
                            sleep(POLL).await;
                        }
                    }
                }
            }
        })
        .await
        .expect("edge did not regain access to acknowledged debt");
    }
}

fn assert_written(replies: Vec<PutResult>, expected: &[&Blob]) {
    assert_eq!(replies.len(), expected.len());
    for (item, blob) in replies.iter().zip(expected) {
        assert_eq!(item.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            code(item.status.as_ref().map(|status| status.code)),
            Code::Ok,
            "{item:?}"
        );
    }
}

fn assert_unavailable(error: Status) {
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
}

fn code(raw: Option<i32>) -> Code {
    raw.map_or(Code::Ok, Code::from_i32)
}

fn request<T>(data: T) -> Request<T> {
    let mut request = Request::new(data);
    request.set_timeout(RPC);
    request
}
