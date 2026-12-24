#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Exercise real two-ack and strict mirror waves against loopback owners.

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod bytestream {
    tonic::include_proto!("google.bytestream");
}

#[path = "support/mod.rs"]
mod support;

use bytestream::{WriteRequest, byte_stream_client::ByteStreamClient};
use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_stream::StreamExt;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, Digest,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(8);
const RECOVERY: Duration = Duration::from_secs(30);

fn endpoint(address: SocketAddrV4) -> Endpoint {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .timeout(RPC)
}

async fn cas(address: SocketAddrV4) -> ContentAddressableStorageClient<Channel> {
    ContentAddressableStorageClient::new(endpoint(address).connect().await.unwrap())
}

async fn stream(address: SocketAddrV4) -> ByteStreamClient<Channel> {
    ByteStreamClient::new(endpoint(address).connect().await.unwrap())
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

async fn upload(
    address: SocketAddrV4,
    bytes: &[u8],
    supplied_hash: &str,
) -> Result<i64, tonic::Status> {
    let resource = format!("uploads/wave-test/blobs/{supplied_hash}/{}", bytes.len());
    let request = Request::new(tokio_stream::iter([WriteRequest {
        resource_name: resource,
        write_offset: 0,
        finish_write: true,
        data: bytes.to_vec(),
    }]));
    stream(address)
        .await
        .write(request)
        .await
        .map(|reply| reply.into_inner().committed_size)
}

async fn has(address: SocketAddrV4, blob: &Digest, expected: &[u8]) -> bool {
    let reply = cas(address)
        .await
        .batch_read_blobs(BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![blob.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let Some(item) = reply.responses.first() else {
        return false;
    };
    if item.status.as_ref().map_or(0, |status| status.code) == 0 {
        assert_eq!(item.digest.as_ref(), Some(blob));
        assert_eq!(item.data, expected);
        true
    } else {
        assert_eq!(
            Code::from_i32(item.status.as_ref().unwrap().code),
            Code::NotFound
        );
        false
    }
}

async fn repair_completions(address: SocketAddrV4) -> u64 {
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
        .take(16 * 1024)
        .read_to_string(&mut response)
        .await
        .unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    response
        .lines()
        .find_map(|line| line.strip_prefix("forge_mirror_repair_completions_total{group=\"0\"} "))
        .expect("repair completion metric")
        .parse()
        .unwrap()
}

fn durable_repairs(actions: &Path) -> Vec<([u8; 32], u64)> {
    Store::open(actions, 16 << 20, 1024, 4096)
        .expect("open stopped router authority")
        .pending_repairs(None)
        .expect("read durable repair queue")
}

fn start_router(
    root: &TestRoot,
    actions: &std::path::Path,
    ports: [u16; 3],
    tolerate: bool,
) -> Service {
    let mut command = root.router(actions, 0, &[ports]);
    command.env("FORGE_INVENTORY_PORT", "0");
    if tolerate {
        command.env("FORGE_MIRROR_ACKS", "2");
    }
    command.env("FORGE_CLUSTER_PARALLEL", "1");
    root.start(command, START).expect("start router")
}

#[tokio::test]
async fn two_ack_upload_repairs_after_owner_and_router_restart_while_strict_fails_closed() {
    timeout(Duration::from_secs(75), exercise())
        .await
        .expect("replica integrity deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dirs = ["owner-a", "owner-b", "owner-c"].map(|name| root.store(name).unwrap());
    let strict_dir = root.store("strict-actions").unwrap();
    let tolerant_dir = root.store("tolerant-actions").unwrap();
    let mut owners = dirs
        .iter()
        .map(|dir| root.start(root.owner(dir, 0), START).expect("start owner"))
        .collect::<Vec<_>>();
    let ports: [u16; 3] = owners
        .iter()
        .map(|owner| owner.ready.address.port())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let mut strict = start_router(&root, &strict_dir, ports, false);
    let mut tolerant = start_router(&root, &tolerant_dir, ports, true);

    // Invalid content-addressed bytes are rejected before a peer is called.
    let invalid = b"bytes that do not match the declared digest";
    let wrong = "00".repeat(32);
    let status = upload(tolerant.ready.address, invalid, &wrong)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let invalid_digest = Digest {
        hash: wrong,
        size_bytes: invalid.len() as i64,
    };
    for owner in &owners {
        assert!(!has(owner.ready.address, &invalid_digest, invalid).await);
    }

    // An incomplete request body cannot publish to any owner while it is held.
    let partial = b"a body which never reaches finish_write";
    let partial_digest = digest(partial);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut tx = Some(tx);
    let request = Request::new(
        tokio_stream::iter([WriteRequest {
            resource_name: format!(
                "uploads/wave-held/blobs/{}/{}",
                partial_digest.hash,
                partial.len()
            ),
            write_offset: 0,
            finish_write: false,
            data: partial.to_vec(),
        }])
        .chain(tokio_stream::once(()).filter_map(move |_| {
            let _ = tx.take().unwrap().send(());
            None::<WriteRequest>
        }))
        .chain(tokio_stream::pending()),
    );
    let mut held = stream(tolerant.ready.address).await;
    let task = tokio::spawn(async move { held.write(request).await });
    timeout(RPC, rx)
        .await
        .expect("client produced incomplete frame")
        .unwrap();
    for owner in &owners {
        assert!(!has(owner.ready.address, &partial_digest, partial).await);
    }
    task.abort();
    let _ = task.await;

    owners[2].crash(RPC).expect("stop one owner");
    let strict_bytes = b"strict quorum cannot commit with one owner unavailable";
    let strict_digest = digest(strict_bytes);
    let strict_status = upload(strict.ready.address, strict_bytes, &strict_digest.hash)
        .await
        .unwrap_err();
    assert_eq!(strict_status.code(), Code::Unavailable);

    let durable = b"two acknowledgements create repair debt";
    let durable_digest = digest(durable);
    assert_eq!(
        upload(tolerant.ready.address, durable, &durable_digest.hash)
            .await
            .unwrap(),
        durable.len() as i64
    );
    assert!(has(owners[0].ready.address, &durable_digest, durable).await);
    assert!(has(owners[1].ready.address, &durable_digest, durable).await);
    let metrics = tolerant.ready.inventory.expect("router metrics listener");
    assert_eq!(repair_completions(metrics).await, 0);

    tolerant.crash(RPC).expect("stop router");
    assert_eq!(
        durable_repairs(&tolerant_dir),
        vec![(Sha256::digest(durable).into(), durable.len() as u64)],
        "two-ack success must persist repair debt across router restart"
    );
    tolerant = start_router(&root, &tolerant_dir, ports, true);
    let metrics = tolerant.ready.inventory.unwrap();
    owners[2] = root
        .start(root.owner(&dirs[2], ports[2]), START)
        .expect("restart owner");
    timeout(RECOVERY, async {
        loop {
            if repair_completions(metrics).await == 1
                && has(owners[2].ready.address, &durable_digest, durable).await
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("repair debt did not complete");
    for owner in &owners {
        assert!(has(owner.ready.address, &durable_digest, durable).await);
    }

    strict.crash(RPC).expect("stop strict router");
    tolerant.crash(RPC).expect("stop tolerant router");
    // Let the runtime drain direct gRPC connections during owner shutdown.
    tokio::task::spawn_blocking(move || {
        for owner in &mut owners {
            let exit = owner.terminate(RPC).expect("stop owner");
            assert!(exit.status.success());
        }
    })
    .await
    .unwrap();
}
