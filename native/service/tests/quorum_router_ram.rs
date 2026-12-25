//! Cached CAS payloads on a quorum router still require a live receipt.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[path = "quorum_router_ram/voters.rs"]
mod voters;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
use tonic::{Code, Request, Response, Status, transport::Channel};
use wire::{
    build::bazel::remote::execution::v2 as api,
    google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, byte_stream_client::ByteStreamClient,
    },
};

const START: Duration = Duration::from_secs(10);
const CALL: Duration = Duration::from_secs(8);
const STORE_BYTES: u64 = 16 << 20;
const WARM_BATCH: &[u8] = &[71; 4096];
const WARM_STREAM: &[u8] = &[29; 7168];
const PARTIAL: &[u8] = &[53; 8192];
const UNPUBLISHED: &[u8] = b"owner bytes with no catalog receipt";
const ACTION: &[u8] = b"action with cached output";

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn action() -> api::ActionResult {
    api::ActionResult {
        exit_code: 7,
        stdout_digest: Some(digest(WARM_STREAM)),
        ..Default::default()
    }
}

fn resource(data: &[u8]) -> String {
    let hash = digest(data).hash;
    format!("blobs/{hash}/{}", data.len())
}

fn request<T>(value: T) -> Request<T> {
    let mut request = Request::new(value);
    request.set_timeout(CALL);
    request
}

fn channel(service: &Service) -> Channel {
    Channel::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_lazy()
}

async fn batch(
    channel: Channel,
    data: &[u8],
) -> Result<api::batch_read_blobs_response::Response, Status> {
    let digest = digest(data);
    let request = request(api::BatchReadBlobsRequest {
        digests: vec![digest.clone()],
        digest_function: 1,
        ..Default::default()
    });
    let reply =
        api::content_addressable_storage_client::ContentAddressableStorageClient::new(channel)
            .batch_read_blobs(request)
            .await?;
    let [row]: [_; 1] = reply.into_inner().responses.try_into().unwrap();
    assert_eq!(row.digest.as_ref(), Some(&digest));
    assert_eq!(row.compressor, 0);
    Ok(row)
}

fn exact(row: api::batch_read_blobs_response::Response, code: Code, bytes: &[u8]) {
    assert_eq!(
        row.status.as_ref().map_or(0, |status| status.code),
        code as i32,
        "{row:?}"
    );
    assert_eq!(row.data.as_ref(), bytes);
}

async fn stream(channel: Channel, data: &[u8], offset: i64, limit: i64) -> Result<Vec<u8>, Status> {
    let mut client = ByteStreamClient::new(channel);
    let mut reply = client
        .read(request(ReadRequest {
            resource_name: resource(data),
            read_offset: offset,
            read_limit: limit,
        }))
        .await?
        .into_inner();
    let mut bytes = Vec::new();
    loop {
        match reply.message().await {
            Ok(Some(frame)) => {
                assert!(!frame.data.is_empty() && bytes.len() + frame.data.len() <= data.len());
                bytes.extend_from_slice(&frame.data);
            }
            Ok(None) => break,
            Err(error) => {
                assert!(bytes.is_empty(), "refused read exposed payload bytes");
                return Err(error);
            }
        }
    }
    Ok(bytes)
}

fn get_action() -> Request<api::GetActionResultRequest> {
    request(api::GetActionResultRequest {
        action_digest: Some(digest(ACTION)),
        digest_function: 1,
        ..Default::default()
    })
}

fn unavailable<T: std::fmt::Debug>(reply: Result<T, Status>) {
    let error = reply.expect_err("authoritative operation unexpectedly succeeded");
    assert!(
        matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
        "{error}"
    );
}

fn start(root: &TestRoot, command: Command) -> Service {
    root.start(command, START)
        .expect("fixture process readiness")
}

fn stop(mut service: Service) {
    let result = service
        .terminate(START)
        .expect("terminate and reap fixture process");
    assert!(result.status.success(), "{result:?}");
}

struct Owner {
    dir: PathBuf,
    pin: [u8; 32],
    port: u16,
    service: Service,
}

impl Owner {
    fn start(root: &TestRoot, index: usize) -> Self {
        let dir = root.store(&format!("owner-{index}")).unwrap();
        let mut store = Store::open(&dir, STORE_BYTES, 1024, 4096).unwrap();
        let pin = store.ensure_member_id().unwrap();
        if index < 2 {
            for data in [WARM_BATCH, WARM_STREAM, PARTIAL, UNPUBLISHED] {
                store.put(Sha256::digest(data).into(), data).unwrap();
            }
        }
        drop(store);
        let service = start(root, root.owner(&dir, 0));
        let port = service.ready.address.port();
        Self {
            dir,
            pin,
            port,
            service,
        }
    }
}

async fn metrics(address: SocketAddrV4) -> String {
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut output = String::new();
    socket
        .take(65536)
        .read_to_string(&mut output)
        .await
        .unwrap();
    assert!(output.starts_with("HTTP/1.1 200 ") && output.len() < 65536);
    output
}

fn metric(text: &str, name: &str) -> u64 {
    let prefix = format!("forge_mirror_repair_{name}_total{{group=\"0\"}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .expect("repair metric for committed group")
        .parse()
        .unwrap()
}

fn reopen_empty(root: &TestRoot, dir: &Path, pin: [u8; 32], port: u16) -> Service {
    let mut store = Store::open_existing(dir, STORE_BYTES, 1024, 4096).unwrap();
    assert_eq!(store.member_id().unwrap(), Some(pin));
    let key = Sha256::digest(WARM_STREAM).into();
    if store.contains(key, WARM_STREAM.len() as u64).unwrap() {
        assert!(store.evict(key, |_| Ok(Vec::new())).unwrap().is_some());
    }
    assert!(!store.contains(key, WARM_STREAM.len() as u64).unwrap());
    drop(store);
    let mut command = root.owner(dir, port);
    command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    start(root, command)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_router_ram_keeps_payload_hits_separate_from_catalog_and_repair() {
    let root = TestRoot::new().unwrap();
    let owners = [0, 1, 2].map(|index| Owner::start(&root, index));
    let lab = voters::Lab::start(
        &root,
        owners.each_ref().map(|owner| (owner.port, owner.pin)),
    )
    .await;
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .env("FORGE_FRONTEND_RAM_BYTES", (1 << 20).to_string())
        .env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit")
        .arg("quorum-router")
        .arg(&lab.config)
        .arg("0");
    let router = start(&root, command);
    let router_channel = channel(&router);

    timeout(CALL, async {
        exact(
            batch(router_channel.clone(), WARM_BATCH).await.unwrap(),
            Code::Ok,
            WARM_BATCH,
        );
        assert_eq!(
            stream(router_channel.clone(), WARM_STREAM, 0, 0)
                .await
                .unwrap(),
            WARM_STREAM
        );
        assert_eq!(
            stream(router_channel.clone(), PARTIAL, 9, 19)
                .await
                .unwrap(),
            &PARTIAL[9..28]
        );
        exact(
            batch(channel(&owners[0].service), UNPUBLISHED)
                .await
                .unwrap(),
            Code::Ok,
            UNPUBLISHED,
        );
        exact(
            batch(router_channel.clone(), UNPUBLISHED).await.unwrap(),
            Code::NotFound,
            &[],
        );
        let result = api::action_cache_client::ActionCacheClient::new(router_channel.clone())
            .get_action_result(get_action())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(result, action());
    })
    .await
    .expect("cache warmup and authoritative controls");

    let stopped = owners.map(|owner| {
        stop(owner.service);
        (owner.dir, owner.pin, owner.port)
    });
    timeout(CALL, async {
        // Cross-method hits must work with no owners at all.
        assert_eq!(
            stream(router_channel.clone(), WARM_BATCH, 3, 21)
                .await
                .unwrap(),
            &WARM_BATCH[3..24]
        );
        exact(
            batch(router_channel.clone(), WARM_STREAM).await.unwrap(),
            Code::Ok,
            WARM_STREAM,
        );
        unavailable(stream(router_channel.clone(), PARTIAL, 9, 19).await);
        let query = ByteStreamClient::new(router_channel.clone())
            .query_write_status(request(QueryWriteStatusRequest {
                resource_name: format!("uploads/warm/{}", resource(WARM_STREAM)),
            }))
            .await;
        unavailable(query);
        let presence =
            api::content_addressable_storage_client::ContentAddressableStorageClient::new(
                router_channel.clone(),
            )
            .find_missing_blobs(request(api::FindMissingBlobsRequest {
                blob_digests: vec![digest(WARM_STREAM)],
                digest_function: 1,
                ..Default::default()
            }))
            .await;
        unavailable(presence);
        let mut actions = api::action_cache_client::ActionCacheClient::new(router_channel.clone());
        unavailable(actions.get_action_result(get_action()).await);
        unavailable(
            actions
                .update_action_result(request(api::UpdateActionResultRequest {
                    action_digest: Some(digest(ACTION)),
                    action_result: Some(action()),
                    digest_function: 1,
                    ..Default::default()
                }))
                .await,
        );
    })
    .await
    .expect("owner outage controls");

    lab.offline(true);
    timeout(CALL, async {
        unavailable(batch(router_channel.clone(), WARM_BATCH).await);
        unavailable(stream(router_channel.clone(), WARM_STREAM, 0, 0).await);
    })
    .await
    .expect("quorum outage gate");
    lab.offline(false);
    lab.remove_receipt(WARM_BATCH);
    timeout(CALL, async {
        exact(
            batch(router_channel.clone(), WARM_BATCH).await.unwrap(),
            Code::NotFound,
            &[],
        );
        assert_eq!(
            stream(router_channel.clone(), WARM_BATCH, 0, 0)
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        exact(
            batch(router_channel.clone(), WARM_STREAM).await.unwrap(),
            Code::Ok,
            WARM_STREAM,
        );
    })
    .await
    .expect("warmed data still requires its exact receipt");

    // All three pinned owners are back and can accept writes, but none
    // retains this output. A cached copy never supplies repair source bytes.
    let owners = stopped.map(|(dir, pin, port)| reopen_empty(&root, &dir, pin, port));
    let inventory = router.ready.inventory.unwrap();
    let initial = timeout(CALL, metrics(inventory)).await.unwrap();
    let failures = metric(&initial, "failures");
    lab.repair_ticket(WARM_STREAM);
    timeout(CALL, async {
        loop {
            let observed = metrics(inventory).await;
            assert_eq!(metric(&observed, "completions"), 0);
            if metric(&observed, "failures") > failures {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        for owner in &owners {
            exact(
                batch(channel(owner), WARM_STREAM).await.unwrap(),
                Code::NotFound,
                &[],
            );
        }
        exact(
            batch(router_channel.clone(), WARM_STREAM).await.unwrap(),
            Code::Ok,
            WARM_STREAM,
        );
    })
    .await
    .expect("repair worker attempted the ticket without a source");

    lab.rewrite_config();
    timeout(CALL, async {
        let batch = batch(router_channel.clone(), WARM_STREAM)
            .await
            .unwrap_err();
        assert_eq!(batch.code(), Code::FailedPrecondition);
        let stream = stream(router_channel, WARM_STREAM, 0, 0).await.unwrap_err();
        assert_eq!(stream.code(), Code::FailedPrecondition);
    })
    .await
    .expect("cached payload must respect placement revision validation");
    stop(router);
    owners.into_iter().for_each(stop);
    lab.shutdown().await;
}
