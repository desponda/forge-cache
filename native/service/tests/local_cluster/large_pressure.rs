//! Exercise a real owner byte quota without filling the test filesystem.
use super::{
    Launch, PORT_FIXTURE, START, TestRoot, address, api, closed, exact, put, ready, request,
    reserve, timeout, wire,
};
use api::{
    action_cache_client::ActionCacheClient,
    content_addressable_storage_client::ContentAddressableStorageClient,
};
use forge_service::store::OBJECT_LIMIT;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    path::Path,
    process::Command,
    time::Duration,
};
use tonic::{Code, Request, transport::Channel};
use wire::google::bytestream::{QueryWriteStatusRequest, WriteRequest};

#[path = "../large_two_ack/protocol.rs"]
mod protocol;

const SIZE: usize = OBJECT_LIMIT + 37;
const OWNER_QUOTA: usize = 18 << 20;
const FRAME: usize = 64 << 10;
const RPC: Duration = Duration::from_secs(30);
const SMALL: &[u8] = b"small CAS stays writable under large-object pressure";

fn command(launch: &Launch, dir: &Path, ports: [u16; 4], scratch: &Path, strict: bool) -> Command {
    let mut command = launch.command(dir, ports, strict);
    command
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_MAX_BYTES", OWNER_QUOTA.to_string())
        .env("FORGE_MIRROR_ACKS", "2");
    if !strict {
        command.env("FORGE_LOCAL_CREATE_NEW", "1");
    }
    command
}

fn digest(key: [u8; 32], size: usize) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
        size_bytes: size as i64,
    }
}

fn bytes_digest(bytes: &[u8]) -> api::Digest {
    digest(Sha256::digest(bytes).into(), bytes.len())
}

// Every word at an eight-byte boundary is distinct. A valid upload cannot
// collapse to a small repeated chunk that would fit in the remaining quota.
fn frame(offset: usize) -> Vec<u8> {
    let mut data = Vec::with_capacity(FRAME);
    for word in (offset / 8)..(offset + FRAME) / 8 {
        data.extend_from_slice(
            &(word as u64)
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .to_le_bytes(),
        );
    }
    data.truncate(SIZE - offset);
    data
}

async fn quota_refusal(channel: Channel) -> (api::Digest, String) {
    let mut hash = Sha256::new();
    for offset in (0..SIZE).step_by(FRAME) {
        hash.update(frame(offset));
    }
    let digest = digest(hash.finalize().into(), SIZE);
    let upload = format!("uploads/quota/blobs/{}/{}", digest.hash, digest.size_bytes);
    let mut name = upload.clone();
    let frames = tokio_stream::iter((0..SIZE).step_by(FRAME).map(move |offset| {
        let data = frame(offset);
        WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: offset as i64,
            finish_write: offset + data.len() == SIZE,
            data,
        }
    }));
    let mut request = Request::new(frames);
    request.set_timeout(RPC);
    let error = timeout(RPC, protocol::client(channel).write(request))
        .await
        .expect("quota reply deadline")
        .expect_err("large upload exceeding owner byte quota was acknowledged");
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "cache full");
    (digest, upload)
}

async fn assert_unpublished(channel: Channel, digest: &api::Digest, upload: &str) {
    let missing = ContentAddressableStorageClient::new(channel.clone())
        .find_missing_blobs(request(api::FindMissingBlobsRequest {
            blob_digests: vec![digest.clone()],
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .missing_blob_digests;
    assert_eq!(&missing, std::slice::from_ref(digest));
    let error = protocol::client(channel)
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: upload.into(),
        }))
        .await
        .expect_err("quota-refused upload was reported complete");
    assert_eq!(error.code(), Code::NotFound);
}

async fn hit(channel: &Channel, key: &api::Digest, expected: &api::ActionResult) {
    let mut lookup = Request::new(api::GetActionResultRequest {
        action_digest: Some(key.clone()),
        ..Default::default()
    });
    lookup.set_timeout(RPC);
    let actual = timeout(
        RPC,
        ActionCacheClient::new(channel.clone()).get_action_result(lookup),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    assert_eq!(&actual, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_quota_refusal_preserves_small_cas_and_verified_action_after_restart() {
    let _ports = PORT_FIXTURE.lock().await;
    timeout(Duration::from_secs(120), exercise())
        .await
        .expect("large quota fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.path().join("pressure cache");
    let scratch = root
        .store("pressure scratch")
        .unwrap()
        .canonicalize()
        .unwrap();
    let (held, ports) = reserve();
    drop(held);
    let mut launch = Launch::new(&root, "large-pressure");
    let service = ready(&root, command(&launch, &dir, ports, &scratch, false), ports);
    let channel = protocol::connect(service.ready.address).await;
    let mut routed = protocol::client(channel.clone());
    let large = protocol::Blob::new(71, SIZE);
    let small = bytes_digest(SMALL);
    let action = bytes_digest(b"large quota fixture action");
    let result = api::ActionResult {
        output_files: vec![api::OutputFile {
            path: "large.bin".into(),
            digest: Some(digest(large.key, large.size)),
            ..Default::default()
        }],
        ..Default::default()
    };
    protocol::write(&mut routed, &large).await;
    let mut update = Request::new(api::UpdateActionResultRequest {
        action_digest: Some(action.clone()),
        action_result: Some(result.clone()),
        ..Default::default()
    });
    update.set_timeout(RPC);
    let published = timeout(
        RPC,
        ActionCacheClient::new(channel.clone()).update_action_result(update),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    assert_eq!(published, result);

    let (rejected, upload) = quota_refusal(channel.clone()).await;
    assert_unpublished(channel.clone(), &rejected, &upload).await;
    put(&channel, &small, SMALL).await;
    exact(&channel, &small, SMALL).await;
    hit(&channel, &action, &result).await;
    protocol::status(&mut routed, None, &large, true).await;
    protocol::read(&mut routed, None, &large).await;

    drop((routed, channel));
    launch.stop(service).await;
    ports.into_iter().for_each(closed);
    assert!(fs::read_dir(&scratch).unwrap().next().is_none());
    File::open(&scratch).unwrap().try_lock().unwrap();

    let mut reopen = Launch::new(&root, "large-pressure-reopen");
    let service = ready(&root, command(&reopen, &dir, ports, &scratch, true), ports);
    let channel = protocol::connect(service.ready.address).await;
    exact(&channel, &small, SMALL).await;
    hit(&channel, &action, &result).await;
    let mut routed = protocol::client(channel.clone());
    protocol::status(&mut routed, None, &large, true).await;
    protocol::read(&mut routed, None, &large).await;
    drop(routed);
    assert_unpublished(channel, &rejected, &upload).await;
    for &port in &ports[1..] {
        let channel = protocol::connect(address(port)).await;
        let pin = protocol::owner_pin(channel.clone(), None).await;
        exact(&channel, &small, SMALL).await;
        let mut direct = protocol::client(channel.clone());
        protocol::status(&mut direct, Some(&pin), &large, true).await;
        protocol::read(&mut direct, Some(&pin), &large).await;
        assert_unpublished(channel, &rejected, &upload).await;
    }

    reopen.stop(service).await;
    ports.into_iter().for_each(closed);
    assert!(fs::read_dir(scratch).unwrap().next().is_none());
}
