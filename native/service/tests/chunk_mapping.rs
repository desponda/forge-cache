//! Standalone opt-in REAPI 2.13 chunk mapping through the public owner wire.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{collections::HashSet, fs, path::Path, sync::Arc, time::Duration};
use support::{Service, TestRoot};
use tokio::time::timeout;
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        BatchReadBlobsRequest, Digest, GetCapabilitiesRequest, GetChunkMappingRequest,
        batch_read_blobs_response::Response as BlobReply, capabilities_client::CapabilitiesClient,
        chunking_function, content_addressable_storage_client::ContentAddressableStorageClient,
        digest_function,
    },
    google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};

const START: Duration = Duration::from_secs(8);
const EXIT: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(12);
const MAX_BLOB: usize = 16 << 20;
const WRITE_FRAME: usize = 128 << 10;
const MAX_CHUNK: usize = 256 << 10;
const PAGE: usize = 128;
const MAX_DIGESTS: usize = 1024;
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const UNKNOWN_CHUNKING: i32 = chunking_function::Value::Unknown as i32;

fn owner(root: &TestRoot, dir: &Path, enabled: bool, strict: bool, objects: u64) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_MAX_BYTES", (32 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", objects.to_string());
    if enabled {
        command.env("FORGE_CHUNK_MAPPING", "1");
    }
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("start standalone owner")
}

async fn stop(mut owner: Service) {
    // The client is on this current-thread executor. Keep it polling
    // during graceful shutdown so the peer can drain HTTP/2 traffic.
    let exit = tokio::task::spawn_blocking(move || owner.terminate(EXIT))
        .await
        .expect("join shutdown worker")
        .expect("stop and reap owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn connect(owner: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", owner.ready.address))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy()
}

fn segment_len(dir: &Path) -> u64 {
    fs::metadata(dir.join("payload.v1.seg")).unwrap().len()
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

fn query(digest: &Digest, digest_function: i32) -> GetChunkMappingRequest {
    GetChunkMappingRequest {
        blob_digest: Some(digest.clone()),
        digest_function,
        chunking_function: UNKNOWN_CHUNKING,
        ..Default::default()
    }
}

async fn capabilities(channel: &Channel, enabled: bool) {
    let reply = timeout(
        RPC,
        CapabilitiesClient::new(channel.clone())
            .get_capabilities(request(GetCapabilitiesRequest::default())),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let cache = reply.cache_capabilities.unwrap();
    assert_eq!(cache.split_blob_support, enabled);
    assert_eq!(cache.splice_blob_support, enabled);
    if enabled {
        let lowest = reply.low_api_version.unwrap();
        assert_eq!((lowest.major, lowest.minor), (2, 13));
        let highest = reply.high_api_version.unwrap();
        assert_eq!((highest.major, highest.minor), (2, 13));
        assert!(cache.digest_functions.contains(&SHA256));
    }
}

async fn write(channel: &Channel, bytes: Arc<Vec<u8>>, digest: &Digest) {
    let resource = format!(
        "uploads/chunk-mapping-fixture/blobs/{}/{}",
        digest.hash, digest.size_bytes
    );
    let total = bytes.len();
    let frames = (0..total).step_by(WRITE_FRAME).map(move |offset| {
        let end = (offset + WRITE_FRAME).min(total);
        WriteRequest {
            resource_name: if offset == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            data: bytes[offset..end].to_vec(),
            finish_write: end == total,
        }
    });
    let committed = timeout(
        RPC,
        ByteStreamClient::new(channel.clone()).write(request(tokio_stream::iter(frames))),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    assert_eq!(committed.committed_size, digest.size_bytes);
}

struct Mapping {
    function: Option<i32>,
    chunks: Vec<Digest>,
    pages: usize,
}

async fn mapping(channel: &Channel, parent: &Digest) -> Mapping {
    timeout(RPC, async {
        let mut cas = ContentAddressableStorageClient::new(channel.clone())
            .max_decoding_message_size(16 << 10);
        let mut stream = cas
            .get_chunk_mapping(request(query(parent, SHA256)))
            .await
            .unwrap()
            .into_inner();
        let mut mapping = Mapping {
            function: None,
            chunks: Vec::new(),
            pages: 0,
        };
        while let Some(page) = stream.message().await.expect("chunk mapping must complete") {
            mapping.pages += 1;
            assert!(mapping.pages <= MAX_DIGESTS + 1, "too many mapping frames");
            assert!(page.chunk_digests.len() <= PAGE, "oversized digest page");
            assert!(mapping.chunks.len() + page.chunk_digests.len() <= MAX_DIGESTS);
            if mapping.pages == 1 {
                mapping.function = Some(page.chunking_function);
            }
            mapping.chunks.extend(page.chunk_digests);
        }
        mapping
    })
    .await
    .expect("mapping stream deadline, including terminal gRPC status")
}

async fn refused(channel: &Channel, input: GetChunkMappingRequest, code: Code) {
    let error = timeout(RPC, async {
        let mut cas = ContentAddressableStorageClient::new(channel.clone());
        match cas.get_chunk_mapping(request(input)).await {
            Err(error) => error,
            Ok(reply) => reply
                .into_inner()
                .message()
                .await
                .expect_err("refusal must send no mapping frame"),
        }
    })
    .await
    .expect("refusal deadline");
    assert_eq!(error.code(), code, "{error}");
}

async fn batch(channel: &Channel, digests: &[Digest]) -> Vec<BlobReply> {
    timeout(
        RPC,
        ContentAddressableStorageClient::new(channel.clone()).batch_read_blobs(request(
            BatchReadBlobsRequest {
                digests: digests.to_vec(),
                digest_function: SHA256,
                ..Default::default()
            },
        )),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner()
    .responses
}

async fn verify_chunks(channel: &Channel, chunks: &[Digest], original: &[u8]) {
    let mut offset = 0usize;
    for portion in chunks.chunks(8) {
        let replies = batch(channel, portion).await;
        assert_eq!(replies.len(), portion.len());
        for (reply, chunk) in replies.iter().zip(portion) {
            let len = usize::try_from(chunk.size_bytes).unwrap();
            assert!((1..=MAX_CHUNK).contains(&len));
            assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), Code::Ok as i32);
            assert_eq!(reply.compressor, 0);
            assert_eq!(reply.digest.as_ref(), Some(chunk));
            assert_eq!(
                digest(&reply.data),
                *chunk,
                "independent SHA-256 of fetched chunk"
            );
            let end = offset + len;
            assert!(end <= original.len(), "mapping overruns declared parent");
            assert_eq!(
                reply.data.as_ref(),
                &original[offset..end],
                "parent bytes at offset {offset}"
            );
            offset = end;
        }
    }
    assert_eq!(
        offset,
        original.len(),
        "ordered chunks must cover parent exactly"
    );
}

async fn absent(channel: &Channel, digests: &[Digest]) {
    let replies = batch(channel, digests).await;
    assert_eq!(replies.len(), digests.len());
    for (reply, digest) in replies.iter().zip(digests) {
        assert_eq!(reply.digest.as_ref(), Some(digest));
        assert_eq!(reply.status.as_ref().unwrap().code, Code::NotFound as i32);
        assert!(reply.data.is_empty(), "a refused mapping exposed bytes");
    }
}

async fn verify_empty(channel: &Channel, empty: &Digest) {
    let empty_map = mapping(channel, empty).await;
    assert_eq!(empty_map.function, Some(UNKNOWN_CHUNKING));
    assert!(empty_map.chunks.is_empty());
    let [reply]: [BlobReply; 1] = batch(channel, std::slice::from_ref(empty))
        .await
        .try_into()
        .expect("one empty blob response");
    assert_eq!(reply.digest.as_ref(), Some(empty));
    assert_eq!(reply.status.as_ref().map_or(0, |s| s.code), Code::Ok as i32);
    assert!(reply.data.is_empty());
}

fn large_fixture() -> Vec<u8> {
    // Long repeated prefix followed by a deterministic high-entropy suffix.
    // Wire checks use the original data, independent of the owner's cutter.
    let mut bytes = Vec::with_capacity(MAX_BLOB);
    bytes.resize(1 << 20, 0);
    let mut word = 0xf004_5eed_b1ab_872du64;
    while bytes.len() < MAX_BLOB {
        word ^= word << 13;
        word ^= word >> 7;
        word ^= word << 17;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    bytes
}

#[tokio::test]
async fn chunk_mapping_reconstructs_max_blob_and_survives_strict_reopen() {
    timeout(Duration::from_secs(70), exercise_mapping())
        .await
        .expect("chunk mapping fixture deadline");
}

async fn exercise_mapping() {
    let root = TestRoot::new().unwrap();
    let empty = digest(&[]);
    let default_dir = root.store("default-owner").unwrap();
    let default = owner(&root, &default_dir, false, false, 4096);
    let plain = connect(&default);
    capabilities(&plain, false).await;
    refused(&plain, query(&empty, SHA256), Code::Unimplemented).await;
    stop(default).await;

    let dir = root.store("mapping-owner").unwrap();
    let enabled = owner(&root, &dir, true, false, 4096);
    let channel = connect(&enabled);
    capabilities(&channel, true).await;
    let bytes = Arc::new(large_fixture());
    let parent = digest(&bytes);
    write(&channel, bytes.clone(), &parent).await;
    let eof = segment_len(&dir);

    verify_empty(&channel, &empty).await;
    refused(
        &channel,
        query(&parent, digest_function::Value::Unknown as i32),
        Code::InvalidArgument,
    )
    .await;
    refused(&channel, query(&parent, i32::MAX), Code::InvalidArgument).await;
    refused(
        &channel,
        query(&parent, digest_function::Value::Sha1 as i32),
        Code::InvalidArgument,
    )
    .await;
    refused(
        &channel,
        query(&digest(b"known absent parent"), SHA256),
        Code::NotFound,
    )
    .await;
    let wrong_size = Digest {
        size_bytes: parent.size_bytes - 1,
        ..parent.clone()
    };
    refused(&channel, query(&wrong_size, SHA256), Code::NotFound).await;

    let before = mapping(&channel, &parent).await;
    assert!(
        before.chunks.len() > PAGE && before.pages > 1,
        "fixture must cross the mapping page boundary"
    );
    assert_eq!(before.function, Some(UNKNOWN_CHUNKING));
    let mut seen = HashSet::new();
    assert!(
        before
            .chunks
            .iter()
            .any(|chunk| !seen.insert((&chunk.hash, chunk.size_bytes))),
        "ordered mapping must preserve duplicate chunk occurrences"
    );
    verify_chunks(&channel, &before.chunks, &bytes).await;
    assert_eq!(segment_len(&dir), eof, "publication appended payload");
    stop(enabled).await;

    let reopened = owner(&root, &dir, true, true, 4096);
    let channel = connect(&reopened);
    // Read aliases before repeating GetChunkMapping, which could create them.
    verify_chunks(&channel, &before.chunks, &bytes).await;
    let after = mapping(&channel, &parent).await;
    assert_eq!(after.function, before.function);
    assert_eq!(
        after.chunks, before.chunks,
        "reopen changed the ordered map"
    );
    verify_empty(&channel, &empty).await;
    assert_eq!(segment_len(&dir), eof, "repeat mapping appended payload");
    stop(reopened).await;
}

#[tokio::test]
async fn chunk_mapping_quota_refuses_without_publishing_any_alias() {
    timeout(Duration::from_secs(45), exercise_quota())
        .await
        .expect("mapping quota fixture deadline");
}

async fn exercise_quota() {
    let root = TestRoot::new().unwrap();
    let bytes: Arc<Vec<u8>> = Arc::new(
        [17u8, 93, 166]
            .into_iter()
            .flat_map(|tag| std::iter::repeat_n(tag, MAX_CHUNK))
            .collect(),
    );
    let parent = digest(&bytes);
    let control_dir = root.store("alias-control").unwrap();
    let control = owner(&root, &control_dir, true, false, 16);
    let channel = connect(&control);
    write(&channel, bytes.clone(), &parent).await;
    let expected = mapping(&channel, &parent).await;
    verify_chunks(&channel, &expected.chunks, &bytes).await;
    let aliases: HashSet<_> = expected
        .chunks
        .iter()
        .map(|chunk| (&chunk.hash, chunk.size_bytes))
        .collect();
    assert!(
        aliases.len() >= 2,
        "more than one fresh alias must be needed"
    );
    assert!(!expected.chunks.contains(&parent));
    stop(control).await;

    let dir = root.store("quota-owner").unwrap();
    // One of two object slots holds the parent. At most one alias fits.
    let limited = owner(&root, &dir, true, false, 2);
    let channel = connect(&limited);
    write(&channel, bytes.clone(), &parent).await;
    let eof = segment_len(&dir);
    absent(&channel, &expected.chunks).await;
    refused(&channel, query(&parent, SHA256), Code::ResourceExhausted).await;
    absent(&channel, &expected.chunks).await;
    assert_eq!(segment_len(&dir), eof);
    stop(limited).await;

    let reopened = owner(&root, &dir, true, true, 2);
    let channel = connect(&reopened);
    absent(&channel, &expected.chunks).await;
    let [actual]: [BlobReply; 1] = batch(&channel, std::slice::from_ref(&parent))
        .await
        .try_into()
        .expect("one parent response");
    assert_eq!(actual.digest.as_ref(), Some(&parent));
    assert_eq!(
        actual.status.as_ref().map_or(0, |s| s.code),
        Code::Ok as i32
    );
    assert_eq!(actual.data.as_ref(), bytes.as_slice());
    assert_eq!(segment_len(&dir), eof);
    stop(reopened).await;
}
