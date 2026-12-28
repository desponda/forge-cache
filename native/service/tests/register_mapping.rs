//! Exercise the dedicated owner's REAPI 2.13 splice path over real gRPC.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;
#[path = "register_mapping/upload_terminal_error.rs"]
mod upload_terminal_error;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use hyper::{Request as HttpRequest, body::Bytes};
use prost::Message;
use rpc::{Blob, Client};
use sha2::{Digest as _, Sha256};
use std::{fs, path::Path, time::Duration};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, time::timeout};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    Digest, GetCapabilitiesRequest, RegisterChunkMappingRequest as Frame,
    capabilities_client::CapabilitiesClient, chunking_function,
    content_addressable_storage_client::ContentAddressableStorageClient as Cas, digest_function,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(10);
const FRAME_DIGESTS: usize = 128;
const FRAMES: usize = 128;
const OCCURRENCES: usize = 4096;
const SHA256: i32 = digest_function::Value::Sha256 as i32;
const UNKNOWN: i32 = chunking_function::Value::Unknown as i32;
const REGISTER: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/RegisterChunkMapping";

fn start(root: &TestRoot, dir: &Path, enabled: bool, strict: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .env("FORGE_CHUNK_MAPPING", if enabled { "1" } else { "0" })
        .env("FORGE_MAX_BYTES", (32 << 20).to_string());
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START).expect("direct owner ready")
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(Duration::from_secs(4)))
        .await
        .unwrap()
        .expect("stop and reap fixture owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn channel(service: &Service) -> Channel {
    Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy()
}

fn request<T>(payload: T) -> Request<T> {
    let mut request = Request::new(payload);
    request.set_timeout(RPC);
    request
}

async fn capabilities(service: &Service, splice: bool) {
    let reply = timeout(
        RPC,
        CapabilitiesClient::new(channel(service))
            .get_capabilities(request(GetCapabilitiesRequest::default())),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner();
    let cache = reply.cache_capabilities.unwrap();
    assert_eq!(cache.splice_blob_support, splice);
    if splice {
        assert!(cache.split_blob_support);
        for version in [reply.low_api_version, reply.high_api_version] {
            let version = version.unwrap();
            assert_eq!((version.major, version.minor), (2, 13));
        }
    }
}

fn header(parent: &Digest, chunks: &[&Blob]) -> Frame {
    Frame {
        blob_digest: Some(parent.clone()),
        digest_function: SHA256,
        chunking_function: UNKNOWN,
        chunk_digests: chunks.iter().map(|chunk| chunk.digest.clone()).collect(),
        ..Default::default()
    }
}

fn recipe(chunks: &[&Blob]) -> Blob {
    Blob::new(
        chunks
            .iter()
            .flat_map(|chunk| chunk.bytes.iter().copied())
            .collect(),
    )
}

async fn register(service: &Service, frames: Vec<Frame>) -> std::result::Result<Digest, Status> {
    let reply = timeout(
        RPC,
        Cas::new(channel(service)).register_chunk_mapping(request(tokio_stream::iter(frames))),
    )
    .await
    .expect("RegisterChunkMapping deadline")?
    .into_inner();
    Ok(reply
        .blob_digest
        .expect("successful registration must identify its parent"))
}

async fn rejected(service: &Service, frames: Vec<Frame>, codes: &[Code]) {
    let error = register(service, frames)
        .await
        .expect_err("splice unexpectedly succeeded");
    assert!(
        codes.contains(&error.code()),
        "expected {codes:?}, got {error}"
    );
}

#[tokio::test]
async fn register_mapping_reconstructs_arbitrary_sources_and_strictly_reopens() {
    timeout(Duration::from_secs(45), reconstruct())
        .await
        .expect("splice lifecycle fixture deadline");
}

async fn reconstruct() {
    let root = TestRoot::new().unwrap();
    let mut bytes = vec![29; 5003];
    bytes[0] = 4;
    let a = Blob::new(bytes);
    let b = Blob::new(vec![103; (256 << 10) + 73]);
    let c = Blob::new(vec![71; 8009]);
    // The first supplied boundary is inside the owner's minimum CDC chunk.
    // The input order repeats a source, and source lengths are unrelated.
    let parent = recipe(&[&a, &b, &a, &c]);
    let frames = || {
        vec![
            header(&parent.digest, &[]),
            Frame {
                chunk_digests: vec![a.digest.clone(), b.digest.clone()],
                ..Default::default()
            },
            Frame::default(),
            Frame {
                instance_name: "wrong-instance".into(),
                blob_digest: Some(Digest {
                    hash: "invalid hash".into(),
                    size_bytes: -1,
                }),
                digest_function: i32::MAX,
                chunking_function: i32::MAX,
                chunk_digests: vec![a.digest.clone(), c.digest.clone()],
            },
        ]
    };

    let plain = start(&root, &root.store("disabled").unwrap(), false, false);
    capabilities(&plain, false).await;
    rejected(&plain, frames(), &[Code::Unimplemented]).await;
    stop(plain).await;

    let dir = root.store("splice").unwrap();
    let owner = start(&root, &dir, true, false);
    capabilities(&owner, true).await;
    let client = Client::connect(&owner).await.unwrap();
    let sources = [&a, &b, &c];
    client.put(&sources).await.unwrap();
    client.verify(&sources, &[&parent]).await.unwrap();

    assert_eq!(register(&owner, frames()).await.unwrap(), parent.digest);
    client.verify(&[&parent, &a, &b, &c], &[]).await.unwrap();
    let payload = dir.join("payload.v1.seg");
    let sealed_length = fs::metadata(&payload).unwrap().len();
    stop(owner).await;

    let reopened = start(&root, &dir, true, true);
    let client = Client::connect(&reopened).await.unwrap();
    // Read the parent before an idempotent retry can recreate it.
    client.verify(&[&parent, &a, &b, &c], &[]).await.unwrap();
    assert_eq!(register(&reopened, frames()).await.unwrap(), parent.digest);
    client.read(&[&parent], &[]).await.unwrap();
    assert_eq!(fs::metadata(payload).unwrap().len(), sealed_length);
    stop(reopened).await;
}

#[tokio::test]
async fn register_mapping_rejects_invalid_recipes_and_truncated_stream_without_publication() {
    timeout(Duration::from_secs(45), invalid_recipes())
        .await
        .expect("splice refusal fixture deadline");
}

async fn invalid_recipes() {
    let root = TestRoot::new().unwrap();
    let owner = start(&root, &root.store("invalid-recipes").unwrap(), true, false);
    let client = Client::connect(&owner).await.unwrap();
    let a = Blob::new(b"first immutable section".to_vec());
    let b = Blob::new(b"second immutable section".to_vec());
    let missing = Blob::new(b"unuploaded source".to_vec());
    let parent = recipe(&[&a, &b]);
    let reversed = recipe(&[&b, &a]);
    let missing_parent = recipe(&[&a, &missing]);
    let wrong_source_parent =
        Blob::new([a.bytes.as_slice(), &b.bytes[..b.bytes.len() - 1]].concat());
    let wrong = Blob::new(vec![b'?'; parent.bytes.len()]);
    let sources = [&a, &b];
    let absent = [
        &parent,
        &reversed,
        &missing_parent,
        &missing,
        &wrong_source_parent,
        &wrong,
    ];
    client.put(&sources).await.unwrap();
    client.verify(&sources, &absent).await.unwrap();

    rejected(
        &owner,
        vec![header(&missing_parent.digest, &[&a, &missing])],
        &[Code::NotFound],
    )
    .await;
    // The declared sizes still add up. The stored second source has a
    // different size from the digest occurrence in this recipe.
    let mut wrong_source = header(&wrong_source_parent.digest, &sources);
    wrong_source.chunk_digests[1].size_bytes -= 1;
    rejected(&owner, vec![wrong_source], &[Code::InvalidArgument]).await;
    rejected(
        &owner,
        vec![header(&parent.digest, &[&b, &a])],
        &[Code::InvalidArgument],
    )
    .await;
    rejected(
        &owner,
        vec![header(&wrong.digest, &sources)],
        &[Code::InvalidArgument],
    )
    .await;
    // Clean EOF with only part of the requested composition must fail.
    rejected(
        &owner,
        vec![header(&parent.digest, &[&a])],
        &[Code::InvalidArgument],
    )
    .await;
    // Valid metadata must be present on the first frame.
    rejected(
        &owner,
        vec![Frame::default(), header(&parent.digest, &sources)],
        &[Code::InvalidArgument],
    )
    .await;
    rejected(&owner, Vec::new(), &[Code::InvalidArgument]).await;
    let mut unknown_digest = header(&parent.digest, &sources);
    unknown_digest.digest_function = digest_function::Value::Unknown as i32;
    rejected(&owner, vec![unknown_digest], &[Code::InvalidArgument]).await;
    for function in [1, i32::MAX] {
        // 1 is the vendored named FastCDC 2020 algorithm. Neither it nor
        // an unrecognized enum value may take the UNKNOWN path implicitly.
        let mut unsupported = header(&parent.digest, &sources);
        unsupported.chunking_function = function;
        rejected(
            &owner,
            vec![unsupported],
            &[Code::InvalidArgument, Code::Unimplemented],
        )
        .await;
    }
    client.verify(&sources, &absent).await.unwrap();

    // A complete valid recipe followed by a broken gRPC frame distinguishes
    // publication on the first decodable message from publication at clean EOF.
    let status = truncated(&owner, header(&parent.digest, &sources)).await;
    assert!(
        matches!(
            status.code(),
            Code::InvalidArgument | Code::Internal | Code::DataLoss
        ),
        "{status}"
    );
    client.verify(&sources, &absent).await.unwrap();
    assert_eq!(
        register(&owner, vec![header(&parent.digest, &sources)])
            .await
            .unwrap(),
        parent.digest
    );
    client
        .verify(
            &[&parent, &a, &b],
            &[&reversed, &wrong, &missing_parent, &wrong_source_parent],
        )
        .await
        .unwrap();
    stop(owner).await;
}

async fn truncated(owner: &Service, first: Frame) -> Status {
    timeout(RPC, async {
        let socket = TcpStream::connect(owner.ready.address).await.unwrap();
        let (sender, connection) = h2::client::handshake(socket).await.unwrap();
        let driver = tokio::spawn(connection);
        let status = async {
            let request = HttpRequest::post(format!("http://{}{REGISTER}", owner.ready.address))
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .body(())
                .unwrap();
            let (response, mut body) = sender.ready().await?.send_request(request, false)?;
            let first = first.encode_to_vec();
            let mut message = vec![0];
            message.extend_from_slice(&(first.len() as u32).to_be_bytes());
            message.extend(first);
            // Declare a two-byte message, send the tag only, and close DATA.
            message.extend_from_slice(&[0, 0, 0, 0, 2, 0x0a]);
            body.send_data(Bytes::from(message), true)?;
            let reply = response.await?;
            assert_eq!(reply.status(), 200);
            let (headers, mut stream) = reply.into_parts();
            if let Some(status) = Status::from_header_map(&headers.headers) {
                return Ok::<_, h2::Error>(status);
            }
            assert!(
                stream.data().await.is_none(),
                "truncated request returned a splice receipt"
            );
            let trailers = stream.trailers().await?.expect("gRPC status trailers");
            Ok(Status::from_header_map(&trailers).expect("terminal gRPC status"))
        }
        .await;
        driver.abort();
        status.expect("malformed body must produce a gRPC status")
    })
    .await
    .expect("truncated gRPC frame deadline")
}

#[tokio::test]
async fn register_mapping_enforces_frame_and_occurrence_budgets() {
    timeout(Duration::from_secs(45), budgets())
        .await
        .expect("splice limits fixture deadline");
}

fn repeated(parent: &Digest, chunk: &Digest, count: usize) -> Vec<Frame> {
    let sizes = std::iter::repeat_n(FRAME_DIGESTS, count / FRAME_DIGESTS)
        .chain(std::iter::once(count % FRAME_DIGESTS))
        .filter(|&n| n != 0);
    let mut frames: Vec<_> = sizes
        .map(|n| Frame {
            chunk_digests: vec![chunk.clone(); n],
            ..Default::default()
        })
        .collect();
    frames[0].blob_digest = Some(parent.clone());
    frames[0].digest_function = SHA256;
    frames
}

async fn budgets() {
    let root = TestRoot::new().unwrap();
    let owner = start(&root, &root.store("budgets").unwrap(), true, false);
    let client = Client::connect(&owner).await.unwrap();
    let atom = Blob::new(vec![47]);
    let wide_atom = Blob::new(vec![61; (4 << 10) + 1]);
    client.put(&[&atom, &wide_atom]).await.unwrap();

    let valid = Blob::new(vec![47; OCCURRENCES]);
    let mut frames = repeated(&valid.digest, &atom.digest, OCCURRENCES);
    frames.resize_with(FRAMES, Frame::default);
    assert_eq!(register(&owner, frames).await.unwrap(), valid.digest);
    client.read(&[&valid], &[]).await.unwrap();

    let excess_digests = Blob::new(vec![47; FRAME_DIGESTS + 1]);
    let mut oversized_frame = header(&excess_digests.digest, &[]);
    oversized_frame.chunk_digests = vec![atom.digest.clone(); FRAME_DIGESTS + 1];
    rejected(&owner, vec![oversized_frame], &[Code::ResourceExhausted]).await;

    let excess_frames = Blob::new(vec![47; 2]);
    let mut too_many_frames = vec![header(&excess_frames.digest, &[])];
    too_many_frames.resize_with(FRAMES, Frame::default);
    too_many_frames.push(Frame {
        chunk_digests: vec![atom.digest.clone(); 2],
        ..Default::default()
    });
    rejected(&owner, too_many_frames, &[Code::ResourceExhausted]).await;

    let excess_occurrences = Blob::new(vec![47; OCCURRENCES + 1]);
    rejected(
        &owner,
        repeated(&excess_occurrences.digest, &atom.digest, OCCURRENCES + 1),
        &[Code::ResourceExhausted],
    )
    .await;

    // Each frame and the occurrence count fit. Only the total bytes exceed
    // the standard 16 MiB profile. Hash the recipe without buffering it.
    let mut hash = Sha256::new();
    for _ in 0..OCCURRENCES {
        hash.update(&wide_atom.bytes);
    }
    let excess_bytes = Digest {
        hash: format!("{:x}", hash.finalize()),
        size_bytes: (wide_atom.bytes.len() * OCCURRENCES) as i64,
    };
    rejected(
        &owner,
        repeated(&excess_bytes, &wide_atom.digest, OCCURRENCES),
        &[Code::InvalidArgument, Code::ResourceExhausted],
    )
    .await;
    client
        .verify(
            &[&valid, &atom, &wide_atom],
            &[&excess_digests, &excess_frames, &excess_occurrences],
        )
        .await
        .unwrap();
    stop(owner).await;
}
