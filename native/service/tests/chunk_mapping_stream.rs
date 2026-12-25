//! Prove GetChunkMapping cancellation releases real owner transfer slots.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "../examples/forge-verify/operator/rpc.rs"]
#[allow(dead_code)]
mod rpc;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use h2::{Reason, RecvStream, SendStream, client::SendRequest};
use hyper::{Request, Response, body::Bytes};
use prost::{Message, bytes::BytesMut};
use rpc::{Blob, Client};
use sha2::{Digest, Sha256};
use std::{fs, net::SocketAddrV4, path::Path, sync::Arc, time::Duration};
use support::{Service, TestRoot};
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};
use tonic::{Code, Status, transport::Endpoint};
use wire::{
    build::bazel::remote::execution::v2::{
        Digest as BlobDigest, GetChunkMappingRequest, GetChunkMappingResponse, chunking_function,
        digest_function,
    },
    google::bytestream::{WriteRequest, byte_stream_client::ByteStreamClient},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const METHOD: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetChunkMapping";
const START: Duration = Duration::from_secs(8);
const RPC: Duration = Duration::from_secs(8);
// A stalled response has a 30-second owner watchdog. The whole held
// wave and recovery must finish before it could free any of those slots.
const RESET_WITNESS: Duration = Duration::from_secs(24);
const SLOT_COUNT: usize = 4;
const WINDOW: usize = 16 << 10;
const MAX_WIRE: usize = 96 << 10;
const PAGE: usize = 128;
const COUNT: usize = 1023;
const MIN_CHUNK: usize = 16 << 10;
const UPLOAD_FRAME: usize = 128 << 10;

struct Session {
    address: SocketAddrV4,
    sender: SendRequest<Bytes>,
    driver: JoinHandle<std::result::Result<(), h2::Error>>,
}

impl Session {
    async fn connect(address: SocketAddrV4) -> Self {
        let socket = TcpStream::connect(address).await.unwrap();
        let (sender, connection) = h2::client::Builder::new()
            .initial_window_size(WINDOW as u32)
            .initial_connection_window_size(1 << 20)
            .handshake(socket)
            .await
            .unwrap();
        Self {
            address,
            sender,
            driver: tokio::spawn(connection),
        }
    }

    async fn start(&self, parent: &BlobDigest) -> (SendStream<Bytes>, Response<RecvStream>) {
        let body = GetChunkMappingRequest {
            blob_digest: Some(parent.clone()),
            digest_function: digest_function::Value::Sha256 as i32,
            ..Default::default()
        }
        .encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(&body);
        let request = Request::post(format!("http://{}{METHOD}", self.address))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(())
            .unwrap();
        let (response, mut send) = self
            .sender
            .clone()
            .ready()
            .await
            .unwrap()
            .send_request(request, false)
            .unwrap();
        send.send_data(Bytes::from(frame), true).unwrap();
        let response = response.await.unwrap();
        assert_eq!(response.status(), 200);
        (send, response)
    }

    async fn prefix(
        &self,
        parent: &BlobDigest,
        expected: &[BlobDigest],
    ) -> (SendStream<Bytes>, Pages) {
        let (send, reply) = self.start(parent).await;
        let mut pages = Pages::new(reply);
        let first = pages
            .next(false)
            .await
            .expect("one complete mapping page before cancellation");
        assert_eq!(first.chunk_digests, expected[..PAGE]);
        assert!(!pages.body.is_end_stream());
        assert!(
            pages.received <= WINDOW,
            "withheld stream must stay within its receive window"
        );
        (send, pages)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

struct Pages {
    body: RecvStream,
    buffered: BytesMut,
    received: usize,
}

impl Pages {
    fn new(reply: Response<RecvStream>) -> Self {
        assert!(
            !reply.headers().contains_key("grpc-status"),
            "{:?}",
            Status::from_header_map(reply.headers())
        );
        Self {
            body: reply.into_body(),
            buffered: BytesMut::new(),
            received: 0,
        }
    }

    async fn next(&mut self, release_credit: bool) -> Option<GetChunkMappingResponse> {
        loop {
            if let Some(header) = self.buffered.get(..5) {
                assert_eq!(header[0], 0, "mapping frame must be uncompressed");
                let size = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
                assert!((1..=WINDOW).contains(&size), "invalid mapping frame length");
                if self.buffered.len() >= 5 + size {
                    let frame = self.buffered.split_to(5 + size);
                    let page = GetChunkMappingResponse::decode(&frame[5..]).unwrap();
                    assert!((1..=PAGE).contains(&page.chunk_digests.len()));
                    return Some(page);
                }
            }

            let Some(data) = self.body.data().await else {
                assert!(self.buffered.is_empty(), "truncated gRPC frame");
                return None;
            };
            let data = data.unwrap();
            self.received += data.len();
            assert!(self.received <= MAX_WIRE);
            if release_credit {
                self.body
                    .flow_control()
                    .release_capacity(data.len())
                    .unwrap();
            }
            self.buffered.extend_from_slice(&data);
        }
    }

    async fn verify(mut self, expected: &[BlobDigest]) {
        let mut observed = 0;
        while let Some(page) = self.next(true).await {
            if observed == 0 {
                assert_eq!(
                    page.chunking_function,
                    chunking_function::Value::Unknown as i32
                );
            }
            let end = observed + page.chunk_digests.len();
            assert!(end <= expected.len(), "unexpected extra mapping digests");
            assert_eq!(page.chunk_digests, expected[observed..end]);
            observed = end;
        }
        assert_eq!(observed, expected.len());
        assert!(
            self.received > WINDOW,
            "mapping fits entirely in the withheld receive window"
        );
        let trailers = self
            .body
            .trailers()
            .await
            .unwrap()
            .expect("terminal gRPC trailers");
        let mut statuses = trailers.get_all("grpc-status").iter();
        assert_eq!(statuses.next().unwrap(), "0");
        assert!(statuses.next().is_none());
    }
}

fn owner(root: &TestRoot, dir: &Path, strict: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_CHUNK_MAPPING", "1")
        .env("FORGE_MAX_BYTES", (32 << 20).to_string())
        .env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START)
        .expect("start direct mapping owner")
}

async fn stop(mut service: Service) {
    let exit = tokio::task::spawn_blocking(move || service.terminate(Duration::from_secs(4)))
        .await
        .unwrap()
        .expect("stop and reap mapping owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn fixture() -> ([Blob; 4], Arc<Vec<u8>>, BlobDigest, Vec<BlobDigest>) {
    // The two fixed suffix bytes delimit this CDC fixture just after its
    // 16 KiB tag prefix. The expected chunks come from the assembled input,
    // not from the service's cutter or its returned mapping.
    let chunks = [3, 7, 11, 13].map(|tag| {
        let mut bytes = vec![tag; MIN_CHUNK];
        bytes.extend_from_slice(b"hl");
        Blob::new(bytes)
    });
    let mut parent = Vec::with_capacity(COUNT * (MIN_CHUNK + 2));
    let mut expected = Vec::with_capacity(COUNT);
    for chunk in chunks.iter().cycle().take(COUNT) {
        parent.extend_from_slice(&chunk.bytes);
        expected.push(chunk.digest.clone());
    }
    let digest = BlobDigest {
        hash: format!("{:x}", Sha256::digest(&parent)),
        size_bytes: parent.len() as i64,
    };
    (chunks, Arc::new(parent), digest, expected)
}

async fn upload(service: &Service, bytes: Arc<Vec<u8>>, digest: &BlobDigest) {
    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_lazy();
    let resource = format!(
        "uploads/mapping-cancel-fixture/blobs/{}/{}",
        digest.hash, digest.size_bytes
    );
    let frames = (0..bytes.len()).step_by(UPLOAD_FRAME).map(move |offset| {
        let end = (offset + UPLOAD_FRAME).min(bytes.len());
        WriteRequest {
            resource_name: if offset == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            data: bytes[offset..end].to_vec(),
            finish_write: end == bytes.len(),
        }
    });
    let committed = timeout(
        RPC,
        ByteStreamClient::new(channel).write(tokio_stream::iter(frames)),
    )
    .await
    .unwrap()
    .unwrap()
    .into_inner()
    .committed_size;
    assert_eq!(committed, digest.size_bytes);
}

#[tokio::test]
async fn reset_partial_mappings_releases_all_slots_on_the_same_connection() {
    timeout(Duration::from_secs(55), exercise())
        .await
        .expect("mapping cancellation fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let dir = root.store("mapping-owner").unwrap();
    let service = owner(&root, &dir, false);
    let (chunks, bytes, parent, expected) = fixture();
    upload(&service, bytes, &parent).await;
    let eof = fs::metadata(dir.join("payload.v1.seg")).unwrap().len();
    let aliases: Vec<_> = chunks.iter().collect();
    let client = Client::connect(&service).await.unwrap();
    client.verify(&[], &aliases).await.unwrap();

    let session = timeout(RPC, Session::connect(service.ready.address))
        .await
        .unwrap();
    timeout(
        RESET_WITNESS,
        cancellation_wave(&session, &parent, &expected, &client, &aliases),
    )
    .await
    .expect("cancellation and recovery must precede the owner response watchdog");
    assert_eq!(fs::metadata(dir.join("payload.v1.seg")).unwrap().len(), eof);
    drop(session);
    drop(client);
    stop(service).await;

    let reopened = owner(&root, &dir, true);
    let client = Client::connect(&reopened).await.unwrap();
    client.verify(&aliases, &[]).await.unwrap();
    timeout(RPC, async {
        let session = Session::connect(reopened.ready.address).await;
        let (_, reply) = session.start(&parent).await;
        Pages::new(reply).verify(&expected).await;
    })
    .await
    .expect("strictly reopened owner completes the same mapping");
    assert_eq!(fs::metadata(dir.join("payload.v1.seg")).unwrap().len(), eof);
    drop(client);
    stop(reopened).await;
}

async fn cancellation_wave(
    session: &Session,
    parent: &BlobDigest,
    expected: &[BlobDigest],
    client: &Client,
    aliases: &[&Blob],
) {
    let held = timeout(RPC, async {
        let mut held = Vec::with_capacity(SLOT_COUNT);
        for _ in 0..SLOT_COUNT {
            held.push(session.prefix(parent, expected).await);
        }
        held
    })
    .await
    .expect("four first pages with stream credit withheld");

    // Exact refusal proves these response streams still own all four
    // transfers. Reading only page one is insufficient evidence by itself.
    let (_, refused) = timeout(RPC, session.start(parent))
        .await
        .expect("fifth mapping admission");
    let error =
        Status::from_header_map(refused.headers()).expect("admission refusal in initial headers");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert_eq!(error.message(), "transfer capacity exhausted");
    drop(refused);
    for (mut send, pages) in held {
        send.send_reset(Reason::CANCEL);
        drop(pages);
    }

    // Observe the entire alias set before any new GetChunkMapping can
    // publish a missing alias. Publication happened before the first page.
    client.verify(aliases, &[]).await.unwrap();
    timeout(RPC, async {
        let mut recovered = Vec::with_capacity(SLOT_COUNT);
        for _ in 0..SLOT_COUNT {
            let (_, reply) = session.start(parent).await;
            recovered.push(Pages::new(reply));
        }
        for pages in recovered {
            pages.verify(expected).await;
        }
    })
    .await
    .expect("all four transfer slots reusable on the same connection");
}
