#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]
//! Hold real HTTP/2 windows at zero after warming one shared routed payload.

#[path = "transport_pressure/frames.rs"]
mod frames;
#[allow(dead_code)]
#[path = "transport_pressure/h2.rs"]
mod h2;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use frames::SLOTS;
use h2::Session;
use http_body_util::BodyExt;
use hyper::{
    HeaderMap, Response,
    body::{Bytes, Incoming},
};
use prost::Message;
use sha2::{Digest as _, Sha256};
use std::{net::SocketAddrV4, ops::Range, time::Duration};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tonic::{
    Code, Request,
    transport::{Channel, Endpoint},
};
use wire::{
    build::bazel::remote::execution::v2::{
        self as api, content_addressable_storage_client::ContentAddressableStorageClient,
    },
    google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient},
};

const EVENT: Duration = Duration::from_secs(5);
const START: Duration = Duration::from_secs(10);
// Finish each pressure wave before the router's source deadline. Recovery
// has to follow the RST or additional receive credit in that wave.
const WAVE: Duration = Duration::from_secs(15);
const SIZE: usize = 2 << 20;
const FRAME: usize = 64 << 10;
const TRANSFERS: usize = 4;
const READ: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";

struct Fixture {
    data: Vec<u8>,
    digest: api::Digest,
}

impl Fixture {
    fn new() -> Self {
        let data: Vec<_> = (0..SIZE)
            .map(|i| ((i ^ (i >> 7) ^ (i >> 19)) % 251) as u8)
            .collect();
        let digest = api::Digest {
            hash: format!("{:x}", Sha256::digest(&data)),
            size_bytes: SIZE as i64,
        };
        Self { data, digest }
    }

    fn batch(&self) -> api::BatchReadBlobsRequest {
        api::BatchReadBlobsRequest {
            digests: vec![self.digest.clone()],
            digest_function: 1,
            ..Default::default()
        }
    }

    fn stream(&self, range: Range<usize>) -> ReadRequest {
        ReadRequest {
            resource_name: format!("blobs/{}/{SIZE}", self.digest.hash),
            read_offset: range.start as i64,
            read_limit: if range == (0..SIZE) {
                0
            } else {
                range.len() as i64
            },
        }
    }

    fn assert_batch(&self, reply: &api::BatchReadBlobsResponse) {
        let [item] = reply.responses.as_slice() else {
            panic!("expected exactly one hot batch item");
        };
        assert_eq!(item.digest.as_ref(), Some(&self.digest));
        assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
        assert_eq!(item.compressor, 0);
        assert_eq!(item.data.as_ref(), self.data.as_slice());
    }

    async fn seed(&self, channel: Channel) {
        let response = timeout(
            EVENT,
            ContentAddressableStorageClient::new(channel).batch_update_blobs(request(
                api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: vec![api::batch_update_blobs_request::Request {
                        digest: Some(self.digest.clone()),
                        data: self.data.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )),
        )
        .await
        .unwrap()
        .unwrap()
        .into_inner();
        let [item] = response.responses.as_slice() else {
            panic!("expected exactly one seed result");
        };
        assert_eq!(item.digest.as_ref(), Some(&self.digest));
        assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    }
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(EVENT);
    request
}

async fn channel(address: SocketAddrV4) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    timeout(EVENT, endpoint.connect()).await.unwrap().unwrap()
}

async fn batch_call(
    channel: Channel,
    seed: &Fixture,
) -> Result<api::BatchReadBlobsResponse, tonic::Status> {
    timeout(
        EVENT,
        ContentAddressableStorageClient::new(channel).batch_read_blobs(request(seed.batch())),
    )
    .await
    .unwrap()
    .map(|reply| reply.into_inner())
}

async fn verify_stream(channel: Channel, seed: &Fixture, range: Range<usize>) {
    timeout(EVENT, async {
        let mut client = ByteStreamClient::new(channel).max_decoding_message_size(FRAME + 16);
        let mut stream = client
            .read(request(seed.stream(range.clone())))
            .await
            .unwrap()
            .into_inner();
        let mut expected = &seed.data[range];
        while let Some(reply) = stream.message().await.unwrap() {
            assert!(!reply.data.is_empty() && reply.data.len() <= FRAME);
            expected = expected
                .strip_prefix(reply.data.as_ref())
                .expect("wrong or extra hot range bytes");
        }
        assert!(expected.is_empty(), "short hot range");
    })
    .await
    .expect("hot range deadline");
}

fn frame(body: &impl Message) -> Bytes {
    let mut wire = Vec::with_capacity(5 + body.encoded_len());
    wire.push(0);
    wire.extend_from_slice(&(body.encoded_len() as u32).to_be_bytes());
    body.encode(&mut wire).unwrap();
    wire.into()
}

fn grpc_status(headers: &HeaderMap) -> Option<&str> {
    let all = headers.get_all("grpc-status");
    let mut statuses = all.iter();
    let status = statuses.next().map(|value| value.to_str().unwrap());
    assert!(statuses.next().is_none(), "duplicate terminal status");
    status
}

async fn headers(session: &mut Session, path: &str, body: &impl Message) -> Response<Incoming> {
    let mut pending = session.request(path, frame(body), false).await;
    let reply = pending.headers(path).await;
    assert!(
        grpc_status(reply.headers()).is_none(),
        "premature gRPC status on {path}"
    );
    reply
}

async fn wire_batch(reply: Response<Incoming>, seed: &Fixture) -> Vec<u8> {
    timeout(EVENT, async {
        let mut body = reply.into_body();
        let mut output = Vec::new();
        let mut trailers = false;
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            if let Some(data) = frame.data_ref() {
                assert!(!trailers && data.len() <= SIZE + 4096 - output.len());
                output.extend_from_slice(data);
            }
            if let Some(headers) = frame.trailers_ref() {
                assert!(!trailers);
                assert_eq!(grpc_status(headers), Some("0"));
                trailers = true;
            }
        }
        assert!(trailers && output.len() >= 5);
        assert_eq!(output[0], 0, "unexpected compressed gRPC record");
        assert_eq!(
            u32::from_be_bytes(output[1..5].try_into().unwrap()) as usize,
            output.len() - 5
        );
        seed.assert_batch(&api::BatchReadBlobsResponse::decode(&output[5..]).unwrap());
        output
    })
    .await
    .expect("complete batch DATA and trailers")
}

fn assert_parked(session: &Session, count: usize) {
    let trace = session.trace();
    assert!(!trace.disconnected);
    for (rx, tx) in trace
        .received
        .streams
        .iter()
        .zip(&trace.sent.streams)
        .take(count)
    {
        assert_eq!(rx.headers, 1);
        assert_eq!(rx.data_frames, 0);
        assert_eq!(tx.window_updates, 0);
        assert!(!rx.end && rx.reset.is_none() && tx.reset.is_none());
    }
}

fn assert_refused(status: tonic::Status, message: &str) {
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), message);
}

async fn cancel_parked(session: &mut Session, bodies: Vec<Incoming>) {
    let count = bodies.len();
    drop(bodies);
    session
        .wait(EVENT, "CANCEL for every parked response", |trace| {
            trace.sent.streams[..count]
                .iter()
                .all(|stream| stream.reset == Some(8))
        })
        .await;
    assert!(!session.trace().disconnected);
}

async fn verify_recovered_capacity(
    addr: SocketAddrV4,
    path: &str,
    body: &impl Message,
    slots: usize,
) {
    // The socket observation proves transmission of each RST. The server
    // may still be processing those resets. Require one complete replacement
    // wave, and explicitly cancel any admitted prefix before retrying.
    let body = frame(body);
    for _ in 0..5 {
        let mut session = Session::open(addr, true).await;
        let mut bodies = Vec::with_capacity(slots);
        for _ in 0..slots {
            let reply = session
                .request(path, body.clone(), false)
                .await
                .headers("replacement admission")
                .await;
            match grpc_status(reply.headers()) {
                None => bodies.push(reply.into_body()),
                Some("8") => break,
                Some(status) => panic!("{path}: unexpected replacement status {status}"),
            }
        }
        let admitted = bodies.len();
        assert_parked(&session, admitted);
        cancel_parked(&mut session, bodies).await;
        if admitted == slots {
            return;
        }
    }
    panic!("{path}: all {slots} slots did not recover after cancellation");
}

async fn transfer_pressure(addr: SocketAddrV4, client: Channel, seed: &Fixture) {
    let mut blocked = Session::open(addr, true).await;
    let range = FRAME - 7..9 * FRAME + 19;
    let mut bodies = Vec::new();
    for index in 0..TRANSFERS {
        let request = seed.stream(if index % 2 == 0 {
            0..SIZE
        } else {
            range.clone()
        });
        bodies.push(headers(&mut blocked, READ, &request).await.into_body());
    }

    let status = timeout(
        EVENT,
        ByteStreamClient::new(client.clone()).read(request(seed.stream(range.clone()))),
    )
    .await
    .unwrap()
    .err()
    .expect("a fifth live stream source must be refused");
    assert_refused(status, "transfer capacity exhausted");
    assert_parked(&blocked, TRANSFERS);
    seed.assert_batch(&batch_call(client.clone(), seed).await.unwrap());

    drop(bodies.pop().unwrap());
    blocked
        .wait(EVENT, "partial-read CANCEL", |trace| {
            trace.sent.streams[TRANSFERS - 1].reset == Some(8)
        })
        .await;
    verify_stream(client, seed, range.clone()).await;
    assert_parked(&blocked, TRANSFERS - 1);
    cancel_parked(&mut blocked, bodies).await;
    verify_recovered_capacity(addr, READ, &seed.stream(range), TRANSFERS).await;
}

async fn unary_pressure(addr: SocketAddrV4, client: Channel, seed: &Fixture) {
    let mut regular = Session::open(addr, false).await;
    let reply = headers(&mut regular, BATCH, &seed.batch()).await;
    let expected = wire_batch(reply, seed).await;
    let prefix = expected.len() - 1;

    let mut blocked = Session::open(addr, true).await;
    let mut bodies = Vec::new();
    for _ in 0..SLOTS - 1 {
        bodies.push(
            headers(&mut blocked, BATCH, &seed.batch())
                .await
                .into_body(),
        );
    }
    let mut sliced = Session::with_window(addr, Some(prefix.try_into().unwrap())).await;
    let last = headers(&mut sliced, BATCH, &seed.batch()).await;
    sliced
        .wait(EVENT, "all but one batch DATA byte", |trace| {
            trace.received.streams[0].data_bytes >= prefix
        })
        .await;
    assert_refused(
        batch_call(client.clone(), seed).await.unwrap_err(),
        "RPC capacity exhausted",
    );
    assert_parked(&blocked, SLOTS - 1);
    let trace = sliced.trace();
    let received = trace.received.streams[0];
    assert_eq!(received.data_bytes, prefix);
    assert!(received.data_frames > 1);
    assert_eq!(received.headers, 1);
    assert!(!received.end && received.reset.is_none() && !trace.disconnected);
    assert_eq!(trace.sent.streams[0].window_updates, 0);
    verify_stream(client.clone(), seed, FRAME - 7..9 * FRAME + 19).await;

    // Consume the queued prefix to grant credit for the final byte. Keep the
    // other seven windows closed, then prove that exactly one unary slot frees.
    assert_eq!(wire_batch(last, seed).await, expected);
    let trace = sliced.trace();
    assert_eq!(trace.received.streams[0].data_bytes, prefix + 1);
    assert!(trace.received.streams[0].end && !trace.disconnected);
    assert!(trace.sent.streams[0].window_updates > 0);
    let mut recovered = false;
    for _ in 0..25 {
        match batch_call(client.clone(), seed).await {
            Ok(reply) => {
                seed.assert_batch(&reply);
                recovered = true;
                break;
            }
            Err(status) => {
                assert_refused(status, "RPC capacity exhausted");
                sleep(Duration::from_millis(20)).await;
            }
        }
    }
    assert!(
        recovered,
        "unary slot did not recover after the final DATA byte"
    );
    bodies.push(
        headers(&mut blocked, BATCH, &seed.batch())
            .await
            .into_body(),
    );
    assert_refused(
        batch_call(client, seed).await.unwrap_err(),
        "RPC capacity exhausted",
    );
    assert_parked(&blocked, SLOTS);
    cancel_parked(&mut blocked, bodies).await;
    verify_recovered_capacity(addr, BATCH, &seed.batch(), SLOTS).await;
}

fn start_owner(root: &TestRoot, slot: usize) -> Service {
    let dir = root.store(&format!("owner-{slot}")).unwrap();
    root.start(root.owner(&dir, 0), START).unwrap()
}

#[tokio::test]
async fn hot_full_and_partial_reads_keep_separate_transfer_and_unary_limits() {
    let root = TestRoot::new().unwrap();
    let mut owners = std::array::from_fn::<_, 3, _>(|slot| start_owner(&root, slot));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let mut command = root.router(&root.store("router").unwrap(), 0, &[ports]);
    command.env("FORGE_FRONTEND_RAM_BYTES", SIZE.to_string());
    command.env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit");
    let mut router = root.start(command, START).unwrap();
    let addr = router.ready.address;
    let client = channel(addr).await;
    let seed = Fixture::new();
    seed.seed(client.clone()).await;
    // Use one whole ByteStream fill for both hot paths. Reaping every backend
    // makes any accidental lookup/fill visible instead of warming the test.
    verify_stream(client.clone(), &seed, 0..SIZE).await;
    for owner in &mut owners {
        assert!(owner.terminate(EVENT).unwrap().status.success());
    }
    timeout(WAVE, transfer_pressure(addr, client.clone(), &seed))
        .await
        .expect("transfer wave");
    timeout(WAVE, unary_pressure(addr, client.clone(), &seed))
        .await
        .expect("unary wave");
    drop(client);
    // The client connection drivers must keep polling while the process
    // supervisor waits for the router to drain and exit.
    let exit = tokio::task::spawn_blocking(move || router.terminate(EVENT))
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status.success(), "{exit:?}");
}
