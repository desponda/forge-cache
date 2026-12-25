//! Real upload admission, HTTP/2 cancellation and strict readback.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[path = "transport_pressure/frames.rs"]
mod frames;
#[path = "transport_pressure/h2.rs"]
#[allow(dead_code)]
mod observed_h2;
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

use hyper::body::Bytes;
use observed_h2::{Pending, Session, Trace};
use prost::Message;
use rpc::{Blob, Client};
use std::{
    future::{Future as _, poll_fn},
    ops::Range,
    path::Path,
    task::Poll,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{Instant, timeout, timeout_at};
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2::{
    Digest, GetCapabilitiesRequest, RegisterChunkMappingRequest as Frame,
    capabilities_client::CapabilitiesClient,
    content_addressable_storage_client::ContentAddressableStorageClient as Cas, digest_function,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const REGISTER: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/RegisterChunkMapping";
const START: Duration = Duration::from_secs(8);
const EVENT: Duration = Duration::from_secs(6);
const TRANSFERS: usize = 4;
const TRANSFER_WAITERS: usize = 16;
const WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const RECEIVE_WINDOW: usize = 128 << 10;
const FRAME_BYTES: usize = 16 << 10;
// The owner expires requests after 30 seconds. Recovery must finish before
// expiry could release any of the deliberately stalled requests.
const RESET_WITNESS: Duration = Duration::from_secs(24);

fn owner(root: &TestRoot, dir: &Path, strict: bool) -> Service {
    let mut command = root.owner(dir, 0);
    command
        .env("FORGE_CHUNK_MAPPING", "1")
        .env("TOKIO_WORKER_THREADS", "2");
    if strict {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    root.start(command, START)
        .expect("direct mapping owner ready")
}

async fn stop(mut owner: Service) {
    let exit = tokio::task::spawn_blocking(move || owner.terminate(Duration::from_secs(4)))
        .await
        .unwrap()
        .expect("stop and reap mapping owner");
    assert!(exit.status.success(), "{exit:?}");
}

fn parent(prefix: &Blob, suffix: &Blob) -> Blob {
    Blob::new([prefix.bytes.as_slice(), suffix.bytes.as_slice()].concat())
}

fn header(parent: &Blob, prefix: &Blob, suffix: &Blob) -> Frame {
    Frame {
        blob_digest: Some(parent.digest.clone()),
        chunk_digests: vec![prefix.digest.clone(), suffix.digest.clone()],
        digest_function: digest_function::Value::Sha256 as i32,
        ..Default::default()
    }
}

async fn register(channel: &Channel, frames: Vec<Frame>) -> std::result::Result<Digest, Status> {
    let mut request = Request::new(tokio_stream::iter(frames));
    request.set_timeout(EVENT);
    let response = timeout(
        EVENT,
        Cas::new(channel.clone()).register_chunk_mapping(request),
    )
    .await
    .expect("terminal registration response deadline")?
    .into_inner();
    Ok(response
        .blob_digest
        .expect("successful registration digest"))
}

fn append_frame(wire: &mut Vec<u8>, frame: &Frame) {
    let len = frame.encoded_len();
    assert!(len <= FRAME_BYTES);
    wire.push(0);
    wire.extend_from_slice(&(len as u32).to_be_bytes());
    frame.encode(wire).unwrap();
}

async fn hold(
    session: &mut Session,
    stream_id: usize,
    parent: &Blob,
    prefix: &Blob,
    suffix: &Blob,
) -> Pending {
    let mut wire = Vec::new();
    append_frame(&mut wire, &header(parent, prefix, suffix));
    // The first message already names the complete recipe. Later messages
    // carry no chunk digests. Their valid, ignored header values ensure the
    // client needs server-generated flow credit to send the whole prefix.
    let padding = Frame {
        instance_name: "p".repeat(12 << 10),
        ..Default::default()
    };
    for _ in 0..12 {
        append_frame(&mut wire, &padding);
    }
    let length = wire.len();
    assert!(length > RECEIVE_WINDOW);
    let held = session.request(REGISTER, Bytes::from(wire), true).await;
    session
        .wait(
            EVENT,
            "register prefix consumed beyond the initial HTTP/2 window",
            |trace| {
                trace.sent.streams[stream_id].data_bytes == length
                    && trace.received.streams[stream_id].window_updates > 0
            },
        )
        .await;
    pending(session.trace(), stream_id..stream_id + 1);
    held
}

fn pending(trace: Trace, streams: Range<usize>) {
    assert!(!trace.disconnected);
    for index in streams {
        let sent = trace.sent.streams[index];
        let received = trace.received.streams[index];
        assert!(sent.data_bytes > RECEIVE_WINDOW);
        assert!(
            !sent.end && sent.reset.is_none(),
            "early client EOF or reset"
        );
        assert_eq!(received.headers, 0, "early registration response");
        assert!(
            !received.end && received.reset.is_none(),
            "early termination"
        );
    }
}

async fn reset(session: &mut Session, held: Vec<Pending>, streams: Range<usize>) {
    pending(session.trace(), streams.clone());
    let open: Vec<_> = held.into_iter().map(Pending::cancel).collect();
    session
        .wait(
            EVENT,
            "client CANCEL frames sent without END_STREAM",
            |trace| {
                streams.clone().all(|index| {
                    let sent = trace.sent.streams[index];
                    sent.reset == Some(8) && !sent.end
                })
            },
        )
        .await;
    drop(open);
}

#[tokio::test]
async fn cancelled_registration_releases_every_transfer_without_publishing() {
    timeout(Duration::from_secs(50), exercise())
        .await
        .expect("registration admission fixture deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let path = root.store("register-limits").unwrap();
    let service = owner(&root, &path, false);
    let client = Client::connect(&service).await.unwrap();
    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(EVENT)
        .connect_lazy();
    let prefix = Blob::new(b"registration prefix".to_vec());
    let suffixes: [Blob; TRANSFERS + 3] =
        std::array::from_fn(|id| Blob::new(format!("independent source {id}").into_bytes()));
    let parents = suffixes.each_ref().map(|suffix| parent(&prefix, suffix));
    let (cancelled, controls) = parents.split_at(TRANSFERS);
    let [oversized, excess, accepted] = controls else {
        panic!("expected three fixture controls");
    };
    let sources: Vec<_> = std::iter::once(&prefix).chain(&suffixes).collect();
    client.put(&sources).await.unwrap();
    let absent: Vec<_> = cancelled.iter().chain([oversized, excess]).collect();

    timeout(RESET_WITNESS, async {
        let mut session = Session::open(service.ready.address, false).await;
        let mut held = Vec::new();
        for index in 0..TRANSFERS - 1 {
            held.push(
                hold(
                    &mut session,
                    index,
                    &parents[index],
                    &prefix,
                    &suffixes[index],
                )
                .await,
            );
        }

        let too_large = Frame {
            instance_name: "x".repeat(FRAME_BYTES),
            ..Default::default()
        };
        assert!(too_large.encoded_len() > FRAME_BYTES);
        let error = register(
            &channel,
            vec![header(oversized, &prefix, &suffixes[TRANSFERS]), too_large],
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
        assert_eq!(error.message(), "mapping frame exceeds 16 KiB");
        pending(session.trace(), 0..TRANSFERS - 1);
        client.verify(&sources, &absent).await.unwrap();

        let good = header(accepted, &prefix, &suffixes[TRANSFERS + 2]);
        assert_eq!(
            register(&channel, vec![good]).await.unwrap(),
            accepted.digest
        );
        pending(session.trace(), 0..TRANSFERS - 1);

        let last = TRANSFERS - 1;
        held.push(hold(&mut session, last, &parents[last], &prefix, &suffixes[last]).await);
        let error = register(
            &channel,
            vec![header(excess, &prefix, &suffixes[TRANSFERS + 1])],
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
        assert_eq!(error.message(), "transfer capacity exhausted");
        reset(&mut session, held, 0..TRANSFERS).await;

        // Observe every slot in use again on the same HTTP/2 connection
        // before the original requests' deadline could free any leaks.
        let mut recovered = Vec::new();
        for index in 0..TRANSFERS {
            recovered.push(
                hold(
                    &mut session,
                    TRANSFERS + index,
                    &parents[index],
                    &prefix,
                    &suffixes[index],
                )
                .await,
            );
        }
        reset(&mut session, recovered, TRANSFERS..2 * TRANSFERS).await;
        client.verify(&[accepted], &absent).await.unwrap();
    })
    .await
    .expect("admission and reset recovery before the server deadline");

    let ordinary = Blob::new(b"ordinary ByteStream write after registration resets".to_vec());
    assert_eq!(
        client.write(&ordinary).await.unwrap(),
        ordinary.digest.size_bytes
    );
    client
        .verify(&[accepted, &ordinary], &absent)
        .await
        .unwrap();
    drop(channel);
    drop(client);
    stop(service).await;

    let reopened = owner(&root, &path, true);
    let client = Client::connect(&reopened).await.unwrap();
    client
        .verify(&[accepted, &ordinary], &absent)
        .await
        .unwrap();
    drop(client);
    stop(reopened).await;
}

// Poll every reply because requests on distinct HTTP/2 connections can reach
// the transfer queue in a different order from the client's submission order.
async fn first_refusal(waiters: &mut [Pending]) -> Status {
    let mut replies: Vec<_> = waiters
        .iter_mut()
        .map(|call| Box::pin(call.headers("registration overflow")))
        .collect();
    let reply = poll_fn(|cx| {
        for reply in &mut replies {
            if let Poll::Ready(response) = reply.as_mut().poll(cx) {
                return Poll::Ready(response);
            }
        }
        Poll::Pending
    })
    .await;
    Status::from_header_map(reply.headers()).expect("admission refusal in terminal headers")
}

#[tokio::test]
async fn saturated_registration_queue_does_not_consume_unary_slots() {
    timeout(Duration::from_secs(45), unary_isolation())
        .await
        .expect("unary isolation fixture deadline");
}

async fn unary_isolation() {
    let root = TestRoot::new().unwrap();
    let service = owner(&root, &root.store("unary-isolation").unwrap(), false);
    let client = Client::connect(&service).await.unwrap();
    let prefix = Blob::new(b"unary isolation prefix".to_vec());
    let suffix = Blob::new(b"unary isolation suffix".to_vec());
    let candidate = parent(&prefix, &suffix);
    client.put(&[&prefix, &suffix]).await.unwrap();

    let channel = Endpoint::from_shared(format!("http://{}", service.ready.address))
        .unwrap()
        .connect_timeout(EVENT)
        .timeout(EVENT)
        .connect()
        .await
        .unwrap();
    let mut capabilities = CapabilitiesClient::new(channel.clone());
    let reply = capabilities
        .get_capabilities(GetCapabilitiesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert!(reply.cache_capabilities.unwrap().splice_blob_support);

    let mut active = Session::open(service.ready.address, false).await;
    // The listener allows eight streams per connection. Use separate
    // connections for the queue and the unary probe so that overflow is
    // evidence about shared service admission.
    let counts = [frames::SLOTS, TRANSFER_WAITERS - frames::SLOTS, 1];
    let mut sessions = Vec::with_capacity(counts.len());
    for _ in counts {
        sessions.push(Session::open(service.ready.address, false).await);
    }
    let mut held = Vec::with_capacity(TRANSFERS);
    for index in 0..TRANSFERS {
        held.push(hold(&mut active, index, &candidate, &prefix, &suffix).await);
    }

    let mut body = Vec::new();
    append_frame(&mut body, &header(&candidate, &prefix, &suffix));
    let body = Bytes::from(body);

    // Full-queue refusal and waiter expiry have the same status. Require
    // both the refusal and the unary reply before the earliest possible
    // waiter expiry. Open connections and establish active holds first.
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let (waiters, refused, unary) = timeout_at(deadline, async {
        let mut waiters = Vec::with_capacity(TRANSFER_WAITERS + 1);
        for (session, count) in sessions.iter_mut().zip(counts) {
            for _ in 0..count {
                waiters.push(session.request(REGISTER, body.clone(), true).await);
            }
        }
        for (session, count) in sessions.iter_mut().zip(counts) {
            session
                .wait(EVENT, "registration waiter headers sent", |trace| {
                    trace.sent.streams[..count]
                        .iter()
                        .all(|stream| stream.headers > 0 && !stream.end)
                })
                .await;
        }
        let refused = first_refusal(&mut waiters).await;
        let unary = capabilities
            .get_capabilities(GetCapabilitiesRequest::default())
            .await;
        (waiters, refused, unary)
    })
    .await
    .expect("overflow and unary probe must finish before a waiter could expire");
    assert!(Instant::now() < deadline, "a waiter could have expired");
    pending(active.trace(), 0..TRANSFERS);
    let unary = unary.unwrap_or_else(|error| {
        panic!("GetCapabilities lost unary admission under registration pressure: {error}; overflow returned {refused}")
    });
    assert!(
        unary
            .into_inner()
            .cache_capabilities
            .unwrap()
            .splice_blob_support
    );
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    assert_eq!(refused.message(), "transfer capacity exhausted");

    // Cancel queued calls before freeing transfers. Keep their bodies open
    // until each stream has seen either its reset or a terminal refusal.
    let open: Vec<_> = waiters.into_iter().map(Pending::cancel).collect();
    for (session, count) in sessions.iter_mut().zip(counts) {
        session
            .wait(
                EVENT,
                "queued registrations ended without clean request EOF",
                |trace| {
                    (0..count).all(|index| {
                        let sent = trace.sent.streams[index];
                        let received = trace.received.streams[index];
                        !sent.end
                            && (sent.reset == Some(8) || received.end || received.reset.is_some())
                    })
                },
            )
            .await;
    }
    drop(open);
    drop(sessions);
    reset(&mut active, held, 0..TRANSFERS).await;
    client
        .verify(&[&prefix, &suffix], &[&candidate])
        .await
        .unwrap();
    assert_eq!(
        register(&channel, vec![header(&candidate, &prefix, &suffix)])
            .await
            .unwrap(),
        candidate.digest
    );
    client.verify(&[&candidate], &[]).await.unwrap();
    drop(active);
    drop(capabilities);
    drop(channel);
    drop(client);
    stop(service).await;
}
