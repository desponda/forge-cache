//! A hard reply held between the owner and the router's HTTP/2 decoder
//! cannot affect that RPC until delivery. Test both orderings at that
//! boundary without relying on packet timing.
use super::*;
use crate::{
    frontend::{
        cluster::stream::{SealedWave, SharedSealedRoute, publish_shared_sealed_waves},
        owner::Owner,
    },
    incoming::{REPLICA, large_member_pin, member_header},
};
use http_body_util::{BodyExt, Limited};
use hyper::{server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message as _;
use sha2::{Digest as _, Sha256};
use std::{cell::Cell, convert::Infallible, future::ready, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, copy, duplex, split},
    sync::{Semaphore, oneshot},
    task::JoinSet,
};
use tonic::{Code, body::Body, transport::Endpoint};

const PAYLOAD: &[u8] = b"sealed response visibility";
const REFUSAL: &str = "fixture refused durable storage";
const BUDGET: Duration = Duration::from_secs(3);

async fn relay_refusal(
    mut owner: impl AsyncRead + Unpin,
    mut router: impl AsyncWrite + Unpin,
    emitted: oneshot::Sender<()>,
    allow: oneshot::Receiver<()>,
) -> io::Result<()> {
    // Servers send frames from byte zero (only clients send the magic
    // preface). Forward control traffic. Hold the entire response HEADERS
    // frame, after reading it from the owner connection.
    loop {
        let mut header = [0; 9];
        owner.read_exact(&mut header).await?;
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
        assert!(len <= 16 << 10, "unexpected fixture HTTP/2 frame length");
        let mut payload = vec![0; len];
        owner.read_exact(&mut payload).await?;
        if header[3] == 1 {
            assert_eq!(header[5..9], [0, 0, 0, 1], "first request stream");
            assert_eq!(header[4] & 5, 5, "one terminal HEADERS frame");
            emitted
                .send(())
                .expect("router waiting for emitted refusal");
            if allow.await.is_err() {
                return Ok(());
            }
            router.write_all(&header).await?;
            router.write_all(&payload).await?;
            return Ok(());
        }
        router.write_all(&header).await?;
        router.write_all(&payload).await?;
    }
}

async fn owner_result(deliver: bool) -> Result<PeerAck, Status> {
    let (client, router) = duplex(16 << 10);
    let (owner, server) = duplex(16 << 10);
    let (mut from_router, to_router) = split(router);
    let (from_owner, mut to_owner) = split(owner);
    let endpoint = Endpoint::from_static("http://sealed-refusal.test");
    let connection = Mutex::new(Some(client));
    let channel = endpoint
        .clone()
        .connect_with_connector_lazy(tower::service_fn(move |_| {
            ready(
                connection
                    .lock()
                    .unwrap()
                    .take()
                    .map(TokioIo::new)
                    .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected)),
            )
        }));

    let key: [u8; 32] = Sha256::digest(PAYLOAD).into();
    let name = format!(
        "uploads/boundary/{}",
        super::super::blob_name(key, PAYLOAD.len() as u64)
    );
    let expected_name = name.clone();
    let pin = large_member_pin(&member_header(&[9; 32]));
    let expected_pin = pin.clone();
    let (send, emitted) = oneshot::channel();
    let (allow, release) = oneshot::channel();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let _ = copy(&mut from_router, &mut to_owner).await;
    });
    tasks.spawn(async move {
        relay_refusal(from_owner, to_router, send, release)
            .await
            .unwrap();
    });
    tasks.spawn(async move {
        let _ = http2::Builder::new(TokioExecutor::new())
            .serve_connection(
                TokioIo::new(server),
                service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let expected_name = expected_name.clone();
                    let expected_pin = expected_pin.clone();
                    async move {
                        assert_eq!(request.uri().path(), "/google.bytestream.ByteStream/Write");
                        assert_eq!(request.headers().get(REPLICA), Some(&expected_pin));
                        let body = Limited::new(request.into_body(), 1024)
                            .collect()
                            .await
                            .unwrap()
                            .to_bytes();
                        assert!(body.len() >= 5);
                        assert_eq!(body[0], 0);
                        assert_eq!(
                            u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize,
                            body.len() - 5
                        );
                        let upload = WriteRequest::decode(&body[5..]).unwrap();
                        assert_eq!(upload.resource_name, expected_name);
                        assert_eq!(upload.write_offset, 0);
                        assert_eq!(upload.data.as_slice(), PAYLOAD);
                        assert!(upload.finish_write);
                        Ok::<_, Infallible>(Status::resource_exhausted(REFUSAL).into_http::<Body>())
                    }
                }),
            )
            .await;
    });

    let channel = RequestChannel {
        channel,
        replica: Some(pin),
        owner: Owner::new(endpoint, 0),
        permit: Arc::new(Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap()),
    };
    let source = super::tests::replay(PAYLOAD);
    let until = Instant::now() + BUDGET;
    let attempt = send_degraded(
        channel,
        &name,
        source.source.spool.clone(),
        source.source.transfer.clone(),
        until,
        true,
    );
    tokio::pin!(attempt);
    tokio::select! {
        witness = emitted => witness.expect("owner emitted the complete refusal before the deadline"),
        result = &mut attempt => panic!("attempt exited before the relay witnessed the refusal: {result:?}"),
    }
    assert!(Instant::now() < until);
    // Holding the sender keeps the full refusal below the router's H2
    // input until the attempt has resolved. The other arm releases it now.
    let mut gate = Some(allow);
    if deliver {
        gate.take().unwrap().send(()).unwrap();
    }
    let result = attempt.await;
    if deliver {
        assert!(
            Instant::now() < until,
            "delivered control missed its peer budget"
        );
    }
    drop(gate);
    result
}

#[tokio::test]
async fn observed_sealed_refusal_wins_and_undelivered_refusal_is_silent() {
    let (observed, held) = tokio::join!(owner_result(true), owner_result(false));
    let error = observed.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), REFUSAL);
    assert!(matches!(held, Ok(PeerAck::Silent)));

    let receipt = (Sha256::digest(PAYLOAD).into(), PAYLOAD.len() as u64);
    for (third, allowed) in [(Err(error), false), (held, true)] {
        // Feed the actual third RPC result into the shared sealed
        // publication path. The two other ack proofs are fixture inputs.
        let proofs = Cell::new(Some([
            Some(Ok(PeerAck::Committed)),
            Some(Ok(PeerAck::Committed)),
            Some(third),
        ]));
        let publications = Cell::new(0);
        let result = publish_shared_sealed_waves(
            receipt,
            SharedSealedRoute::Active,
            |wave| {
                assert!(matches!(wave, SealedWave::Current));
                ready(Ok(proofs.take().expect("one wave")))
            },
            async |key, debt| {
                assert_eq!(key, receipt);
                assert!(debt);
                publications.set(publications.get() + 1);
                Ok(())
            },
        )
        .await;
        if allowed {
            result.unwrap();
            assert_eq!(publications.get(), 1);
        } else {
            assert_eq!(result.unwrap_err().code(), Code::ResourceExhausted);
            assert_eq!(publications.get(), 0);
        }
    }
}
