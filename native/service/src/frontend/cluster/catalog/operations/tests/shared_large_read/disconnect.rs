//! Cut the shared router's owner transport after all DATA, before trailers.

use super::*;
use crate::{
    frontend::cluster::stream::payload_peer_timeout,
    wire::google::bytestream::byte_stream_client::ByteStreamClient,
};
use std::{fs, future::poll_fn, path::Path, task::Poll};
use tokio::{
    io::copy_bidirectional,
    net::TcpStream,
    sync::oneshot,
    time::{Instant, sleep, timeout_at},
};
use tonic::transport::Endpoint;

#[derive(Clone, Copy)]
enum OwnerReply {
    Withheld,
    Healthy,
    Unavailable,
    Corrupt,
    Missing,
}

const OFFLINE: &str = "fixture owner unavailable before sending data";

struct Scripted {
    owner: LargeOwner,
    reply: OwnerReply,
    release_trailers: Mutex<Option<oneshot::Receiver<()>>>,
}

#[tonic::async_trait]
impl ByteStream for Scripted {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        // Use the same request/pin assertions and dispatch counter in every arm.
        let data = self.owner.read(request).await?.into_inner();
        let reply: BoxStream<ReadResponse> = match self.reply {
            OwnerReply::Withheld => Box::pin(data.chain(tokio_stream::pending())),
            OwnerReply::Healthy => {
                let gate = self
                    .release_trailers
                    .lock()
                    .unwrap()
                    .take()
                    .expect("one gated fallback request");
                let end = tokio_stream::once(gate)
                    .then(|gate| async move {
                        gate.await
                            .map_err(|_| Status::cancelled("fixture dropped the trailer gate"))
                    })
                    .filter_map(Result::err)
                    .map(Err);
                Box::pin(data.chain(end))
            }
            OwnerReply::Unavailable => return Err(Status::unavailable(OFFLINE)),
            OwnerReply::Missing => return Err(Status::not_found("fixture owner has no bytes")),
            OwnerReply::Corrupt => {
                let mut first = true;
                Box::pin(data.map(move |result| {
                    let mut frame = result?;
                    if std::mem::replace(&mut first, false) {
                        let mut corrupt = frame.data.to_vec();
                        corrupt[0] ^= 1;
                        frame.data = corrupt.into();
                    }
                    Ok(frame)
                }))
            }
        };
        Ok(Response::new(reply))
    }
}

async fn listen() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

// The writer uses an anonymous file, so observing its exact length via procfs
// proves the router consumed every payload byte rather than just that a mock
// sent DATA or that it entered the RPC. Match only this test's spool directory.
fn spool_has_fd(dir: &Path, len: Option<u64>) -> bool {
    fs::read_dir("/proc/self/fd").unwrap().any(|entry| {
        let Ok(entry) = entry else { return false };
        let fd = entry.path();
        fs::read_link(&fd).is_ok_and(|target| target.parent() == Some(dir))
            && len.is_none_or(|len| fs::metadata(fd).is_ok_and(|metadata| metadata.len() == len))
    })
}

async fn wait_for_spooled_data(dir: &Path, lease: &SpoolLease, files: usize) {
    while lease.files_created() < files || !spool_has_fd(dir, Some(SIZE as u64)) {
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn shared_large_read_retries_lost_transport_after_all_data_before_trailers() {
    interrupted_read(OwnerReply::Healthy, OwnerReply::Missing, None, [1, 1, 0], 2).await;
}

#[tokio::test]
async fn shared_large_read_without_fallback_returns_unavailable_before_any_data() {
    interrupted_read(
        OwnerReply::Unavailable,
        OwnerReply::Unavailable,
        Some((Code::Unavailable, OFFLINE)),
        [1, 1, 1],
        1,
    )
    .await;
}

#[tokio::test]
async fn shared_large_read_preserves_integrity_error_over_later_unavailability() {
    interrupted_read(
        OwnerReply::Corrupt,
        OwnerReply::Unavailable,
        Some((Code::DataLoss, "invalid replica digest")),
        [1, 1, 1],
        2,
    )
    .await;
}

async fn interrupted_read(
    second: OwnerReply,
    third: OwnerReply,
    failure: Option<(Code, &str)>,
    attempts: [usize; 3],
    spools: usize,
) {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let pins = [[41; 32], [42; 32], [43; 32]];
    let calls: [_; 3] = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
    let count = || calls.each_ref().map(|calls| calls.load(Relaxed));
    let mut hash = Sha256::new();
    for offset in (0..SIZE).step_by(FRAME) {
        hash.update(payload(offset));
    }
    let digest = hash.finalize();
    let resource: Arc<str> = format!("blobs/{digest:x}/{SIZE}").into();
    let mut jobs = JoinSet::new();
    let mut ports = [0; 3];
    let mut wire = JoinSet::new();
    let (release_trailers, trailer_gate) = oneshot::channel();
    let mut trailer_gate = Some(trailer_gate);
    for (slot, (port, reply)) in ports
        .iter_mut()
        .zip([OwnerReply::Withheld, second, third])
        .enumerate()
    {
        let listener = listen().await;
        let target = listener.local_addr().unwrap();
        let owner = LargeOwner {
            pin: pins[slot],
            resource: resource.clone(),
            calls: calls[slot].clone(),
            healthy: Some(Arc::new(AtomicBool::new(true))),
        };
        *port = target.port();
        if slot == 0 {
            let relay = listen().await;
            *port = relay.local_addr().unwrap().port();
            // One owned pipe, with no reconnect. Aborting it drops both
            // sockets, so the router observes transport loss without trailers.
            wire.spawn(async move {
                let (mut router, _) = relay.accept().await.unwrap();
                let mut backend = TcpStream::connect(target).await.unwrap();
                copy_bidirectional(&mut router, &mut backend).await.unwrap();
            });
        }
        let scripted = Scripted {
            owner,
            reply,
            release_trailers: Mutex::new(
                matches!(reply, OwnerReply::Healthy).then(|| trailer_gate.take().unwrap()),
            ),
        };
        jobs.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(scripted))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
        });
    }
    let catalog = Arc::new(
        Catalog::new(&Config {
            cluster_id: CLUSTER,
            member_ids: VOTERS,
            endpoints: fixture.catalog.base.endpoints,
            groups: vec![ports],
            two_copy: true,
            striped: false,
            members: Members {
                large: true,
                ids: pins.into(),
                generation: 1,
                added: Vec::new(),
            },
        })
        .unwrap(),
    );
    *fixture.ledger() = Ledger::bootstrap(&catalog.config, [0; 3], true);
    let key = object((digest.into(), SIZE as u64));
    fixture.ledger().write([
        put(&key, record::seal(&key, &catalog.fingerprint)),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]);

    let dir = Dir::new();
    let scratch = dir.0.canonicalize().unwrap();
    let lease = SpoolLease::open(&scratch, 1, SIZE as u64).unwrap();
    let files = lease.files_created();
    let mut router = base_router(catalog.clone()).unwrap();
    router.spool = Some(lease.clone());
    let slots = router.shards[0][0].transfers.clone();
    let free = slots.available_permits();
    let listener = listen().await;
    let endpoint =
        Endpoint::from_shared(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    jobs.spawn(async move {
        Server::builder()
            .add_service(ByteStreamServer::new(router))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });

    let until = Instant::now() + WAIT;
    let channel = timeout_at(until, endpoint.connect())
        .await
        .expect("router connect deadline")
        .unwrap();
    let mut client = ByteStreamClient::new(channel).max_decoding_message_size(FRAME + 16);
    // Start this clock before dispatch. The router's owner clock can only
    // start later, so a joined cut within this window cannot be peer expiry.
    let fault_window = payload_peer_timeout(SIZE as u64) - Duration::from_secs(1);
    let cut_by = Instant::now() + fault_window;
    let read = client.read(ReadRequest {
        resource_name: resource.to_string(),
        read_offset: 0,
        read_limit: 0,
    });
    tokio::pin!(read);
    timeout_at(cut_by.min(until), async {
        tokio::select! {
            biased;
            result = &mut read => panic!("public read completed while primary trailers were withheld: {result:?}"),
            () = wait_for_spooled_data(&scratch, &lease, files + 1) => {}
        }
    })
    .await
    .expect("full primary DATA did not reach the router before the cut deadline");
    assert_eq!(count(), [1, 0, 0]);
    assert_eq!(lease.files_created(), files + 1);
    assert!(lease.reserve(SIZE as u64).is_err());
    assert!(poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx).is_pending())).await);

    // The fallback cannot start before the cut. Use that same clock
    // separation to keep its trailer gate well clear of peer timeout.
    let fallback_by = Instant::now() + fault_window;
    wire.abort_all();
    assert!(
        timeout_at(cut_by.min(until), wire.join_next())
            .await
            .expect("cut deadline")
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );

    assert!(
        Instant::now() < cut_by,
        "cut raced the primary peer deadline"
    );

    if matches!(second, OwnerReply::Healthy) {
        timeout_at(fallback_by.min(until), async {
            tokio::select! {
                biased;
                result = &mut read => panic!("public read completed while fallback trailers were withheld: {result:?}"),
                () = wait_for_spooled_data(&scratch, &lease, files + 2) => {}
            }
        })
        .await
        .expect("full fallback DATA did not reach the router before the trailer gate deadline");
        assert_eq!(count(), [1, 1, 0]);
        assert_eq!(lease.files_created(), files + 2);
        assert!(lease.reserve(SIZE as u64).is_err());
        assert!(poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx).is_pending())).await);
        assert!(
            Instant::now() < fallback_by,
            "trailer gate raced the fallback peer deadline"
        );
        release_trailers
            .send(())
            .expect("fallback still holds its trailers");
    }

    let response = timeout_at(until, read)
        .await
        .expect("same RPC fallback deadline");
    if let Some((code, message)) = failure {
        // Receiving even the successful response headers would expose a
        // stream. The final status must arrive before the first DATA frame.
        let status = response.expect_err("no public response stream without a verified owner");
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), message);
    } else {
        let mut body = response
            .expect("fallback to the next pinned owner")
            .into_inner();
        timeout_at(until, async {
            let mut offset = 0;
            while let Some(frame) = body.message().await.unwrap() {
                assert_eq!(frame.data.as_ref(), payload(offset).as_slice());
                offset += frame.data.len();
                assert!(offset <= SIZE);
            }
            assert_eq!(offset, SIZE);
            let trailers = body
                .trailers()
                .await
                .unwrap()
                .expect("public read trailers");
            assert!(
                trailers
                    .get_all("grpc-status")
                    .iter()
                    .map(|value| value.as_encoded_bytes())
                    .eq([b"0".as_slice()])
            );
        })
        .await
        .expect("bounded verified fallback body");
    }

    assert_eq!(count(), attempts);
    assert_eq!(lease.files_created(), files + spools);
    timeout_at(until, async {
        while slots.available_permits() != free
            || lease.reserve(SIZE as u64).is_err()
            || spool_has_fd(&scratch, None)
        {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("transfer and spool charge did not return after fallback");
    assert!(fs::read_dir(&scratch).unwrap().next().is_none());
    let ledger = fixture.ledger();
    assert_eq!(ledger.revision, 2);
    assert_eq!(ledger.calls.writes, [0; 3]);
}
