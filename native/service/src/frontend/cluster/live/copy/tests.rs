use super::*;
use crate::bytestream::{FRAME, transfer};
use crate::frontend::cluster::connect_owner;
use crate::wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
    WriteResponse,
    byte_stream_server::{ByteStream, ByteStreamServer},
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use tokio::{net::TcpListener, task::JoinSet, time::Instant};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Streaming, codegen::BoxStream, transport::Server};

const SIZE: usize = 2 * FRAME;
const LARGE_SIZE: usize = OBJECT_LIMIT + 37;
static DATA: [u8; SIZE] = [17; SIZE];
const LIMIT: Duration = Duration::from_secs(2);

#[test]
fn target_must_replay_the_append_even_when_weights_match() {
    let source = Placement::initial(1).unwrap();
    assert!(validate_placement(&source, &source).is_err());
    assert!(validate_placement(&source, &source.append(1).unwrap()).is_ok());
    assert!(validate_placement(&source, &Placement::initial(2).unwrap()).is_err());
    let two_appends = source.append(1).unwrap().append(1).unwrap();
    assert!(validate_placement(&source, &two_appends).is_err());
}

#[test]
fn an_inventory_row_moves_only_from_its_current_group() {
    let source = Placement::initial(1).unwrap().append(1).unwrap();
    let target = source.append(2).unwrap();
    validate_placement(&source, &target).unwrap();
    let mut moved = [0; 2];
    for (bucket, (&before, &after)) in source.buckets().iter().zip(target.buckets()).enumerate() {
        let mut key = [0; 32];
        key[..2].copy_from_slice(&(bucket as u16).to_le_bytes());
        let current = usize::from(before);
        let stale = 1 - current;
        let selected = moves(&source, &target, current, &key);
        assert_eq!(selected, before != after);
        assert!(!moves(&source, &target, stale, &key));
        moved[current] += usize::from(selected);
    }
    assert_eq!(moved, [16_384, 16_384]);
}

#[tokio::test]
async fn transfer_reserve_leaves_a_slot_and_releases_its_own() {
    let slots = Arc::new(Semaphore::new(2));
    let migration = reserve(&slots).await.unwrap();
    let foreground = slots.clone().try_acquire_owned().unwrap();
    assert!(slots.clone().try_acquire_owned().is_err());
    drop(migration);
    assert_eq!(slots.available_permits(), 1);
    drop(foreground);
    assert_eq!(slots.available_permits(), 2);
}

#[tokio::test]
async fn sustained_pressure_allows_one_transfer_only_after_yielding() {
    let slots = Arc::new(Semaphore::new(4));
    let foreground = slots.clone().try_acquire_many_owned(3).unwrap();
    let started = Instant::now();
    let copy = timeout(PERMIT_WAIT + LIMIT, reserve(&slots))
        .await
        .unwrap()
        .unwrap();
    assert!(started.elapsed() >= PERMIT_WAIT);
    assert_eq!(slots.available_permits(), 0);
    drop((copy, foreground));
    assert_eq!(slots.available_permits(), 4);
}

#[tokio::test]
async fn cancelling_a_saturated_wait_does_not_claim_the_spare_slot() {
    let slots = Arc::new(Semaphore::new(1));
    {
        let mut waiting = std::pin::pin!(reserve(&slots));
        std::future::poll_fn(|cx| {
            use std::future::Future;
            assert!(waiting.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    // Cancelling a pending background wait cannot leave an acquisition queued.
    let foreground = slots.clone().try_acquire_owned().unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop(foreground);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn paced_copy_admission_yields_to_an_already_queued_foreground_transfer() {
    let slots = Arc::new(Semaphore::new(4));
    let waiters = Semaphore::new(16);
    let mut foreground: Vec<_> = (0..4)
        .map(|_| slots.clone().try_acquire_owned().unwrap())
        .collect();
    let mut queued = std::pin::pin!(transfer(&slots, &waiters));
    tokio::select! {
        biased;
        result = &mut queued => panic!("foreground transfer bypassed saturation: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(waiters.available_permits(), 15);

    let mut pacer = pacing::Pacer::new();
    let mut copy = std::pin::pin!(pacer.admit(0, reserve(&slots)));
    tokio::select! {
        biased;
        result = &mut copy => panic!("paced copy bypassed saturation: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(waiters.available_permits(), 15);

    drop(foreground.pop().unwrap());
    let queued = tokio::select! {
        biased;
        result = &mut copy => panic!("paced copy overtook queued foreground transfer: {result:?}"),
        result = &mut queued => result.unwrap(),
    };
    assert_eq!(waiters.available_permits(), 16);
    assert_eq!(slots.available_permits(), 0);

    // With two foreground transfers still active, the copy can take one
    // slot and leave the other available to the next foreground request.
    drop(foreground.pop().unwrap());
    drop(foreground.pop().unwrap());
    let copy = timeout(LIMIT, &mut copy).await.unwrap().unwrap();
    assert_eq!(slots.available_permits(), 1);
    let next = transfer(&slots, &waiters).await.unwrap();
    assert_eq!(slots.available_permits(), 0);
    drop((copy, next, queued, foreground));
    assert_eq!(slots.available_permits(), 4);
}

#[derive(Default)]
struct Peer {
    large_id: Option<u8>,
    delay: Duration,
    present: AtomicBool,
    corrupt: AtomicBool,
    reads: AtomicUsize,
    writes: AtomicUsize,
    first_read: Option<Semaphore>,
    first_write: Option<Semaphore>,
    write: Option<Semaphore>,
}

impl Peer {
    fn size(&self) -> usize {
        if self.large_id.is_some() {
            LARGE_SIZE
        } else {
            SIZE
        }
    }

    fn pin(&self) -> Option<hyper::header::HeaderValue> {
        self.large_id
            .map(|id| crate::incoming::large_member_pin(&crate::incoming::member_header(&[id; 32])))
    }

    fn verify_pin(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> std::result::Result<(), Status> {
        if let Some(pin) = self.pin()
            && metadata.get(REPLICA).map(|id| id.as_encoded_bytes()) != Some(pin.as_bytes())
        {
            return Err(Status::unavailable(crate::incoming::WRONG_MEMBER));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ByteStream for Arc<Peer> {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> std::result::Result<Response<BoxStream<ReadResponse>>, Status> {
        self.verify_pin(request.metadata())?;
        if self.reads.fetch_add(1, Relaxed) == 0
            && let Some(gate) = &self.first_read
        {
            let _permit = gate.acquire().await.unwrap();
        }
        if !self.delay.is_zero() {
            sleep(self.delay).await;
        }
        if !self.present.load(Relaxed) {
            return Err(Status::not_found("fixture miss"));
        }
        let size = self.size();
        let corrupt = self.corrupt.load(Relaxed);
        let frames = (0..size).step_by(FRAME).map(move |offset| {
            let len = (size - offset).min(FRAME);
            let mut data = Bytes::from_static(&DATA[..len]);
            if offset + len == size && corrupt {
                let mut wrong = data.to_vec();
                wrong[0] ^= 1;
                data = wrong.into();
            }
            Ok(ReadResponse { data })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(frames))))
    }

    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> std::result::Result<Response<WriteResponse>, Status> {
        self.verify_pin(request.metadata())?;
        if self.writes.fetch_add(1, Relaxed) == 0
            && let Some(gate) = &self.first_write
        {
            let _permit = gate
                .acquire()
                .await
                .map_err(|_| Status::aborted("fixture stopped the first write"))?;
        }
        if let Some(gate) = &self.write {
            let _permit = gate.acquire().await.unwrap();
        }
        if !self.delay.is_zero() {
            sleep(self.delay).await;
        }
        let mut body = request.into_inner();
        let size = self.size();
        for offset in (0..size).step_by(FRAME) {
            let len = (size - offset).min(FRAME);
            let expected_finish = offset + len == size;
            let frame = body
                .message()
                .await?
                .ok_or_else(|| Status::data_loss("short upload"))?;
            if frame.write_offset != offset as i64
                || frame.finish_write != expected_finish
                || frame.data != DATA[..len]
            {
                return Err(Status::data_loss("wrong uploaded bytes or frame"));
            }
        }
        if body.message().await?.is_some() {
            return Err(Status::data_loss("extra upload frame"));
        }
        self.present.store(true, Relaxed);
        Ok(Response::new(WriteResponse {
            committed_size: size as i64,
        }))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> std::result::Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("fixture"))
    }
}

struct Fixture {
    _servers: JoinSet<()>,
    budget: CopyBudget,
    source: [Frontend; 3],
    targets: [Frontend; 3],
    peers: [Arc<Peer>; 3],
    origin: Arc<Peer>,
}

impl Fixture {
    async fn new(peers: [Peer; 3]) -> Self {
        Self::setup(peers, false).await
    }

    async fn setup(mut peers: [Peer; 3], large: bool) -> Self {
        async fn serve(servers: &mut JoinSet<()>, peer: Arc<Peer>) -> u16 {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .unwrap();
            let port = listener.local_addr().unwrap().port();
            servers.spawn(async move {
                Server::builder()
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });
            port
        }

        let mut servers = JoinSet::new();
        let origin = Arc::new(Peer {
            large_id: large.then_some(1),
            present: AtomicBool::new(true),
            ..Peer::default()
        });
        let mut source = Frontend::new(
            connect_owner(serve(&mut servers, origin.clone()).await).unwrap(),
            false,
        );
        source.replica = origin.pin();
        if large {
            for (id, peer) in (2..=4).zip(&mut peers) {
                peer.large_id = Some(id);
            }
        }
        let peers = peers.map(Arc::new);
        let mut targets = [source.clone(), source.clone(), source.clone()];
        for (target, peer) in targets.iter_mut().zip(&peers) {
            target.owner = connect_owner(serve(&mut servers, Arc::clone(peer)).await).unwrap();
            target.replica = peer.pin();
        }
        Self {
            _servers: servers,
            budget: CopyBudget::new(),
            source: [source.clone(), source.clone(), source],
            targets,
            peers,
            origin,
        }
    }

    async fn copy(&self, background: bool) -> std::result::Result<u64, Status> {
        copy_object(
            &self.source,
            &self.targets,
            Sha256::digest(DATA.as_slice()).into(),
            SIZE as u64,
            reserve(&self.source[0].transfers).await?,
            false,
            background.then_some(&self.budget),
        )
        .await
    }

    async fn copy_spooled(&self, lease: &SpoolLease) -> std::result::Result<u64, Status> {
        let mut hash = Sha256::new();
        for offset in (0..LARGE_SIZE).step_by(FRAME) {
            hash.update(&DATA[..(LARGE_SIZE - offset).min(FRAME)]);
        }
        copy_large(
            &self.source,
            &self.targets,
            hash.finalize().into(),
            LARGE_SIZE as u64,
            reserve_audit(&self.source[0].transfers).await?,
            lease,
            Some(&self.budget),
        )
        .await
    }

    fn reads(&self) -> [usize; 3] {
        self.peers.each_ref().map(|peer| peer.reads.load(Relaxed))
    }

    fn writes(&self) -> [usize; 3] {
        self.peers.each_ref().map(|peer| peer.writes.load(Relaxed))
    }
}

#[tokio::test]
async fn spooled_copy_replays_only_missing_copies_and_verifies_each_readback() {
    let dir = crate::cas_dir::Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, LARGE_SIZE as u64).unwrap();
    let fixture = Fixture::setup(
        [
            Peer {
                present: AtomicBool::new(true),
                ..Peer::default()
            },
            Peer {
                corrupt: AtomicBool::new(true),
                ..Peer::default()
            },
            Peer::default(),
        ],
        true,
    )
    .await;
    assert_eq!(
        fixture.copy_spooled(&lease).await.unwrap_err().code(),
        Code::DataLoss
    );
    assert_eq!(fixture.origin.reads.load(Relaxed), 1);
    assert_eq!(fixture.reads(), [1, 2, 1]);
    assert_eq!(fixture.writes(), [0, 1, 0]);

    fixture.peers[1].corrupt.store(false, Relaxed);
    assert_eq!(fixture.copy_spooled(&lease).await.unwrap(), 1);
    assert_eq!(fixture.writes(), [0, 1, 1]);
    assert_eq!(fixture.reads(), [2, 3, 3]);

    // A complete destination triple is enough even with scratch exhausted.
    let _busy = lease.create(LARGE_SIZE as u64).unwrap();
    assert_eq!(fixture.copy_spooled(&lease).await.unwrap(), 0);
    assert_eq!(fixture.origin.reads.load(Relaxed), 2);
    assert_eq!(fixture.reads(), [3, 4, 4]);
    assert_eq!(fixture.writes(), [0, 1, 1]);
}

#[tokio::test]
async fn spooled_copy_rejects_profile_or_identity_mismatch_before_fetch_or_write() {
    let dir = crate::cas_dir::Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, LARGE_SIZE as u64).unwrap();
    let mut fixture = Fixture::setup(std::array::from_fn(|_| Peer::default()), true).await;
    let wrong = crate::incoming::member_header(&[9; 32]);
    for (pin, code) in [
        (wrong.clone(), Code::FailedPrecondition),
        (crate::incoming::large_member_pin(&wrong), Code::Unavailable),
    ] {
        fixture.targets[2].replica = Some(pin);
        assert_eq!(fixture.copy_spooled(&lease).await.unwrap_err().code(), code);
        assert_eq!(fixture.origin.reads.load(Relaxed), 0);
        assert_eq!(fixture.writes(), [0; 3]);
    }
}

async fn until(observed: impl Fn() -> bool) {
    timeout(LIMIT, async {
        while !observed() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("peer did not get the expected call while its sibling was held");
}

#[tokio::test]
async fn stalled_first_peer_does_not_serialize_checks_or_replication() {
    let fixture = Fixture::new([
        Peer {
            first_read: Some(Semaphore::new(0)),
            write: Some(Semaphore::new(0)),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    let first = &fixture.peers[0];
    let observe = async {
        until(|| fixture.reads() == [1, 1, 1]).await;
        assert_eq!(fixture.writes(), [0; 3]);
        first.first_read.as_ref().unwrap().add_permits(1);
        // A sibling reaches readback while peer zero is held. The third
        // owner is behind the pair's write and readback barrier.
        until(|| fixture.reads() == [1, 2, 1]).await;
        assert_eq!(fixture.writes(), [1, 1, 0]);
        first.write.as_ref().unwrap().add_permits(1);
    };
    let (result, ()) = tokio::join!(fixture.copy(true), observe);
    assert_eq!(result.unwrap(), 3);
    assert_eq!(fixture.reads(), [2; 3]);
    assert_eq!(fixture.writes(), [1; 3]);
}

#[tokio::test]
async fn corrupt_precheck_blocks_every_write() {
    let fixture = Fixture::new([
        Peer::default(),
        Peer::default(),
        Peer {
            present: AtomicBool::new(true),
            corrupt: AtomicBool::new(true),
            ..Peer::default()
        },
    ])
    .await;
    assert_eq!(fixture.copy(true).await.unwrap_err().code(), Code::DataLoss);
    assert_eq!(fixture.writes(), [0; 3]);
}

#[tokio::test]
async fn corrupt_readback_fails_and_retry_counts_only_absent_replicas() {
    let fixture = Fixture::new([
        Peer {
            corrupt: AtomicBool::new(true),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    assert_eq!(fixture.copy(true).await.unwrap_err().code(), Code::DataLoss);
    assert_eq!(fixture.writes(), [1, 1, 0]);
    fixture.peers[0].corrupt.store(false, Relaxed);
    assert_eq!(fixture.copy(true).await.unwrap(), 1);
    assert_eq!(fixture.writes(), [1; 3]);
    assert_eq!(fixture.copy(true).await.unwrap(), 0);
    assert_eq!(fixture.writes(), [1; 3]);
}

#[tokio::test]
async fn a_destination_timeout_preserves_the_completed_sibling_for_retry() {
    let fixture = Fixture::new([
        Peer {
            first_write: Some(Semaphore::new(0)),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    let observe = async {
        until(|| fixture.writes() == [1, 1, 0] && fixture.reads() == [1, 2, 1]).await;
        let uploads = &fixture.source[0].upload_bodies;
        let _foreground = uploads.clone().try_acquire_many_owned(2).unwrap();
    };
    let (result, ()) = tokio::join!(
        timeout(Duration::from_secs(10), fixture.copy(true)),
        observe
    );
    assert_eq!(result.unwrap().unwrap_err().code(), Code::DeadlineExceeded);
    assert_eq!(fixture.writes(), [1, 1, 0]);
    assert_eq!(
        fixture
            .peers
            .each_ref()
            .map(|peer| peer.present.load(Relaxed)),
        [false, true, false]
    );
    assert_eq!(fixture.source[0].transfers.available_permits(), 4);

    // A handler that survived the client-side timeout must exit without
    // writing. Later calls to the same destination are free to proceed.
    fixture.peers[0].first_write.as_ref().unwrap().close();
    assert_eq!(
        timeout(LIMIT, fixture.copy(true)).await.unwrap().unwrap(),
        2
    );
    assert_eq!(fixture.writes(), [2, 1, 1]);
    assert_eq!(
        timeout(LIMIT, fixture.copy(true)).await.unwrap().unwrap(),
        0
    );
    assert_eq!(fixture.writes(), [2, 1, 1]);
}

#[tokio::test]
async fn scarce_upload_slots_select_serial_dispatch_before_any_write() {
    let fixture = Fixture::new([
        Peer {
            write: Some(Semaphore::new(0)),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    let pool = &fixture.source[0].upload_bodies;
    let _foreground = pool.clone().try_acquire_owned().unwrap();
    let observe = async {
        until(|| fixture.writes()[0] == 1).await;
        assert_eq!(fixture.writes(), [1, 0, 0]);
        assert_eq!(pool.available_permits(), 2);
        fixture.peers[0].write.as_ref().unwrap().add_permits(1);
    };
    let (result, ()) = tokio::join!(fixture.copy(true), observe);
    assert_eq!(result.unwrap(), 3);
    assert_eq!(fixture.writes(), [1; 3]);
}

#[tokio::test]
async fn surviving_body_from_a_previous_walk_forces_serial_dispatch() {
    let fixture = Fixture::new([
        Peer {
            write: Some(Semaphore::new(0)),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    let previous = fixture.budget.sibling.clone().try_acquire_owned().unwrap();
    let observe = async {
        until(|| fixture.writes()[0] == 1).await;
        assert_eq!(fixture.writes(), [1, 0, 0]);
        assert_eq!(fixture.source[0].upload_bodies.available_permits(), 3);
        fixture.peers[0].write.as_ref().unwrap().add_permits(1);
    };
    let (result, ()) = tokio::join!(fixture.copy(true), observe);
    assert_eq!(result.unwrap(), 3);
    assert_eq!(fixture.writes(), [1; 3]);
    assert_eq!(fixture.budget.sibling.available_permits(), 0);
    drop(previous);
    assert_eq!(fixture.budget.sibling.available_permits(), 1);
}

#[tokio::test]
async fn retry_waits_for_the_previous_shared_body_without_displacing_foreground() {
    let fixture = Fixture::new([
        Peer {
            write: Some(Semaphore::new(0)),
            ..Peer::default()
        },
        Peer::default(),
        Peer::default(),
    ])
    .await;
    let owner = &fixture.source[0];
    let shared = &owner.upload_bodies;
    // Model cancellation after HTTP/2 takes ownership of queued DATA. Only
    // the old body retains this shared charge. Its transfer slot is free.
    let prior_copy = Arc::new(shared.clone().try_acquire_owned().unwrap());
    let draining_body = Arc::clone(&prior_copy);
    *fixture.budget.last.lock().unwrap() = Arc::downgrade(&prior_copy);
    drop(prior_copy);
    assert_eq!(owner.transfers.available_permits(), 4);
    assert_eq!(fixture.budget.sibling.available_permits(), 1);

    let started = Instant::now();
    let observe_old_charge = async {
        loop {
            assert_eq!(
                fixture.writes(),
                [0; 3],
                "retry dispatched before the old body drained"
            );
            let foreground = shared
                .clone()
                .try_acquire_many_owned(3)
                .expect("the old shared body must leave three foreground slots");
            drop(foreground);
            sleep(PERMIT_POLL).await;
        }
    };
    let error = tokio::select! {
        _ = observe_old_charge => unreachable!(),
        result = timeout(PERMIT_WAIT + LIMIT, fixture.copy(true)) => {
            result.expect("retry did not stop within its admission budget").unwrap_err()
        }
    };
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert!(started.elapsed() >= PERMIT_WAIT);
    assert_eq!(fixture.writes(), [0; 3]);
    assert_eq!(shared.available_permits(), 3);
    assert_eq!(owner.transfers.available_permits(), 4);

    drop(draining_body);
    assert_eq!(shared.available_permits(), 4);
    let release_current = async {
        until(|| fixture.writes()[0] == 1).await;
        let _foreground = shared
            .clone()
            .try_acquire_many_owned(3)
            .expect("the new shared body must leave three foreground slots");
        fixture.peers[0].write.as_ref().unwrap().add_permits(1);
    };
    let (result, ()) = timeout(PERMIT_WAIT + LIMIT + LIMIT, async {
        tokio::join!(fixture.copy(true), release_current)
    })
    .await
    .expect("retry did not make progress after old body drained");
    assert_eq!(result.unwrap(), 3);
    assert_eq!(fixture.writes(), [1; 3]);
    assert_eq!(owner.transfers.available_permits(), 4);
}

#[tokio::test]
async fn stalled_growth_pair_leaves_room_for_every_remaining_foreground_transfer() {
    let fixture = Fixture::new(std::array::from_fn(|_| Peer {
        write: Some(Semaphore::new(0)),
        ..Peer::default()
    }))
    .await;
    let observe = async {
        until(|| fixture.writes()[0..2] == [1, 1]).await;
        let foreground = &fixture.source[0].upload_bodies;
        let _first = foreground.clone().try_acquire_owned().unwrap();
        let _second = foreground
            .clone()
            .try_acquire_owned()
            .expect("two upload slots must remain available during a growth wave");
        let _third = foreground
            .clone()
            .try_acquire_owned()
            .expect("fanout may not displace the third foreground upload");
        assert_eq!(fixture.budget.sibling.available_permits(), 0);
        assert!(fixture.budget.last.lock().unwrap().upgrade().is_some());
        assert!(foreground.clone().try_acquire_owned().is_err());
        assert_eq!(fixture.writes(), [1, 1, 0]);
        for peer in &fixture.peers {
            peer.write.as_ref().unwrap().add_permits(1);
        }
    };
    let (result, ()) = tokio::join!(fixture.copy(true), observe);
    assert_eq!(result.unwrap(), 3);
    assert_eq!(fixture.writes(), [1; 3]);
}

#[tokio::test]
async fn cancelled_wave_returns_the_one_shared_payload_permit() {
    let fixture = Fixture::new(std::array::from_fn(|_| Peer {
        write: Some(Semaphore::new(0)),
        ..Peer::default()
    }))
    .await;
    let slots = &fixture.source[0].transfers;
    let capacity = slots.available_permits();
    {
        let mut copy = std::pin::pin!(fixture.copy(true));
        tokio::select! {
            result = &mut copy => panic!("copy completed with every write held: {result:?}"),
            _ = until(|| fixture.writes() == [1, 1, 0]) => {}
        }
        assert_eq!(slots.available_permits(), capacity - 1);
        let foreground = fixture.source[0]
            .upload_bodies
            .clone()
            .try_acquire_many_owned(3);
        assert!(foreground.is_ok());
    }
    assert_eq!(slots.available_permits(), capacity);
    until(|| fixture.budget.sibling.available_permits() == 1).await;
}

#[tokio::test]
async fn upload_pressure_grants_one_serial_slot_and_cancellation_returns_it() {
    let fixture = Fixture::new(std::array::from_fn(|member| Peer {
        first_read: (member == 0).then(|| Semaphore::new(0)),
        write: Some(Semaphore::new(0)),
        ..Peer::default()
    }))
    .await;
    let owner = &fixture.source[0];
    let pool = &owner.upload_bodies;
    let held = pool.clone().try_acquire_many_owned(3).unwrap();
    {
        let mut copy = std::pin::pin!(fixture.copy(true));
        let first_write = async {
            while fixture.reads()[0] == 0 {
                sleep(Duration::from_millis(1)).await;
            }
            let started = Instant::now();
            fixture.peers[0].first_read.as_ref().unwrap().add_permits(1);
            while fixture.writes() == [0; 3] {
                sleep(Duration::from_millis(1)).await;
            }
            assert!(started.elapsed() >= PERMIT_WAIT);
        };
        tokio::select! {
            result = &mut copy => panic!("copy did not use the spare upload slot: {result:?}"),
            result = timeout(PERMIT_WAIT + LIMIT + LIMIT, first_write) => {
                result.expect("copy did not dispatch within its pressure budget");
            }
        }
        assert_eq!(fixture.writes(), [1, 0, 0]);
        assert!(pool.clone().try_acquire_owned().is_err());
        assert_eq!(owner.transfers.available_permits(), 3);
    }
    for peer in &fixture.peers {
        peer.write.as_ref().unwrap().add_permits(1);
    }
    // Cancellation releases the payload and the HTTP body may drain separately.
    until(|| pool.available_permits() == 1 && owner.transfers.available_permits() == 4).await;
    drop(held);
    assert_eq!(pool.available_permits(), 4);
}

#[tokio::test]
async fn upload_pressure_refuses_full_pool_and_respects_queued_foreground() {
    for queued in [false, true] {
        let fixture = Fixture::new(std::array::from_fn(|_| Peer::default())).await;
        let owner = &fixture.source[0];
        let pool = &owner.upload_bodies;
        let mut held = pool.clone().try_acquire_many_owned(4).unwrap();
        let mut foreground = std::pin::pin!(pool.clone().acquire_many_owned(2));
        if queued {
            tokio::select! {
                biased;
                result = &mut foreground => panic!("foreground bypassed the full pool: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            // The queued foreground acquisition has first claim on this slot.
            drop(held.split(1).unwrap());
        }

        let error = timeout(PERMIT_WAIT + LIMIT + LIMIT, fixture.copy(true))
            .await
            .expect("upload pressure must have a bounded wait")
            .unwrap_err();
        assert_eq!(error.code(), Code::ResourceExhausted);
        assert_eq!(fixture.writes(), [0; 3]);
        assert_eq!(owner.transfers.available_permits(), 4);
        assert_eq!(pool.available_permits(), 0);

        if queued {
            drop(held.split(1).unwrap());
            let granted = timeout(LIMIT, &mut foreground).await.unwrap().unwrap();
            assert_eq!(pool.available_permits(), 0);
            drop(granted);
        }
        drop(held);
        assert_eq!(pool.available_permits(), 4);
    }
}

#[test]
fn background_upload_admission_preserves_two_shared_slots() {
    for held in 0..=4 {
        let pool = Arc::new(Semaphore::new(4));
        let _foreground = pool.try_acquire_many(held).unwrap();
        let reservation = reserve_upload(&pool, || pool.clone().try_acquire_owned().ok());
        let available = 4 - held;
        assert_eq!(reservation.is_some(), available >= 3);
        assert_eq!(
            pool.available_permits(),
            (available - u32::from(reservation.is_some())) as usize
        );
        drop(reservation);
        assert_eq!(pool.available_permits(), available as usize);
    }
}

#[test]
fn background_upload_postcheck_returns_the_last_slot_under_continuing_pressure() {
    let pool = Arc::new(Semaphore::new(4));
    let _first_foreground = pool.try_acquire().unwrap();
    let mut arriving = None;
    let reservation = reserve_upload(&pool, || {
        // This arrival occurs after the initial room check and before copy
        // takes its slot. Keep its permits until after the second sample.
        arriving = Some(pool.try_acquire_many(2).unwrap());
        let copy = pool.clone().try_acquire_owned().unwrap();
        assert!(pool.try_acquire().is_err());
        Some(copy)
    });
    assert!(
        arriving.is_some(),
        "the first sample must allow the attempt"
    );
    assert!(reservation.is_none());
    let last_foreground = pool.try_acquire().unwrap();
    assert_eq!(pool.available_permits(), 0);
    drop((last_foreground, arriving));
    assert_eq!(pool.available_permits(), 3);
}

#[test]
fn background_upload_postcheck_only_observes_pressure_still_present() {
    let pool = Arc::new(Semaphore::new(4));
    let _first_foreground = pool.try_acquire().unwrap();
    let reservation = reserve_upload(&pool, || {
        let arriving = pool.try_acquire_many(2).unwrap();
        let copy = pool.clone().try_acquire_owned().unwrap();
        assert!(pool.try_acquire().is_err(), "copy took the last slot");
        drop(arriving);
        Some(copy)
    })
    .expect("the second sample sees two slots again");
    assert_eq!(reservation.num_permits(), 1);
    assert_eq!(pool.available_permits(), 2);
    drop(reservation);
    assert_eq!(pool.available_permits(), 3);
}

#[tokio::test]
#[ignore = "manual loopback timing"]
async fn paired_fixed_peer_latency() {
    let mut serial_micros = [0; 5];
    let mut fanout_micros = [0; 5];
    for pair in 0..5 {
        for background in [pair % 2 != 0, pair % 2 == 0] {
            let fixture = Fixture::new(std::array::from_fn(|_| Peer {
                delay: Duration::from_millis(12),
                ..Peer::default()
            }))
            .await;
            let started = Instant::now();
            assert_eq!(fixture.copy(background).await.unwrap(), 3);
            let micros = started.elapsed().as_micros();
            assert_eq!(fixture.writes(), [1; 3]);
            assert_eq!(fixture.reads(), [2; 3]);
            if background {
                fanout_micros[pair] = micros;
            } else {
                serial_micros[pair] = micros;
            }
        }
    }
    eprintln!("elapsed microseconds serial={serial_micros:?} fanout={fanout_micros:?}");
}
