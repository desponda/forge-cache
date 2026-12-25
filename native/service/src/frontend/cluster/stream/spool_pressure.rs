use super::{Authority, Cluster, FRAME, Frontend, ReadRange, replay_fetch, replay_response};
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Placement, connect_owner, rotation::Rotation},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use replay_fetch::Purpose;
use sha2::{Digest, Sha256};
use std::{
    future::{Future, poll_fn},
    net::Ipv4Addr,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::Poll,
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tokio_stream::{StreamExt, iter, wrappers::TcpListenerStream};
use tonic::{Code, Request, Response, Status, codegen::BoxStream, transport::Server};

const WAIT: Duration = Duration::from_secs(8);
const PIN: [u8; 32] = [0x42; 32];

#[derive(Default)]
struct Visits {
    available: AtomicBool,
    reads: AtomicUsize,
}

struct Owner {
    visits: Arc<Visits>,
    data: Bytes,
    resource: String,
    pin: [u8; 32],
    fail_terminal: bool,
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        self.visits.reads.fetch_add(1, SeqCst);
        if !self.visits.available.load(SeqCst) {
            return Err(Status::failed_precondition(
                "owner called under spool pressure",
            ));
        }
        assert_eq!(
            request
                .metadata()
                .get(REPLICA)
                .map(|value| value.as_encoded_bytes()),
            Some(member_header(&self.pin).as_bytes())
        );
        let request = request.into_inner();
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        assert_eq!(request.resource_name, self.resource);
        let data = self.data.clone();
        let frames = (0..data.len()).step_by(FRAME).map(move |offset| {
            Ok(ReadResponse {
                data: data.slice(offset..(offset + FRAME).min(data.len())),
            })
        });
        let terminal = self
            .fail_terminal
            .then(|| Err(Status::unavailable("owner failed after sending data")));
        Ok(Response::new(Box::pin(iter(frames.chain(terminal)))))
    }
}

async fn serve(server: &mut JoinSet<()>, owner: Owner) -> Frontend {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut peer = Frontend::new(connect_owner(port).unwrap(), false);
    peer.replica = Some(member_header(&owner.pin));
    server.spawn(async move {
        Server::builder()
            .add_service(ByteStreamServer::new(owner))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    peer
}

#[tokio::test]
async fn spool_pressure_refuses_before_owner_io_and_recovers() {
    let dir = Dir::new();
    let data = Bytes::from_iter((0..FRAME + 17).map(|offset| (offset % 251) as u8));
    let size = data.len() as u64;
    let digest = Sha256::digest(&data);
    let resource = format!("blobs/{digest:x}/{size}");
    let key = digest.into();
    let lease = SpoolLease::open(&dir.0, 2, 2 * size).unwrap();

    let visits = Arc::new(Visits::default());
    let mut server = JoinSet::new();
    let peer = serve(
        &mut server,
        Owner {
            visits: visits.clone(),
            data: data.clone(),
            resource,
            pin: PIN,
            fail_terminal: false,
        },
    )
    .await;
    let initial_transfers = peer.transfers.available_permits();
    let transfer = || Arc::new(peer.transfers.clone().try_acquire_owned().unwrap());

    // The unconsumed response owns its sealed file. The incomplete upload
    // reserves its entire declared length even though only a prefix arrived.
    let until = Instant::now() + WAIT;
    let sealed = lease
        .create(size)
        .unwrap()
        .append(0, &data)
        .unwrap()
        .seal(key)
        .unwrap();
    let held_response = replay_response::stream(sealed, 0..size, transfer(), until);
    let upload = lease.create(size).unwrap().append(0, &data[..3]).unwrap();
    let upload_transfer = transfer();

    let held_transfers = peer.transfers.available_permits();
    let owner_slots = peer.read_bodies.available_permits();
    let growth_read = || {
        replay_fetch::fetch(
            &peer,
            key,
            size,
            &lease,
            transfer(),
            Instant::now() + WAIT,
            Purpose::Growth,
        )
    };
    let mut cancelled = Box::pin(growth_read());
    let mut resumed = Box::pin(growth_read());

    // Poll both reads while the two reservations are still held. A pending
    // owner RPC would also yield, so check its channel budget before freeing
    // scratch as well as checking the owner's independent call count.
    poll_fn(|cx| {
        assert!(cancelled.as_mut().poll(cx).is_pending());
        assert!(resumed.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(peer.read_bodies.available_permits(), owner_slots);
    assert_eq!(visits.reads.load(SeqCst), 0);
    assert!(lease.create(1).is_err());
    drop(cancelled);
    assert_eq!(peer.transfers.available_permits(), held_transfers - 1);

    // Foreground still refuses with both slots held and Growth waiting.
    // The local error and zero calls distinguish refusal from owner timeout.
    let Err(refused) = timeout(
        WAIT / 2,
        replay_fetch::foreground(&peer, key, size, &lease, transfer(), until, 0..1),
    )
    .await
    .expect("spool pressure did not refuse promptly") else {
        panic!("buffered range accepted without scratch capacity");
    };
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(replay_fetch::is_local_failure(&refused));
    assert_eq!(visits.reads.load(SeqCst), 0);

    visits.available.store(true, SeqCst);
    drop(held_response);
    let growth_spool = timeout(WAIT, resumed)
        .await
        .expect("growth did not acquire the released scratch slot")
        .expect("growth could not fetch from its pinned owner");
    assert_eq!(growth_spool.len(), size);
    assert_eq!(visits.reads.load(SeqCst), 1);
    assert!(lease.create(1).is_err());
    drop(growth_spool);

    let until = Instant::now() + WAIT;
    let permit = transfer();
    let spool = replay_fetch::fetch(
        &peer,
        key,
        size,
        &lease,
        permit.clone(),
        until,
        Purpose::Foreground,
    )
    .await
    .unwrap();
    assert_eq!(visits.reads.load(SeqCst), 2);

    let mut response = replay_response::stream(spool, 0..size, permit, until);
    for expected in data.chunks(FRAME) {
        let frame = timeout_at(until, response.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), expected);
    }
    assert!(timeout_at(until, response.next()).await.unwrap().is_none());

    // The first slot is reusable while the upload still holds the second.
    let recovered = lease.create(size).unwrap();
    assert!(lease.create(1).is_err());
    drop((upload, upload_transfer));
    let _second = lease.create(size).unwrap();
    assert!(lease.create(1).is_err());
    drop(recovered);
    assert_eq!(peer.transfers.available_permits(), initial_transfers);
}

#[tokio::test]
async fn small_routed_range_authenticates_to_eof_before_reply_without_scratch_io() {
    let dir = Dir::new();
    let actions_dir = Dir::new();
    let actions = Authority::Local(Cache::new(
        Store::open(&actions_dir.0, 4096, 8, 16).unwrap(),
    ));
    let expected: Bytes = (0..3 * FRAME + 17).map(|i| (i % 251) as u8).collect();
    let size = expected.len() as u64;
    let digest = Sha256::digest(&expected);
    let key = digest.into();
    let mut corrupt = expected.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;
    let lease = SpoolLease::open(&dir.0, 1, size).unwrap();
    let probe_files = lease.files_created();
    let slots = Arc::new(Semaphore::new(1));
    let mut server = JoinSet::new();
    let mut peers = Vec::new();
    let mut visits = Vec::new();
    for (slot, (data, fail_terminal)) in [
        (Bytes::from(corrupt), false),
        (expected.clone(), true),
        (expected.clone(), false),
    ]
    .into_iter()
    .enumerate()
    {
        let visit = Arc::new(Visits::default());
        visit.available.store(true, SeqCst);
        peers.push(
            serve(
                &mut server,
                Owner {
                    visits: visit.clone(),
                    data,
                    resource: format!("blobs/{digest:x}/{size}"),
                    pin: [slot as u8 + 1; 32],
                    fail_terminal,
                },
            )
            .await,
        );
        visits.push(visit);
    }
    let cluster = |members| Cluster {
        staging: None,
        ledger_generation: None,
        spool: Some(lease.clone()),
        shards: Arc::new(vec![members]),
        actions: actions.clone(),
        debt: None,
        tolerate_one: false,
        early_fallback: false,
        local_verify: false,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(Rotation::new(1)),
        placement: Arc::new(Placement::initial(1).unwrap()),
        metrics: None,
    };
    let read = |range: Range<usize>| ReadRange {
        key,
        size,
        start: range.start as u64,
        end: range.end as u64,
    };
    let permit = || slots.clone().try_acquire_owned().unwrap();
    let until = Instant::now() + 3 * WAIT;

    // A corrupted suffix outside the requested interval and a complete
    // payload with a failed terminal status each prevent response headers.
    let head = 17..2 * FRAME + 17;
    for (member, code) in [(0, Code::DataLoss), (1, Code::Unavailable)] {
        let failing = cluster(std::array::from_fn(|_| peers[member].clone()));
        let result = failing
            .replay_read(read(head.clone()), permit(), until)
            .await;
        assert_eq!(
            result.err().expect("unverified response headers").code(),
            code
        );
        assert_eq!(slots.available_permits(), 1);
        assert!(lease.reserve(size).is_ok());
    }

    let routed = cluster(std::array::from_fn(|i| peers[i].clone()));
    let before: Vec<_> = visits
        .iter()
        .map(|visit| visit.reads.load(SeqCst))
        .collect();
    let mut body = routed
        .replay_read(read(head.clone()), permit(), until)
        .await
        .unwrap()
        .into_inner();
    for (visit, prior) in visits.iter().zip(before) {
        assert_eq!(visit.reads.load(SeqCst), prior + 1);
    }

    // Preserve file-aligned framing and hold the original credits through
    // cancellation until the transport releases its last descendant slice.
    let mut offset = head.start;
    let mut retained = None;
    for end in [FRAME, 2 * FRAME, head.end] {
        let frame = timeout_at(until, body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(frame.data.as_ref(), &expected[offset..end]);
        retained = Some(frame.data.slice(..1));
        offset = end;
    }
    assert!(lease.reserve(1).is_err());
    drop(body);
    assert_eq!(slots.available_permits(), 0);
    assert!(lease.reserve(1).is_err());
    drop(retained);
    assert_eq!(slots.available_permits(), 1);
    assert!(lease.reserve(size).is_ok());
    assert_eq!(
        lease.files_created(),
        probe_files,
        "buffered reads opened scratch"
    );

    let healthy = cluster(std::array::from_fn(|_| peers[2].clone()));
    for (range, files) in [
        (expected.len() - 29..expected.len(), 0),
        (expected.len()..expected.len(), 0),
        (17..2 * FRAME + 18, 1),
        (0..expected.len(), 2),
    ] {
        let mut body = healthy
            .replay_read(read(range.clone()), permit(), until)
            .await
            .unwrap()
            .into_inner();
        let mut offset = range.start;
        while offset < range.end {
            let end = range.end.min((offset / FRAME + 1) * FRAME);
            let frame = timeout_at(until, body.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(frame.data.as_ref(), &expected[offset..end]);
            offset = end;
        }
        assert!(timeout_at(until, body.next()).await.unwrap().is_none());
        assert_eq!(slots.available_permits(), 1);
        assert!(lease.reserve(size).is_ok());
        assert_eq!(lease.files_created(), probe_files + files);
    }
}
