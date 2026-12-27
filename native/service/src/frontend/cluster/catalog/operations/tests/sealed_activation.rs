//! Exercise the sealed replay publication boundary with real pinned owner RPCs.

use super::*;
use crate::{
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{
            Placement,
            catalog::{Publication, base_router},
            stream::{blob_name, replay_upload},
        },
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse, WriteRequest, WriteResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use prost::bytes::Bytes;
use std::{io::ErrorKind, time::Duration};
use tokio::{
    net::{TcpSocket, TcpStream},
    sync::oneshot,
    time::{Instant, timeout},
};
use tonic::codegen::BoxStream;

const SIZE: usize = forge_service::store::OBJECT_LIMIT + 1;
const WAIT: Duration = Duration::from_secs(30);
static PAYLOAD: [u8; FRAME] = [0x34; FRAME];

fn payload_frames() -> impl Iterator<Item = &'static [u8]> {
    (0..SIZE)
        .step_by(FRAME)
        .map(|offset| &PAYLOAD[..FRAME.min(SIZE - offset)])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FaultAt {
    TcpRefused,
    ApplicationUnavailable,
    WrongSourcePin,
    WrongDestinationPin,
    Corrupt,
    Partial,
    OwnerDeadline,
    Scratch,
}

struct OwnerState {
    present: bool,
    reads: usize,
    writes: usize,
}

struct Owner {
    slot: usize,
    fault: FaultAt,
    blob: Blob,
    state: Arc<Mutex<OwnerState>>,
}

fn id(slot: usize) -> Key {
    [slot as u8 + 1; 32]
}

impl Owner {
    fn verify_pin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let wrong = matches!(
            (self.fault, self.slot),
            (FaultAt::WrongSourcePin, 0) | (FaultAt::WrongDestinationPin, 5)
        );
        let owner_id = if wrong { [99; 32] } else { id(self.slot) };
        let expected = large_member_pin(&member_header(&owner_id));
        let mut pins = request.metadata().get_all(REPLICA).iter();
        if pins.next().map(|pin| pin.as_encoded_bytes()) != Some(expected.as_bytes())
            || pins.next().is_some()
        {
            return Err(Status::failed_precondition(
                "fixture owner identity changed",
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ByteStream for Owner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let present = {
            let mut state = self.state.lock().unwrap();
            assert!(state.reads < 4, "unexpected reads at owner {}", self.slot);
            state.reads += 1;
            state.present
        };
        self.verify_pin(&request)?;
        let read = request.into_inner();
        assert_eq!(read.resource_name, blob_name(self.blob.0, self.blob.1));
        assert_eq!((read.read_offset, read.read_limit), (0, 0));
        if !present {
            return Err(Status::not_found("fixture owner has no copy"));
        }
        let fault = (self.slot == 0).then_some(self.fault);
        let frame = |data: &'static [u8]| {
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        };
        let body: BoxStream<ReadResponse> = match fault {
            Some(FaultAt::ApplicationUnavailable) => {
                return Err(Status::unavailable("fixture application refused read"));
            }
            Some(FaultAt::OwnerDeadline) => {
                return Err(Status::deadline_exceeded("fixture owner deadline expired"));
            }
            Some(FaultAt::Corrupt) => Box::pin(tokio_stream::iter(
                payload_frames()
                    .take(SIZE / FRAME)
                    .map(frame)
                    .chain([frame(b"x")]),
            )),
            Some(FaultAt::Partial) => Box::pin(tokio_stream::iter([
                frame(&PAYLOAD),
                Err(Status::unavailable(
                    "fixture stopped after a partial transfer",
                )),
            ])),
            _ => Box::pin(tokio_stream::iter(payload_frames().map(frame))),
        };
        Ok(Response::new(body))
    }

    async fn write(
        &self,
        request: Request<tonic::Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.verify_pin(&request)?;
        let resource = blob_name(self.blob.0, self.blob.1);
        let mut body = request.into_inner();
        let mut offset = 0;
        let mut finished = false;
        while let Some(frame) = body.message().await? {
            assert!(!finished);
            assert_eq!(frame.write_offset, offset as i64);
            if offset == 0 {
                let upload = if self.slot < 3 { "original" } else { "growth" };
                assert_eq!(frame.resource_name, format!("uploads/{upload}/{resource}"));
            } else {
                assert!(frame.resource_name.is_empty());
            }
            assert!(!frame.data.is_empty() && frame.data.len() <= FRAME);
            assert!(frame.data.iter().all(|&byte| byte == PAYLOAD[0]));
            offset += frame.data.len();
            assert!(offset <= SIZE);
            finished = frame.finish_write;
        }
        assert!(finished);
        assert_eq!(offset, SIZE);
        let mut state = self.state.lock().unwrap();
        assert!(!state.present);
        state.present = true;
        state.writes += 1;
        Ok(Response::new(WriteResponse {
            committed_size: offset as i64,
        }))
    }
}

async fn exercise(fault: FaultAt, activate: bool) {
    let mut hash = Sha256::new();
    for frame in payload_frames() {
        hash.update(frame);
    }
    let blob: Blob = (hash.finalize().into(), SIZE as u64);
    assert_eq!(
        Placement::initial(1)
            .unwrap()
            .append(1)
            .unwrap()
            .route(&blob.0),
        1
    );

    let mut jobs = JoinSet::new();
    let (stop_first, stopped_first) = oneshot::channel();
    let mut stopped_first = Some(stopped_first);
    let states: [_; 6] = std::array::from_fn(|slot| {
        Arc::new(Mutex::new(OwnerState {
            // The positive case proves three actual replay ACKs. The fault
            // matrix starts at that boundary with the three copies in place.
            present: fault != FaultAt::TcpRefused && slot < 3,
            reads: 0,
            writes: 0,
        }))
    });
    let mut ports = [0; 6];
    let mut first = None;
    // Keep a bound, non-listening socket for the full lifetime of the
    // disappearing owner. Only its listener shares this reservation. Once
    // the listener exits, fresh dials get a real refusal with no free-port
    // interval for a parallel fixture to take over.
    let reservation = if fault == FaultAt::TcpRefused {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_reuseport(true).unwrap();
        socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
        Some(socket)
    } else {
        None
    };
    for (slot, state) in states.iter().enumerate() {
        let listener = if let (0, Some(guard)) = (slot, &reservation) {
            let socket = TcpSocket::new_v4().unwrap();
            socket.set_reuseport(true).unwrap();
            socket.bind(guard.local_addr().unwrap()).unwrap();
            socket.listen(32).unwrap()
        } else {
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
        };
        ports[slot] = listener.local_addr().unwrap().port();
        let owner = Owner {
            slot,
            fault,
            blob,
            state: state.clone(),
        };
        let shutdown = if slot == 0 {
            stopped_first.take()
        } else {
            None
        };
        let job = jobs.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(owner))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    if let Some(shutdown) = shutdown {
                        let _ = shutdown.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                })
                .await
                .unwrap();
        });
        if slot == 0 {
            first = Some(job.id());
        }
    }

    let fixture = Fixture::start_on([0; 3], true, true, ports[..3].try_into().unwrap()).await;
    let writer = Arc::new(Catalog::new(&fixture.catalog.base).unwrap());
    let mut router = base_router(writer.clone()).unwrap();
    let dir = Dir::new();
    let quota = if fault == FaultAt::Scratch {
        blob.1 - 1
    } else {
        blob.1
    };
    let lease = SpoolLease::open(&dir.0, 1, quota).unwrap();
    router.spool = Some(lease.clone());
    assert_eq!(
        writer.preflight(&[blob]).await.unwrap().missing,
        HashSet::from([blob])
    );
    let (admitted, revision) = router.routed().unwrap();
    assert_eq!(admitted.shard(&blob.0), 0);
    assert!(admitted.destination().is_none());
    let pool = admitted.shards[0][0].transfers.clone();
    let free = pool.available_permits();

    if fault == FaultAt::TcpRefused {
        let mut body = lease.create(blob.1).unwrap();
        let mut offset = 0;
        for frame in payload_frames() {
            body = body.append(offset, frame).unwrap();
            offset += frame.len() as u64;
        }
        let sealed = body.seal(blob.0).unwrap();
        let transfer = Arc::new(admitted.stream_permit().await.unwrap());
        let name = format!("uploads/original/{}", blob_name(blob.0, blob.1));
        let deadline = Instant::now() + WAIT;
        // Use independent transports for the replay and the stale publication
        // view. The latter must dial a fresh socket after the owner has stopped.
        let upload_router = base_router(writer.clone()).unwrap();
        for owner in &upload_router.shards[0] {
            replay_upload::send(
                owner.dispatch(owner.upload_slot().unwrap()).unwrap(),
                &name,
                sealed.clone(),
                transfer.clone(),
                deadline,
            )
            .await
            .unwrap();
        }
        drop((sealed, transfer));
        for state in &states[..3] {
            let state = state.lock().unwrap();
            assert_eq!((state.present, state.reads, state.writes), (true, 0, 1));
        }
        stop_first.send(()).unwrap();
        assert_eq!(
            jobs.join_next_with_id().await.unwrap().unwrap().0,
            first.unwrap()
        );
        let miss = TcpStream::connect((Ipv4Addr::LOCALHOST, ports[0]))
            .await
            .unwrap_err();
        assert_eq!(miss.kind(), ErrorKind::ConnectionRefused);
        // A parallel owner fixture cannot claim this exact address between
        // the refusal probe and the stale publication attempt.
        let occupied = TcpListener::bind((Ipv4Addr::LOCALHOST, ports[0]))
            .await
            .expect_err("stopped owner port was free for a different fixture");
        assert_eq!(occupied.kind(), ErrorKind::AddrInUse);
    }

    let active = writer.installed().unwrap().unwrap();
    assert_eq!(active.revision, revision);
    let pending = active
        .routes
        .begin(
            &writer.base,
            ports[3..].try_into().unwrap(),
            [id(3), id(4), id(5)],
            1,
        )
        .unwrap();
    let prepare = put(CONFIG, pending.encode(&writer.base).unwrap());
    let activation = pending.finish().unwrap().encode(&writer.base).unwrap();
    fixture.fault(if activate {
        Fault::ActivateAppend {
            prepared: prepare,
            active: put(CONFIG, activation.clone()),
        }
    } else {
        Fault::Concurrent(vec![prepare])
    });

    let result = router
        .publish_routed(&writer, &admitted, revision, Publication::Stream(&[blob]))
        .await;
    let ledger = fixture.ledger();
    let epoch = writer.installed().unwrap().unwrap();
    let writes = ledger.calls.writes.iter().sum::<usize>();
    let debt = &ledger.rows[FIXTURE_DEBT_KEY];
    assert_eq!(debt.revision, active.origin);
    assert!(!ledger.rows.contains_key(&record::ticket(blob.0, blob.1)));
    assert_eq!(epoch.revision, revision + if activate { 2 } else { 1 });
    if activate {
        assert_eq!(ledger.rows[CONFIG].value, activation);
        assert_eq!(epoch.routes.current.generation, 2);
        assert!(epoch.routes.next.is_none());
    } else {
        assert_eq!(epoch.routes.current.generation, 1);
        assert!(epoch.routes.next.is_some());
    }
    assert_eq!(pool.available_permits(), free);

    let trace = states.each_ref().map(|state| {
        let state = state.lock().unwrap();
        (state.reads, state.writes, state.present)
    });
    if activate && fault == FaultAt::TcpRefused {
        result.expect("a fresh TCP refusal on the first old owner must try the second");
        assert_eq!(trace[..3], [(0, 1, true), (1, 1, true), (0, 1, true)]);
        assert_eq!(trace[3..], [(2, 1, true); 3]);
        assert_eq!((writes, ledger.calls.committed), (2, 1));
        assert_eq!(ledger.rows[&object(blob)].created, epoch.revision + 1);
        ledger.assert_accounting([1, 0, 0]);
        assert!(lease.reserve(blob.1).is_ok());
        return;
    }

    let (expected, source_reads) = match fault {
        FaultAt::ApplicationUnavailable | FaultAt::Partial => (Code::Unavailable, 1),
        FaultAt::WrongSourcePin => (Code::FailedPrecondition, 1),
        FaultAt::WrongDestinationPin => (Code::FailedPrecondition, 0),
        FaultAt::Corrupt => (Code::DataLoss, 1),
        FaultAt::OwnerDeadline => (Code::DeadlineExceeded, 1),
        FaultAt::Scratch => (Code::Internal, 0),
        FaultAt::TcpRefused => (Code::Unavailable, 0),
    };
    assert_eq!(result.unwrap_err().code(), expected, "{fault:?}");
    let credited = usize::from(fault == FaultAt::TcpRefused);
    assert_eq!(
        trace[..3],
        [
            (source_reads, credited, true),
            (0, credited, true),
            (0, credited, true)
        ]
    );
    assert_eq!(trace[3..], [(1, 0, false); 3]);
    assert_eq!((writes, ledger.calls.committed), (1, 0));
    assert!(!ledger.rows.contains_key(&object(blob)));
    ledger.assert_accounting([0; 3]);
    assert!(lease.reserve(quota).is_ok());
}

#[tokio::test]
async fn sealed_activation_falls_back_only_after_tcp_refusal() {
    timeout(WAIT, exercise(FaultAt::TcpRefused, true))
        .await
        .unwrap();
}

#[tokio::test]
async fn sealed_activation_refuses_invalid_owner_evidence_or_local_failure() {
    for fault in [
        FaultAt::ApplicationUnavailable,
        FaultAt::WrongSourcePin,
        FaultAt::WrongDestinationPin,
        FaultAt::Corrupt,
        FaultAt::Partial,
        FaultAt::OwnerDeadline,
        FaultAt::Scratch,
    ] {
        timeout(WAIT, exercise(fault, true))
            .await
            .unwrap_or_else(|_| panic!("sealed publication timed out with {fault:?}"));
    }
}

#[tokio::test]
async fn sealed_prepare_remains_strict_after_compare_loss() {
    timeout(WAIT, exercise(FaultAt::TcpRefused, false))
        .await
        .unwrap();
    timeout(WAIT, exercise(FaultAt::WrongDestinationPin, false))
        .await
        .unwrap();
}
