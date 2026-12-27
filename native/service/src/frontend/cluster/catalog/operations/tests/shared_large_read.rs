//! Exercise the authenticated shared receipt gate and large spool through the
//! public ByteStream handler. Voters and owner responses use real loopback RPC.

use super::*;
use crate::{
    bytestream::FRAME,
    cas_dir::Dir,
    frontend::{
        cluster::{Cluster, catalog::base_router},
        ram::{Admission, Cache},
        spool_lease::SpoolLease,
    },
    incoming::{REPLICA, large_member_pin, member_header},
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use forge_service::store::OBJECT_LIMIT as STANDARD_MAX;
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    time::Duration,
};
use tokio::time::timeout;
use tokio_stream::StreamExt;
use tonic::codegen::BoxStream;

mod disconnect;

const SIZE: usize = STANDARD_MAX + 37;
const START: usize = FRAME - 3;
const END: usize = 3 * FRAME + 2;
const WAIT: Duration = Duration::from_secs(20);

fn fixture_byte(offset: usize) -> u8 {
    ((offset % 251 + offset / FRAME * 17) % 251) as u8
}

fn payload(offset: usize) -> Vec<u8> {
    (offset..SIZE.min(offset + FRAME))
        .map(fixture_byte)
        .collect()
}

struct LargeOwner {
    pin: Key,
    resource: Arc<str>,
    calls: Arc<AtomicUsize>,
    // Only one peer holds the object. It initially sends valid bytes and
    // then claims the object is missing in its terminal status.
    healthy: Option<Arc<AtomicBool>>,
}

#[tonic::async_trait]
impl ByteStream for LargeOwner {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let pin = large_member_pin(&member_header(&self.pin));
        assert_eq!(
            request
                .metadata()
                .get(REPLICA)
                .map(|value| value.as_encoded_bytes()),
            Some(pin.as_bytes())
        );
        let request = request.into_inner();
        assert_eq!(request.resource_name, self.resource.as_ref());
        assert_eq!((request.read_offset, request.read_limit), (0, 0));
        self.calls.fetch_add(1, Relaxed);
        let Some(healthy) = &self.healthy else {
            return Err(Status::not_found("fixture owner has no bytes"));
        };
        let frames = (0..SIZE).step_by(FRAME).map(|offset| {
            Ok(ReadResponse {
                data: payload(offset).into(),
            })
        });
        let failure = (!healthy.load(Relaxed)).then(|| {
            Err(Status::not_found(
                "fixture owner failed after sending bytes",
            ))
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(
            frames.chain(failure),
        ))))
    }
}

async fn range(router: &Cluster, resource: &str) -> Result<BoxStream<ReadResponse>, Status> {
    timeout(
        WAIT,
        router.read(Request::new(ReadRequest {
            resource_name: resource.to_owned(),
            read_offset: START as i64,
            read_limit: (END - START) as i64,
        })),
    )
    .await
    .expect("large range deadline")
    .map(Response::into_inner)
}

#[tokio::test]
async fn shared_large_range_rejects_bad_terminal_status_after_receipt_gate() {
    let fixture = Fixture::start_two_copy([0; 3]).await;
    let healthy = Arc::new(AtomicBool::new(false));
    let calls: [_; 3] = std::array::from_fn(|_| Arc::new(AtomicUsize::new(0)));
    let pins = [[41; 32], [42; 32], [43; 32]];
    let mut hash = Sha256::new();
    for offset in (0..SIZE).step_by(FRAME) {
        hash.update(payload(offset));
    }
    let digest = hash.finalize();
    let resource: Arc<str> = format!("blobs/{digest:x}/{SIZE}").into();
    let blob = (digest.into(), SIZE as u64);
    let mut jobs = JoinSet::new();
    let mut ports = [0; 3];
    for (slot, port) in ports.iter_mut().enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let owner = LargeOwner {
            pin: pins[slot],
            resource: resource.clone(),
            calls: calls[slot].clone(),
            healthy: (slot == 0).then(|| healthy.clone()),
        };
        jobs.spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(owner))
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
    let dir = Dir::new();
    let lease = SpoolLease::open(&dir.0, 1, SIZE as u64).unwrap();
    let probe_files = lease.files_created();
    let mut router = base_router(catalog.clone()).unwrap();
    router.spool = Some(lease.clone());
    router.ram = Cache::configured(32 << 20, Admission::FirstHit, true).unwrap();
    let slots = router.shards[0][0].transfers.clone();
    let free = slots.available_permits();

    let unpublished = range(&router, &resource).await.err().unwrap();
    assert_eq!(unpublished.code(), Code::NotFound);
    assert_eq!(calls.each_ref().map(|count| count.load(Relaxed)), [0; 3]);
    assert_eq!(lease.files_created(), probe_files);

    // Model a durable receipt whose payload subsequently encounters a bad
    // terminal reply. It is authorization to check owners, not proof of
    // this response's bytes or successful completion.
    let key = object(blob);
    fixture.ledger().write([
        put(&key, record::seal(&key, &catalog.fingerprint)),
        put(USAGE_KEY, usage([1, 0, 0])),
    ]);
    let refused = range(&router, &resource).await.err().unwrap();
    assert_eq!(refused.code(), Code::DataLoss);
    assert_eq!(refused.message(), "replica disappeared mid-read");
    assert_eq!(calls.each_ref().map(|count| count.load(Relaxed)), [1; 3]);
    assert_eq!(lease.files_created(), probe_files + 1);
    assert_eq!(slots.available_permits(), free);
    assert!(lease.reserve(SIZE as u64).is_ok());

    // Reuse the same router and its sole scratch slot. A clean terminal
    // response must return precisely the unaligned cross-frame range.
    healthy.store(true, Relaxed);
    let mut body = range(&router, &resource).await.unwrap();
    timeout(WAIT, async {
        let mut cursor = START;
        while let Some(frame) = body.next().await {
            let bytes = frame.unwrap().data;
            let end = ((cursor / FRAME + 1) * FRAME).min(END);
            assert_eq!(bytes.len(), end - cursor);
            assert!(!bytes.is_empty());
            for (offset, &byte) in (cursor..end).zip(bytes.iter()) {
                assert_eq!(byte, fixture_byte(offset));
            }
            cursor = end;
        }
        assert_eq!(cursor, END);
    })
    .await
    .expect("verified response deadline");
    drop(body);
    assert_eq!(calls[0].load(Relaxed), 2);
    assert_eq!(lease.files_created(), probe_files + 2);
    assert_eq!(slots.available_permits(), free);
    assert!(lease.reserve(SIZE as u64).is_ok());
    let ram = router.ram.as_ref().unwrap().snapshot().unwrap();
    assert_eq!((ram.resident_keys, ram.resident_bytes), (0, 0));
    assert_eq!(
        (
            ram.counts.hits,
            ram.counts.misses,
            ram.counts.verified_fills
        ),
        (0, 0, 0)
    );

    let ledger = fixture.ledger();
    assert_eq!(ledger.revision, 2);
    assert_eq!(ledger.calls.writes, [0; 3]);
}
