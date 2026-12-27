//! Check the CAS admission boundary without dialing owners or moving the clock.
use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::cluster::{Authority, Placement, Ports, catalog, connect, rotation, wave::Waves},
};
use std::{
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const GROUPS: [Ports; 2] = [[19101, 19102, 19103], [19104, 19105, 19106]];
const BUSY: &str = "owner unary queue full";

fn router(shards: Vec<[Frontend; 3]>, actions: Authority, tolerate_one: bool) -> Cluster {
    let groups = shards.len();
    Cluster {
        staging: None,
        ledger_generation: None,
        shards: Arc::new(shards),
        actions,
        debt: None,
        tolerate_one,
        early_fallback: false,
        local_verify: false,
        spool: None,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(groups)),
        placement: Arc::new(Placement::initial(groups).unwrap()),
        metrics: None,
    }
}

fn quorum(two_copy: bool) -> Cluster {
    router(
        connect(GROUPS.to_vec()).unwrap(),
        Authority::Quorum(catalog::batch_wait_catalog(GROUPS.to_vec(), two_copy), 0),
        two_copy,
    )
}

fn check_budget(select: impl FnOnce() -> WaveKind, millis: u64) {
    let before = Instant::now();
    let WaveKind::AdmittedUnary(until) = select() else {
        panic!("expected a timed admission policy");
    };
    let duration = Duration::from_millis(millis);
    assert!((before + duration..=Instant::now() + duration).contains(&until));
}

#[tokio::test]
async fn short_batch_wait_is_scoped_to_quorum_and_not_presence_lookups() {
    let dir = Dir::new();
    let store = Store::open(&dir.0, 1 << 20, 16, 16).unwrap();
    let shards = connect(GROUPS.to_vec()).unwrap();
    let remote = Authority::Remote(Arc::new(shards[0][0].clone()));
    for authority in [remote, Authority::Local(Cache::new(store))] {
        let mut route = router(shards.clone(), authority, false);
        assert!(matches!(route.batch_kind(), WaveKind::Lookup));
        assert!(matches!(route.batch_write_kind(), WaveKind::Lookup));
        assert!(matches!(route.unary_kind(), WaveKind::Lookup));

        route.waves = Some(Arc::new(Waves::default()));
        check_budget(|| route.batch_kind(), 100);
        check_budget(|| route.batch_write_kind(), 100);
        check_budget(|| route.unary_kind(), 100);
    }
    for two_copy in [false, true] {
        let mut route = quorum(two_copy);
        // Both acknowledgement policies reserve a longer budget only on
        // writes. Reads and presence discovery keep their own deadlines.
        check_budget(|| route.batch_kind(), 25);
        check_budget(|| route.batch_write_kind(), 1000);
        assert!(matches!(route.unary_kind(), WaveKind::Lookup));
        route.waves = Some(Arc::new(Waves::default()));
        check_budget(|| route.batch_kind(), 25);
        check_budget(|| route.batch_write_kind(), 1000);
        check_budget(|| route.unary_kind(), 100);
    }
}

fn poll<T>(future: Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn fill(pool: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    assert_eq!(pool.available_permits(), 4);
    pool.clone().try_acquire_many_owned(4).unwrap()
}

fn assert_busy(error: Status) {
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), BUSY);
}

fn digest() -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(b"payload")),
        size_bytes: 7,
    }
}

fn write_request() -> api::BatchUpdateBlobsRequest {
    api::BatchUpdateBlobsRequest {
        requests: vec![api::batch_update_blobs_request::Request {
            digest: Some(digest()),
            data: b"payload".to_vec(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn expired_batch_wait_is_not_renewed_by_other_members_or_groups() {
    let route = quorum(true);
    let pool = &route.shards[0][0].unary;
    let held = fill(pool);
    assert!(
        route
            .shards
            .iter()
            .flatten()
            .all(|peer| Arc::ptr_eq(&peer.unary, pool))
    );

    // Give both dispatch paths the same already elapsed cutoff. A renewed
    // timer would park a saturated owner attempt instead of refusing now.
    let kind = WaveKind::AdmittedUnary(Instant::now() - Duration::from_secs(1));
    let request = write_request();
    let mut replies = [WriteItem {
        digest: Some(digest()),
        ..Default::default()
    }];
    {
        let mut write = pin!(route.update_groups(
            &request,
            vec![vec![], vec![0]],
            &mut replies,
            kind,
            None,
            None,
            0
        ));
        let Poll::Ready(Err(error)) = poll(write.as_mut()) else {
            panic!("later write group renewed its batch wait");
        };
        assert_busy(error);
    }
    assert!(
        replies[0].status.is_none(),
        "local refusal altered item evidence"
    );
    let digests = [digest()];
    let mut jobs = [ReadJob {
        position: 0,
        copies: 1,
        outcome: Err(Code::NotFound),
    }];
    for group in [0, 1] {
        let mut read = pin!(route.read_group(
            group,
            &mut jobs,
            &digests,
            kind,
            completion::BATCH_REPLY_LIMIT
        ));
        let Poll::Ready(Err(error)) = poll(read.as_mut()) else {
            panic!("read group {group} renewed its batch wait");
        };
        assert_busy(error);
    }
    assert_eq!(pool.available_permits(), 0);
    drop(held);
    assert_eq!(pool.available_permits(), 4);
}

#[tokio::test]
async fn cancelling_queued_read_leaves_capacity_for_the_next_writer() {
    let route = quorum(false);
    // A permit can reach dispatch, but every peer refuses locally before
    // creating a connection. Use this boundary to observe permit release.
    for peer in route.shards.iter().flatten() {
        peer.owner.begin_retirement();
    }
    let pool = &route.shards[0][0].unary;
    let mut held = fill(pool);
    // Timing budget length is tested separately. Here the explicit polls
    // order the queue without relying on the host scheduling a 25ms timer.
    let kind = WaveKind::AdmittedUnary(Instant::now() + Duration::from_secs(60));
    let digests = [digest()];
    let mut jobs = [ReadJob {
        position: 0,
        copies: 1,
        outcome: Err(Code::NotFound),
    }];
    let request = write_request();
    let mut writer = pin!(batch_writer(
        &route.shards[1][1],
        &request,
        &[0],
        kind,
        None
    ));
    {
        let mut reader =
            pin!(route.read_group(0, &mut jobs, &digests, kind, completion::BATCH_REPLY_LIMIT));
        assert!(poll(reader.as_mut()).is_pending());
        assert!(poll(writer.as_mut()).is_pending());
        assert_eq!(pool.available_permits(), 0);
    }

    // Release exactly one slot while the other three stay charged.
    drop(held.split(1).unwrap());
    let Poll::Ready(Err(error)) = poll(writer.as_mut()) else {
        panic!("cancelled head waiter kept the released permit");
    };
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(pool.available_permits(), 1);

    // Even an elapsed wait budget must allow an immediate free slot. Waiting
    // is bounded, while an available slot never requires a timer.
    let expired = WaveKind::AdmittedUnary(Instant::now() - Duration::from_secs(1));
    let slot = expired.reserve(pool, BUSY).await.unwrap();
    assert_eq!(pool.available_permits(), 0);
    drop(slot);
    drop(held);
    assert_eq!(pool.available_permits(), 4);
}

#[tokio::test]
async fn queued_batch_writer_rejects_permit_granted_after_wait_deadline() {
    let route = quorum(true);
    let peer = &route.shards[0][0];
    let held = fill(&peer.unary);
    let request = write_request();
    let cutoff = Instant::now() + Duration::from_secs(1);
    let mut writer = pin!(tokio::task::unconstrained(batch_writer(
        peer,
        &request,
        &[0],
        WaveKind::AdmittedUnary(cutoff),
        None,
    )));
    assert!(poll(writer.as_mut()).is_pending());

    // Leave this future parked while the timer expires, then satisfy its
    // semaphore wait. The next poll observes both events together.
    tokio::time::sleep_until(cutoff + Duration::from_millis(1)).await;
    drop(held);
    let Poll::Ready(result) = poll(writer.as_mut()) else {
        panic!("expired writer still queued after permit release");
    };
    match result {
        Ok(_) => panic!("an expired waiter prepared an owner request"),
        Err(error) => assert_busy(error),
    }
    assert_eq!(peer.unary.available_permits(), 4);
}
