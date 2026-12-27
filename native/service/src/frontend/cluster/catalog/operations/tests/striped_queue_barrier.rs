//! Verify queued, degraded CAS publication while striped action usage stays at origin.
use super::{
    queued_singletons::{Visit, body, enqueue, owners_with_limit, put as write_blob},
    striped_queue::fixture_on,
    *,
};
use crate::frontend::cluster::catalog::base_router;
use std::{
    future::{Future, poll_fn},
    net::SocketAddrV4,
    time::Duration,
};
use tokio::net::TcpSocket;

const TAGS: [u8; 5] = [20, 21, 22, 23, 24];
const PRIOR: Blob = ([1; 32], 4096);

fn slot(lane: usize) -> Vec<u8> {
    format!("/forge/v1/slots/{lane}").into_bytes()
}

fn encoded_rows(ledger: &Ledger) -> BTreeMap<Vec<u8>, Vec<u8>> {
    ledger
        .rows
        .iter()
        .map(|(key, row)| (key.clone(), row.encode_to_vec()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn striped_queue_degraded_publication_commits_five_fifo_requests_together() {
    tokio::time::timeout(Duration::from_secs(10), exercise())
        .await
        .expect("striped queue fixture deadline");
}

async fn exercise() {
    // A bound non-listening socket gives actual opening connection refusal.
    let absent = TcpSocket::new_v4().unwrap();
    absent
        .bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0).into())
        .unwrap();
    let (ports, mut visits, _owners) = owners_with_limit(Some(&absent), TAGS.len()).await;
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = fixture_on(ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let origin = ledger.lock().unwrap().rows[CONFIG].created;
    catalog.publish(&[PRIOR]).await.unwrap();
    let (prior_cut, before) = {
        let mut ledger = ledger.lock().unwrap();
        let prior_cut = ledger.revision;
        let receipt = &ledger.rows[&object(PRIOR)];
        assert_eq!((receipt.created, receipt.revision), (prior_cut, prior_cut));
        assert!(prior_cut > origin);
        assert_eq!(ledger.rows[&slot(1)].revision, prior_cut);
        assert_eq!(ledger.rows[USAGE_KEY].revision, origin);
        assert_eq!(
            record::open(USAGE_KEY, &ledger.rows[USAGE_KEY].value).unwrap(),
            &[0; 16]
        );
        ledger.calls = Calls::default();
        (prior_cut, encoded_rows(&ledger))
    };

    let keep_two = catalog.batch_writers.try_acquire_many(2).unwrap();
    let release_one = catalog.batch_writers.try_acquire().unwrap();
    assert_eq!(catalog.batch_writers.available_permits(), 0);
    let mut pending = TAGS.map(|tag| Box::pin(write_blob(router.clone(), tag)));
    for (i, request) in pending.iter_mut().enumerate() {
        enqueue(&catalog, request.as_mut(), i + 1).await;
    }
    assert_eq!(catalog.queued_singletons(), TAGS.len());
    assert!(visits.try_recv().is_err(), "dispatch without a writer seat");
    drop(release_one);

    let first = tokio::select! {
        result = &mut pending[0] => panic!("first caller finished before owner proof: {result:?}"),
        visit = visits.recv() => visit.unwrap(),
    };
    assert_visit(&first, 0);
    first.resume.send(()).unwrap();
    let second = visits.recv().await.unwrap();
    assert_visit(&second, 1);
    poll_fn(|cx| {
        for request in &mut pending {
            assert!(
                request.as_mut().poll(cx).is_pending(),
                "ack before both owners"
            );
        }
        Poll::Ready(())
    })
    .await;
    assert_eq!(catalog.queued_singletons(), 0, "one claim took all five");
    {
        let ledger = ledger.lock().unwrap();
        ledger.assert_read_only();
        assert_eq!(ledger.revision, prior_cut);
        assert_eq!(encoded_rows(&ledger), before);
    }
    second.resume.send(()).unwrap();

    for request in pending {
        assert_eq!(request.await.unwrap(), Code::Ok);
    }
    drop(keep_two);
    assert!(
        visits.try_recv().is_err(),
        "unexpected extra owner dispatch"
    );

    let ledger = ledger.lock().unwrap();
    let cut = prior_cut + 1;
    assert_eq!(ledger.revision, cut);
    assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
    assert_eq!(ledger.calls.committed, 1);
    let blobs: [Blob; TAGS.len()] = TAGS.map(|tag| (Sha256::digest(body(tag)).into(), 4096));
    let mut by_lane = [0u64; 8];
    let mut new_rows = BTreeSet::new();
    for (key, size) in blobs {
        by_lane[usize::from(key[0] & 7)] += 1;
        let ticket = [FIXTURE_DEBT_PREFIX, &key, &size.to_be_bytes()].concat();
        for key in [object((key, size)), ticket] {
            let row = &ledger.rows[&key];
            assert_eq!(
                (row.created, row.revision, row.version, row.lease),
                (cut, cut, 1, 0)
            );
            assert_eq!(record::open(&key, &row.value).unwrap(), ledger.fingerprint);
            assert!(new_rows.insert(key));
        }
    }
    let debt = &ledger.rows[FIXTURE_DEBT_KEY];
    assert_eq!((debt.created, debt.revision), (origin, cut));
    assert_eq!(
        record::open(FIXTURE_DEBT_KEY, &debt.value).unwrap(),
        (TAGS.len() as u64).to_be_bytes()
    );
    let mut changed = BTreeSet::from([FIXTURE_DEBT_KEY.to_vec()]);
    for (lane, count) in by_lane.into_iter().enumerate() {
        let key = slot(lane);
        let row = &ledger.rows[&key];
        let charged = count + u64::from(lane == 1);
        let expected = [charged.to_be_bytes(), 8192u64.to_be_bytes()].concat();
        assert_eq!(record::open(&key, &row.value).unwrap(), expected);
        assert_eq!(row.created, origin);
        if count != 0 {
            assert_eq!(row.revision, cut);
            changed.insert(key);
        }
    }

    assert_eq!(ledger.rows.len(), before.len() + new_rows.len());
    for (key, original) in before {
        if !changed.contains(&key) {
            assert_eq!(
                ledger.rows[&key].encode_to_vec(),
                original,
                "changed {key:?}"
            );
        }
    }
}

fn assert_visit(visit: &Visit, member: usize) {
    assert_eq!(visit.member, member);
    assert_eq!(
        visit.tags, TAGS,
        "owner batch must preserve registration order"
    );
}
