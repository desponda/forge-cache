//! Drive the public batch handler through three occupied writer seats. Owner
//! barriers keep all admission and epoch interleavings independent of sleeps.
mod turn;
use super::{CONFIG, Catalog, Fixture, USAGE_KEY, object, record};
use crate::{
    ContentAddressableStorage, api,
    frontend::cluster::{Cluster, catalog::base_router},
    incoming::{REPLICA, member_header},
};
use api::{
    batch_update_blobs_request::Request as Item, batch_update_blobs_response::Response as Ack,
    content_addressable_storage_server::ContentAddressableStorageServer,
};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    future::{Future, poll_fn},
    net::{Ipv4Addr, SocketAddrV4},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpSocket},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Request, Response, Status, transport::Server};

const GOOD: u8 = 10;
const CANCELLED: u8 = 11;
const REFUSED: u8 = 12;

#[derive(Debug)]
pub(super) struct Visit {
    pub(super) member: usize,
    pub(super) tags: Vec<u8>,
    pub(super) resume: oneshot::Sender<()>,
}

struct Owner {
    limit: usize,
    member: usize,
    visits: mpsc::Sender<Visit>,
}

pub(super) fn body(tag: u8) -> Vec<u8> {
    vec![tag; if tag < GOOD { 16 } else { 4096 }]
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let expected = member_header(&[self.member as u8 + 1; 32]);
        let headers = request.metadata().get_all(REPLICA);
        let mut pins = headers.iter();
        assert_eq!(
            pins.next().map(|pin| pin.as_encoded_bytes()),
            Some(expected.as_bytes())
        );
        assert!(pins.next().is_none());
        let request = request.into_inner();
        assert_eq!(request.digest_function, 1);
        assert!((1..=self.limit).contains(&request.requests.len()));
        let tags = request
            .requests
            .iter()
            .map(|item| {
                let tag = item.data[0];
                assert_eq!(item.data, body(tag));
                assert_eq!(item.digest, Some(digest(&item.data)));
                assert_eq!(item.compressor, 0);
                tag
            })
            .collect();
        let (resume, wait) = oneshot::channel();
        self.visits
            .try_send(Visit {
                member: self.member,
                tags,
                resume,
            })
            .expect("bounded owner visit queue");
        wait.await
            .map_err(|_| Status::cancelled("fixture owner gate was dropped"))?;
        Ok(Response::new(api::BatchUpdateBlobsResponse {
            responses: request
                .requests
                .into_iter()
                .map(|item| Ack {
                    status: (self.member == 2 && item.data[0] == REFUSED).then(|| {
                        crate::rpc::Status {
                            code: Code::ResourceExhausted as i32,
                            message: "fixture capacity refusal".to_owned(),
                            details: vec![],
                        }
                    }),
                    digest: item.digest,
                })
                .collect(),
        }))
    }
}

pub(super) async fn put(router: Cluster, tag: u8) -> Result<Code, Status> {
    let data = body(tag);
    let expected = digest(&data);
    let reply = router
        .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![Item {
                digest: Some(expected.clone()),
                data,
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await?
        .into_inner();
    let [ack] = reply.responses.as_slice() else {
        panic!("expected one result for caller {tag}");
    };
    assert_eq!(ack.digest.as_ref(), Some(&expected));
    Ok(Code::from_i32(
        ack.status.as_ref().map_or(0, |status| status.code),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_singletons_share_owner_dispatch_and_preserve_each_verdict() {
    timeout(Duration::from_secs(10), exercise(false))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_singletons_cannot_publish_after_their_config_revision_changes() {
    timeout(Duration::from_secs(10), exercise(true))
        .await
        .unwrap();
}

async fn start_owners(
    absent: Option<&TcpSocket>,
) -> ([u16; 3], mpsc::Receiver<Visit>, JoinSet<()>) {
    owners_with_limit(absent, 2).await
}

pub(super) async fn owners_with_limit(
    absent: Option<&TcpSocket>,
    limit: usize,
) -> ([u16; 3], mpsc::Receiver<Visit>, JoinSet<()>) {
    let (send, visits) = mpsc::channel(16);
    let mut owners = JoinSet::new();
    let mut ports = [0; 3];
    for (member, port) in ports.iter_mut().enumerate() {
        if member == 2
            && let Some(socket) = absent
        {
            *port = socket.local_addr().unwrap().port();
            continue;
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let owner = Owner {
            limit,
            member,
            visits: send.clone(),
        };
        owners.spawn(async move {
            Server::builder()
                .add_service(ContentAddressableStorageServer::new(owner))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
    }
    drop(send);
    (ports, visits, owners)
}

async fn exercise(change_config: bool) {
    let (ports, mut visits, _owners) = start_owners(None).await;
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], false, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let holders = [0, 1, 2].map(|tag| tokio::spawn(put(router.clone(), tag)));
    let mut releases = [None, None, None];
    for _ in 0..3 {
        let Visit {
            member,
            tags,
            resume,
        } = visits.recv().await.unwrap();
        assert_eq!(member, 0);
        let [tag] = tags.as_slice() else {
            panic!("ordinary holder was grouped")
        };
        assert!(releases[usize::from(*tag)].replace(resume).is_none());
    }
    assert_eq!(catalog.batch_writers.available_permits(), 0);

    let mut waiting = Vec::new();
    for (index, tag) in [GOOD, CANCELLED, REFUSED].into_iter().enumerate() {
        let mut task = tokio::spawn(put(router.clone(), tag));
        while catalog.queued_singletons() != index + 1 {
            tokio::select! {
                biased;
                visit = visits.recv() => panic!("unadmitted caller dispatched: {visit:?}"),
                result = &mut task => panic!("caller {tag} finished before admission: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
        waiting.push(task);
    }
    let cancelled = waiting.remove(1);
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    ledger.lock().unwrap().assert_read_only();

    let [first, second, third] = holders;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    drop(releases[0].take());

    for member in 0..3 {
        let visit = visits.recv().await.unwrap();
        assert_eq!(visit.member, member);
        assert_eq!(
            visit.tags,
            [GOOD, REFUSED],
            "expected one ordered owner RPC per member"
        );
        if change_config && member == 2 {
            // Advance through a valid append prepare, so publication observes
            // a new epoch instead of a malformed rewrite of the original.
            let epoch = catalog.snapshot(&[]).await.unwrap().epoch;
            let next = epoch
                .routes
                .begin(&catalog.base, [4, 5, 6], [[4; 32], [5; 32], [6; 32]], 2)
                .unwrap();
            catalog.advance(&epoch, &next, None).await.unwrap();
        }
        visit.resume.send(()).unwrap();
    }

    let [good, refused]: [_; 2] = waiting.try_into().unwrap();
    let (good, refused) = tokio::join!(good, refused);
    let good = good.unwrap();
    let refused = refused.unwrap();
    if change_config {
        // A stale placement can refuse the whole call or the individual
        // item. Either representation must forbid a successful receipt.
        assert_eq!(good.unwrap_or_else(|error| error.code()), Code::Aborted);
        assert!(matches!(
            refused.unwrap_or_else(|error| error.code()),
            Code::Aborted | Code::ResourceExhausted
        ));
    } else {
        assert_eq!(good.unwrap(), Code::Ok);
        assert_eq!(refused.unwrap(), Code::ResourceExhausted);
    }

    second.abort();
    third.abort();
    assert!(second.await.unwrap_err().is_cancelled());
    assert!(third.await.unwrap_err().is_cancelled());
    assert!(
        visits.try_recv().is_err(),
        "unexpected retry or cancelled caller dispatch"
    );
    assert_eq!(catalog.batch_writers.available_permits(), 3);
    let ledger = ledger.lock().unwrap();
    ledger.assert_accounting([u64::from(!change_config), 0, 0]);
    for tag in [GOOD, CANCELLED, REFUSED] {
        let key = object((Sha256::digest(body(tag)).into(), 4096));
        assert_eq!(
            ledger.rows.contains_key(&key),
            tag == GOOD && !change_config
        );
    }
}

#[tokio::test]
async fn queued_singletons_survive_claimed_leader_cancellation() {
    timeout(Duration::from_secs(10), cancel_after_claim(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn queued_singletons_survive_claimed_follower_cancellation() {
    timeout(Duration::from_secs(10), cancel_after_claim(false))
        .await
        .unwrap();
}

pub(super) async fn enqueue(
    catalog: &Catalog,
    mut request: Pin<&mut impl Future<Output = Result<Code, Status>>>,
    count: usize,
) {
    // Drive each public request to its blocked admission poll before
    // polling the next. The order cannot depend on a task wake-up race.
    poll_fn(|cx| {
        assert!(request.as_mut().poll(cx).is_pending());
        if catalog.queued_singletons() == count {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

async fn cancel_after_claim(cancel_leader: bool) {
    let (ports, mut visits, _owners) = start_owners(None).await;
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], false, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();
    let other_seats = catalog.batch_writers.acquire_many(2).await.unwrap();
    let last_seat = catalog.batch_writers.acquire().await.unwrap();
    let mut leader = Box::pin(put(router.clone(), GOOD));
    let mut follower = Box::pin(put(router, CANCELLED));
    enqueue(&catalog, leader.as_mut(), 1).await;
    enqueue(&catalog, follower.as_mut(), 2).await;

    drop(last_seat);
    let first = tokio::select! {
        reply = &mut leader => panic!("leader returned before owner proof: {reply:?}"),
        visit = visits.recv() => visit.unwrap(),
    };
    assert_eq!(first.member, 0);
    assert_eq!(first.tags, [GOOD, CANCELLED]);
    assert_eq!(catalog.queued_singletons(), 0);
    let (abandoned, mut survivor) = if cancel_leader {
        (leader, follower)
    } else {
        (follower, leader)
    };
    // Both items are already in the same owner call. Drop only the public
    // request future while this first pinned owner still withholds its ack.
    drop(abandoned);
    assert_eq!(catalog.batch_writers.available_permits(), 0);
    ledger.lock().unwrap().assert_read_only();
    first.resume.send(()).unwrap();

    for member in 1..3 {
        let visit = tokio::select! {
            reply = &mut survivor => panic!("survivor returned before owner proof: {reply:?}"),
            visit = visits.recv() => visit.unwrap(),
        };
        assert_eq!(visit.member, member);
        assert_eq!(visit.tags, [GOOD, CANCELLED]);
        assert_eq!(catalog.batch_writers.available_permits(), 0);
        ledger.lock().unwrap().assert_read_only();
        visit.resume.send(()).unwrap();
    }
    assert_eq!(survivor.await.unwrap(), Code::Ok);

    {
        let ledger = ledger.lock().unwrap();
        ledger.assert_accounting([2, 0, 0]);
        assert_eq!(ledger.calls.writes.iter().sum::<usize>(), 1);
        assert_eq!(ledger.calls.committed, 1);
        for tag in [GOOD, CANCELLED] {
            let key = object((Sha256::digest(body(tag)).into(), 4096));
            let row = &ledger.rows[&key];
            assert_eq!((row.created, row.version), (ledger.revision, 1));
        }
    }
    // The reply can wake its receiver before the worker drops the seat.
    // Reacquire that seat while the other two are still deliberately held.
    let returned = catalog.batch_writers.acquire().await.unwrap();
    assert!(visits.try_recv().is_err(), "group dispatched again");
    drop((returned, other_seats));
    assert_eq!(catalog.batch_writers.available_permits(), 3);
}

#[tokio::test]
async fn queued_two_ack_publication_and_prepare_have_one_winner() {
    for prepare_first in [true, false] {
        timeout(Duration::from_secs(10), race_prepare(prepare_first))
            .await
            .expect("grouped publication and append prepare did not finish");
    }
}

async fn race_prepare(prepare_first: bool) {
    // Keep the missing owner's port reserved while ensuring opening dials
    // get ConnectionRefused. An application-level refusal would be ineligible.
    let absent = TcpSocket::new_v4().unwrap();
    absent
        .bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0).into())
        .unwrap();
    let (ports, mut visits, _owners) = start_owners(Some(&absent)).await;
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], true, false, ports).await;
    let catalog = Arc::new(catalog);
    let router = base_router(catalog.clone()).unwrap();

    let candidates =
        [(); 3].map(|()| std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let candidate_ports = candidates
        .each_ref()
        .map(|listener| listener.local_addr().unwrap().port());
    let epoch = catalog.snapshot(&[]).await.unwrap().epoch;
    // Model discovery completed against this roster before the owner failed.
    // Use the real append transition and its atomic zero-debt compare.
    let next = epoch
        .routes
        .begin(
            &catalog.base,
            candidate_ports,
            [[4; 32], [5; 32], [6; 32]],
            2,
        )
        .unwrap();
    let mut expected = ledger.lock().unwrap().rows.clone();
    let commit_revision = epoch.revision + 1;
    let other_seats = catalog.batch_writers.acquire_many(2).await.unwrap();
    let last_seat = catalog.batch_writers.acquire().await.unwrap();
    let mut leader = Box::pin(put(router.clone(), GOOD));
    let mut follower = Box::pin(put(router, CANCELLED));
    enqueue(&catalog, leader.as_mut(), 1).await;
    enqueue(&catalog, follower.as_mut(), 2).await;
    drop(last_seat);

    let first = tokio::select! {
        reply = &mut leader => panic!("leader returned before owner proof: {reply:?}"),
        visit = visits.recv() => visit.unwrap(),
    };
    assert_eq!(
        (first.member, first.tags.as_slice()),
        (0, &[GOOD, CANCELLED][..])
    );
    first.resume.send(()).unwrap();
    let second = visits.recv().await.unwrap();
    assert_eq!(
        (second.member, second.tags.as_slice()),
        (1, &[GOOD, CANCELLED][..])
    );
    ledger.lock().unwrap().assert_read_only();

    if prepare_first {
        let prepared = catalog.advance(&epoch, &next, None).await.unwrap();
        assert_eq!(prepared.revision, commit_revision);
        let config = expected.get_mut(CONFIG).unwrap();
        config.value = next.encode(&catalog.base).unwrap();
        config.revision = commit_revision;
        config.version += 1;
        assert_eq!(prepared.bytes, config.value);
    }

    second.resume.send(()).unwrap();
    let (leader, follower) = tokio::join!(leader, follower);
    for result in [leader, follower] {
        if prepare_first {
            assert_eq!(result.unwrap_or_else(|error| error.code()), Code::Aborted);
        } else {
            assert_eq!(result.unwrap(), Code::Ok);
        }
    }

    if !prepare_first {
        let Err(error) = catalog.advance(&epoch, &next, None).await else {
            panic!("prepare accepted outstanding debt");
        };
        assert_eq!(
            error.to_string(),
            "placement transition unconfirmed, inspect the current route before continuing"
        );
        for (key, value) in [
            (USAGE_KEY, super::usage([2, 0, 0])),
            (record::DEBT_COUNT, record::count_bytes(2)),
        ] {
            let row = expected.get_mut(key).unwrap();
            row.value = value;
            row.revision = commit_revision;
            row.version += 1;
        }
        for tag in [GOOD, CANCELLED] {
            let key = Sha256::digest(body(tag)).into();
            for key in [object((key, 4096)), record::ticket(key, 4096)] {
                let row = super::Entry {
                    value: record::seal(&key, &catalog.fingerprint),
                    key: key.clone(),
                    created: commit_revision,
                    revision: commit_revision,
                    version: 1,
                    lease: 0,
                };
                assert!(expected.insert(key, row).is_none());
            }
        }
    }

    // The reply can arrive before the worker returns the seat.
    let returned = catalog.batch_writers.acquire().await.unwrap();
    assert!(
        visits.try_recv().is_err(),
        "unexpected reroute or redispatch"
    );
    drop((returned, other_seats));
    assert_eq!(catalog.batch_writers.available_permits(), 3);

    let ledger = ledger.lock().unwrap();
    ledger.assert_accounting([if prepare_first { 0 } else { 2 }, 0, 0]);
    assert_eq!(ledger.revision, commit_revision);
    assert_eq!(ledger.calls.committed, 1);
    assert_eq!(
        ledger.calls.writes.iter().sum::<usize>(),
        if prepare_first { 1 } else { 2 }
    );
    assert_eq!(
        ledger.rows.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>()
    );
    for (key, row) in expected {
        assert_eq!(
            ledger.rows[&key].encode_to_vec(),
            row.encode_to_vec(),
            "row {key:?}"
        );
    }
}
