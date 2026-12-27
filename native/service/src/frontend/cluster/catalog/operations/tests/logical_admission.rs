//! Exercise full writer admission while outbound transport capacity remains.
use super::Fixture;
use crate::{
    ContentAddressableStorage, api,
    frontend::cluster::{Cluster, catalog::base_router},
    incoming::{REPLICA, member_header},
};
use api::{
    batch_update_blobs_request::Request as Item, batch_update_blobs_response::Response as Ack,
    content_addressable_storage_server::ContentAddressableStorageServer,
};
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Request, Response, Status, transport::Server};

#[derive(Debug)]
struct Visit {
    tag: u8,
    member: usize,
    reply: oneshot::Sender<()>,
}

struct Owner {
    member: usize,
    visits: mpsc::Sender<Visit>,
}

fn digest(data: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

fn item(tag: u8) -> Item {
    let data = vec![tag; 16];
    Item {
        digest: Some(digest(&data)),
        data,
        ..Default::default()
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let expected = member_header(&[self.member as u8 + 1; 32]);
        let mut pins = request.metadata().get_all(REPLICA).iter();
        assert_eq!(
            pins.next().map(|pin| pin.as_encoded_bytes()),
            Some(expected.as_bytes())
        );
        assert!(pins.next().is_none());
        let request = request.into_inner();
        assert_eq!(request.digest_function, 1);
        let [item] = request.requests.as_slice() else {
            panic!("expected a complete singleton owner batch");
        };
        let tag = item.data[0];
        assert_eq!(item.data, [tag; 16]);
        assert_eq!(item.digest, Some(digest(&item.data)));
        assert_eq!(item.compressor, 0);
        let (reply, wait) = oneshot::channel();
        self.visits
            .try_send(Visit {
                tag,
                member: self.member,
                reply,
            })
            .expect("bounded owner visit queue");
        wait.await
            .map_err(|_| Status::cancelled("fixture owner gate was dropped"))?;
        Ok(Response::new(api::BatchUpdateBlobsResponse {
            responses: vec![Ack {
                digest: item.digest.clone(),
                status: None,
            }],
        }))
    }
}

async fn batch(router: &Cluster, requests: Vec<Item>) -> Result<Vec<Ack>, Status> {
    let response = router
        .batch_update_blobs(Request::new(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests,
            ..Default::default()
        }))
        .await?;
    Ok(response.into_inner().responses)
}

async fn put(router: Cluster, tag: u8) -> Result<(), Status> {
    let input = item(tag);
    let expected = input.digest.clone();
    let replies = batch(&router, vec![input]).await?;
    let [ack] = replies.as_slice() else {
        panic!("expected one batch acknowledgement");
    };
    assert_eq!(ack.digest, expected);
    assert_eq!(ack.status.as_ref().map_or(0, |status| status.code), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn logical_batch_gate_precedes_owner_writes_and_recovers_after_holder_cancel() {
    timeout(Duration::from_secs(10), exercise())
        .await
        .expect("logical batch admission fixture deadline");
}

async fn exercise() {
    let (send, mut visits) = mpsc::channel(24);
    let mut owners = JoinSet::new();
    let mut ports = [0; 3];
    for (member, port) in ports.iter_mut().enumerate() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        *port = listener.local_addr().unwrap().port();
        let owner = Owner {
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
    let Fixture {
        catalog,
        ledger,
        _peers,
    } = Fixture::start_on([0; 3], false, false, ports).await;
    let catalog = Arc::new(catalog);
    let mut router = base_router(catalog.clone()).unwrap();

    // Leave outbound capacity even while all logical holders are active.
    // A bypassed gate would dispatch to an owner instead of timing out.
    let transport = Arc::new(Semaphore::new(8));
    for peer in Arc::get_mut(&mut router.shards)
        .unwrap()
        .iter_mut()
        .flatten()
    {
        peer.unary = transport.clone();
    }

    let mut holders = JoinSet::new();
    let handles: [_; 3] = std::array::from_fn(|tag| holders.spawn(put(router.clone(), tag as u8)));
    let mut next_member = [0; 7];
    let mut first_replies: [_; 3] = std::array::from_fn(|_| None);
    for _ in 0..3 {
        let visit = visits.recv().await.unwrap();
        let tag = usize::from(visit.tag);
        assert_eq!(visit.member, 0);
        assert!(first_replies[tag].replace(visit.reply).is_none());
        next_member[tag] = 1;
    }
    assert_eq!(transport.available_permits(), 5);

    // A granted but unpolled permit belongs to the waiter. Probe for
    // this exact state while the full RPC progresses through preflight.
    // Only this task polls the waiter, so no owner can see tag 3.
    let gate = &catalog.batch_writers;
    let mut waiting = Box::pin(put(router.clone(), 3));
    loop {
        tokio::select! {
            biased;
            result = &mut waiting => panic!("writer bypassed admission: {result:?}"),
            () = tokio::task::yield_now() => {}
        }
        gate.add_permits(1);
        match gate.try_acquire() {
            Ok(unused) => unused.forget(),
            Err(tokio::sync::TryAcquireError::NoPermits) => break,
            Err(err) => panic!("admission closed: {err}"),
        }
    }
    drop(waiting);
    gate.try_acquire()
        .expect("cancelled permit leaked")
        .forget();
    assert_eq!(gate.available_permits(), 0);

    let rejected = async {
        let mut malformed = item(99);
        malformed.data[0] ^= 1;
        let (fourth, fifth, empty, invalid) = tokio::join!(
            put(router.clone(), 4),
            put(router.clone(), 5),
            batch(&router, vec![]),
            batch(&router, vec![malformed]),
        );
        for error in [fourth.unwrap_err(), fifth.unwrap_err()] {
            assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
            assert_eq!(error.message(), "owner unary queue full");
        }
        assert!(empty.unwrap().is_empty());
        let replies = invalid.unwrap();
        let [ack] = replies.as_slice() else {
            panic!("the invalid item must keep its response position");
        };
        assert_eq!(
            ack.status.as_ref().unwrap().code,
            Code::InvalidArgument as i32
        );
    };
    tokio::select! {
        biased;
        visit = visits.recv() => panic!("unadmitted write reached owner: {}", visit.unwrap().tag),
        () = rejected => {}
    }
    assert_eq!(catalog.batch_writers.available_permits(), 0);
    {
        let ledger = ledger.lock().unwrap();
        assert_eq!(ledger.calls.reads, 8);
        ledger.assert_read_only();
    }

    // Cancel a logical holder after dispatch, while its owner has not
    // answered. No later replica can receive that cancelled batch.
    handles[0].abort();
    assert!(
        holders
            .join_next()
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(catalog.batch_writers.available_permits(), 1);
    drop(first_replies[0].take().unwrap());

    holders.spawn(put(router.clone(), 6));
    let replacement = visits.recv().await.unwrap();
    assert_eq!((replacement.tag, replacement.member), (6, 0));
    next_member[6] = 1;
    assert_eq!(catalog.batch_writers.available_permits(), 0);
    for reply in first_replies
        .into_iter()
        .flatten()
        .chain([replacement.reply])
    {
        reply.send(()).unwrap();
    }

    for _ in 0..6 {
        let visit = visits.recv().await.unwrap();
        assert!(
            matches!(visit.tag, 1..=2 | 6),
            "unexpected visit from {}",
            visit.tag
        );
        let next = &mut next_member[usize::from(visit.tag)];
        assert_eq!(visit.member, *next);
        *next += 1;
        visit.reply.send(()).unwrap();
    }
    assert_eq!(next_member, [1, 3, 3, 0, 0, 0, 3]);
    while let Some(result) = holders.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(catalog.batch_writers.available_permits(), 3);
    ledger.lock().unwrap().assert_accounting([3, 0, 0]);
    assert!(visits.try_recv().is_err());
}
