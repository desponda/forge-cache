use super::send;
use crate::{
    api::{
        self,
        batch_update_blobs_response::Response as Ack,
        content_addressable_storage_server::{
            ContentAddressableStorage, ContentAddressableStorageServer,
        },
    },
    frontend::{Frontend, cluster::connect_owner},
    incoming::{REPLICA, large_member_pin, member_header},
};
use prost::bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    future::pending,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::Instant};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Code, Request, Response, Status, transport::Server};

type Item = ([u8; 32], Bytes);
const PIN: [u8; 32] = [0x37; 32];
const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug)]
enum Reply {
    Valid,
    MissingAck,
    Reversed,
    Refused,
    Stall,
}

struct Owner {
    reply: Reply,
    calls: Arc<AtomicUsize>,
}

fn item(bytes: Bytes) -> Item {
    (Sha256::digest(&bytes).into(), bytes)
}

fn items() -> [Item; 2] {
    let mut pair = [
        item(Bytes::from_static(b"first rebuild artifact")),
        item(Bytes::from_static(b"second with a distinct length")),
    ];
    if pair[0].0 < pair[1].0 {
        pair.swap(0, 1);
    }
    pair
}

#[tonic::async_trait]
impl ContentAddressableStorage for Owner {
    async fn find_missing_blobs(
        &self,
        _: Request<api::FindMissingBlobsRequest>,
    ) -> Result<Response<api::FindMissingBlobsResponse>, Status> {
        panic!("unexpected presence check in batch sender");
    }

    async fn batch_read_blobs(
        &self,
        _: Request<api::BatchReadBlobsRequest>,
    ) -> Result<Response<api::BatchReadBlobsResponse>, Status> {
        panic!("unexpected read in batch sender");
    }

    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        let previous = self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(previous, 0, "batch sender issued another write");
        let pins = request.metadata().get_all(REPLICA);
        let mut pins = pins.iter();
        assert_eq!(
            pins.next().expect("owner pin").as_encoded_bytes(),
            large_member_pin(&member_header(&PIN)).as_bytes()
        );
        assert!(pins.next().is_none(), "owner pin repeated");

        let request = request.into_inner();
        assert!(request.instance_name.is_empty());
        assert_eq!(request.digest_function, 1);
        assert_eq!(request.requests.len(), 2);
        let mut responses = Vec::new();
        for (put, (key, bytes)) in request.requests.into_iter().zip(items()) {
            assert_eq!(put.compressor, 0);
            assert_eq!(put.data.as_slice(), bytes.as_ref());
            assert_eq!(
                put.digest,
                Some(api::Digest {
                    hash: format!("{:x}", sha2::digest::Output::<Sha256>::from(key)),
                    size_bytes: bytes.len() as i64,
                })
            );
            responses.push(Ack {
                digest: put.digest,
                status: None,
            });
        }

        match self.reply {
            Reply::Valid => {}
            Reply::MissingAck => responses.truncate(1),
            Reply::Reversed => responses.reverse(),
            Reply::Refused => {
                responses[1].status = crate::status(Some(Status::resource_exhausted(
                    "fixture owner could only commit the first object",
                )));
            }
            Reply::Stall => return pending().await,
        }
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

struct Fixture {
    peer: Frontend,
    calls: Arc<AtomicUsize>,
    _server: JoinSet<()>,
}

impl Fixture {
    async fn start(reply: Reply) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let calls = Arc::new(AtomicUsize::new(0));
        let service = ContentAddressableStorageServer::new(Owner {
            reply,
            calls: calls.clone(),
        })
        .max_decoding_message_size(8 << 20);
        let mut server = JoinSet::new();
        server.spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let mut peer = Frontend::new(connect_owner(port).unwrap(), false);
        peer.replica = Some(large_member_pin(&member_header(&PIN)));
        Self {
            peer,
            calls,
            _server: server,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[tokio::test]
async fn rebuild_batch_requires_an_exact_ordered_ack_for_every_pinned_item() {
    for reply in [
        Reply::Valid,
        Reply::MissingAck,
        Reply::Reversed,
        Reply::Refused,
    ] {
        let fixture = Fixture::start(reply).await;
        let result = send(&fixture.peer, &items(), Instant::now() + WAIT).await;
        match reply {
            Reply::Valid => result.unwrap(),
            Reply::MissingAck | Reply::Reversed => {
                assert_eq!(result.unwrap_err().code(), Code::DataLoss, "{reply:?}");
            }
            Reply::Refused => assert!(result.is_err(), "{reply:?}"),
            Reply::Stall => unreachable!(),
        }
        assert_eq!(fixture.calls(), 1, "{reply:?}");
    }
}

#[tokio::test]
async fn rebuild_batch_rejects_invalid_input_before_contacting_the_owner() {
    let fixture = Fixture::start(Reply::Valid).await;
    let mut corrupt = items();
    corrupt[1].0[0] ^= 1;
    // These payloads are individually below the rebuild byte cap.
    // Their combined size exceeds it by one byte.
    let half = (1 << 20) / 2;
    let oversized = [
        item(Bytes::from(vec![1; half])),
        item(Bytes::from(vec![2; half + 1])),
    ];
    let too_many: Vec<_> = (0..=16)
        .map(|i| item(Bytes::copy_from_slice(&(i as u64).to_le_bytes())))
        .collect();
    for (name, request) in [
        ("empty", &[][..]),
        ("bad digest on the second item", &corrupt),
        ("aggregate byte limit", &oversized),
        ("item count", &too_many),
    ] {
        assert!(
            send(&fixture.peer, request, Instant::now() + WAIT)
                .await
                .is_err(),
            "{name}"
        );
        assert_eq!(fixture.calls(), 0, "{name}");
    }
}

#[test]
fn rebuild_query_accepts_both_limits_and_rejects_duplicates() {
    let group: Vec<_> = (0..16)
        .map(|i| item(Bytes::from(vec![i; 1 << 16])))
        .collect();
    let req = super::batch_request(group).unwrap();
    assert_eq!(req.requests.len(), 16);
    assert_eq!(
        req.requests.iter().map(|r| r.data.len()).sum::<usize>(),
        1 << 20
    );
    let one = items()[0].clone();
    assert!(super::batch_request(vec![one.clone(), one]).is_err());
}

#[tokio::test]
async fn rebuild_cannot_dispatch_on_an_untyped_pin() {
    let mut fixture = Fixture::start(Reply::Valid).await;
    fixture.peer.replica = Some(member_header(&PIN));
    let result = send(&fixture.peer, &items(), Instant::now() + WAIT).await;
    assert_eq!(result.unwrap_err().code(), Code::FailedPrecondition);
    assert_eq!(fixture.calls(), 0);
}

#[tokio::test]
async fn rebuild_batch_respects_deadline_before_dispatch_and_after_owner_accepts() {
    let fixture = Fixture::start(Reply::Stall).await;
    let pair = items();
    assert_eq!(
        send(
            &fixture.peer,
            &pair,
            Instant::now() - Duration::from_secs(1)
        )
        .await
        .unwrap_err()
        .code(),
        Code::DeadlineExceeded
    );
    assert_eq!(fixture.calls(), 0);

    // The owner never replies. Distinguish a dispatched request expiring
    // from an admission timeout using the owner's counted request.
    let until = Instant::now() + Duration::from_secs(2);
    let error = tokio::time::timeout(WAIT, send(&fixture.peer, &pair, until))
        .await
        .expect("rebuild sender must honor the supplied deadline")
        .unwrap_err();
    assert_eq!(error.code(), Code::DeadlineExceeded);
    assert_eq!(fixture.calls(), 1);
}
