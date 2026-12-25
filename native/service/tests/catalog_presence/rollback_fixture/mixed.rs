//! A pending write must preserve an item refusal across a later disconnect.

use super::*;
use api::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use tonic::metadata::{Ascii, MetadataValue};
use wire::google::bytestream::{QueryWriteStatusRequest, QueryWriteStatusResponse};

// Both ranks exceed 0x7fd2c2974b93e396, the last retained rank in the
// first equal-weight append. MOVING ranks 0xeda21246a81a9d71 and the
// other key ranks 0xc0f4bd9c3e3f1203 (see catalog's status tests).
const PAYLOADS: [&[u8]; 2] = [MOVING, b"missing-current-1"];
const UNAVAILABLE: &str = "owner unavailable";
const QUERY: &str = "/google.bytestream.ByteStream/QueryWriteStatus";

#[derive(Clone, Copy)]
enum Refusal {
    ItemThenDisconnect,
    GrpcUnavailable,
}

struct Target {
    pin: MetadataValue<Ascii>,
    refusal: Refusal,
    observed: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl ContentAddressableStorage for Target {
    async fn batch_update_blobs(
        &self,
        request: Request<api::BatchUpdateBlobsRequest>,
    ) -> Result<Response<api::BatchUpdateBlobsResponse>, Status> {
        if request.metadata().get(REPLICA) != Some(&self.pin) {
            return Err(Status::failed_precondition("incorrect fixture member pin"));
        }
        let request = request.into_inner();
        assert_eq!(request.digest_function, 1);
        assert!(request.instance_name.is_empty());
        assert_eq!(request.requests.len(), PAYLOADS.len());
        for (item, bytes) in request.requests.iter().zip(PAYLOADS) {
            assert_eq!(item.digest.as_ref(), Some(&api_digest(bytes)));
            assert_eq!(item.data.as_slice(), bytes);
            assert_eq!(item.compressor, 0);
        }
        self.observed.fetch_add(1, Ordering::SeqCst);

        if matches!(self.refusal, Refusal::GrpcUnavailable) {
            // The same public code and message as a transport disconnect.
            return Err(Status::unavailable(UNAVAILABLE));
        }
        let responses = request
            .requests
            .into_iter()
            .enumerate()
            .map(|(i, item)| api::batch_update_blobs_response::Response {
                digest: item.digest,
                status: (i == 0).then(|| wire::google::rpc::Status {
                    code: Code::DataLoss as i32,
                    message: "fixture item corruption".into(),
                    ..Default::default()
                }),
            })
            .collect();
        Ok(Response::new(api::BatchUpdateBlobsResponse { responses }))
    }
}

fn source_lengths(fixture: &Fixture) -> [u64; 3] {
    std::array::from_fn(|slot| {
        fs::metadata(
            fixture
                .root
                .path()
                .join(format!("rollback-owner-{slot}"))
                .join("payload.v1.seg"),
        )
        .expect("source payload segment")
        .len()
    })
}

async fn require_pending_after_refusal(refusal: Refusal) {
    let mut fixture = Fixture::start().await;
    let original = fixture.owners[3].as_ref().unwrap();
    let address = original.ready.address;
    let id = sha2::digest::Output::<Sha256>::from(pin(original).await);
    let pending = fixture.prepare();
    assert_eq!(pending["acks"], 2);
    assert_eq!(pending["objects"], 1);
    assert_eq!(pending["aborts"], 0);
    let before = source_lengths(&fixture);

    fixture.stop_target(0);
    let listener = TcpListener::bind(address)
        .await
        .expect("bind scripted first destination owner on the enrolled port");
    let observed = Arc::new(AtomicUsize::new(0));
    let script = Target {
        pin: format!("{id:x}").parse().unwrap(),
        refusal,
        observed: Arc::clone(&observed),
    };
    fixture.tasks.spawn(async move {
        Server::builder()
            .add_service(ContentAddressableStorageServer::new(script))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    if matches!(refusal, Refusal::ItemThenDisconnect) {
        fixture.stop_target(1);
    }

    let result = unary::<_, api::BatchUpdateBlobsResponse>(
        fixture.routers[0].ready.address,
        WRITE,
        api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: PAYLOADS
                .map(|bytes| api::batch_update_blobs_request::Request {
                    digest: Some(api_digest(bytes)),
                    data: bytes.to_vec(),
                    ..Default::default()
                })
                .into(),
            ..Default::default()
        },
    )
    .await;
    match refusal {
        Refusal::GrpcUnavailable => {
            let error = result.expect_err("the pending batch must refuse");
            assert_eq!(error.code(), Code::Unavailable, "{error}");
            assert_eq!(error.message(), UNAVAILABLE);
        }
        Refusal::ItemThenDisconnect => {
            let items = result
                .expect("retain per-item errors across a disconnect")
                .into_inner()
                .responses;
            assert_eq!(items.len(), PAYLOADS.len());
            for ((item, bytes), expected) in items
                .iter()
                .zip(PAYLOADS)
                .zip([Code::DataLoss, Code::Unavailable])
            {
                assert_eq!(item.digest.as_ref(), Some(&api_digest(bytes)));
                let failure = item.status.as_ref().expect("no unwritten item can succeed");
                assert_eq!(failure.code, expected as i32);
                assert_ne!(failure.message, "fixture item corruption");
            }
        }
    }
    assert_eq!(observed.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.status(), pending);

    let reader = fixture.routers[1].ready.address;
    for bytes in PAYLOADS {
        let digest = api_digest(bytes);
        let absent = unary::<_, QueryWriteStatusResponse>(
            reader,
            QUERY,
            QueryWriteStatusRequest {
                resource_name: format!("uploads/mixed/blobs/{}/{}", digest.hash, digest.size_bytes),
            },
        )
        .await
        .expect_err("neither item may have a catalog receipt");
        assert_eq!(absent.code(), Code::NotFound, "{absent}");
        assert_eq!(absent.message(), "object is not published");
        for port in fixture.groups[0] {
            assert_blob(
                SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
                bytes,
                Code::NotFound,
            )
            .await;
        }
    }
    assert_eq!(source_lengths(&fixture), before, "unexpected source append");
    fixture.assert_seed_on_opposite_router().await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_pending_item_refusal_blocks_rollback_on_later_disconnect() {
    require_pending_after_refusal(Refusal::ItemThenDisconnect).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_pending_grpc_unavailable_is_not_a_disconnect() {
    require_pending_after_refusal(Refusal::GrpcUnavailable).await;
}
