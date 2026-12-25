use super::{Network, Owner, Record, api};
use api::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, GetCapabilitiesRequest, ServerCapabilities,
    capabilities_server::{Capabilities, CapabilitiesServer},
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};

const PIN_HEADER: &str = "x-forge-static-replica-v1";
const ORIGINAL: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const REPLACEMENT: &str = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";
const ID_1024_DIGEST: &str = "463935080e6fac58b272167ebefe56f13551f59c3b96f4450e7d79d1db451aad";

#[derive(Clone)]
struct Peer {
    listener: SocketAddr,
    replaced: Arc<AtomicBool>,
}

impl Peer {
    fn identity(&self) -> &'static str {
        if self.replaced.load(SeqCst) {
            REPLACEMENT
        } else {
            ORIGINAL
        }
    }

    fn check_socket<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if request.local_addr() != Some(self.listener)
            || !request
                .remote_addr()
                .is_some_and(|remote| remote.ip() == Ipv4Addr::LOCALHOST)
        {
            return Err(Status::failed_precondition(
                "wrong fixture socket endpoints",
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        self.check_socket(&request)?;
        let mut response = Response::new(ServerCapabilities {
            cache_capabilities: Some(api::CacheCapabilities {
                digest_functions: vec![1],
                max_batch_total_size_bytes: 131072,
                max_cas_blob_size_bytes: 131072,
                ..Default::default()
            }),
            ..Default::default()
        });
        response
            .metadata_mut()
            .insert(PIN_HEADER, self.identity().parse().unwrap());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Peer {
    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        self.check_socket(&request)?;
        let headers = request.metadata().get_all(PIN_HEADER);
        let mut pins = headers.iter();
        if pins.next().and_then(|pin| pin.to_str().ok()) != Some(self.identity())
            || pins.next().is_some()
        {
            return Err(Status::unavailable(
                "fixture rejected stale replica identity",
            ));
        }
        let query = request.into_inner();
        let [digest] = query.digests.as_slice() else {
            return Err(Status::invalid_argument("expected exactly one digest"));
        };
        if digest.hash != ID_1024_DIGEST
            || digest.size_bytes != 131072
            || query.digest_function != 1
            || !query.instance_name.is_empty()
            || !query.acceptable_compressors.is_empty()
        {
            return Err(Status::invalid_argument("unexpected direct read"));
        }
        Ok(Response::new(BatchReadBlobsResponse {
            responses: vec![api::batch_read_blobs_response::Response {
                digest: Some(digest.clone()),
                data: Record::new(1024).data.into(),
                ..Default::default()
            }],
        }))
    }
}

#[tokio::test]
async fn direct_read_refuses_a_replaced_replica_and_fresh_connect_recovers() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let replaced = Arc::new(AtomicBool::new(false));
    let peer = Peer {
        listener: address,
        replaced: replaced.clone(),
    };
    let mut server = JoinSet::new();
    server.spawn(async move {
        Server::builder()
            .add_service(CapabilitiesServer::new(peer.clone()))
            .add_service(ContentAddressableStorageServer::new(peer))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let record = Record::new(1024);
    let mut owner = Owner::connect(address.port(), Network::Loopback)
        .await
        .unwrap();
    assert_eq!(owner.identity(), ORIGINAL);
    owner.verify(&record).await.unwrap();

    replaced.store(true, SeqCst);
    let err = owner.verify(&record).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("fixture rejected stale replica identity")
    );
    let mut fresh = Owner::connect(address.port(), Network::Loopback)
        .await
        .unwrap();
    assert_eq!(fresh.identity(), REPLACEMENT);
    fresh.verify(&record).await.unwrap();
}
