//! Linux loopback regression for contention on the shared owner unary bodies.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest as _, Sha256};
use std::{net::Ipv4Addr, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, Digest, GetCapabilitiesRequest, ServerCapabilities,
    batch_read_blobs_response::Response as ReadItem,
    batch_update_blobs_request::Request as WriteRequest,
    batch_update_blobs_response::Response as WriteItem,
    capabilities_server::{Capabilities, CapabilitiesServer},
    content_addressable_storage_client::ContentAddressableStorageClient,
    content_addressable_storage_server::{
        ContentAddressableStorage, ContentAddressableStorageServer,
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const MEMBERS: usize = 3;
const READS: usize = 4;
const READ_BYTES: &[u8] = b"held read";
const REFUSED_BYTES: &[u8] = b"must never reach an owner";
const WRITTEN_BYTES: &[u8] = b"admitted when a permit returns";
const WAIT: Duration = Duration::from_secs(3);
const HOLD: Duration = Duration::from_millis(20);
const IMMEDIATE: Duration = Duration::from_millis(75);
const EXPIRY_LIMIT: Duration = Duration::from_millis(500);

fn digest(data: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(data)),
        size_bytes: data.len() as i64,
    }
}

#[derive(Clone)]
struct Peer {
    member: usize,
    identity: MetadataValue<Ascii>,
    reads: mpsc::Sender<oneshot::Sender<()>>,
    writes: mpsc::Sender<(usize, WriteRequest)>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.identity.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Peer {
    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        let pinned = request.metadata().get(PIN) == Some(&self.identity);
        let request = request.into_inner();
        let expected = digest(READ_BYTES);
        if !pinned
            || !request.instance_name.is_empty()
            || request.digest_function != 1
            || request.digests != [expected.clone()]
        {
            return Err(Status::failed_precondition("unexpected fixture read"));
        }
        let (release, gate) = oneshot::channel();
        self.reads
            .try_send(release)
            .map_err(|_| Status::internal("fixture read ledger full"))?;
        timeout(WAIT, gate)
            .await
            .map_err(|_| Status::deadline_exceeded("fixture read gate timed out"))?
            .map_err(|_| Status::cancelled("fixture read gate dropped"))?;
        Ok(Response::new(BatchReadBlobsResponse {
            responses: vec![ReadItem {
                digest: Some(expected),
                data: READ_BYTES.into(),
                ..Default::default()
            }],
        }))
    }

    async fn batch_update_blobs(
        &self,
        request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        let pinned = request.metadata().get(PIN) == Some(&self.identity);
        let request = request.into_inner();
        if !pinned
            || !request.instance_name.is_empty()
            || request.digest_function != 1
            || request.requests.len() != 1
        {
            return Err(Status::failed_precondition("unexpected fixture update"));
        }
        let item = request.requests.into_iter().next().unwrap();
        let digest = item.digest.clone();
        self.writes
            .try_send((self.member, item))
            .map_err(|_| Status::internal("fixture write ledger full"))?;
        Ok(Response::new(BatchUpdateBlobsResponse {
            responses: vec![WriteItem {
                digest,
                ..Default::default()
            }],
        }))
    }
}

type Client = ContentAddressableStorageClient<Channel>;

struct Fixture {
    router: Service,
    peers: JoinSet<()>,
    client: Client,
    reads: mpsc::Receiver<oneshot::Sender<()>>,
    writes: mpsc::Receiver<(usize, WriteRequest)>,
}

impl Fixture {
    async fn start(parallel: bool) -> Self {
        let (reads, read_events) = mpsc::channel(READS);
        let (writes, write_events) = mpsc::channel(MEMBERS * 2);
        let mut peers = JoinSet::new();
        let mut ports = [0; MEMBERS];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                reads: reads.clone(),
                writes: writes.clone(),
            };
            peers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ContentAddressableStorageServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve fixture peer");
            });
        }
        let router = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let actions = root.store("actions").unwrap();
            let mut command = root.router(&actions, 0, &[ports]);
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            root.start(command, Duration::from_secs(10))
                .expect("start fixture router")
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(WAIT)
            .timeout(WAIT)
            .connect()
            .await
            .unwrap();
        Self {
            router,
            peers,
            client: Client::new(channel),
            reads: read_events,
            writes: write_events,
        }
    }

    async fn finish(mut self) {
        assert!(matches!(
            self.reads.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        self.assert_no_writes();
        drop(self.client);
        let exit = spawn_blocking(move || self.router.terminate(WAIT))
            .await
            .unwrap()
            .expect("stop fixture router");
        assert!(exit.status.success(), "{exit:?}");
        timeout(WAIT, self.peers.shutdown()).await.unwrap();
    }

    fn assert_no_writes(&mut self) {
        assert!(
            matches!(
                self.writes.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "unexpected owner update"
        );
    }
}

async fn read(mut client: Client) {
    let expected = digest(READ_BYTES);
    let reply = client
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![expected.clone()],
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("held read completes")
        .into_inner();
    let [item]: [ReadItem; 1] = reply.responses.try_into().expect("one read result");
    assert_eq!(item.digest, Some(expected));
    assert!(
        item.status
            .is_none_or(|status| status.code == Code::Ok as i32)
    );
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data.as_ref(), READ_BYTES);
}

async fn update(mut client: Client, data: &[u8]) -> Result<BatchUpdateBlobsResponse, Status> {
    let reply = client
        .batch_update_blobs(BatchUpdateBlobsRequest {
            requests: vec![WriteRequest {
                digest: Some(digest(data)),
                data: data.to_vec(),
                ..Default::default()
            }],
            digest_function: 1,
            ..Default::default()
        })
        .await?;
    Ok(reply.into_inner())
}

async fn check_batch_admission(parallel: bool) {
    let mut fixture = Fixture::start(parallel).await;
    let mut reads = JoinSet::new();
    let mut held = Vec::with_capacity(READS);
    for _ in 0..READS {
        reads.spawn(read(fixture.client.clone()));
        held.push(
            timeout(WAIT, fixture.reads.recv())
                .await
                .expect("read did not reach owner")
                .expect("fixture read ledger closed"),
        );
    }

    // All four reads have reached an owner and cannot reply. This first
    // request observes refusal with capacity continuously saturated, including
    // the bounded wait in opt-in mode. It cannot pass by racing a read release.
    let refused = update(fixture.client.clone(), REFUSED_BYTES);
    tokio::pin!(refused);
    let error = if parallel {
        tokio::select! {
            biased;
            result = &mut refused => panic!("update returned before waiting for capacity: {result:?}"),
            () = sleep(HOLD) => {}
        }
        timeout(EXPIRY_LIMIT, &mut refused)
            .await
            .expect("admission must expire")
    } else {
        timeout(IMMEDIATE, &mut refused)
            .await
            .expect("default admission must refuse immediately")
    }
    .expect_err("saturated admission must refuse");
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "owner unary queue full");
    fixture.assert_no_writes();

    if parallel {
        let pending = update(fixture.client.clone(), WRITTEN_BYTES);
        tokio::pin!(pending);
        tokio::select! {
            biased;
            result = &mut pending => panic!("update returned without capacity: {result:?}"),
            () = sleep(HOLD) => {}
        }
        fixture.assert_no_writes();
        // The other three permits remain occupied through the entire write.
        held.pop().unwrap().send(()).unwrap();
        let reply = timeout(WAIT, &mut pending)
            .await
            .expect("queued update did not finish")
            .expect("queued update proceeds when one read is released");
        let [item]: [WriteItem; 1] = reply.responses.try_into().expect("one update result");
        let expected = digest(WRITTEN_BYTES);
        assert_eq!(item.digest.as_ref(), Some(&expected));
        assert!(
            item.status
                .is_none_or(|status| status.code == Code::Ok as i32)
        );

        let mut seen = [false; MEMBERS];
        for _ in 0..MEMBERS {
            let (member, item) = fixture.writes.try_recv().expect("one call per mirror");
            assert!(
                !std::mem::replace(&mut seen[member], true),
                "duplicate update"
            );
            assert_eq!(item.digest.as_ref(), Some(&expected));
            assert_eq!(item.data, WRITTEN_BYTES);
            assert_eq!(item.compressor, 0);
        }
        assert_eq!(seen, [true; MEMBERS]);
    }
    for release in held {
        release.send(()).unwrap();
    }
    timeout(WAIT, async {
        while let Some(result) = reads.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("held reads must finish");
    fixture.finish().await;
}

#[tokio::test]
async fn default_update_refuses_immediately_at_unary_capacity() {
    check_batch_admission(false).await;
}

#[tokio::test]
async fn parallel_update_waits_for_unary_capacity_and_expires_without_it() {
    check_batch_admission(true).await;
}
