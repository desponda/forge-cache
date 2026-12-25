//! Serial ByteStream upload cooldown with a real authority and scripted owners.
//! Run with cargo test --offline --locked --test slow_upload in native/service.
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

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    net::Ipv4Addr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    task::{JoinSet, spawn_blocking},
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    transport::{Channel, Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const SLOW: Duration = Duration::from_millis(1200);
const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(4);
const MEMBERS: usize = 3;

struct Blob {
    name: String,
    data: Vec<u8>,
    key: [u8; 32],
}

impl Blob {
    fn new(tag: usize) -> Self {
        let data = vec![(tag + 1) as u8; [8191, 16_385, 33_001][tag]];
        let digest = Sha256::digest(&data);
        let name = format!("uploads/cooldown-{tag}/blobs/{digest:x}/{}", data.len());
        Self {
            name,
            data,
            key: digest.into(),
        }
    }
}

#[derive(Clone)]
struct Peer {
    member: usize,
    identity: MetadataValue<Ascii>,
    blobs: Arc<[Blob; 3]>,
    calls: Arc<Mutex<Vec<(usize, usize)>>>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(ServerCapabilities::default());
        reply.metadata_mut().insert(PIN, self.identity.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        let mut pins = request.metadata().get_all(PIN).iter();
        assert_eq!(pins.next(), Some(&self.identity));
        assert!(pins.next().is_none());
        let mut body = request.into_inner();
        let first = body.message().await?.expect("first fixture frame");
        let tag = self
            .blobs
            .iter()
            .position(|blob| blob.name == first.resource_name)
            .expect("fixture resource");
        {
            let mut calls = self.calls.lock().unwrap();
            assert!(calls.len() < 12, "unexpected extra owner uploads");
            calls.push((tag, self.member));
        }
        let expected = &self.blobs[tag].data;
        let mut frame = first;
        let mut offset = 0;
        loop {
            let end = offset + frame.data.len();
            assert_eq!(frame.write_offset, offset as i64);
            assert!(!frame.data.is_empty());
            assert_eq!(expected.get(offset..end), Some(frame.data.as_slice()));
            assert_eq!(frame.finish_write, end == expected.len());
            offset = end;
            let Some(next) = body.message().await? else {
                break;
            };
            assert!(next.resource_name.is_empty());
            frame = next;
        }
        assert_eq!(offset, expected.len());

        if (tag, self.member) == (0, 0) {
            sleep(SLOW).await;
            return Err(Status::unavailable("fixture slow owner"));
        }
        if (tag, self.member) == (2, 2) {
            return Err(Status::unavailable("fixture second owner failure"));
        }
        Ok(Response::new(WriteResponse {
            committed_size: offset as i64,
        }))
    }
    // The default unimplemented Read keeps background repair from changing
    // the fixture's durable debt or adding uploads to the observed traffic.
}

struct Fixture {
    router: Service,
    root: TestRoot,
    actions: PathBuf,
    peers: JoinSet<()>,
    blobs: Arc<[Blob; 3]>,
    calls: Arc<Mutex<Vec<(usize, usize)>>>,
    client: ByteStreamClient<Channel>,
}

impl Fixture {
    async fn start(two_ack: bool) -> Self {
        let blobs = Arc::new(std::array::from_fn(Blob::new));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut peers = JoinSet::new();
        let mut ports = [0; MEMBERS];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                identity: format!("{:064x}", member + 1).parse().unwrap(),
                blobs: blobs.clone(),
                calls: calls.clone(),
            };
            peers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve fixture owner");
            });
        }
        let (router, root, actions) = spawn_blocking(move || {
            let root = TestRoot::new().unwrap();
            let actions = root.store("authority").unwrap();
            let mut command = root.router(&actions, 0, &[ports]);
            command.env("FORGE_MIRROR_ACKS", if two_ack { "2" } else { "3" });
            let router = root.start(command, START).expect("start serial router");
            (router, root, actions)
        })
        .await
        .unwrap();
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(STOP)
            .connect()
            .await
            .expect("connect to loopback router");
        Self {
            router,
            root,
            actions,
            peers,
            blobs,
            calls,
            client: ByteStreamClient::new(channel),
        }
    }

    async fn upload(&mut self, tag: usize) -> Result<(), Status> {
        let blob = &self.blobs[tag];
        let mut request = Request::new(tokio_stream::once(WriteRequest {
            resource_name: blob.name.clone(),
            data: blob.data.clone(),
            finish_write: true,
            ..Default::default()
        }));
        request.set_timeout(RPC);
        let response = timeout(RPC, self.client.write(request))
            .await
            .expect("fixture RPC deadline")?;
        assert_eq!(response.get_ref().committed_size, blob.data.len() as i64);
        Ok(())
    }

    fn visited(&self, tag: usize) -> Vec<usize> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter_map(|&(seen, member)| (seen == tag).then_some(member))
            .collect()
    }

    async fn finish(self, owed: &[usize]) {
        let Self {
            mut router,
            root,
            actions,
            mut peers,
            blobs,
            client,
            ..
        } = self;
        drop(client);
        let exit = spawn_blocking(move || router.terminate(STOP))
            .await
            .unwrap()
            .expect("stop authority");
        assert!(exit.status.success(), "{exit:?}");
        let mut expected: Vec<_> = owed
            .iter()
            .map(|&tag| (blobs[tag].key, blobs[tag].data.len() as u64))
            .collect();
        expected.sort_unstable();
        let store = Store::open(&actions, 16 << 20, 1024, 4096).expect("open stopped authority");
        assert_eq!(store.pending_repairs(None).unwrap(), expected);
        drop(store);
        timeout(STOP, peers.shutdown()).await.unwrap();
        drop(root);
    }
}

#[tokio::test]
async fn serial_two_ack_omits_the_slow_owner_and_refuses_a_second_failure() {
    let mut fixture = Fixture::start(true).await;
    fixture
        .upload(0)
        .await
        .expect("slow refusal tolerated by two acknowledgements");
    assert_eq!(fixture.visited(0), [0, 1, 2]);

    // Test after the ordinary one-second unavailable hint would have lapsed.
    // Both other owners must still respond within the slow-owner cooldown.
    sleep(SLOW).await;
    fixture
        .upload(1)
        .await
        .expect("both available owners acknowledged");
    assert_eq!(fixture.visited(1), [1, 2], "slow owner was not omitted");

    let error = fixture
        .upload(2)
        .await
        .expect_err("acknowledged after an omission and a second failure");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(fixture.visited(2), [1, 2]);
    fixture.finish(&[0, 1]).await;
}

#[tokio::test]
async fn strict_upload_refuses_the_slow_failure_and_still_contacts_every_owner() {
    let mut fixture = Fixture::start(false).await;
    let error = fixture
        .upload(0)
        .await
        .expect_err("strict mode acknowledged an unavailable owner");
    assert_eq!(error.code(), Code::Unavailable);
    assert_eq!(
        fixture.visited(0),
        [0],
        "serial strict upload did not stop at the failure"
    );

    fixture
        .upload(1)
        .await
        .expect("strict mode recovered with three acknowledgements");
    assert_eq!(fixture.visited(1), [0, 1, 2]);
    fixture.finish(&[]).await;
}
