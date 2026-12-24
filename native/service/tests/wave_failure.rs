#![cfg(target_os = "linux")]
//! Controlled ByteStream replies at the router's mirror acknowledgement boundary.

#[allow(dead_code)] // Each integration fixture uses a subset of shared process controls.
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)] // Generated protobuf bindings.
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, time::Duration};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::timeout,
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
        QueryWriteStatusRequest, QueryWriteStatusResponse, WriteRequest, WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};

const PIN: &str = "x-forge-static-replica-v1";
const PAYLOAD: &[u8] = b"mirror acknowledgement fixture";
const SIZE: i64 = PAYLOAD.len() as i64;
const IO_LIMIT: Duration = Duration::from_secs(3);
const RPC_LIMIT: Duration = Duration::from_secs(8);
const START_LIMIT: Duration = Duration::from_secs(10);
const QUIET_WINDOW: Duration = Duration::from_millis(75);

fn name() -> String {
    format!("uploads/test/blobs/{:x}/{SIZE}", Sha256::digest(PAYLOAD))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Upload,
    Lookup,
}

#[derive(Clone, Copy)]
enum Reply {
    Valid,
    Short,
    WrongMember,
    Unavailable,
    Deadline,
    DataLoss,
}

impl Reply {
    fn committed(self) -> Result<i64, Status> {
        match self {
            Self::Valid => Ok(SIZE),
            Self::Short => Ok(SIZE - 1),
            Self::WrongMember => Err(Status::unavailable("wrong storage member")),
            Self::Unavailable => Err(Status::unavailable("scripted unavailable member")),
            Self::Deadline => Err(Status::deadline_exceeded("scripted member deadline")),
            Self::DataLoss => Err(Status::data_loss("scripted corrupt member")),
        }
    }
}

struct Call {
    member: usize,
    operation: Operation,
    release: oneshot::Sender<Reply>,
}

impl Call {
    fn reply(self, reply: Reply) {
        assert!(
            self.release.send(reply).is_ok(),
            "replica call ended before release"
        );
    }
}

#[derive(Clone)]
struct Peer {
    member: usize,
    pin: MetadataValue<Ascii>,
    calls: mpsc::Sender<Call>,
}

impl Peer {
    fn validate_pin<T>(&self, request: &Request<T>) -> Result<(), Status> {
        if request.metadata().get(PIN) != Some(&self.pin) {
            return Err(Status::permission_denied("unexpected fixture replica pin"));
        }
        Ok(())
    }

    async fn scripted(&self, operation: Operation) -> Result<i64, Status> {
        let (release, reply) = oneshot::channel();
        self.calls
            .try_send(Call {
                member: self.member,
                operation,
                release,
            })
            .map_err(|_| Status::resource_exhausted("fixture event queue"))?;
        timeout(RPC_LIMIT, reply)
            .await
            .map_err(|_| Status::internal("fixture omitted reply"))?
            .map_err(|_| Status::cancelled("fixture dropped reply"))?
            .committed()
    }
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities::default());
        response.metadata_mut().insert(PIN, self.pin.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn write(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        self.validate_pin(&request)?;
        let mut stream = request.into_inner();
        let frame = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("missing fixture upload"))?;
        if frame.resource_name != name()
            || frame.write_offset != 0
            || !frame.finish_write
            || frame.data != PAYLOAD
            || stream.message().await?.is_some()
        {
            return Err(Status::invalid_argument("unexpected fixture upload"));
        }
        let committed_size = self.scripted(Operation::Upload).await?;
        Ok(Response::new(WriteResponse { committed_size }))
    }

    async fn query_write_status(
        &self,
        request: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        self.validate_pin(&request)?;
        if request.get_ref().resource_name != name() {
            return Err(Status::invalid_argument("unexpected fixture lookup"));
        }
        let committed_size = self.scripted(Operation::Lookup).await?;
        Ok(Response::new(QueryWriteStatusResponse {
            committed_size,
            complete: true,
        }))
    }
}

struct Fixture {
    router: Service,
    _servers: JoinSet<()>,
    client: ByteStreamClient<Channel>,
    calls: mpsc::Receiver<Call>,
    requests: JoinSet<Result<i64, Status>>,
}

impl Fixture {
    async fn start(acks: u8, parallel: bool) -> Self {
        let (sender, calls) = mpsc::channel(8);
        let mut servers = JoinSet::new();
        let mut ports = [0; 3];
        for (member, port) in ports.iter_mut().enumerate() {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            *port = listener.local_addr().unwrap().port();
            let peer = Peer {
                member,
                pin: format!("{:064x}", member + 1).parse().unwrap(),
                calls: sender.clone(),
            };
            servers.spawn(async move {
                Server::builder()
                    .add_service(CapabilitiesServer::new(peer.clone()))
                    .add_service(ByteStreamServer::new(peer))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .expect("serve fixture peer");
            });
        }
        let router = spawn_blocking(move || {
            let root = TestRoot::new().expect("create fixture root");
            let dir = root.store("router").expect("create router directory");
            let mut command = root.router(&dir, 0, &[ports]);
            command.env("FORGE_MIRROR_ACKS", acks.to_string());
            if parallel {
                command.env("FORGE_CLUSTER_PARALLEL", "1");
            }
            root.start(command, START_LIMIT)
                .expect("start fixture router")
        })
        .await
        .expect("fixture router startup task");
        let channel = Endpoint::from_shared(format!("http://{}", router.ready.address))
            .unwrap()
            .connect_timeout(IO_LIMIT)
            .connect()
            .await
            .expect("connect to fixture router");
        Self {
            router,
            _servers: servers,
            client: ByteStreamClient::new(channel),
            calls,
            requests: JoinSet::new(),
        }
    }

    fn request(&mut self, operation: Operation) {
        assert!(
            self.requests.is_empty(),
            "fixture already has a request in flight"
        );
        let mut client = self.client.clone();
        self.requests.spawn(async move {
            match operation {
                Operation::Upload => {
                    let mut request = Request::new(tokio_stream::iter([WriteRequest {
                        resource_name: name(),
                        write_offset: 0,
                        finish_write: true,
                        data: PAYLOAD.to_vec(),
                    }]));
                    request.set_timeout(RPC_LIMIT);
                    Ok(client.write(request).await?.into_inner().committed_size)
                }
                Operation::Lookup => {
                    let mut request = Request::new(QueryWriteStatusRequest {
                        resource_name: name(),
                    });
                    request.set_timeout(RPC_LIMIT);
                    let reply = client.query_write_status(request).await?.into_inner();
                    assert!(
                        reply.complete,
                        "successful lookup reported an incomplete replica set"
                    );
                    Ok(reply.committed_size)
                }
            }
        });
    }

    async fn next(&mut self, operation: Operation) -> Call {
        let call = timeout(IO_LIMIT, self.calls.recv())
            .await
            .expect("expected a replica call")
            .expect("fixture peer listeners exited");
        assert_eq!(call.operation, operation);
        call
    }

    // All expected peers have seen the request before any reply is released.
    // A serial dispatch cannot pass by merely returning the expected status.
    async fn wave<const N: usize>(
        &mut self,
        operation: Operation,
        members: [usize; N],
    ) -> [Call; N] {
        self.request(operation);
        let mut slots: [Option<Call>; 3] = [None, None, None];
        for _ in members {
            let call = self.next(operation).await;
            let member = call.member;
            assert!(
                members.contains(&member),
                "unexpected call to member {member}"
            );
            assert!(
                slots[member].replace(call).is_none(),
                "duplicate call to member {member}"
            );
        }
        members.map(|member| slots[member].take().expect("missing wave member"))
    }

    async fn still_pending(&mut self) {
        let early = timeout(QUIET_WINDOW, self.requests.join_next()).await;
        assert!(
            early.is_err(),
            "router completed before the held reply: {early:?}"
        );
    }

    async fn result(&mut self) -> Result<i64, Status> {
        let result = timeout(IO_LIMIT, self.requests.join_next())
            .await
            .expect("router did not complete")
            .expect("missing request task")
            .expect("request task panicked");
        assert!(
            self.calls.try_recv().is_err(),
            "unexpected additional replica call"
        );
        result
    }

    async fn rejected(&mut self, code: Code) {
        let status = self
            .result()
            .await
            .expect_err("router acknowledged a failed wave");
        assert_eq!(status.code(), code, "{status}");
    }

    async fn finish(self) {
        let mut router = self.router;
        let exit = spawn_blocking(move || router.terminate(IO_LIMIT))
            .await
            .expect("router cleanup task")
            .expect("reap fixture router");
        assert!(exit.status.success(), "{exit:?}");
    }
}

#[tokio::test]
async fn serial_control_rejects_a_short_commit() {
    let mut fixture = Fixture::start(3, false).await;
    fixture.request(Operation::Upload);
    for member in 0..3 {
        let call = fixture.next(Operation::Upload).await;
        assert_eq!(call.member, member);
        call.reply(if member == 2 {
            Reply::Short
        } else {
            Reply::Valid
        });
    }
    fixture.rejected(Code::DataLoss).await;
    fixture.finish().await;
}

#[tokio::test]
async fn two_valid_replies_cannot_hide_a_malformed_third() {
    for acks in [3, 2] {
        let mut fixture = Fixture::start(acks, true).await;
        for operation in [Operation::Upload, Operation::Lookup] {
            let [first, second, last] = fixture.wave(operation, [0, 1, 2]).await;
            first.reply(Reply::Valid);
            second.reply(Reply::Valid);
            fixture.still_pending().await;
            last.reply(Reply::Short);
            fixture.rejected(Code::DataLoss).await;
        }
        let wave = fixture.wave(Operation::Upload, [0, 1, 2]).await;
        for call in wave {
            call.reply(Reply::Valid);
        }
        assert_eq!(
            fixture.result().await.expect("healthy upload after faults"),
            SIZE
        );
        fixture.finish().await;
    }
}

#[tokio::test]
async fn failure_order_cannot_hide_data_loss_or_allow_two_transients() {
    let mut fixture = Fixture::start(2, true).await;
    for operation in [Operation::Upload, Operation::Lookup] {
        let [a, b, wrong] = fixture.wave(operation, [0, 1, 2]).await;
        a.reply(Reply::Valid);
        b.reply(Reply::Valid);
        wrong.reply(Reply::WrongMember);
        fixture.rejected(Code::Unavailable).await;
    }
    // The fatal response is last for an upload and first for a lookup.
    let [transient, valid, corrupt] = fixture.wave(Operation::Upload, [0, 1, 2]).await;
    transient.reply(Reply::Unavailable);
    valid.reply(Reply::Valid);
    fixture.still_pending().await;
    corrupt.reply(Reply::DataLoss);
    fixture.rejected(Code::DataLoss).await;

    let [corrupt, valid, transient] = fixture.wave(Operation::Lookup, [0, 1, 2]).await;
    corrupt.reply(Reply::DataLoss);
    valid.reply(Reply::Valid);
    fixture.still_pending().await;
    transient.reply(Reply::Unavailable);
    fixture.rejected(Code::DataLoss).await;

    for operation in [Operation::Upload, Operation::Lookup] {
        let [first, last, valid] = fixture.wave(operation, [0, 1, 2]).await;
        first.reply(Reply::Unavailable);
        valid.reply(Reply::Valid);
        fixture.still_pending().await;
        last.reply(Reply::Unavailable);
        fixture.rejected(Code::Unavailable).await;
    }
    fixture.finish().await;
}

#[tokio::test]
async fn strict_rejects_one_or_two_transients() {
    let mut fixture = Fixture::start(3, true).await;
    for operation in [Operation::Upload, Operation::Lookup] {
        let [late, second, third] = fixture.wave(operation, [0, 1, 2]).await;
        third.reply(Reply::Valid);
        second.reply(Reply::Valid);
        fixture.still_pending().await;
        late.reply(Reply::Unavailable);
        fixture.rejected(Code::Unavailable).await;

        let [late, valid, transient] = fixture.wave(operation, [0, 1, 2]).await;
        valid.reply(Reply::Valid);
        transient.reply(Reply::Unavailable);
        late.reply(Reply::Unavailable);
        fixture.rejected(Code::Unavailable).await;
    }
    fixture.finish().await;
}

#[tokio::test]
async fn a_cooled_member_consumes_the_only_omission() {
    let mut fixture = Fixture::start(2, true).await;
    let [first, cooling, last] = fixture.wave(Operation::Lookup, [0, 1, 2]).await;
    first.reply(Reply::Valid);
    last.reply(Reply::Valid);
    cooling.reply(Reply::Deadline);
    // The lookup cannot create a repair record, so even two agreeing owners
    // do not confirm the object while the newly cooled member is absent.
    fixture.rejected(Code::NotFound).await;

    for operation in [Operation::Upload, Operation::Lookup] {
        let [valid, corrupt] = fixture.wave(operation, [0, 2]).await;
        valid.reply(Reply::Valid);
        fixture.still_pending().await;
        corrupt.reply(Reply::DataLoss);
        fixture.rejected(Code::DataLoss).await;

        let [valid, transient] = fixture.wave(operation, [0, 2]).await;
        valid.reply(Reply::Valid);
        fixture.still_pending().await;
        transient.reply(Reply::Unavailable);
        fixture.rejected(Code::Unavailable).await;
    }
    fixture.finish().await;
}
