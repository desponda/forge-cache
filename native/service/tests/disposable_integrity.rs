//! A disposable router may treat an absent pinned owner as a cache miss.
//! Owner replies still need the same integrity checks as mirrored reads.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod cli_process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "cluster_contract/wire_client.rs"]
mod wire_client;

use prost::bytes::Bytes;
use std::{
    net::Ipv4Addr,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpSocket, TcpStream},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status, Streaming,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::{Endpoint, Server},
};
use wire::{
    build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, ServerCapabilities,
        capabilities_client::CapabilitiesClient,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, ReadResponse, WriteRequest,
        WriteResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use wire_client::{Blob, Client, action_result, digest};

const RPC: Duration = Duration::from_secs(8);
const START: Duration = Duration::from_secs(12);
const PIN: &str = "x-forge-static-replica-v1";
const DATA: &[u8] = b"disposable owner canary";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reply {
    Exact,
    Missing,
    RemoteUnavailable,
    WrongMember,
    Unauthorized,
    Saturated,
    Short,
    Corrupt,
    LateMissing,
    LateUnavailable,
}

#[derive(Clone)]
struct Peer {
    pin: MetadataValue<Ascii>,
    other_pin: MetadataValue<Ascii>,
    capabilities: ServerCapabilities,
    name: String,
    script: Arc<Mutex<(Reply, usize)>>,
}

#[tonic::async_trait]
impl Capabilities for Peer {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut reply = Response::new(self.capabilities.clone());
        let pin = if self.script.lock().unwrap().0 == Reply::WrongMember {
            &self.other_pin
        } else {
            &self.pin
        };
        reply.metadata_mut().insert(PIN, pin.clone());
        Ok(reply)
    }
}

#[tonic::async_trait]
impl ByteStream for Peer {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        let headers = request.metadata().get_all(PIN);
        let mut pins = headers.iter();
        assert_eq!(
            pins.next(),
            Some(&self.pin),
            "must use the enrolled identity"
        );
        assert!(pins.next().is_none(), "unexpected second identity");
        let query = request.into_inner();
        assert_eq!(query.resource_name, self.name);
        assert_eq!((query.read_offset, query.read_limit), (0, 0));

        let reply = {
            let mut script = self.script.lock().unwrap();
            script.1 += 1;
            script.0
        };
        // A real owner on the same port with a different identity declines
        // the original pin before sending any object data.
        let frame = |data: &'static [u8]| {
            Ok(ReadResponse {
                data: Bytes::from_static(data),
            })
        };
        let frames = match reply {
            Reply::Exact => vec![frame(DATA)],
            Reply::Missing => return Err(Status::not_found("fixture object absent")),
            Reply::RemoteUnavailable => return Err(Status::unavailable("owner unavailable")),
            Reply::WrongMember => return Err(Status::unavailable("wrong storage member")),
            Reply::Unauthorized => {
                return Err(Status::permission_denied("fixture owner denied read"));
            }
            Reply::Saturated => return Err(Status::resource_exhausted("fixture owner saturated")),
            Reply::Short => vec![frame(&DATA[..1])],
            Reply::Corrupt => vec![Ok(ReadResponse {
                data: vec![0; DATA.len()].into(),
            })],
            Reply::LateMissing => vec![
                frame(&DATA[..1]),
                Err(Status::not_found("late fixture miss")),
            ],
            Reply::LateUnavailable => vec![
                frame(&DATA[..1]),
                Err(Status::unavailable("owner unavailable")),
            ],
        };
        Ok(Response::new(Box::pin(tokio_stream::iter(frames))))
    }

    async fn write(
        &self,
        _: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<WriteResponse>, Status> {
        Err(Status::unimplemented("fixture does not accept uploads"))
    }

    async fn query_write_status(
        &self,
        _: Request<QueryWriteStatusRequest>,
    ) -> Result<Response<QueryWriteStatusResponse>, Status> {
        Err(Status::unimplemented("fixture has no uploads"))
    }
}

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear();
    command
}

fn run(command: &mut Command) -> String {
    let output = cli_process::output(command, START, 4096).expect("bounded fixture command");
    assert!(output.status.success(), "{command:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn router(root: &TestRoot, actions: &Path) -> Service {
    let mut command = cli();
    command.arg("disposable-router").arg(actions).arg("0");
    root.start(command, START)
        .expect("disposable router readiness")
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

fn refusal<T: std::fmt::Debug>(result: Result<T, Status>, expected: Code) {
    let status = result.expect_err("owner failure must refuse the request");
    assert_eq!(status.code(), expected, "{status}");
}

async fn witness_late_missing(port: u16, peer: &Peer) {
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
        .unwrap()
        .connect_lazy();
    timeout(RPC, async {
        let mut request = Request::new(ReadRequest {
            resource_name: peer.name.clone(),
            ..Default::default()
        });
        request.metadata_mut().insert(PIN, peer.pin.clone());
        let mut input = ByteStreamClient::new(channel)
            .read(request)
            .await
            .unwrap()
            .into_inner();
        assert_eq!(input.message().await.unwrap().unwrap().data, &DATA[..1]);
        assert_eq!(input.message().await.unwrap_err().code(), Code::NotFound);
    })
    .await
    .expect("late miss fixture deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_confirmed_absence_becomes_a_disposable_read_miss() {
    let root = TestRoot::new().unwrap();
    let owner_dir = root.store("owner").unwrap();
    let actions = root.store("router").unwrap();
    let pin = run(cli().arg("prepare-member").arg(&owner_dir));
    let pin = pin.trim();
    assert_eq!(pin.len(), 64);
    let other_pin = if pin == "ab".repeat(32) {
        "cd".repeat(32)
    } else {
        "ab".repeat(32)
    };
    let owner = root
        .start(
            {
                let mut command = root.owner(&owner_dir, 0);
                command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
                command
            },
            START,
        )
        .unwrap();
    let address = owner.ready.address;
    let port = address.port();
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let capabilities = timeout(
        RPC,
        CapabilitiesClient::new(channel).get_capabilities(GetCapabilitiesRequest::default()),
    )
    .await
    .expect("real owner's capability deadline")
    .expect("prepared owner's capabilities");
    let enrolled_pin = capabilities
        .metadata()
        .get(PIN)
        .expect("prepared owner pin")
        .clone();
    assert_eq!(enrolled_pin.to_str().unwrap(), pin);
    let capabilities = capabilities.into_inner();
    run(cli()
        .arg("disposable-init")
        .arg(&actions)
        .arg(port.to_string()));

    let blob = Blob::new(DATA);
    let old = digest(b"published action");
    let refused = digest(b"action with unavailable dependency");
    let output = action_result(&[&blob], None);
    let online = router(&root, &actions);
    let client = Client::new(&online);
    assert_eq!(client.upload(&blob).await.unwrap(), DATA.len() as i64);
    assert_eq!(client.update(&old, &output).await.unwrap(), output);
    assert_eq!(client.action(&old).await.unwrap(), output);
    drop(client);
    stop(online);
    stop(owner);

    // Reserve the port without listening. Binding with reuse first tolerates
    // the real owner's TIME_WAIT, and keeping this socket excludes a racer.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, port).into()).unwrap();
    socket.set_reuseaddr(false).unwrap();
    let error = timeout(RPC, TcpStream::connect(address))
        .await
        .expect("offline control deadline")
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    let offline = router(&root, &actions);
    let client = Client::new(&offline);
    client.stream(&blob, 0, 0, Code::NotFound).await;
    client.missing(&[&blob], &[&blob]).await;
    refusal(client.action(&old).await, Code::NotFound);
    refusal(client.upload(&blob).await, Code::Unavailable);
    drop(client);
    stop(offline);

    let key = digest(DATA);
    let peer = Peer {
        pin: enrolled_pin,
        other_pin: other_pin.parse().unwrap(),
        capabilities,
        name: format!("blobs/{}/{}", key.hash, key.size_bytes),
        script: Arc::new(Mutex::new((Reply::Exact, 0))),
    };
    socket.set_reuseaddr(true).unwrap();
    let listener = TcpListenerStream::new(socket.listen(16).unwrap());
    let server = tokio::spawn(
        Server::builder()
            .add_service(CapabilitiesServer::new(peer.clone()))
            .add_service(ByteStreamServer::new(peer.clone()))
            .serve_with_incoming(listener),
    );
    let routed = router(&root, &actions);
    let client = Client::new(&routed);
    for (reply, code) in [
        (Reply::Missing, Code::NotFound),
        (Reply::RemoteUnavailable, Code::Unavailable),
        (Reply::WrongMember, Code::Unavailable),
        (Reply::Unauthorized, Code::PermissionDenied),
        (Reply::Saturated, Code::ResourceExhausted),
        (Reply::Short, Code::DataLoss),
        (Reply::Corrupt, Code::DataLoss),
        (Reply::LateMissing, Code::DataLoss),
        (Reply::LateUnavailable, Code::Unavailable),
    ] {
        *peer.script.lock().unwrap() = (reply, 0);
        if reply == Reply::LateMissing {
            witness_late_missing(port, &peer).await;
            assert_eq!(*peer.script.lock().unwrap(), (reply, 1));
            peer.script.lock().unwrap().1 = 0;
        }
        client.stream(&blob, 0, 0, code).await;
        refusal(client.action(&old).await, code);
        let publication_code = if code == Code::NotFound {
            Code::FailedPrecondition
        } else {
            code
        };
        refusal(client.update(&refused, &output).await, publication_code);
        assert_eq!(
            *peer.script.lock().unwrap(),
            (reply, 3),
            "one owner read per request"
        );
    }
    *peer.script.lock().unwrap() = (Reply::Exact, 0);
    client.stream(&blob, 0, 0, Code::Ok).await;
    assert_eq!(client.action(&old).await.unwrap(), output);
    refusal(client.action(&refused).await, Code::NotFound);
    assert_eq!(*peer.script.lock().unwrap(), (Reply::Exact, 2));
    drop(client);
    stop(routed);
    server.abort();
    assert!(
        timeout(RPC, server)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
}
