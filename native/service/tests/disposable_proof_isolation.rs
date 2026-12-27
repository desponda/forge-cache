//! A held CAS proof on one edge must leave its action shard available to another.
#![cfg(target_os = "linux")]
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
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
    net::{Ipv4Addr, TcpListener as PortReservation},
    os::unix::process::ExitStatusExt as _,
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Response, Status,
    codegen::BoxStream,
    metadata::{Ascii, MetadataValue},
    transport::Server,
};
use wire::{
    build::bazel::remote::execution::v2::{
        CacheCapabilities, Digest, GetCapabilitiesRequest, ServerCapabilities,
        capabilities_server::{Capabilities, CapabilitiesServer},
    },
    google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use wire_client::{Blob, Client, action_result, digest};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(6);
const PIN_HEADER: &str = "x-forge-static-replica-v1";
const CAS_PIN: &str = "1111111111111111111111111111111111111111111111111111111111111111";

struct ReadCall {
    query: ReadRequest,
    reply: oneshot::Sender<Result<Bytes, Status>>,
}

impl ReadCall {
    async fn next(calls: &mut mpsc::Receiver<Self>, expected: &Blob) -> Self {
        let call = timeout(RPC, calls.recv())
            .await
            .expect("expected a fresh CAS proof")
            .expect("scripted CAS stopped");
        let id = digest(&expected.data);
        assert_eq!(
            call.query.resource_name,
            format!("blobs/{}/{}", id.hash, id.size_bytes)
        );
        assert_eq!((call.query.read_offset, call.query.read_limit), (0, 0));
        call
    }

    fn serve(self, blob: &Blob) {
        self.reply
            .send(Ok(Bytes::copy_from_slice(&blob.data)))
            .expect("live proof request");
    }

    fn miss(self) {
        self.reply
            .send(Err(Status::not_found("fixture output withdrawn")))
            .expect("live proof request");
    }
}

#[derive(Clone)]
struct Cas {
    pin: MetadataValue<Ascii>,
    calls: mpsc::Sender<ReadCall>,
}

#[tonic::async_trait]
impl Capabilities for Cas {
    async fn get_capabilities(
        &self,
        _: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<ServerCapabilities>, Status> {
        let mut response = Response::new(ServerCapabilities {
            cache_capabilities: Some(CacheCapabilities {
                digest_functions: vec![1],
                max_batch_total_size_bytes: 3 << 20,
                max_cas_blob_size_bytes: 16 << 20,
                ..Default::default()
            }),
            ..Default::default()
        });
        response.metadata_mut().insert(PIN_HEADER, self.pin.clone());
        Ok(response)
    }
}

#[tonic::async_trait]
impl ByteStream for Cas {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<BoxStream<ReadResponse>>, Status> {
        if request.metadata().get(PIN_HEADER) != Some(&self.pin) {
            return Err(Status::failed_precondition("incorrect fixture CAS pin"));
        }
        let (reply, control) = oneshot::channel();
        self.calls
            .try_send(ReadCall {
                query: request.into_inner(),
                reply,
            })
            .map_err(|_| Status::resource_exhausted("fixture CAS call queue full"))?;
        let data = timeout(RPC, control)
            .await
            .map_err(|_| Status::deadline_exceeded("fixture reply deadline"))?
            .map_err(|_| Status::cancelled("fixture dropped read"))??;
        Ok(Response::new(Box::pin(tokio_stream::iter([Ok(
            ReadResponse { data },
        )]))))
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn setup(command: &mut Command) -> String {
    let result = process::output(command, START, 4096).expect("bounded setup command");
    assert!(result.status.success(), "{command:?}: {result:?}");
    String::from_utf8(result.stdout).unwrap()
}

fn authority(root: &TestRoot, layout: &Path, port: u16, dir: &Path) -> Service {
    let mut start = command();
    start
        .arg("disposable-actions")
        .arg(layout)
        .arg(port.to_string())
        .arg(dir);
    let service = root.start(start, START).expect("bound action shard");
    assert_eq!(service.ready.address.port(), port);
    service
}

fn edge(root: &TestRoot, layout: &Path) -> Service {
    let mut start = command();
    start.arg("disposable-edge").arg(layout).arg("0");
    root.start(start, START).expect("disposable edge")
}

fn stop(mut node: Service) {
    let exit = node.terminate(START).expect("stop and reap node");
    assert!(exit.status.success(), "{exit:?}");
}

fn key_on_first_slot(label: &str) -> Digest {
    // For two slots, little-endian prefix modulo two uses the low bit of byte zero.
    (0..128)
        .map(|nonce| digest(format!("{label} {nonce}").as_bytes()))
        .find(|key| u8::from_str_radix(&key.hash[..2], 16).unwrap() % 2 == 0)
        .expect("fixture action slot")
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let dirs = ["ac-left", "ac-right"].map(|name| root.store(name).unwrap());
    let pins = dirs
        .each_ref()
        .map(|dir| setup(command().arg("prepare-member").arg(dir)));
    let [first, second] =
        std::array::from_fn(|_| PortReservation::bind((Ipv4Addr::LOCALHOST, 0)).unwrap());
    let ports = [&first, &second].map(|socket| socket.local_addr().unwrap().port());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let cas_port = listener.local_addr().unwrap().port();
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(format!("{cas_port}={CAS_PIN}"))
            .arg(format!(
                "{}={},{}={}",
                ports[0],
                pins[0].strip_suffix('\n').unwrap(),
                ports[1],
                pins[1].strip_suffix('\n').unwrap()
            )),
    );
    for (port, dir) in ports.into_iter().zip(&dirs) {
        setup(
            command()
                .arg("disposable-bind")
                .arg(&layout)
                .arg(port.to_string())
                .arg(dir),
        );
    }

    let (send, mut calls) = mpsc::channel(4);
    let cas = Cas {
        pin: CAS_PIN.parse().unwrap(),
        calls: send,
    };
    let mut servers = JoinSet::new();
    servers.spawn(async move {
        Server::builder()
            .add_service(CapabilitiesServer::new(cas.clone()))
            .add_service(ByteStreamServer::new(cas))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    drop(first);
    let mut shard = authority(&root, &layout, ports[0], &dirs[0]);
    drop(second);
    let other = authority(&root, &layout, ports[1], &dirs[1]);
    let edge_a = edge(&root, &layout);
    let edge_b = edge(&root, &layout);
    let a = Client::new(&edge_a);
    let b = Client::new(&edge_b);

    let old_key = key_on_first_slot("held action");
    let new_key = key_on_first_slot("independent publication");
    assert_ne!(old_key.hash, new_key.hash);
    let old_blob = Blob::new(b"held output");
    let new_blob = Blob::new(b"independent output");
    let old_result = action_result(&[&old_blob], None);
    let new_result = action_result(&[&new_blob], None);
    let (seed, ()) = tokio::join!(a.update(&old_key, &old_result), async {
        ReadCall::next(&mut calls, &old_blob).await.serve(&old_blob);
    });
    assert_eq!(seed.unwrap(), old_result);

    let held = b.action(&old_key);
    tokio::pin!(held);
    let gate = tokio::select! {
        biased;
        reply = &mut held => panic!("lookup returned before requesting CAS proof: {reply:?}"),
        call = ReadCall::next(&mut calls, &old_blob) => call,
    };
    // Arrival at CAS establishes that B already has the old action record.
    // Keep that read open while A publishes and verifies a separate record on
    // the same shard. A timeout or any response from B fails this overlap.
    tokio::select! {
        biased;
        reply = &mut held => panic!("held lookup ended before A completed: {reply:?}"),
        () = async {
            let (updated, ()) = tokio::join!(a.update(&new_key, &new_result), async {
                ReadCall::next(&mut calls, &new_blob).await.serve(&new_blob);
            });
            assert_eq!(updated.unwrap(), new_result);
            let (hit, ()) = tokio::join!(a.action(&new_key), async {
                ReadCall::next(&mut calls, &new_blob).await.serve(&new_blob);
            });
            assert_eq!(hit.unwrap(), new_result);
        } => {}
    }
    gate.serve(&old_blob);
    assert_eq!(held.await.unwrap(), old_result);

    // A second lookup of the same record must ask the owner again. Even a
    // just-completed valid proof cannot turn a newly absent output into a hit.
    let (absent, ()) = tokio::join!(b.action(&old_key), async {
        ReadCall::next(&mut calls, &old_blob).await.miss();
    });
    assert_eq!(absent.unwrap_err().code(), Code::NotFound);

    // Confirm durability on the same bound directory using a cold edge.
    let exit = shard.crash(START).expect("kill and reap action shard");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    let reopened = authority(&root, &layout, ports[0], &dirs[0]);
    let cold = edge(&root, &layout);
    let cold_client = Client::new(&cold);
    let (hit, ()) = tokio::join!(cold_client.action(&new_key), async {
        ReadCall::next(&mut calls, &new_blob).await.serve(&new_blob);
    });
    assert_eq!(hit.unwrap(), new_result);

    for service in [edge_a, edge_b, cold, reopened, other] {
        stop(service);
    }
    servers.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disposable_proof_does_not_hold_action_shard() {
    timeout(Duration::from_secs(90), exercise())
        .await
        .expect("proof isolation fixture deadline");
}
