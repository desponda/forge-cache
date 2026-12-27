//! A read accepted after cutover cannot join an older route's pending miss.
use super::*;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    convert::Infallible,
    net::{Ipv4Addr, SocketAddrV4},
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener as AsyncListener, sync::oneshot, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Status,
    body::Body,
    codegen::http,
    transport::{Channel, Endpoint, Server},
};
use tower::{ServiceExt, service_fn};
use wire::google::bytestream::{ReadRequest, byte_stream_client::ByteStreamClient};

const READ: &str = "/google.bytestream.ByteStream/Read";
const REPLICA: &str = "x-forge-static-replica-v1";

struct Gate {
    port: u16,
    arrived: oneshot::Receiver<()>,
    release: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Gate {
    async fn start(owner: SocketAddrV4, pin: String) -> Self {
        let listener = AsyncListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = Endpoint::from_shared(format!("http://{owner}"))
            .unwrap()
            .connect_timeout(RPC);
        let (notify, arrived) = oneshot::channel();
        let (release, hold) = oneshot::channel();
        let gate = Arc::new(Mutex::new(Some((notify, hold))));
        let proxy = service_fn(move |request: http::Request<Body>| {
            let read = request.uri().path() == READ;
            if read {
                assert_eq!(request.headers()[REPLICA].to_str().unwrap(), pin);
            }
            let hold = if read {
                gate.lock().unwrap().take()
            } else {
                None
            };
            let endpoint = endpoint.clone();
            async move {
                let reply = endpoint.connect_lazy().oneshot(request).await.unwrap();
                if let Some((notify, hold)) = hold {
                    assert_eq!(reply.headers()["grpc-status"], "5");
                    notify.send(()).unwrap();
                    if !matches!(timeout(RPC, hold).await, Ok(Ok(()))) {
                        return Ok::<_, Infallible>(
                            Status::unavailable("fixture did not release old read").into_http(),
                        );
                    }
                }
                Ok(reply)
            }
        });
        let task = tokio::spawn(async move {
            Server::builder()
                .serve_with_incoming(proxy, TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        Self {
            port,
            arrived,
            release: Some(release),
            task,
        }
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn read(channel: Channel, name: &str, size: usize) -> Result<Vec<u8>, Status> {
    let mut wire = ByteStreamClient::new(channel);
    let mut request = Request::new(ReadRequest {
        resource_name: name.into(),
        ..Default::default()
    });
    request.set_timeout(RPC);
    let mut stream = wire.read(request).await?.into_inner();
    let mut bytes = Vec::with_capacity(size);
    while let Some(frame) = stream.message().await? {
        assert!(!frame.data.is_empty() && bytes.len() + frame.data.len() <= size);
        bytes.extend_from_slice(&frame.data);
    }
    Ok(bytes)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_edge_does_not_share_an_old_phase_miss_after_upload_ack() {
    timeout(Duration::from_secs(45), exercise())
        .await
        .expect("live RAM read overlap deadline");
}

async fn exercise() {
    let root = TestRoot::new().unwrap();
    let layout = root.path().join("layout");
    let state = root.path().join("live");
    let [base_dir, added_dir, a, b] =
        ["base", "added", "action-a", "action-b"].map(|name| root.store(name).unwrap());
    let [base_pin, added_pin] = [&base_dir, &added_dir].map(|dir| prepare(dir));
    let action_pins = [&a, &b].map(|dir| prepare(dir));
    let [old_socket, added_socket, a_socket, b_socket] = restart_ports::reserve().unwrap();
    let base = owner(&root, &base_dir, restart_ports::release(old_socket));
    let port = restart_ports::release(added_socket);
    let added = owner(&root, &added_dir, port);
    let mut gate = Gate::start(base.ready.address, base_pin.clone()).await;
    let action_ports = [&a_socket, &b_socket].map(|socket| socket.local_addr().unwrap().port());
    setup(
        command()
            .arg("disposable-layout")
            .arg(&layout)
            .arg(format!("{}={base_pin}", gate.port))
            .arg(member_list(action_ports, &action_pins)),
    );
    let cli = |verb| fleet_command(verb, &layout, &state);
    setup(&mut cli("init"));
    let mut start = cli("edge");
    start
        .arg("0")
        .env("FORGE_FRONTEND_RAM_BYTES", "65536")
        .env("FORGE_FRONTEND_RAM_COALESCE", "1");
    let edge = root
        .start(start, START)
        .expect("live edge with coalescing enabled");

    let blob = Blob::new(b"live inflight post-activation write 1");
    let placement = placement_oracle::Placement::initial(1)
        .unwrap()
        .append(1)
        .unwrap();
    assert_eq!(placement.route(&Sha256::digest(&blob.data).into()), 1);
    let id = digest(&blob.data);
    let name = format!("blobs/{}/{}", id.hash, id.size_bytes);
    let channel = Endpoint::from_shared(format!("http://{}", edge.ready.address))
        .unwrap()
        .connect_timeout(RPC)
        .connect_lazy();
    let first = read(channel.clone(), &name, blob.data.len());
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("old read completed before gate: {result:?}"),
        arrived = timeout(RPC, &mut gate.arrived) => arrived.unwrap().unwrap(),
    }

    let prepared: Value =
        serde_json::from_str(&setup(cli("prepare").arg(format!("{port}={added_pin}")))).unwrap();
    assert_eq!(prepared["phase"], "prepared");
    let active: Value = serde_json::from_str(&setup(
        cli("activate").arg(prepared["stage_sha256"].as_str().unwrap()),
    ))
    .unwrap();
    assert_eq!(active["phase"], "active");
    assert_eq!(active["stage_sha256"], prepared["stage_sha256"]);
    let client = Client::new(&edge);
    assert_eq!(client.upload(&blob).await.unwrap(), id.size_bytes);
    Client::new(&added).read(&[&blob], &[Code::Ok]).await;

    let second = read(channel, &name, blob.data.len());
    tokio::pin!(second);
    // A correct edge can complete this read while the old route is held.
    // On failure, open the gate and record both results from the same RPCs.
    let early = timeout(Duration::from_secs(2), &mut second).await;
    gate.release
        .take()
        .unwrap()
        .send(())
        .expect("old read is still held");
    let old = timeout(RPC, &mut first).await.unwrap();
    let new = match early {
        Ok(result) => result,
        Err(_) => timeout(RPC, &mut second).await.unwrap(),
    };
    assert_eq!(old.unwrap_err().code(), Code::NotFound);
    assert_eq!(
        new.expect("post-ack read inherited the old miss"),
        blob.data
    );

    for service in [edge, added, base] {
        stop(service);
    }
}
