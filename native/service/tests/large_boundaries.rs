//! Independently observe scratch ownership before a finished request reaches EOF.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest, Sha256};
use std::{
    fs, io,
    net::SocketAddr,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::StreamExt;
use tonic::{Code, Request, transport::Channel};
use wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(20);
const FRAME: usize = 64 << 10;
const LARGE: usize = (16 << 20) + 1;
const SMALL: usize = 73;
const END: u64 = SMALL as u64 + (256 << 10) + 1;
type Client = ByteStreamClient<Channel>;

fn owner(root: &TestRoot, dir: &Path, existing: bool) -> (Service, u32) {
    // The shell is replaced by the service monitored by TestRoot. This
    // gives the fixture a PID without inspecting other processes.
    let pid_file = root.path().join("owner.pid");
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .current_dir(root.path())
        .args([
            "-ec",
            "printf '%s\\n' \"$$\" > \"$1\"; shift; exec \"$@\"",
            "large-boundaries",
        ])
        .arg(&pid_file)
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir)
        .arg("0")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", END.to_string());
    if existing {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let service = root.start(command, START).expect("start direct owner");
    let pid: u32 = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(pid > 1);
    (service, pid)
}

fn stop(mut owner: Service) {
    let exit = owner.terminate(START).unwrap();
    assert!(exit.status.success(), "{exit:?}");
}

fn scratch(pid: u32, root: &Path) -> io::Result<Vec<u64>> {
    let mut lengths = Vec::new();
    for entry in fs::read_dir(format!("/proc/{pid}/fd"))? {
        let fd = entry?.path();
        let state = (|| {
            let target = fs::read_link(&fd)?;
            if target.parent() != Some(root) {
                return Ok(None);
            }
            let metadata = fs::metadata(&fd)?;
            Ok::<_, io::Error>(
                (metadata.is_file() && metadata.nlink() == 0).then_some(metadata.len()),
            )
        })();
        match state {
            Ok(Some(size)) => lengths.push(size),
            Ok(None) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    lengths.sort_unstable();
    Ok(lengths)
}

async fn wait_scratch(pid: u32, root: &Path, expected: &[u64]) {
    let mut last = Vec::new();
    timeout(START, async {
        loop {
            last = scratch(pid, root).expect("inspect the fixture owner's scratch descriptors");
            if last == expected {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected scratch lengths {expected:?}, last saw {last:?}"));
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn connect(addr: SocketAddr) -> Client {
    timeout(START, Client::connect(format!("http://{addr}")))
        .await
        .unwrap()
        .unwrap()
}

fn blob(size: usize, byte: u8) -> String {
    let mut hash = Sha256::new();
    let frame = [byte; FRAME];
    for at in (0..size).step_by(FRAME) {
        hash.update(&frame[..FRAME.min(size - at)]);
    }
    format!("blobs/{:x}/{size}", hash.finalize())
}

fn frames(name: String, size: usize, byte: u8) -> impl Iterator<Item = WriteRequest> {
    (0..size).step_by(FRAME).map(move |at| {
        let len = FRAME.min(size - at);
        WriteRequest {
            resource_name: if at == 0 { name.clone() } else { String::new() },
            write_offset: at as i64,
            data: vec![byte; len],
            finish_write: at + len == size,
        }
    })
}

async fn upload(client: &mut Client, name: String, size: usize, byte: u8) {
    let reply = timeout(
        RPC,
        client.write(request(tokio_stream::iter(frames(name, size, byte)))),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reply.into_inner().committed_size, size as i64);
}

async fn query(client: &mut Client, name: &str, expected: Option<usize>) {
    let reply = timeout(
        RPC,
        client.query_write_status(request(QueryWriteStatusRequest {
            resource_name: name.into(),
        })),
    )
    .await
    .unwrap();
    if let Some(size) = expected {
        let reply = reply.unwrap().into_inner();
        assert!(reply.complete);
        assert_eq!(reply.committed_size, size as i64);
    } else {
        assert_eq!(reply.unwrap_err().code(), Code::NotFound);
    }
}

async fn verify(client: &mut Client, name: &str, size: usize, byte: u8) {
    timeout(RPC, async {
        let mut stream = client
            .read(request(ReadRequest {
                resource_name: name.into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let mut seen = 0;
        while let Some(frame) = stream.message().await.unwrap() {
            assert!(!frame.data.is_empty() && frame.data.iter().all(|&value| value == byte));
            seen += frame.data.len();
            assert!(seen <= size);
        }
        assert_eq!(seen, size);
    })
    .await
    .expect("verified read deadline");
}

async fn held_finish(owner: SocketAddr, name: String) -> JoinSet<bool> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = listener.local_addr().unwrap();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut backend = TcpStream::connect(owner).await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut backend).await;
        false
    });
    tasks.spawn(async move {
        let body = tokio_stream::iter(frames(name, LARGE, 7)).chain(tokio_stream::pending());
        connect(relay).await.write(request(body)).await.is_ok()
    });
    tasks
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reset_after_complete_scratch_and_before_eof_never_publishes() {
    let root = TestRoot::new().unwrap();
    let dir: PathBuf = root.store("boundary").unwrap().canonicalize().unwrap();
    let segment = dir.join("payload.v1.seg");
    let small = blob(SMALL, 11);
    let large = blob(LARGE, 7);
    let name = format!("uploads/staged/{large}");
    let (service, pid) = owner(&root, &dir, false);
    let addr = service.ready.address.into();
    let mut control = connect(addr).await;
    upload(&mut control, format!("uploads/small/{small}"), SMALL, 11).await;
    wait_scratch(pid, &dir, &[]).await;

    let mut held = held_finish(addr, name.clone()).await;
    wait_scratch(pid, &dir, &[LARGE as u64]).await;
    query(&mut control, &name, None).await;
    assert_eq!(fs::read(&segment).unwrap(), [11; SMALL]);
    assert!(
        held.try_join_next().is_none(),
        "held upload or relay exited early"
    );
    // Abort the relay too, so the owner sees a broken transport rather than
    // a clean request EOF if the gRPC client's body handling changes.
    held.abort_all();
    while let Some(result) = held.join_next().await {
        match result {
            Ok(acknowledged) => assert!(!acknowledged, "owner acknowledged without request EOF"),
            Err(error) => assert!(error.is_cancelled(), "{error}"),
        }
    }
    wait_scratch(pid, &dir, &[]).await;
    query(&mut control, &name, None).await;
    assert_eq!(fs::read(&segment).unwrap(), [11; SMALL]);
    drop(control);
    stop(service);

    let (service, pid) = owner(&root, &dir, true);
    let mut control = connect(service.ready.address.into()).await;
    query(&mut control, &name, None).await;
    assert_eq!(fs::read(&segment).unwrap(), [11; SMALL]);
    upload(&mut control, name.clone(), LARGE, 7).await;
    wait_scratch(pid, &dir, &[]).await;
    query(&mut control, &name, Some(LARGE)).await;
    assert_eq!(segment.metadata().unwrap().len(), END);
    drop(control);
    stop(service);

    let (service, pid) = owner(&root, &dir, true);
    let mut control = connect(service.ready.address.into()).await;
    query(&mut control, &name, Some(LARGE)).await;
    verify(&mut control, &small, SMALL, 11).await;
    verify(&mut control, &large, LARGE, 7).await;
    assert_eq!(segment.metadata().unwrap().len(), END);
    wait_scratch(pid, &dir, &[]).await;
    drop(control);
    stop(service);
}
