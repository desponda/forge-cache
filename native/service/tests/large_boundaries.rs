//! Independently observe scratch ownership before a finished request reaches EOF.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
mod support;

#[path = "large_boundaries/damaged_repeat.rs"]
mod damaged_repeat;
#[path = "large_boundaries/repeat.rs"]
mod repeat;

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
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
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

fn owner(root: &TestRoot, dir: &Path, existing: bool, quota: u64) -> (Service, u32) {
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
        .env("FORGE_MAX_BYTES", quota.to_string());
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
    let (service, pid) = owner(&root, &dir, false, END);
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

    let (service, pid) = owner(&root, &dir, true, END);
    let mut control = connect(service.ready.address.into()).await;
    query(&mut control, &name, None).await;
    assert_eq!(fs::read(&segment).unwrap(), [11; SMALL]);
    upload(&mut control, name.clone(), LARGE, 7).await;
    wait_scratch(pid, &dir, &[]).await;
    query(&mut control, &name, Some(LARGE)).await;
    assert_eq!(segment.metadata().unwrap().len(), END);
    drop(control);
    stop(service);

    let (service, pid) = owner(&root, &dir, true, END);
    let mut control = connect(service.ready.address.into()).await;
    query(&mut control, &name, Some(LARGE)).await;
    verify(&mut control, &small, SMALL, 11).await;
    verify(&mut control, &large, LARGE, 7).await;
    assert_eq!(segment.metadata().unwrap().len(), END);
    wait_scratch(pid, &dir, &[]).await;
    drop(control);
    stop(service);
}

fn stage_upload(
    writes: &mut JoinSet<(usize, Result<i64, tonic::Status>)>,
    mut client: Client,
    name: String,
    size: usize,
    prefix_frames: usize,
) -> mpsc::Sender<WriteRequest> {
    let (eof, gate) = mpsc::channel(1);
    let prefix = frames(name, size, 7).take(prefix_frames);
    let body = tokio_stream::iter(prefix).chain(ReceiverStream::new(gate));
    writes.spawn(async move {
        let reply = client
            .write(request(body))
            .await
            .map(|reply| reply.into_inner().committed_size);
        (size, reply)
    });
    eof
}

async fn missing(client: &mut Client, upload: &str, blob: &str) {
    query(client, upload, None).await;
    let error = timeout(
        RPC,
        client.read(request(ReadRequest {
            resource_name: blob.into(),
            ..Default::default()
        })),
    )
    .await
    .expect("missing read deadline")
    .expect_err("staged bytes produced a false CAS hit");
    assert_eq!(error.code(), Code::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_with_two_large_stages_preserves_only_acknowledged_manifests() {
    // These three objects share the 256 KiB extent. Their 1, 2 and 3-byte
    // suffixes are distinct. Quota permits exactly the committed union.
    let sizes = [LARGE, LARGE + 1, LARGE + 2];
    let quota = (256 << 10) + 1 + 2 + 3;
    let [prior, complete, partial] = sizes.map(|size| blob(size, 7));
    let upload_name = |name: &str| format!("uploads/abrupt/{name}");
    let [prior_upload, complete_upload, partial_upload] =
        [&prior, &complete, &partial].map(|name| upload_name(name));
    let root = TestRoot::new().unwrap();
    let dir = root
        .store("abrupt-staging")
        .unwrap()
        .canonicalize()
        .unwrap();
    let segment = dir.join("payload.v1.seg");
    let index = dir.join("index.large.v1.redb");
    let file_pair = || {
        [&segment, &index].map(|path| {
            let metadata = path.metadata().unwrap();
            (metadata.dev(), metadata.ino())
        })
    };
    let segment_len = || segment.metadata().unwrap().len();

    let (mut service, pid) = owner(&root, &dir, false, quota);
    let address = service.ready.address.into();
    let mut control = connect(address).await;
    upload(&mut control, prior_upload.clone(), sizes[0], 7).await;
    wait_scratch(pid, &dir, &[]).await;
    let files = file_pair();
    let committed = (256 << 10) + 1;
    assert_eq!(segment_len(), committed);

    let mut writes = JoinSet::new();
    let hold_complete = stage_upload(
        &mut writes,
        connect(address).await,
        complete_upload.clone(),
        sizes[1],
        sizes[1].div_ceil(FRAME),
    );
    let hold_partial = stage_upload(
        &mut writes,
        connect(address).await,
        partial_upload.clone(),
        sizes[2],
        3,
    );
    // One stream supplied finish_write and every byte but no request EOF.
    // The second supplied neither the whole body nor finish_write.
    wait_scratch(pid, &dir, &[(3 * FRAME) as u64, sizes[1] as u64]).await;
    missing(&mut control, &complete_upload, &complete).await;
    missing(&mut control, &partial_upload, &partial).await;
    assert_eq!(segment_len(), committed);
    assert!(
        writes.try_join_next().is_none(),
        "a staged request ended before the kill"
    );
    let exit = service
        .crash(START)
        .expect("kill and reap the serving owner");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    timeout(RPC, async {
        for _ in 0..2 {
            let (_, reply) = writes.join_next().await.unwrap().unwrap();
            assert!(reply.is_err(), "interrupted upload acknowledged");
        }
    })
    .await
    .expect("both requests must end after SIGKILL");
    drop((hold_complete, hold_partial, control));
    assert_eq!(segment_len(), committed);

    let (mut service, pid) = owner(&root, &dir, true, quota);
    assert_eq!(file_pair(), files);
    assert_eq!(segment_len(), committed);
    wait_scratch(pid, &dir, &[]).await;
    let address = service.ready.address.into();
    let mut control = connect(address).await;
    query(&mut control, &prior_upload, Some(sizes[0])).await;
    verify(&mut control, &prior, sizes[0], 7).await;
    missing(&mut control, &complete_upload, &complete).await;
    missing(&mut control, &partial_upload, &partial).await;

    // Prove both staging slots work on the restarted process before sending
    // EOF. The same upload names replay from offset zero.
    let mut holds = Vec::new();
    for (name, size) in [
        (complete_upload.clone(), sizes[1]),
        (partial_upload.clone(), sizes[2]),
    ] {
        holds.push(stage_upload(
            &mut writes,
            connect(address).await,
            name,
            size,
            size.div_ceil(FRAME),
        ));
    }
    wait_scratch(pid, &dir, &[sizes[1] as u64, sizes[2] as u64]).await;
    assert_eq!(segment_len(), committed);
    drop(holds);
    let mut acknowledged = timeout(RPC, async {
        let mut counts = [0; 2];
        for count in &mut counts {
            let (size, reply) = writes.join_next().await.unwrap().unwrap();
            assert_eq!(reply.expect("acknowledge replay"), size as i64);
            *count = size;
        }
        counts
    })
    .await
    .expect("retry acknowledgements deadline");
    acknowledged.sort_unstable();
    assert_eq!(acknowledged, sizes[1..]);

    // A second SIGKILL after both ACKs crosses the publication boundary
    // without giving the server any opportunity for graceful shutdown.
    let exit = service.crash(START).expect("kill the acknowledged owner");
    assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
    drop(control);
    let (service, pid) = owner(&root, &dir, true, quota);
    assert_eq!(file_pair(), files);
    assert_eq!(segment_len(), quota);
    let mut control = connect(service.ready.address.into()).await;
    for ((name, upload), size) in [
        (prior, prior_upload),
        (complete, complete_upload),
        (partial, partial_upload),
    ]
    .into_iter()
    .zip(sizes)
    {
        query(&mut control, &upload, Some(size)).await;
        verify(&mut control, &name, size, 7).await;
    }
    wait_scratch(pid, &dir, &[]).await;
    drop(control);
    stop(service);
}
