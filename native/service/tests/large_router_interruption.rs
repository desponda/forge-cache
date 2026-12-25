//! The last strict replica dies while staging a routed large upload.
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

use rustix::process::Signal;
use sha2::{Digest, Sha256};
use std::{
    fs, io,
    net::SocketAddrV4,
    os::unix::{fs::MetadataExt, process::ExitStatusExt},
    path::Path,
    process::Command,
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::time::{sleep, timeout};
use tokio_stream::StreamExt;
use tonic::{
    Code, Request, Status,
    transport::{Channel, Endpoint},
};
use wire::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest,
    byte_stream_client::ByteStreamClient,
};

const START: Duration = Duration::from_secs(10);
const RPC: Duration = Duration::from_secs(35);
const FRAME: usize = 64 << 10;
const SIZE: usize = (16 << 20) + 37;
const STAGING_FILE_LIMIT: usize = 8 << 20;
const _: () = assert!(STAGING_FILE_LIMIT < SIZE);
type Client = ByteStreamClient<Channel>;

fn profile(mut command: Command, reopen: bool) -> Command {
    command
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", (64 << 20).to_string())
        .env("FORGE_MAX_PARTS", "8192")
        .env(
            "FORGE_REQUIRE_EXISTING_STORE",
            if reopen { "1" } else { "0" },
        );
    command
}

fn interrupted_owner(dir: &Path) -> Command {
    // As in large_interrupted, calibrate shell block units against Linux's
    // byte-valued limit. Here the limit is below the upload size, so it is
    // reached in anonymous staging before any durable segment append.
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args([
            "-ec",
            r#"
            ulimit -S -c 0
            ulimit -S -f 2
            while read -r first second third soft rest; do
                if [ "$first $second $third" = "Max file size" ]; then
                    ulimit -S -f "$((2 * $1 / soft))"
                    trap - XFSZ
                    exec "$2" "$3" 0 </dev/null
                fi
            done </proc/self/limits
            exit 1
        "#,
            "large-router-interruption",
        ])
        .arg(STAGING_FILE_LIMIT.to_string())
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir);
    profile(command, false)
}

fn router(root: &TestRoot, actions: &Path, scratch: &Path, [a, b, c]: [u16; 3]) -> (Service, u32) {
    // TestRoot supervises the same process after exec. Only its PID is used
    // for observations of anonymous spool files through procfs.
    let pid_file = root.path().join("router.pid");
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args([
            "-ec",
            r#"printf '%s\n' "$$" > "$1"; shift; exec "$@""#,
            "router-pid",
        ])
        .arg(&pid_file)
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg("cluster")
        .arg(actions)
        .arg("0")
        .arg(format!("{a},{b},{c}"))
        .env("FORGE_CLUSTER_SPOOL_DIR", scratch)
        .env("FORGE_MIRROR_ACKS", "3");
    let service = root
        .start(command, START)
        .expect("start strict large router");
    let pid = fs::read_to_string(pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    (service, pid)
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("reap fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

fn scratch_lengths(pid: u32, scratch: &Path) -> io::Result<Vec<u64>> {
    let mut lengths = Vec::new();
    for fd in fs::read_dir(format!("/proc/{pid}/fd"))? {
        let fd = fd?.path();
        let probe = || {
            if fs::read_link(&fd)?.parent() != Some(scratch) {
                return Ok(None);
            }
            let meta = fs::metadata(&fd)?;
            Ok::<_, io::Error>((meta.is_file() && meta.nlink() == 0).then_some(meta.len()))
        };
        match probe() {
            Ok(Some(len)) => lengths.push(len),
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    lengths.sort_unstable();
    Ok(lengths)
}

async fn wait_scratch(pid: u32, scratch: &Path, expected: &[u64]) {
    let mut last = Vec::new();
    timeout(START, async {
        loop {
            last = scratch_lengths(pid, scratch).expect("inspect fixture router scratch");
            if last == expected {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected anonymous scratch lengths {expected:?}, saw {last:?}"));
    assert!(
        fs::read_dir(scratch).unwrap().next().is_none(),
        "named scratch file leaked"
    );
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC);
    request
}

async fn client(addr: SocketAddrV4) -> Client {
    assert!(addr.ip().is_loopback());
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_timeout(START)
        .connect()
        .await
        .expect("connect to fixture service");
    Client::new(channel).max_decoding_message_size(FRAME + 16)
}

fn fill(offset: usize, bytes: &mut [u8]) {
    for (i, byte) in bytes.iter_mut().enumerate() {
        let at = offset + i;
        *byte = (at as u8).wrapping_mul(31) ^ (at >> 10) as u8 ^ (at >> 20) as u8;
    }
}

fn blob() -> String {
    let mut hash = Sha256::new();
    let mut frame = [0; FRAME];
    for at in (0..SIZE).step_by(FRAME) {
        let bytes = &mut frame[..FRAME.min(SIZE - at)];
        fill(at, bytes);
        hash.update(bytes);
    }
    format!("blobs/{:x}/{SIZE}", hash.finalize())
}

fn frame(upload: &str, offset: usize) -> WriteRequest {
    let mut data = vec![0; FRAME.min(SIZE - offset)];
    fill(offset, &mut data);
    WriteRequest {
        resource_name: if offset == 0 {
            upload.to_owned()
        } else {
            String::new()
        },
        write_offset: offset as i64,
        finish_write: offset + data.len() == SIZE,
        data,
    }
}

async fn write(client: &mut Client, upload: &str) -> Result<i64, Status> {
    let upload = upload.to_owned();
    let frames = tokio_stream::iter((0..SIZE).step_by(FRAME).map(move |at| frame(&upload, at)));
    let reply = timeout(RPC, client.write(request(frames)))
        .await
        .expect("routed write deadline")?;
    Ok(reply.into_inner().committed_size)
}

async fn status(client: &mut Client, upload: &str) -> Result<QueryWriteStatusResponse, Status> {
    client
        .query_write_status(request(QueryWriteStatusRequest {
            resource_name: upload.to_owned(),
        }))
        .await
        .map(tonic::Response::into_inner)
}

fn assert_committed(reply: QueryWriteStatusResponse) {
    assert_eq!((reply.complete, reply.committed_size), (true, SIZE as i64));
}

async fn verify(client: &mut Client, blob: &str) {
    timeout(RPC, async {
        let mut response = client
            .read(request(ReadRequest {
                resource_name: blob.to_owned(),
                ..Default::default()
            }))
            .await
            .expect("read committed blob")
            .into_inner();
        let mut expected = [0; FRAME];
        let mut offset = 0;
        while let Some(frame) = response.message().await.expect("clean stream completion") {
            let len = frame.data.len();
            assert!(len != 0 && len <= FRAME && len <= SIZE - offset);
            fill(offset, &mut expected[..len]);
            assert!(
                frame.data.as_ref() == &expected[..len],
                "bad bytes at {offset}"
            );
            offset += len;
        }
        assert_eq!(offset, SIZE);
    })
    .await
    .expect("verify exact read deadline");
}

async fn probe_both_slots(client: &Client, blob: &str, pid: u32, scratch: &Path) {
    let held = |id| {
        let name = format!("uploads/slot-{id}/{blob}");
        request(tokio_stream::once(frame(&name, 0)).chain(tokio_stream::pending()))
    };
    {
        let mut first = client.clone();
        let mut second = client.clone();
        tokio::select! {
            () = wait_scratch(pid, scratch, &[FRAME as u64; 2]) => {},
            reply = first.write(held(1)) => panic!("first scratch slot did not stay held: {reply:?}"),
            reply = second.write(held(2)) => panic!("second scratch slot did not stay held: {reply:?}"),
        }
    }
    wait_scratch(pid, scratch, &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_final_large_replica_cannot_ack_and_retry_restores_all_copies() {
    let root = TestRoot::new().unwrap();
    let first = root.store("first").unwrap();
    let second = root.store("second").unwrap();
    let last = root.store("last").unwrap();
    let scratch = root.store("scratch").unwrap().canonicalize().unwrap();
    let actions = root.store("actions").unwrap();
    let first = root
        .start(profile(root.owner(&first, 0), false), START)
        .unwrap();
    let second = root
        .start(profile(root.owner(&second, 0), false), START)
        .unwrap();
    let mut faulted = root
        .start(interrupted_owner(&last), START)
        .expect("start size-limited final owner");
    let addresses = [
        first.ready.address,
        second.ready.address,
        faulted.ready.address,
    ];
    let (router, pid) = router(&root, &actions, &scratch, addresses.map(|addr| addr.port()));
    let mut routed = client(router.ready.address).await;
    let blob = blob();
    let upload = format!("uploads/large-router-interruption/{blob}");

    write(&mut routed, &upload)
        .await
        .expect_err("strict upload acknowledged a partial triple");
    let exit = faulted
        .wait(START)
        .expect("the final owner must exit during staging");
    assert_eq!(
        exit.status.signal(),
        Some(Signal::XFSZ.as_raw()),
        "{exit:?}"
    );
    drop(faulted);
    assert_eq!(fs::metadata(last.join("payload.v1.seg")).unwrap().len(), 0);
    wait_scratch(pid, &scratch, &[]).await;
    probe_both_slots(&routed, &blob, pid, &scratch).await;

    let mut one = client(addresses[0]).await;
    let mut two = client(addresses[1]).await;
    assert_committed(
        status(&mut one, &upload)
            .await
            .expect("first copy committed"),
    );
    assert_committed(
        status(&mut two, &upload)
            .await
            .expect("second copy committed"),
    );
    let reopened = root
        .start(profile(root.owner(&last, addresses[2].port()), true), START)
        .expect("strictly reopen the interrupted owner on its original port");
    assert_eq!(reopened.ready.address, addresses[2]);
    let mut three = client(addresses[2]).await;
    assert_eq!(
        status(&mut three, &upload).await.unwrap_err().code(),
        Code::NotFound
    );
    // A read-only status check may encounter the old disconnected transport
    // before it reconnects. Wait for an authoritative miss, never retry a write.
    timeout(START, async {
        loop {
            match status(&mut routed, &upload).await {
                Err(e) if e.code() == Code::NotFound => break,
                Err(e) if matches!(e.code(), Code::Unavailable | Code::DeadlineExceeded) => {
                    sleep(Duration::from_millis(10)).await;
                }
                other => panic!("unexpected strict status before retry: {other:?}"),
            }
        }
    })
    .await
    .expect("strict status after owner reopen");

    assert_eq!(
        write(&mut routed, &upload)
            .await
            .expect("retry the same upload from offset zero"),
        SIZE as i64
    );
    for client in [&mut routed, &mut one, &mut two, &mut three] {
        assert_committed(status(client, &upload).await.unwrap());
        verify(client, &blob).await;
    }
    wait_scratch(pid, &scratch, &[]).await;
    drop((routed, one, two, three));
    stop(router);
    for owner in [first, second, reopened] {
        stop(owner);
    }
}
