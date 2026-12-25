//! Real RLIMIT_FSIZE faults against owned, unreaped fixture children.
use super::wire::google::bytestream::{
    QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
};
use super::{Blob, Client, RPC, START, STOP, TestRoot, request, stop};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::{Pid, Resource, Rlimit, Signal, kill_process, prlimit},
};
use std::{
    fs::{File, metadata},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::{fd::AsFd, unix::fs::MetadataExt},
    path::Path,
    process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tonic::{Code, Status};

const BLOCK: usize = 256 << 10;
const PREFIX: usize = 12 * BLOCK;
const FILE_LIMIT: usize = PREFIX + BLOCK + BLOCK / 2;
const CAPACITY: usize = 16 * BLOCK + 1024;
const MULTI_CAPACITY: usize = PREFIX + 17 * BLOCK + 1024;
const LOG_LIMIT: usize = 8 << 10;

/// Unlike the general supervisor, this narrow fixture keeps the child's
/// wait handle in the test so its PID cannot be recycled during prlimit.
struct ControlledChild {
    child: Option<Child>,
    stdout: ChildStdout,
    stderr: ChildStderr,
    out: Vec<u8>,
    err: Vec<u8>,
    root: Arc<TestRoot>,
}

impl ControlledChild {
    fn start(root: &Arc<TestRoot>, mut command: Command) -> Self {
        let mut child = command
            .current_dir(root.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn controlled fixture child");
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let this = Self {
            child: Some(child),
            stdout,
            stderr,
            out: Vec::new(),
            err: Vec::new(),
            root: Arc::clone(root),
        };
        for pipe in [&this.stdout as &dyn AsFd, &this.stderr] {
            fcntl_setfl(pipe, fcntl_getfl(pipe).unwrap() | OFlags::NONBLOCK).unwrap();
        }
        this
    }

    fn capture(&mut self) {
        drain(&mut self.stdout, &mut self.out);
        drain(&mut self.stderr, &mut self.err);
    }

    fn ready(&mut self) -> SocketAddrV4 {
        let deadline = Instant::now() + START;
        loop {
            self.capture();
            let exited = self.child.as_mut().unwrap().try_wait().unwrap();
            assert!(
                exited.is_none(),
                "owner exited before readiness: {exited:?}: {}",
                self.error()
            );
            if let Some(end) = self.out.iter().position(|&byte| byte == b'\n') {
                assert!(end <= 128, "owner readiness line exceeds 128 bytes");
                let line = std::str::from_utf8(&self.out[..end]).unwrap();
                let address: SocketAddrV4 = line.parse().expect("owner readiness address");
                assert_eq!(*address.ip(), Ipv4Addr::LOCALHOST);
                assert_ne!(address.port(), 0);
                return address;
            }
            assert!(
                self.out.len() <= 128,
                "owner readiness line exceeds 128 bytes"
            );
            assert!(
                Instant::now() < deadline,
                "owner readiness deadline: {}",
                self.error()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn cap(&self, bytes: u64) {
        // This test owns the child, and no thread waits for it during this
        // operation. Even if it exited, its PID cannot identify another task.
        let pid = Pid::from_child(self.child.as_ref().unwrap());
        assert_file_size_disposition(pid);
        prlimit(
            Some(pid),
            Resource::Fsize,
            Rlimit {
                current: Some(bytes),
                maximum: Some(bytes),
            },
        )
        .expect("set RLIMIT_FSIZE on the fixture child");
    }

    fn terminate(&mut self) {
        let pid = Pid::from_child(self.child.as_ref().unwrap());
        kill_process(pid, Signal::TERM).expect("terminate owned fixture");
        let exit = self.wait();
        assert!(exit.success(), "{exit}: {}", self.error());
    }

    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + STOP;
        loop {
            self.capture();
            if let Some(exit) = self.child.as_mut().unwrap().try_wait().unwrap() {
                self.child.take();
                self.capture();
                return exit;
            }
            assert!(
                Instant::now() < deadline,
                "fixture exit deadline: {}",
                self.error()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn error(&self) -> String {
        String::from_utf8_lossy(&self.err).into_owned()
    }
}

fn assert_file_size_disposition(pid: Pid) {
    let proc = Path::new("/proc").join(pid.as_raw_nonzero().to_string());
    let owner = metadata(env!("CARGO_BIN_EXE_forge-service")).expect("stat fixture service");
    let child = metadata(proc.join("exe")).expect("stat running fixture executable");
    assert_eq!(
        (child.dev(), child.ino()),
        (owner.dev(), owner.ino()),
        "fixture shell did not exec the service"
    );

    // Linux preserves ignored dispositions across exec. Verify the running
    // service still ignores SIGXFSZ before relying on EFBIG from the write.
    const STATUS_LIMIT: u64 = 16 << 10;
    let mut status = String::new();
    File::open(proc.join("status"))
        .expect("open fixture process status")
        .take(STATUS_LIMIT + 1)
        .read_to_string(&mut status)
        .expect("read fixture process status");
    assert!(
        status.len() as u64 <= STATUS_LIMIT,
        "fixture status too long"
    );
    let ignored = status
        .lines()
        .find_map(|line| line.strip_prefix("SigIgn:"))
        .expect("fixture status has a signal ignore mask");
    let ignored = u64::from_str_radix(ignored.trim(), 16).expect("read signal ignore mask");
    assert_ne!(
        ignored & (1u64 << (Signal::XFSZ.as_raw() - 1)),
        0,
        "fixture did not inherit ignored SIGXFSZ"
    );
}

impl Drop for ControlledChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            // Keep the private store alive if an assertion or a deadline
            // fired before a normal wait. The reaper owns the child handle.
            let root = Arc::clone(&self.root);
            std::thread::spawn(move || {
                let _root = root;
                let _ = child.wait();
            });
        }
    }
}

fn drain(pipe: &mut impl Read, out: &mut Vec<u8>) {
    let mut chunk = [0; 1024];
    loop {
        match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                assert!(out.len() + n <= LOG_LIMIT, "fixture output exceeds 8 KiB");
                out.extend_from_slice(&chunk[..n]);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => panic!("read fixture output: {error}"),
        }
    }
}

fn limits(command: &mut Command, capacity: usize) {
    command
        .env("FORGE_MAX_BYTES", capacity.to_string())
        .env("FORGE_MAX_OBJECTS", "8")
        .env("FORGE_MAX_PARTS", "32");
}

fn limited(root: &Arc<TestRoot>, dir: &Path, capacity: usize) -> ControlledChild {
    // Set the disposition only in the shell child. exec retains the PID
    // and inherited ignore action, so the service observes EFBIG.
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .args([
            "-c",
            "trap '' \"$1\" || exit 125; shift; exec \"$@\"",
            "fsize",
        ])
        .arg(Signal::XFSZ.as_raw().to_string())
        .arg(env!("CARGO_BIN_EXE_forge-service"))
        .arg(dir)
        .arg("0");
    limits(&mut command, capacity);
    ControlledChild::start(root, command)
}

async fn reopen(root: &TestRoot, dir: &Path) -> (super::Service, Client) {
    let mut command = root.owner(dir, 0);
    limits(&mut command, CAPACITY);
    let service = root
        .start(command, START)
        .expect("reopen without the file limit");
    let client = Client::connect(service.ready.address).await;
    (service, client)
}

fn payload(dir: &Path) -> Vec<u8> {
    payload_bounded(dir, CAPACITY)
}

fn payload_bounded(dir: &Path, capacity: usize) -> Vec<u8> {
    let mut data = Vec::new();
    File::open(dir.join("payload.v1.seg"))
        .unwrap()
        .take(capacity as u64 + 1)
        .read_to_end(&mut data)
        .unwrap();
    data
}

fn allocate_prefix() -> Blob {
    Blob::new(
        (1..=12)
            .flat_map(|tag| std::iter::repeat_n(tag, BLOCK))
            .collect(),
    )
}

async fn before_trim(client: &Client, dir: &Path, prefix: &Blob, absent: &[&Blob], partial: &[u8]) {
    client.verify(&[prefix], &[]).await;
    client.verify(&[], absent).await;
    assert!(payload(dir) == partial, "unexpected physical suffix");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn payload_short_write_fences_mutation_charges_tail_and_requires_trim() {
    let root = Arc::new(TestRoot::new().unwrap());
    let dir = root.store("short-write").unwrap();
    let prefix = allocate_prefix();
    let pending: Vec<_> = (13..=16).map(|tag| Blob::new(vec![tag; BLOCK])).collect();
    let marker = Blob::new(b"probe".to_vec());
    let shared = Blob::new(prefix.data[..BLOCK].to_vec());
    let additions: Vec<_> = pending.iter().collect();
    let mut absent = additions.clone();
    absent.extend([&marker, &shared]);
    let partial = [
        &prefix.data[..],
        &pending[0].data,
        &pending[1].data[..BLOCK / 2],
    ]
    .concat();
    assert_eq!(partial.len(), FILE_LIMIT);

    let mut child = limited(&root, &dir, CAPACITY);
    let address = child.ready();
    child.cap(FILE_LIMIT as u64);
    let client = Client::connect(address).await;
    client.put(&[&prefix], Code::Ok).await.unwrap();
    client.verify(&[&prefix], &[]).await;
    assert!(
        payload(&dir) == prefix.data,
        "prefix must reach the segment"
    );
    for attempt in [additions.as_slice(), &[&shared], &[&marker]] {
        assert_eq!(
            client.put(attempt, Code::Ok).await.unwrap_err().code(),
            Code::Internal
        );
    }
    before_trim(&client, &dir, &prefix, &absent, &partial).await;
    drop(client);
    child.terminate();

    let (owner, client) = reopen(&root, &dir).await;
    before_trim(&client, &dir, &prefix, &absent, &partial).await;
    let combined = Blob::new(
        pending
            .iter()
            .flat_map(|blob| blob.data.iter().copied())
            .collect(),
    );
    client
        .put(&[&combined], Code::ResourceExhausted)
        .await
        .unwrap();
    client.verify(&[], &[&combined]).await;
    before_trim(&client, &dir, &prefix, &absent, &partial).await;
    drop(client);
    stop(owner);

    for bytes in [FILE_LIMIT - PREFIX, 0] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command.env_clear().args(["maintenance", "trim"]).arg(&dir);
        limits(&mut command, CAPACITY);
        let mut trim = ControlledChild::start(&root, command);
        assert!(trim.wait().success(), "{}", trim.error());
        assert_eq!(trim.out, format!("reclaimed_bytes={bytes}\n").as_bytes());
        assert!(
            payload(&dir) == prefix.data,
            "trim changed the acknowledged prefix"
        );
    }

    let (owner, client) = reopen(&root, &dir).await;
    client.verify(&[&prefix], &[]).await;
    client.verify(&[], &absent).await;
    client.put(&[&shared], Code::Ok).await.unwrap();
    client.put(&additions, Code::Ok).await.unwrap();
    client.verify(&additions, &[]).await;
    client.verify(&[&prefix], &[]).await;
    drop(client);
    stop(owner);

    let (owner, client) = reopen(&root, &dir).await;
    client.verify(&[&prefix], &[]).await;
    let mut recovered = additions;
    recovered.push(&shared);
    client.verify(&recovered, &[&marker]).await;
    let expected = [&prefix.data[..], &combined.data].concat();
    assert!(
        payload(&dir) == expected,
        "retry produced unexpected physical bytes"
    );
    drop(client);
    stop(owner);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_append_group_short_write_preserves_the_committed_prefix() {
    let root = Arc::new(TestRoot::new().unwrap());
    let dir = root.store("second-group-short-write").unwrap();
    let prefix = allocate_prefix();
    let pending = Blob::new(
        (13..=29)
            .flat_map(|tag| std::iter::repeat_n(tag, BLOCK))
            .collect(),
    );
    // A standard owner's first append window takes sixteen maximum-size
    // chunks. The limit permits half of the one remaining chunk to land.
    assert!(
        forge_storage::split(&pending.data)
            .map(<[u8]>::len)
            .eq([BLOCK; 17])
    );
    let partial_bytes = 16 * BLOCK + BLOCK / 2;
    let file_limit = PREFIX + partial_bytes;
    let partial = [prefix.data.as_slice(), &pending.data[..partial_bytes]].concat();
    assert_eq!(partial.len(), file_limit);
    let action = Blob::new(b"second group recovery action".to_vec());
    let marker = Blob::new(b"rejected while the segment is fenced".to_vec());
    let first_group = Blob::new(pending.data[..16 * BLOCK].to_vec());
    let alias = Blob::new(pending.data[..BLOCK].to_vec());
    let absent = [&alias, &marker];

    let mut child = limited(&root, &dir, MULTI_CAPACITY);
    let address = child.ready();
    child.cap(file_limit as u64);
    let client = Client::connect(address).await;
    client.put(&[&prefix], Code::Ok).await.unwrap();
    assert_eq!(client.update_action(&action, &prefix, 7).await.unwrap(), 7);
    assert!(payload_bounded(&dir, MULTI_CAPACITY) == prefix.data);

    assert_eq!(
        write_stream(&client, &pending).await.unwrap_err().code(),
        Code::Internal
    );
    assert!(payload_bounded(&dir, MULTI_CAPACITY) == partial);
    assert_eq!(
        client.put(&[&marker], Code::Ok).await.unwrap_err().code(),
        Code::Internal
    );
    client.verify(&[&prefix], &[]).await;
    client.verify(&[], &absent).await;
    assert_unpublished(&client, &pending).await;
    assert_unpublished(&client, &first_group).await;
    client.verify_action(&action, &prefix, 7).await;
    drop(client);
    child.terminate();

    let reopen_strict = || {
        let mut command = root.owner(&dir, 0);
        limits(&mut command, MULTI_CAPACITY);
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        root.start(command, START)
            .expect("strictly reopen owner without the file limit")
    };
    let owner = reopen_strict();
    let client = Client::connect(owner.ready.address).await;
    client.verify(&[&prefix], &[]).await;
    client.verify(&[], &absent).await;
    client.verify_action(&action, &prefix, 7).await;
    assert_unpublished(&client, &pending).await;
    assert_unpublished(&client, &first_group).await;
    assert_eq!(
        write_stream(&client, &pending).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    assert!(payload_bounded(&dir, MULTI_CAPACITY) == partial);
    drop(client);
    stop(owner);

    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().args(["maintenance", "trim"]).arg(&dir);
    limits(&mut command, MULTI_CAPACITY);
    let mut trim = ControlledChild::start(&root, command);
    assert!(trim.wait().success(), "{}", trim.error());
    assert_eq!(
        trim.out,
        format!("reclaimed_bytes={partial_bytes}\n").as_bytes()
    );
    assert!(payload_bounded(&dir, MULTI_CAPACITY) == prefix.data);

    let owner = reopen_strict();
    let client = Client::connect(owner.ready.address).await;
    assert_unpublished(&client, &pending).await;
    assert_eq!(
        write_stream(&client, &pending).await.unwrap(),
        pending.data.len() as i64
    );
    drop(client);
    stop(owner);

    let owner = reopen_strict();
    let client = Client::connect(owner.ready.address).await;
    assert_eq!(
        upload_length(&client, &pending).await.unwrap(),
        pending.data.len() as i64
    );
    verify_stream(&client, &pending).await;
    client.verify(&[&prefix], &[]).await;
    client.verify(&[], &absent).await;
    client.verify_action(&action, &prefix, 7).await;
    let final_payload = [prefix.data.as_slice(), pending.data.as_slice()].concat();
    assert!(payload_bounded(&dir, MULTI_CAPACITY) == final_payload);
    drop(client);
    stop(owner);
}

fn resource(blob: &Blob) -> String {
    format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes)
}

fn upload_name(blob: &Blob) -> String {
    format!("uploads/second-group/{}", resource(blob))
}

async fn write_stream(client: &Client, blob: &Blob) -> Result<i64, Status> {
    // Tonic owns this bounded fixture and constructs one frame at a time.
    let data = blob.data.clone();
    let len = data.len();
    let mut name = upload_name(blob);
    let frames = (0..len).step_by(64 << 10).map(move |offset| {
        let end = (offset + (64 << 10)).min(len);
        WriteRequest {
            resource_name: std::mem::take(&mut name),
            write_offset: offset as i64,
            finish_write: end == len,
            data: data[offset..end].to_vec(),
        }
    });
    let mut stream = ByteStreamClient::new(client.0.clone());
    let reply = timeout(RPC, stream.write(request(tokio_stream::iter(frames))))
        .await
        .expect("buffered stream write deadline")?
        .into_inner();
    Ok(reply.committed_size)
}

async fn upload_length(client: &Client, blob: &Blob) -> Result<i64, Status> {
    let mut stream = ByteStreamClient::new(client.0.clone());
    let reply = timeout(
        RPC,
        stream.query_write_status(request(QueryWriteStatusRequest {
            resource_name: upload_name(blob),
        })),
    )
    .await
    .expect("stream status deadline")?
    .into_inner();
    assert!(reply.complete);
    Ok(reply.committed_size)
}

async fn assert_unpublished(client: &Client, blob: &Blob) {
    let mut stream = ByteStreamClient::new(client.0.clone());
    let reply = timeout(
        RPC,
        stream.read(request(ReadRequest {
            resource_name: resource(blob),
            ..Default::default()
        })),
    )
    .await
    .expect("unpublished stream read deadline");
    assert_eq!(reply.unwrap_err().code(), Code::NotFound);
    assert_eq!(
        upload_length(client, blob).await.unwrap_err().code(),
        Code::NotFound
    );
}

async fn verify_stream(client: &Client, blob: &Blob) {
    timeout(RPC, async {
        let mut stream = ByteStreamClient::new(client.0.clone());
        let mut response = stream
            .read(request(ReadRequest {
                resource_name: resource(blob),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let mut remaining = blob.data.as_slice();
        while let Some(frame) = response.message().await.unwrap() {
            assert!(!frame.data.is_empty() && remaining.starts_with(&frame.data));
            remaining = &remaining[frame.data.len()..];
        }
        assert!(remaining.is_empty(), "short recovered stream");
    })
    .await
    .expect("read exact recovered stream deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_writeback_fault_exits_and_preserves_original_action() {
    let root = Arc::new(TestRoot::new().unwrap());
    let dir = root.store("index-fault").unwrap();
    let prefix = allocate_prefix();
    let action = Blob::new(b"probe".to_vec());
    let mut child = limited(&root, &dir, CAPACITY);
    let client = Client::connect(child.ready()).await;
    client.put(&[&prefix], Code::Ok).await.unwrap();
    assert_eq!(client.update_action(&action, &prefix, 1).await.unwrap(), 1);
    child.cap(0);
    let failure = client.update_action(&action, &prefix, 2).await.unwrap_err();
    assert!(
        super::disconnected(&failure) || matches!(failure.code(), Code::Internal | Code::Cancelled),
        "{failure}"
    );
    let exit = child.wait();
    assert_eq!(exit.code(), Some(1), "{exit}: {}", child.error());
    assert!(
        child
            .error()
            .contains("uncertain index commit, restart required"),
        "{}",
        child.error()
    );
    drop(client);
    assert!(
        payload(&dir) == prefix.data,
        "index failure changed payload bytes"
    );

    let (owner, client) = reopen(&root, &dir).await;
    client.verify(&[&prefix], &[]).await;
    client.verify_action(&action, &prefix, 1).await;
    assert_eq!(client.update_action(&action, &prefix, 2).await.unwrap(), 2);
    drop(client);
    stop(owner);
}
