//! Exercise pathname substitution during an offline disposable replacement.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use forge_service::store::Store;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File},
    io::Read,
    net::Ipv4Addr,
    path::Path,
    process::{Command, Output},
    time::Duration,
};
use support::TestRoot;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status, transport::Server};
use wire::forge::migration::v1::{
    CapacityQuota, CapacityRequest, CapacityResponse,
    migration_server::{Migration, MigrationServer},
};

const WAIT: Duration = Duration::from_secs(8);
const PIN: &str = "x-forge-static-replica-v1";
const OLD: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const NEW: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const ACTION: &[u8] = b"path substitution action";
const ORIGINAL: &[u8] = b"original witness";
const FOREIGN: &[u8] = b"foreign witness";

struct Candidate(mpsc::Sender<oneshot::Sender<()>>);

#[tonic::async_trait]
impl Migration for Candidate {
    async fn get_capacity(
        &self,
        request: Request<CapacityRequest>,
    ) -> Result<Response<CapacityResponse>, Status> {
        let headers = request.metadata().get_all(PIN);
        let mut pins = headers.iter();
        assert_eq!(pins.next().and_then(|pin| pin.to_str().ok()), Some(NEW));
        assert!(pins.next().is_none(), "duplicate candidate pin");

        let (release, held) = oneshot::channel();
        self.0
            .try_send(release)
            .map_err(|_| Status::internal("unexpected candidate probe"))?;
        timeout(WAIT, held)
            .await
            .map_err(|_| Status::deadline_exceeded("fixture did not release candidate"))?
            .map_err(|_| Status::cancelled("fixture dropped candidate"))?;

        let quota = CapacityQuota {
            used: 0,
            limit: 16,
            remaining: 16,
        };
        let mut reply = Response::new(CapacityResponse {
            bytes: Some(quota),
            objects: Some(quota),
            parts: Some(quota),
            segment_writable: true,
            payload_file_bytes: Some(0),
            ..Default::default()
        });
        reply.metadata_mut().insert(PIN, NEW.parse().unwrap());
        Ok(reply)
    }
}

fn command(verb: &str, dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("TOKIO_WORKER_THREADS", "2")
        .arg(verb)
        .arg(dir);
    command
}

fn replace(dir: &Path, manifest: &[u8]) -> JoinHandle<Output> {
    let mut command = command("disposable-replace", dir);
    let fingerprint = format!("{:x}", Sha256::digest(manifest));
    command.args(["1", &fingerprint, "0", OLD, NEW]);
    tokio::task::spawn_blocking(move || {
        process::output(&mut command, WAIT, 4096).expect("bounded disposable replacement")
    })
}

async fn at_probe(
    process: &mut JoinHandle<Output>,
    visits: &mut mpsc::Receiver<oneshot::Sender<()>>,
) -> oneshot::Sender<()> {
    tokio::select! {
        visit = timeout(WAIT, visits.recv()) => visit.expect("candidate probe deadline").unwrap(),
        result = process => panic!("replacement exited before probing the pinned candidate: {result:?}"),
    }
}

fn seal(body: &str) -> Vec<u8> {
    format!("{body}sha256 {:x}\n", Sha256::digest(body.as_bytes())).into_bytes()
}

fn action(log: &[u8]) -> Vec<u8> {
    wire::build::bazel::remote::execution::v2::ActionResult {
        stdout_raw: log.to_vec(),
        ..Default::default()
    }
    .encode_to_vec()
}

fn seed(dir: &Path, manifest: &[u8], witness: &[u8]) {
    fs::write(dir.join("placement.v1"), manifest).unwrap();
    let mut store = Store::open(dir, 1 << 20, 16, 16).unwrap();
    store
        .accept_placement(1, Sha256::digest(manifest).into())
        .unwrap();
    store
        .put_action(
            Sha256::digest(ACTION).into(),
            ACTION.len() as u64,
            &action(witness),
        )
        .unwrap();
}

fn snapshot(dir: &Path) -> BTreeMap<OsString, [u8; 32]> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        let mut input = File::open(entry.path()).unwrap().take((8 << 20) + 1);
        let mut hash = Sha256::new();
        let mut block = [0; 8192];
        loop {
            let n = input.read(&mut block).unwrap();
            if n == 0 {
                break;
            }
            hash.update(&block[..n]);
        }
        assert!(
            input.limit() > 0 && files.len() < 8,
            "oversized authority fixture"
        );
        files.insert(entry.file_name(), hash.finalize().into());
    }
    files
}

fn verify_reopen(root: &TestRoot, dir: &Path, generation: u64, manifest: &[u8], witness: &[u8]) {
    let mut router = command("disposable-router", dir);
    router.arg("0");
    let mut service = root
        .start(router, WAIT)
        .expect("strict disposable router reopen");
    let exit = service.terminate(WAIT).unwrap();
    assert!(exit.status.success(), "{exit:?}");
    assert_eq!(fs::read(dir.join("placement.v1")).unwrap(), manifest);

    let store = Store::open_existing(dir, 1 << 20, 16, 16).unwrap();
    assert_eq!(
        store.placement_receipt().unwrap(),
        Some((generation, Sha256::digest(manifest).into()))
    );
    assert_eq!(
        store
            .get_action(Sha256::digest(ACTION).into(), ACTION.len() as u64)
            .unwrap(),
        Some(action(witness))
    );
}

#[tokio::test]
async fn replacing_the_locked_directory_path_cannot_publish_to_a_foreign_authority() {
    let root = TestRoot::new().unwrap();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (send, mut visits) = mpsc::channel(1);
    let mut owners = JoinSet::new();
    owners.spawn(async move {
        Server::builder()
            .add_service(MigrationServer::new(Candidate(send)))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let old = seal(&format!("forge-disposable-sha256-v1\n{port} {OLD}\n"));
    let new = seal(&format!(
        "forge-disposable-sha256-v2 2\n{port} {NEW}\nretired 0 {OLD}\n"
    ));

    // The same candidate and intent must succeed when the pathname stays
    // put. This exercises the real capacity decoder and publication path.
    let control = root.store("control").unwrap();
    seed(&control, &old, ORIGINAL);
    let mut child = replace(&control, &old);
    at_probe(&mut child, &mut visits).await.send(()).unwrap();
    let result = child.await.unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(
        result.stdout,
        format!("generation=2 roster_sha256={:x}\n", Sha256::digest(&new)).into_bytes()
    );
    verify_reopen(&root, &control, 2, &new, ORIGINAL);

    let actions = root.store("actions").unwrap();
    let foreign = root.store("foreign").unwrap();
    let displaced = root.path().join("displaced");
    seed(&actions, &old, ORIGINAL);
    // An independent index with the same roster bytes defeats checks that
    // compare the file contents while ignoring which directory was locked.
    seed(&foreign, &old, FOREIGN);
    let foreign_before = snapshot(&foreign);

    let mut child = replace(&actions, &old);
    let release = at_probe(&mut child, &mut visits).await;
    let directory = File::open(&actions).unwrap();
    assert!(
        matches!(directory.try_lock(), Err(fs::TryLockError::WouldBlock)),
        "capacity probe arrived before the authority directory was locked"
    );
    fs::rename(&actions, &displaced).unwrap();
    fs::rename(&foreign, &actions).unwrap();
    drop(directory);
    release.send(()).unwrap();

    let result = child.await.unwrap();
    assert_eq!(
        snapshot(&actions),
        foreign_before,
        "foreign authority changed: {result:?}"
    );
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(
        result.stdout.is_empty(),
        "refusal emitted a receipt: {result:?}"
    );
    let stderr = String::from_utf8_lossy(&result.stderr);
    assert!(
        !stderr.is_empty() && !stderr.contains("disposable owner slot"),
        "{result:?}"
    );
    assert!(
        visits.try_recv().is_err(),
        "replacement replayed a capacity probe"
    );
    verify_reopen(&root, &displaced, 1, &old, ORIGINAL);
    verify_reopen(&root, &actions, 1, &old, FOREIGN);
}
