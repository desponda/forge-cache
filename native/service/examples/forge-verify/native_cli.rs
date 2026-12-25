//! Verify the real native CLI against disposable owners on loopback.
use super::{
    operator::rpc::{RPC_TIMEOUT, rpc_deadline},
    support::{Service, TestRoot},
};
use crate::wire::build::bazel::remote::execution::v2::{
    self as api, content_addressable_storage_client::ContentAddressableStorageClient,
};
use regex::Regex;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    net::{Ipv4Addr, TcpListener},
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, Instant},
};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Snapshot = BTreeMap<OsString, ([u8; 32], u64)>;
const FIXTURE_TIMEOUT: Duration = Duration::from_secs(180);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const EXIT_TIMEOUT: Duration = Duration::from_secs(2);
const FILE_LIMIT: u64 = 16 << 20;

pub fn run(args: impl Iterator<Item = OsString>) -> std::result::Result<(), String> {
    let binary = binary_arg(args)?;
    let scratch = TestRoot::new().map_err(|error| format!("create CLI scratch root: {error}"))?;
    let verifier = std::env::current_exe().map_err(|error| format!("locate verifier: {error}"))?;
    let output = supervise(
        Command::new(verifier)
            .env_clear()
            .env("TMPDIR", scratch.path())
            .arg("--native-cli-worker")
            .arg(binary),
        FIXTURE_TIMEOUT,
    )?;
    if !output.status.success() {
        let message = String::from_utf8_lossy(&output.stderr);
        return Err(format!(
            "native CLI worker ({}): {}",
            output.status,
            message.trim_end()
        ));
    }
    println!("Native maintenance and membership CLI contracts passed");
    Ok(())
}

fn supervise(command: &mut Command, budget: Duration) -> std::result::Result<Output, String> {
    let deadline = Instant::now() + budget;
    super::process::output_until(command, budget, deadline, 1 << 20)
}

fn binary_arg(args: impl Iterator<Item = OsString>) -> std::result::Result<PathBuf, String> {
    let args: Vec<_> = args.take(2).collect();
    let [binary] = args.as_slice() else {
        return Err("usage: forge-verify native-cli FORGE_SERVICE".into());
    };
    let binary =
        fs::canonicalize(binary).map_err(|error| format!("open service binary: {error}"))?;
    if !binary.is_file() {
        return Err("expected a regular service executable".into());
    }
    Ok(binary)
}

pub(super) fn run_worker(args: impl Iterator<Item = OsString>) -> std::result::Result<(), String> {
    let binary = binary_arg(args)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| err.to_string())?;
    let deadline = Instant::now() + FIXTURE_TIMEOUT;
    runtime.block_on(async {
        tokio::time::timeout_at(deadline.into(), exercise(&binary, deadline))
            .await
            .map_err(|_| "native CLI fixture deadline".to_owned())?
            .map_err(|error| error.to_string())
    })?;
    if Instant::now() >= deadline {
        return Err("native CLI fixture deadline".into());
    }
    Ok(())
}

struct Fixture<'a> {
    binary: &'a Path,
    root: TestRoot,
    deadline: Instant,
}

impl Fixture<'_> {
    fn cli(&self, args: &[&str], expected: i32) -> Result<String> {
        let result = super::process::output_child_until(
            Command::new(self.binary)
                .env_clear()
                .current_dir(self.root.path())
                .args(args),
            COMMAND_TIMEOUT,
            self.deadline,
            1 << 20,
        )
        .map_err(|error| format!("CLI {args:?}: {error}"))?;
        let out = String::from_utf8(result.stdout)?;
        let err = String::from_utf8(result.stderr)?;
        if result.status.code() != Some(expected) || (expected == 0 && !err.is_empty()) {
            return Err(format!(
                "unexpected exit for {args:?} ({}): {out}{err}",
                result.status
            )
            .into());
        }
        Ok(out + &err)
    }

    fn expect(&self, args: &[&str], code: i32, pattern: &str) -> Result<String> {
        let output = self.cli(args, code)?;
        if !Regex::new(pattern)?.is_match(&output) {
            return Err(format!("{args:?} did not match {pattern:?}: {output}").into());
        }
        Ok(output)
    }

    fn start(&self, dir: &Path, triple: Option<&str>) -> Result<Service> {
        let mut cmd = Command::new(self.binary);
        cmd.env_clear();
        if let Some(ports) = triple {
            cmd.arg("cluster").arg(dir).args(["0", ports]);
        } else {
            cmd.arg(dir).arg("0").env("FORGE_PREFILL_SOURCE", "1");
        }
        self.root
            .start_until(cmd, STARTUP_TIMEOUT, self.deadline)
            .map_err(|error| format!("start service in {}: {error}", dir.display()).into())
    }
}

async fn stop(mut service: Service, stage: &str) -> Result<()> {
    let address = service.ready.address;
    // The CLI uses a current-thread runtime. Keep its HTTP/2 clients
    // polling so they can answer the server's graceful shutdown handshake.
    let exit = tokio::task::spawn_blocking(move || service.terminate(EXIT_TIMEOUT))
        .await
        .map_err(|error| format!("{stage} at {address}: join shutdown wait: {error}"))?
        .map_err(|error| format!("{stage} at {address}: wait for SIGTERM exit: {error}"))?;
    if !exit.status.success() {
        return Err(format!("{stage} at {address}: service did not stop cleanly: {exit:?}").into());
    }
    Ok(())
}

fn path(dir: &Path) -> Result<&str> {
    dir.to_str().ok_or("fixture paths must be UTF-8".into())
}

fn digest(bytes: &[u8]) -> api::Digest {
    api::Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

type Client = ContentAddressableStorageClient<Channel>;

async fn client(service: &Service) -> Result<Client> {
    let endpoint = Endpoint::from_shared(format!("http://{}", service.ready.address))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    let channel = tokio::time::timeout(RPC_TIMEOUT, endpoint.connect()).await??;
    Ok(Client::new(channel))
}

async fn put(client: &mut Client, bytes: &[u8]) -> Result<()> {
    let expected = digest(bytes);
    let reply = rpc_deadline(
        RPC_TIMEOUT,
        client.batch_update_blobs(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(expected.clone()),
                data: bytes.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        }),
    )
    .await?
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Err("expected one CAS upload reply".into());
    };
    assert_eq!(item.digest.as_ref(), Some(&expected));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    Ok(())
}

async fn get(client: &mut Client, bytes: &[u8], expected: Code) -> Result<()> {
    let digest = digest(bytes);
    let reply = rpc_deadline(
        RPC_TIMEOUT,
        client.batch_read_blobs(api::BatchReadBlobsRequest {
            digest_function: 1,
            digests: vec![digest.clone()],
            ..Default::default()
        }),
    )
    .await?
    .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Err("expected one CAS read reply".into());
    };
    assert_eq!(item.digest.as_ref(), Some(&digest));
    assert_eq!(
        Code::from_i32(item.status.as_ref().map_or(0, |status| status.code)),
        expected
    );
    assert_eq!(
        item.data.as_ref(),
        if expected == Code::Ok { bytes } else { &[] }
    );
    Ok(())
}

fn file_bytes(file: &Path) -> Result<Vec<u8>> {
    if !fs::symlink_metadata(file)?.is_file() {
        return Err(format!("expected a regular fixture file: {}", file.display()).into());
    }
    let mut bytes = Vec::new();
    File::open(file)?
        .take(FILE_LIMIT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > FILE_LIMIT {
        return Err(format!("fixture file exceeded 16 MiB: {}", file.display()).into());
    }
    Ok(bytes)
}

fn snapshot(dir: &Path) -> Result<Snapshot> {
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir)?.take(17) {
        let entry = entry?;
        let bytes = file_bytes(&entry.path())?;
        files.insert(
            entry.file_name(),
            (Sha256::digest(&bytes).into(), bytes.len() as u64),
        );
    }
    if files.len() > 16 {
        return Err("unexpected fixture directory entries".into());
    }
    Ok(files)
}

fn same(before: &Snapshot, dir: &Path) -> Result<()> {
    assert_eq!(
        before,
        &snapshot(dir)?,
        "failed command changed {}",
        dir.display()
    );
    Ok(())
}

async fn maintenance(f: &Fixture<'_>) -> Result<()> {
    f.expect(&[], 1, "usage: forge-service")?;
    let nonexistent = f.root.path().join("must-not-exist");
    f.expect(
        &["maintenance", "preview", path(&nonexistent)?, "bad"],
        1,
        "invalid SHA-256 digest",
    )?;
    assert!(fs::read_dir(f.root.path())?.next().is_none());

    let store_dir = f.root.store("owner")?;
    let store = path(&store_dir)?;
    let owner = f.start(&store_dir, None)?;
    let mut cas = client(&owner).await?;
    let objects = [
        b"cli-contract-one".as_slice(),
        b"cli-contract-two",
        b"cli-contract-three",
    ];
    for data in objects {
        put(&mut cas, data).await?;
    }
    drop(cas);
    stop(owner, "stop seeded maintenance owner").await?;

    let key = digest(objects[0]).hash;
    f.expect(&["maintenance", "preview", store, &key], 0,
        r"\Afound=1 parts=\d+ exclusive_chunks=\d+ exclusive_bytes=\d+ invalidations=0 action_bytes=0 reclaimable_bytes=\d+\n\z")?;
    let before = snapshot(&store_dir)?;
    f.expect(
        &["maintenance", "evict", store, &"g".repeat(64)],
        1,
        "invalid SHA-256 digest",
    )?;
    same(&before, &store_dir)?;
    f.expect(
        &["maintenance", "compact", store, "extra"],
        1,
        "usage: forge-service",
    )?;
    same(&before, &store_dir)?;

    for expected in [1, 0] {
        assert_eq!(
            f.cli(&["maintenance", "evict", store, &key], 0)?,
            format!("evicted={expected} invalidations=0 reclaimed_bytes=0\n")
        );
    }
    f.expect(
        &["maintenance", "compact", store],
        0,
        r"\Amoved_bytes=\d+ reclaimed_bytes=\d+\n\z",
    )?;
    let tail = b"unpublished-cli-tail";
    OpenOptions::new()
        .append(true)
        .open(store_dir.join("payload.v1.seg"))?
        .write_all(tail)?;
    for count in [tail.len(), 0] {
        assert_eq!(
            f.cli(&["maintenance", "trim", store], 0)?,
            format!("reclaimed_bytes={count}\n")
        );
    }
    let reopened = f.start(&store_dir, None)?;
    let mut cas = client(&reopened).await?;
    for data in &objects[1..] {
        get(&mut cas, data, Code::Ok).await?;
    }
    get(&mut cas, objects[0], Code::NotFound).await?;
    drop(cas);
    stop(reopened, "stop reopened maintenance owner").await
}

fn store_paths(root: &TestRoot, stem: &str) -> io::Result<[PathBuf; 3]> {
    Ok([
        root.store(&format!("{stem}-0"))?,
        root.store(&format!("{stem}-1"))?,
        root.store(&format!("{stem}-2"))?,
    ])
}

async fn cluster(f: &Fixture<'_>) -> Result<()> {
    let sources = store_paths(&f.root, "member")?;
    let mut owners = Vec::new();
    for source in &sources {
        owners.push(f.start(source, None)?);
    }
    let ports: Vec<_> = owners
        .iter()
        .map(|owner| owner.ready.address.port().to_string())
        .collect();
    let actions_dir = f.root.store("actions")?;
    let actions = path(&actions_dir)?;
    let router = f.start(&actions_dir, Some(&ports.join(",")))?;
    stop(router, "stop enrolled router").await?;

    let missing = f.root.store("missing-membership")?;
    for (name, _) in snapshot(&actions_dir)? {
        let bytes = file_bytes(&actions_dir.join(&name))?;
        fs::write(missing.join(name), bytes)?;
    }
    fs::remove_file(missing.join("members.v1"))?;
    f.expect(
        &["enroll", path(&missing)?],
        1,
        "missing previously accepted membership",
    )?;

    let legacy = f.root.store("legacy-actions")?;
    stop(f.start(&legacy, None)?, "stop legacy enrollment owner").await?;
    fs::copy(
        actions_dir.join("placement.v1"),
        legacy.join("placement.v1"),
    )?;
    f.expect(
        &["enroll", path(&legacy)?],
        0,
        "(?i)enrolled|generation|\\A\\z",
    )?;
    f.expect(&["inspect-cluster", path(&legacy)?], 0, r"\Ageneration=1\n")?;

    for owner in &owners {
        let mut cas = client(owner).await?;
        for bytes in [b"reconcile-row-a", b"reconcile-row-b"] {
            put(&mut cas, bytes).await?;
        }
    }
    f.expect(
        &["inspect-cluster", actions],
        0,
        r"\Ageneration=1\ngroup=0 ports=\d+,\d+,\d+ weight=1 buckets=65536\n\z",
    )?;
    f.expect(&["plan-growth", actions, "2"], 0, r"\Ageneration=1 weights=\[1, 2\] moved_buckets=\d+ total_buckets=65536 from_groups=\[\d+\]\n\z")?;
    let member_file = actions_dir.join("members.v1");
    let before = file_bytes(&member_file)?;
    for weight in ["0", "257"] {
        f.expect(&["plan-growth", actions, weight], 1, "(?i)weight")?;
        assert_eq!(file_bytes(&member_file)?, before);
    }
    let first = f.cli(&["reconcile", actions, "1", "0", "1", "start"], 0)?;
    let cursor = Regex::new(r"next_cursor=([^\n]+)")?
        .captures(&first)
        .and_then(|capture| capture.get(1))
        .map(|value| value.as_str())
        .filter(|value| *value != "done")
        .ok_or_else(|| format!("missing continuation in {first}"))?;
    for budget in ["0", "129"] {
        f.expect(
            &["reconcile", actions, "1", "0", budget, "start"],
            1,
            r"expected 1\.\.128 inventory rows",
        )?;
    }
    f.expect(
        &["reconcile", actions, "1", "0", "1", "not-a-cursor"],
        1,
        "invalid reconciliation cursor",
    )?;

    // Reserve unused proposed ports while every source is still bound. The
    // stopped grow and rejection checks do not launch listeners on them.
    let leases = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<io::Result<Vec<_>>>()?;
    let new_ports = leases
        .iter()
        .map(|lease| Ok(lease.local_addr()?.port().to_string()))
        .collect::<io::Result<Vec<_>>>()?
        .join(",");
    for (index, owner) in owners.into_iter().enumerate() {
        stop(owner, &format!("stop source owner {index} before growth")).await?;
    }
    let targets = store_paths(&f.root, "target")?;
    let dirs = sources
        .iter()
        .chain(&targets)
        .map(|dir| path(dir))
        .collect::<Result<Vec<_>>>()?;
    let before = file_bytes(&member_file)?;
    let stores = sources
        .iter()
        .map(|dir| snapshot(dir))
        .collect::<Result<Vec<_>>>()?;
    let mut grow = vec!["grow", actions, "0", &new_ports];
    grow.extend(&dirs);
    f.expect(
        &grow,
        1,
        r"expected at most 8 groups with weights 1\.\.=256",
    )?;
    assert_eq!(file_bytes(&member_file)?, before);
    for (dir, old) in sources.iter().zip(&stores) {
        same(old, dir)?;
    }

    grow[2] = "2";
    assert_eq!(
        f.cli(&grow, 0)?,
        "generation=2 scanned_entries=6 moved_objects=1 logical_bytes=15 copies=3 caught_up=1\n"
    );
    f.expect(&["inspect-cluster", actions], 0, r"\Ageneration=2\n")?;
    let after = file_bytes(&member_file)?;
    let stores = sources
        .iter()
        .map(|dir| snapshot(dir))
        .collect::<Result<Vec<_>>>()?;
    let mut reclaim = vec!["reclaim", "preview", actions, "2", &ports[0], "0", "start"];
    reclaim.extend(&dirs);
    for budget in ["0", "9"] {
        reclaim[5] = budget;
        f.expect(&reclaim, 1, "reclaim victim budget")?;
    }
    f.expect(
        &["reconcile", actions, "1", "0", "1", cursor],
        1,
        "reconciliation generation changed",
    )?;
    reclaim[3] = "1";
    reclaim[5] = "1";
    f.expect(&reclaim, 1, "(?i)reclaim|generation")?;
    assert_eq!(file_bytes(&member_file)?, after);
    for (dir, old) in sources.iter().zip(&stores) {
        same(old, dir)?;
    }
    Ok(())
}

async fn exercise(binary: &Path, deadline: Instant) -> Result<()> {
    let fixture = Fixture {
        binary,
        root: TestRoot::new()?,
        deadline,
    };
    maintenance(&fixture).await?;
    cluster(&fixture).await
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    #[test]
    fn outer_watchdog_stops_a_blocked_worker_and_its_inherited_group() {
        let root = TestRoot::new().unwrap();
        let mut child = Command::new("/bin/sh");
        child
            .current_dir(root.path())
            .args(["-c", "( /bin/sleep 1; : > late-child ) & : > started; wait"]);
        let error = supervise(&mut child, Duration::from_millis(300)).unwrap_err();
        assert!(error.contains("deadline"), "{error}");
        assert!(root.path().join("started").exists());
        std::thread::sleep(Duration::from_secs(1));
        assert!(!root.path().join("late-child").exists());
    }

    #[test]
    fn consecutive_synchronous_commands_share_one_deadline() {
        let fixture = Fixture {
            binary: Path::new("/bin/sh"),
            root: TestRoot::new().unwrap(),
            deadline: Instant::now() + Duration::from_secs(1),
        };
        fixture.cli(&["-c", "exit 0"], 0).unwrap();
        let error = fixture.cli(&["-c", "exec /bin/sleep 2"], 0).unwrap_err();
        assert!(error.to_string().contains("deadline"), "{error}");
        let error = fixture.cli(&["-c", ": > late-child"], 0).unwrap_err();
        assert!(error.to_string().contains("deadline"), "{error}");
        assert!(!fixture.root.path().join("late-child").exists());
    }

    #[test]
    fn expired_service_start_does_not_launch_a_child() {
        let fixture = Fixture {
            binary: Path::new("/not-a-fixture-executable"),
            root: TestRoot::new().unwrap(),
            deadline: Instant::now(),
        };
        let error = fixture.start(fixture.root.path(), None).err().unwrap();
        assert!(error.to_string().contains("deadline"), "{error}");
    }

    #[test]
    fn slow_readiness_and_exit_use_the_remaining_fixture_budget() {
        let root = TestRoot::new().unwrap();
        let mut silent = Command::new("/bin/sleep");
        silent.arg("5");
        let deadline = Instant::now() + Duration::from_millis(250);
        let error = root
            .start_until(silent, STARTUP_TIMEOUT, deadline)
            .err()
            .unwrap();
        assert!(error.error.to_string().contains("deadline"), "{error}");

        let mut owner = Command::new("/bin/sh");
        owner.args([
            "-c",
            "trap '' TERM; printf '127.0.0.1:1\n'; exec /bin/sleep 5",
        ]);
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut service = root.start_until(owner, STARTUP_TIMEOUT, deadline).unwrap();
        let error = service.terminate(EXIT_TIMEOUT).unwrap_err();
        assert!(error.to_string().contains("deadline"), "{error}");
    }
}
