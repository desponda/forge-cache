//! Real shared-large pool with independent worker scratch and one stable listener.
#[path = "large_action_pressure.rs"]
mod large_action_pressure;
#[path = "large_action_proof.rs"]
mod large_action_proof;
#[path = "large_turnover_fences.rs"]
mod large_turnover_fences;
#[path = "large_turnover_race.rs"]
mod large_turnover_race;
#[path = "large_turnover_rebuild.rs"]
mod large_turnover_rebuild;
#[path = "large_refusals.rs"]
mod refusals;
use super::{
    CALL, CAPTURE, LivePool, Result, START, TestRoot, api,
    child::{Managed, Process},
    process, refusal, service, triple, until,
    wire::google::bytestream as bs,
};
use bs::byte_stream_client::ByteStreamClient;
use rustix::process::Signal;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    env,
    fs::{self, File, TryLockError},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener},
    os::unix::fs::{MetadataExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::timeout;
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

const SIZE: usize = (16 << 20) + 37;
const FRAME: usize = 32 << 10;
const RPC: Duration = Duration::from_secs(30);
const SPOOL: &str = "FORGE_CLUSTER_SPOOL_DIR";

fn reserve() -> TcpListener {
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap()
}

fn local_binary(setting: &str) -> PathBuf {
    let path = PathBuf::from(env::var_os(setting).unwrap_or_else(|| panic!("set {setting}")));
    assert!(path.is_absolute() && path.is_file(), "{setting}: {path:?}");
    path
}

// The existing Catalog fixture enrolls a standard catalog as part of startup.
// Provision just the same real voting topology here, leaving enrollment to this test.
pub(super) async fn voters(root: &TestRoot) -> ([u16; 3], Vec<Managed>) {
    voters_with_quota(root, 16 << 20).await
}

async fn voters_with_quota(root: &TestRoot, quota: usize) -> ([u16; 3], Vec<Managed>) {
    let etcd = local_binary("FORGE_TEST_ETCD");
    let etcdctl = local_binary("FORGE_TEST_ETCDCTL");
    let held: [[TcpListener; 2]; 3] = std::array::from_fn(|_| [reserve(), reserve()]);
    let ports = held.each_ref().map(|pair| {
        pair.each_ref()
            .map(|listener| listener.local_addr().unwrap().port())
    });
    let urls = ports.map(|pair| pair.map(|port| format!("http://127.0.0.1:{port}")));
    let names = ["v1", "v2", "v3"];
    let roster = names
        .iter()
        .zip(&urls)
        .map(|(name, [_, peer])| format!("{name}={peer}"))
        .collect::<Vec<_>>()
        .join(",");
    let token = root.path().file_name().unwrap().to_str().unwrap();
    let mut voters = Vec::new();
    for (i, reservation) in held.into_iter().enumerate() {
        let [client, peer] = &urls[i];
        let name = names[i];
        let mut command = Command::new(&etcd);
        command
            .env_clear()
            .env("GOMAXPROCS", "2")
            .args([
                "--name",
                name,
                "--initial-cluster",
                &roster,
                "--initial-cluster-token",
                token,
            ])
            .args([
                "--listen-client-urls",
                client,
                "--advertise-client-urls",
                client,
            ])
            .args([
                "--listen-peer-urls",
                peer,
                "--initial-advertise-peer-urls",
                peer,
            ])
            .args(["--initial-cluster-state", "new", "--log-level", "warn"])
            .args([
                "--quota-backend-bytes",
                &quota.to_string(),
                "--max-wals",
                "2",
                "--max-snapshots",
                "2",
            ])
            .arg("--data-dir")
            .arg(root.store(name).unwrap());
        drop(reservation);
        voters.push(Managed::start(root.path(), name, &mut command));
    }
    let endpoints = urls.each_ref().map(|[client, _]| client.as_str()).join(",");
    until(START, "three pinned pool voters", || {
        for voter in &voters {
            voter.alive();
        }
        let health = process::output(
            Command::new(&etcdctl).env_clear().args([
                &format!("--endpoints={endpoints}"),
                "--dial-timeout=500ms",
                "--command-timeout=1s",
                "endpoint",
                "health",
            ]),
            Duration::from_secs(2),
            CAPTURE,
        )
        .ok()?;
        health.status.success().then_some(())
    })
    .await;
    (ports.map(|[client, _]| client), voters)
}

pub(super) fn pool_command(config: &Path, addr: SocketAddrV4) -> Command {
    let mut command = service("quorum-pool");
    command
        .env("FORGE_MIRROR_ACKS", "2")
        .arg(config)
        .arg(addr.port().to_string());
    command
}

fn reject_scratch(command: &mut Command, addr: SocketAddrV4) {
    let stderr = refusal(command).to_ascii_lowercase();
    assert!(
        stderr.contains("spool") || stderr.contains("scratch"),
        "expected a scratch-specific refusal, got {stderr:?}"
    );
    TcpListener::bind(addr).expect("refused pool left a listener");
}

pub(super) fn path_identity(path: &Path) -> (u64, u64) {
    let stat = fs::symlink_metadata(path).unwrap();
    assert!(stat.is_dir());
    (stat.dev(), stat.ino())
}

pub(super) fn scratch_slot(worker: &Process, paths: &[PathBuf; 2]) -> Option<usize> {
    let mut attached = [false; 2];
    for (i, fd) in fs::read_dir(format!("/proc/{}/fd", worker.pid))
        .ok()?
        .enumerate()
    {
        assert!(i < 512, "worker fd scan exceeded fixture bound");
        let Some(target) = fd.ok().and_then(|entry| fs::read_link(entry.path()).ok()) else {
            continue;
        };
        for (attached, path) in attached.iter_mut().zip(paths) {
            *attached |= target == *path;
        }
    }
    match attached {
        [true, false] => Some(0),
        [false, true] => Some(1),
        [false, false] => None,
        [true, true] => panic!("worker {} holds both scratch directories", worker.pid),
    }
}

pub(super) fn assert_released(paths: &[PathBuf; 2], identities: [(u64, u64); 2]) {
    for (path, expected) in paths.iter().zip(identities) {
        assert_eq!(path_identity(path), expected, "scratch replaced: {path:?}");
        assert!(
            path.read_dir().unwrap().next().is_none(),
            "named scratch: {path:?}"
        );
        File::open(path)
            .unwrap()
            .try_lock()
            .expect("pool left a scratch lease after exit");
    }
}

fn block(offset: usize, len: usize) -> Vec<u8> {
    (offset..offset + len)
        .map(|i| (i ^ (i >> 11) ^ (i >> 19)) as u8)
        .collect()
}

fn blob_path() -> String {
    let mut hash = Sha256::new();
    for offset in (0..SIZE).step_by(FRAME) {
        hash.update(block(offset, FRAME.min(SIZE - offset)));
    }
    format!("blobs/{:x}/{SIZE}", hash.finalize())
}

async fn connect(addr: SocketAddrV4) -> Result<Channel> {
    Ok(Endpoint::from_shared(format!("http://{addr}"))?
        .connect_timeout(CALL)
        .timeout(RPC)
        .connect()
        .await?)
}

fn check_receipt(config: &Path, blob: &str) -> Result<()> {
    let output = process::output(
        service("quorum-inventory")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(config)
            .args(["receipts", "1", "-"]),
        START,
        CAPTURE,
    )?;
    assert!(
        output.status.success(),
        "large receipt inventory: {output:?}"
    );
    let page: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(page["generation"], 1);
    assert_eq!(page["remaining"], 0);
    assert!(page.get("next_cursor").is_some_and(Value::is_null));
    let rows = page["entries"].as_array().expect("catalog receipt rows");
    assert_eq!(rows.len(), 1);
    let (_, digest) = blob.split_once('/').unwrap();
    let (hash, size) = digest.split_once('/').unwrap();
    assert_eq!(rows[0]["sha256"], hash);
    assert_eq!(rows[0]["size"], size);
    assert!(rows[0]["mod_revision"].as_str().unwrap().parse::<u64>()? > 0);
    Ok(())
}

async fn upload(addr: SocketAddrV4, blob: &str) -> Result<()> {
    let mut stream = ByteStreamClient::new(connect(addr).await?);
    let resource = format!("uploads/pool-large/{blob}");
    let frames = (0..SIZE).step_by(FRAME).map(move |offset| {
        let len = FRAME.min(SIZE - offset);
        bs::WriteRequest {
            resource_name: if offset == 0 {
                resource.clone()
            } else {
                String::new()
            },
            write_offset: offset as i64,
            finish_write: offset + len == SIZE,
            data: block(offset, len),
        }
    });
    let mut request = Request::new(tokio_stream::iter(frames));
    request.set_timeout(RPC);
    let response = timeout(RPC, stream.write(request)).await??;
    assert_eq!(response.into_inner().committed_size, SIZE as i64);
    Ok(())
}

async fn read(addr: SocketAddrV4, blob: &str) -> Result<()> {
    timeout(RPC, async {
        let channel = connect(addr).await?;
        let caps = api::capabilities_client::CapabilitiesClient::new(channel.clone())
            .get_capabilities(api::GetCapabilitiesRequest::default())
            .await?
            .into_inner()
            .cache_capabilities
            .expect("pooled capabilities");
        assert_eq!(caps.max_cas_blob_size_bytes, 128 << 20);
        let mut request = Request::new(bs::ReadRequest {
            resource_name: blob.to_owned(),
            ..Default::default()
        });
        request.set_timeout(RPC);
        let mut body = ByteStreamClient::new(channel)
            .max_decoding_message_size((64 << 10) + 32)
            .read(request)
            .await?
            .into_inner();
        let mut offset = 0;
        while let Some(frame) = body.message().await? {
            let len = frame.data.len();
            assert!((1..=64 << 10).contains(&len), "invalid read frame");
            assert!(len <= SIZE - offset, "pool returned extra payload");
            assert_eq!(frame.data, block(offset, len), "payload at {offset}");
            offset += len;
        }
        assert_eq!(offset, SIZE, "pool returned a truncated object");
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires local etcd and etcdctl on Linux and at least 768 MiB of disposable TMPDIR space"]
async fn shared_large_workers_require_isolated_scratch_and_survive_pool_reopen() -> Result<()> {
    timeout(Duration::from_secs(180), exercise()).await?
}

async fn exercise() -> Result<()> {
    let root = TestRoot::new()?;
    let capacity = rustix::fs::statvfs(root.path())?;
    assert!(capacity.f_bavail.saturating_mul(capacity.f_frsize) >= 768 << 20);
    let (endpoints, voters) = voters(&root).await;
    let owners: [_; 3] = std::array::from_fn(|slot| {
        let path = root.store(&format!("large-owner-{slot}")).unwrap();
        let mut command = root.owner(&path, 0);
        command
            .env("FORGE_LARGE_BLOBS", "1")
            .env("FORGE_LARGE_INVENTORY", "1")
            .env("FORGE_MAX_BYTES", (64 << 20).to_string())
            .env("FORGE_MAX_PARTS", "4096");
        root.start(command, START).expect("large owner readiness")
    });
    let config = root.path().join("large.conf");
    let output = process::output(
        service("quorum-init-large")
            .env("FORGE_MIRROR_ACKS", "2")
            .arg(&config)
            .arg(triple(endpoints))
            .arg(triple(
                owners.each_ref().map(|owner| owner.ready.address.port()),
            )),
        START,
        CAPTURE,
    )?;
    assert!(
        output.status.success() && output.stdout.is_empty(),
        "enroll large: {output:?}"
    );
    let bootstrap = fs::read(&config)?;
    let SocketAddr::V4(addr) = reserve().local_addr()? else {
        unreachable!()
    };
    let scratch = root.store("scratch")?.canonicalize()?;
    let paths = ["worker-0", "worker-1"].map(|name| scratch.join(name));
    reject_scratch(&mut pool_command(&config, addr), addr);
    fs::create_dir(&paths[0])?;
    reject_scratch(pool_command(&config, addr).env(SPOOL, &scratch), addr);
    assert!(!paths[1].exists(), "refusal created missing scratch");
    symlink(&paths[0], &paths[1])?;
    reject_scratch(pool_command(&config, addr).env(SPOOL, &scratch), addr);
    assert_eq!(fs::read_link(&paths[1])?, paths[0]);
    fs::remove_file(&paths[1])?;
    fs::create_dir(&paths[1])?;
    let identities = paths.each_ref().map(|path| path_identity(path));
    assert_ne!(identities[0], identities[1]);

    let pool_log = root.store("pool-initial")?;
    let pool = LivePool::launch(
        &pool_log,
        pool_command(&config, addr).env(SPOOL, &scratch),
        addr,
    )
    .await;
    let pids: Vec<_> = pool.workers().into_iter().collect();
    let [first, second] = pids.as_slice() else {
        panic!("expected two pool workers")
    };
    let (victim, survivor) = (Process::open(*first)?, Process::open(*second)?);
    let victim_slot = scratch_slot(&victim, &paths).expect("victim scratch descriptor");
    assert_eq!(scratch_slot(&survivor, &paths), Some(1 - victim_slot));
    for path in &paths {
        assert!(matches!(
            File::open(path)?.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
    }
    let blob = blob_path();
    {
        let _paused = survivor.pause(CALL).await;
        upload(addr, &blob).await?;
    }

    check_receipt(&config, &blob)?;
    let parent = pool.loss(&victim, &survivor).await;
    // With the supervisor stopped and the victim exited, only this worker
    // can serve the fresh connection on the original client address.
    let survived = read(addr, &blob).await;
    parent.send(Signal::CONT);
    survived?;
    let replacement = pool.replacement(&victim, &survivor).await;
    until(START, "replacement to acquire its original scratch", || {
        (scratch_slot(&replacement, &paths) == Some(victim_slot)).then_some(())
    })
    .await;
    {
        let _paused = survivor.pause(CALL).await;
        read(addr, &blob).await?;
    }
    assert_eq!(pool.process.output().0, format!("{addr}\n"));
    pool.process.stop().await;
    drop(pool);
    assert_released(&paths, identities);

    let restart_log = root.store("pool-cold")?;
    let cold = LivePool::launch(
        &restart_log,
        pool_command(&config, addr).env(SPOOL, &scratch),
        addr,
    )
    .await;
    let mut slots = cold
        .workers()
        .into_iter()
        .map(|pid| scratch_slot(&Process::open(pid).unwrap(), &paths).unwrap())
        .collect::<Vec<_>>();
    slots.sort_unstable();
    assert_eq!(slots, [0, 1]);
    read(addr, &blob).await?;
    check_receipt(&config, &blob)?;
    cold.process.stop().await;
    drop(cold);
    assert_released(&paths, identities);
    assert_eq!(
        fs::read(&config)?,
        bootstrap,
        "worker lifecycle changed bootstrap"
    );
    for mut owner in owners {
        assert!(owner.terminate(START)?.status.success());
    }
    for voter in voters {
        voter.kill().await;
    }
    Ok(())
}
