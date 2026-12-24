//! Process-local fixture for live prefill with one unavailable source.
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use forge_service::store::Store;
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};
use tonic::{Request, transport::Channel};
use wire::build::bazel::remote::execution::v2::{
    self as api, content_addressable_storage_client::ContentAddressableStorageClient,
};

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(clippy::doc_lazy_continuation)] // Upstream protobuf comments.
pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/api.rs"));
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Cas = ContentAddressableStorageClient<Channel>;
const DEADLINE: Duration = Duration::from_secs(5);
const PROCESS_DEADLINE: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(10);
const LOG_LIMIT: usize = 4096;
const MAX_BYTES: u64 = 16 << 20;
const MAX_OBJECTS: u64 = 1024;
const MAX_PARTS: u64 = 4096;

#[tokio::test]
async fn prefill_defers_one_source_then_completes_growth_after_restart() -> Result<()> {
    timeout(Duration::from_secs(90), growth_outage()).await?
}

async fn growth_outage() -> Result<()> {
    let root = Arc::new(Root::new()?);
    let authority = root.dir("actions")?;
    let sources = root.dirs("owner", 6)?;
    let targets = root.dirs("target", 3)?;
    let strict_targets = root.dirs("strict-target", 3)?;

    let mut owners = Vec::new();
    let mut ports = Vec::new();
    for source in &sources {
        let (owner, port) = owner(&root, source, 0).await?;
        owners.push(Some(owner));
        ports.push(port);
    }
    let (original_router, router_port) = router(&root, &authority, &ports).await?;
    let mut cache = connect(router_port).await?;

    // Known buckets from the 1:1 -> 1:1:2 trace. beta, south, partial
    // and three move to the new group. left and right stay in place.
    let [left, right, beta, south, partial, late] = [
        Blob::new(b"left", 3894),
        Blob::new(b"right", 1063),
        Blob::new(b"beta", 20212),
        Blob::new(b"south", 43565),
        Blob::new(b"partial", 13464),
        Blob::new(b"three", 23435),
    ];
    write(&mut cache, &[&left, &right, &beta, &south]).await?;
    // This independently readable payload lives only on the member that
    // will be stopped. It proves that a deferred source is scanned later.
    let mut lone = connect(ports[0]).await?;
    write(&mut lone, &[&partial]).await?;
    read(&mut lone, &partial).await?;
    for port in ports.iter().copied().skip(1) {
        assert_presence(&mut connect(port).await?, &[&partial], &[&partial]).await?;
    }
    drop(lone);

    // Reserve the proposed ports while all old ports are still occupied.
    // The target stores remain offline through both prefill passes and cutover.
    let reserve: Vec<_> = (0..3)
        .map(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .collect::<io::Result<_>>()?;
    let new_ports: Vec<_> = reserve
        .iter()
        .map(|listener| listener.local_addr().map(|a| a.port()))
        .collect::<io::Result<_>>()?;
    let new_triple = triples(&new_ports).pop().unwrap();
    owners[0].take().unwrap().kill().await?;

    let mut strict = prefill_command(&root, &authority, &new_triple, &strict_targets);
    let strict = Process::spawn(&root, &mut strict)?.finish().await?;
    assert!(
        !strict.status.success() && strict.status.code() == Some(1),
        "{strict:?}"
    );
    let reason = strict.stderr.to_ascii_lowercase();
    assert!(
        reason.contains("code: unavailable")
            && (reason.contains("owner unavailable") || reason.contains("connection refused")),
        "strict prefill failed for an unexpected reason: {strict:?}"
    );

    let mut defer = prefill_command(&root, &authority, &new_triple, &targets);
    defer.env("FORGE_PREFILL_DEFER", "1");
    let pending = Process::spawn(&root, &mut defer)?;
    // Probe the existing placement while the defer operation and the outage
    // are in effect. The healthy triple must still accept all three writes.
    let (deferred, traffic) = tokio::join!(pending.finish(), async {
        read(&mut cache, &beta).await?;
        read(&mut cache, &south).await?;
        assert_presence(&mut cache, &[&right, &south], &[]).await
    });
    traffic?;
    let deferred = deferred?.success()?;
    let report = fields(&deferred)?;
    assert_eq!(field(&report, "deferred_sources")?, "1");
    assert_eq!(field(&report, "budget_exhausted")?, "false");
    assert_eq!(field(&report, "copied")?, "2");
    assert_eq!(field(&report, "logical_bytes")?, "9");
    check_stages(
        &targets,
        &[&beta, &south],
        &[&partial, &late, &left, &right],
    )?;

    // A newly acknowledged write in the healthy triple occurs after the
    // deferred pass. It must be found by the resumed strict pass.
    write(&mut cache, &[&late]).await?;
    for port in &ports[3..6] {
        read(&mut connect(*port).await?, &late).await?;
    }
    let (restarted, port) = owner(&root, &sources[0], ports[0]).await?;
    assert_eq!(port, ports[0]);
    read(&mut connect(port).await?, &partial).await?;
    owners[0] = Some(restarted);
    let mut resume = prefill_command(&root, &authority, &new_triple, &targets);
    let output = Process::spawn(&root, &mut resume)?
        .finish()
        .await?
        .success()?;
    let report = fields(&output)?;
    assert_eq!(field(&report, "budget_exhausted")?, "false");
    assert_eq!(field(&report, "copied")?, "2");
    assert_eq!(field(&report, "logical_bytes")?, "12");
    if let Some(count) = report.get("deferred_sources") {
        assert_eq!(*count, "0");
    }
    check_stages(
        &targets,
        &[&beta, &south, &partial, &late],
        &[&left, &right],
    )?;

    drop(cache);
    original_router.kill().await?;
    for owner in owners.into_iter().flatten() {
        owner.kill().await?;
    }
    let mut cutover = root.command();
    cutover
        .arg("finish-growth")
        .arg(&authority)
        .arg("2")
        .arg(&new_triple)
        .args(&sources)
        .args(&targets);
    let result = Process::spawn(&root, &mut cutover)?
        .finish()
        .await?
        .success()?;
    let report = fields(&result)?;
    assert_eq!(field(&report, "generation")?, "2");
    assert_eq!(field(&report, "moved_objects")?, "4");
    assert_eq!(field(&report, "logical_bytes")?, "21");
    assert_eq!(field(&report, "caught_up")?, "0");
    assert_eq!(field(&report, "copies")?, "3");

    let mut grown = Vec::new();
    for (source, &port) in sources.iter().zip(&ports) {
        grown.push(owner(&root, source, port).await?.0);
    }
    for ((lease, target), &port) in reserve.into_iter().zip(&targets).zip(&new_ports) {
        drop(lease);
        grown.push(owner(&root, target, port).await?.0);
        let mut mirror = connect(port).await?;
        for moving in [&beta, &south, &late, &partial] {
            read(&mut mirror, moving).await?;
        }
    }
    ports.extend(&new_ports);
    let (grown_router, port) = router(&root, &authority, &ports).await?;
    let mut grown_cache = connect(port).await?;
    let all = [&left, &right, &beta, &south, &late, &partial];
    assert_presence(&mut grown_cache, &all, &[]).await?;
    for item in all {
        read(&mut grown_cache, item).await?;
    }
    drop(grown_cache);
    grown_router.kill().await?;
    for owner in grown {
        owner.kill().await?;
    }
    Ok(())
}

struct Blob {
    data: &'static [u8],
    key: [u8; 32],
    digest: api::Digest,
}

impl Blob {
    fn new(data: &'static [u8], bucket: u16) -> Self {
        let hash = Sha256::digest(data);
        let key: [u8; 32] = hash.into();
        assert_eq!(u16::from_le_bytes([key[0], key[1]]), bucket);
        let digest = api::Digest {
            hash: format!("{hash:x}"),
            size_bytes: data.len() as i64,
        };
        Self { data, key, digest }
    }
}

async fn connect(port: u16) -> Result<Cas> {
    let endpoint =
        Channel::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(DEADLINE);
    Ok(
        Cas::new(timeout(DEADLINE, endpoint.connect()).await??)
            .max_decoding_message_size(64 * 1024),
    )
}

async fn write(cas: &mut Cas, blobs: &[&Blob]) -> Result<()> {
    let mut request = Request::new(api::BatchUpdateBlobsRequest {
        requests: blobs
            .iter()
            .map(|blob| api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.data.to_vec(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    });
    request.set_timeout(DEADLINE);
    let replies = timeout(DEADLINE, cas.batch_update_blobs(request))
        .await??
        .into_inner()
        .responses;
    assert_eq!(replies.len(), blobs.len());
    for (reply, blob) in replies.iter().zip(blobs) {
        assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
        assert_eq!(
            reply.status.as_ref().map_or(0, |status| status.code),
            0,
            "{reply:?}"
        );
    }
    Ok(())
}

async fn read(cas: &mut Cas, blob: &Blob) -> Result<()> {
    let mut request = Request::new(api::BatchReadBlobsRequest {
        digests: vec![blob.digest.clone()],
        ..Default::default()
    });
    request.set_timeout(DEADLINE);
    let replies = timeout(DEADLINE, cas.batch_read_blobs(request))
        .await??
        .into_inner()
        .responses;
    let [reply] = replies.as_slice() else {
        panic!("unexpected batch length: {replies:?}")
    };
    assert_eq!(reply.digest.as_ref(), Some(&blob.digest));
    assert_eq!(
        reply.status.as_ref().map_or(0, |status| status.code),
        0,
        "{reply:?}"
    );
    assert_eq!(reply.compressor, 0);
    assert_eq!(&reply.data[..], blob.data);
    Ok(())
}

async fn assert_presence(cas: &mut Cas, blobs: &[&Blob], absent: &[&Blob]) -> Result<()> {
    let mut request = Request::new(api::FindMissingBlobsRequest {
        blob_digests: blobs.iter().map(|blob| blob.digest.clone()).collect(),
        ..Default::default()
    });
    request.set_timeout(DEADLINE);
    let reply = timeout(DEADLINE, cas.find_missing_blobs(request))
        .await??
        .into_inner();
    assert_eq!(
        reply.missing_blob_digests,
        absent
            .iter()
            .map(|blob| blob.digest.clone())
            .collect::<Vec<_>>()
    );
    Ok(())
}

fn check_stages(paths: &[PathBuf], present: &[&Blob], absent: &[&Blob]) -> Result<()> {
    for path in paths {
        let store = Store::open(path, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)?;
        for blob in present {
            assert_eq!(
                store.get(blob.key, blob.data.len() as u64)?.as_deref(),
                Some(blob.data)
            );
        }
        for blob in absent {
            assert!(store.get(blob.key, blob.data.len() as u64)?.is_none());
        }
    }
    Ok(())
}

fn triples(ports: &[u16]) -> Vec<String> {
    let (groups, remainder) = ports.as_chunks::<3>();
    assert!(remainder.is_empty());
    groups
        .iter()
        .map(|[a, b, c]| format!("{a},{b},{c}"))
        .collect()
}

async fn owner(root: &Arc<Root>, path: &Path, port: u16) -> Result<(Process, u16)> {
    let mut command = root.command();
    command
        .arg(path)
        .arg(port.to_string())
        .env("FORGE_PREFILL_SOURCE", "1");
    let mut process = Process::spawn(root, &mut command)?;
    let bound = process.ready().await?;
    assert!(port == 0 || port == bound);
    Ok((process, bound))
}

async fn router(root: &Arc<Root>, path: &Path, ports: &[u16]) -> Result<(Process, u16)> {
    let mut command = root.command();
    command
        .arg("cluster")
        .arg(path)
        .arg("0")
        .args(triples(ports));
    let mut process = Process::spawn(root, &mut command)?;
    let port = process.ready().await?;
    Ok((process, port))
}

fn prefill_command(root: &Root, authority: &Path, triple: &str, targets: &[PathBuf]) -> Command {
    let mut command = root.command();
    command
        .arg("prefill")
        .arg(authority)
        .args(["2", triple, "32"])
        .args(targets);
    command
}

fn fields(output: &str) -> Result<BTreeMap<&str, &str>> {
    let mut fields = BTreeMap::new();
    for token in output.split_whitespace() {
        let (key, value) = token.split_once('=').ok_or("invalid maintenance summary")?;
        if fields.insert(key, value).is_some() {
            return Err("duplicate maintenance summary field".into());
        }
    }
    Ok(fields)
}

fn field<'a>(fields: &BTreeMap<&str, &'a str>, key: &str) -> Result<&'a str> {
    fields
        .get(key)
        .copied()
        .ok_or_else(|| format!("missing maintenance summary field {key}").into())
}

struct Root {
    path: PathBuf,
    preserve: AtomicBool,
}

impl Root {
    fn new() -> io::Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        for _ in 0..32 {
            let path = env::temp_dir().canonicalize()?.join(format!(
                "forge-growth-outage-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => {
                    return Ok(Self {
                        path,
                        preserve: AtomicBool::new(false),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "could not reserve a private growth fixture directory",
        ))
    }

    fn dir(&self, name: &str) -> io::Result<PathBuf> {
        let path = self.path.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(path)
    }

    fn dirs(&self, prefix: &str, count: usize) -> io::Result<Vec<PathBuf>> {
        (0..count)
            .map(|i| self.dir(&format!("{prefix}-{i}")))
            .collect()
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
        command
            .current_dir(&self.path)
            .env_clear()
            .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
            .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
            .env("FORGE_MAX_PARTS", MAX_PARTS.to_string());
        command
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        if self.preserve.load(Ordering::Relaxed) {
            eprintln!("growth fixture retained at {}", self.path.display());
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("growth fixture cleanup failed: {error}");
        }
    }
}

#[derive(Default)]
struct Log {
    bytes: Vec<u8>,
    done: bool,
    truncated: bool,
}

fn capture(mut pipe: impl Read + Send + 'static, log: Arc<Mutex<Log>>) -> io::Result<()> {
    std::thread::Builder::new()
        .name("growth-outage-log".into())
        .spawn(move || {
            let mut buf = [0; 1024];
            loop {
                match pipe.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let mut log = log.lock().unwrap();
                        let allowed = n.min(LOG_LIMIT - log.bytes.len());
                        log.bytes.extend_from_slice(&buf[..allowed]);
                        log.truncated |= allowed != n;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => {
                        log.lock().unwrap().truncated = true;
                        break;
                    }
                }
            }
            log.lock().unwrap().done = true;
        })?;
    Ok(())
}

struct Process {
    child: Child,
    root: Arc<Root>,
    out: Arc<Mutex<Log>>,
    err: Arc<Mutex<Log>>,
}

#[derive(Debug)]
struct Exit {
    status: ExitStatus,
    stdout: String,
    stderr: String,
}

impl Exit {
    fn success(self) -> Result<String> {
        if !self.status.success() {
            return Err(format!("maintenance command failed: {self:?}").into());
        }
        Ok(self.stdout)
    }
}

impl Process {
    fn spawn(root: &Arc<Root>, command: &mut Command) -> Result<Self> {
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut process = Self {
            child: command.spawn()?,
            root: root.clone(),
            out: Arc::default(),
            err: Arc::default(),
        };
        capture(
            process.child.stdout.take().ok_or("missing child stdout")?,
            process.out.clone(),
        )?;
        capture(
            process.child.stderr.take().ok_or("missing child stderr")?,
            process.err.clone(),
        )?;
        Ok(process)
    }

    async fn ready(&mut self) -> Result<u16> {
        timeout(PROCESS_DEADLINE, async {
            loop {
                if self.child.try_wait()?.is_some() {
                    let exit = self.exit().await?;
                    return Err(format!("service exited before readiness: {exit:?}").into());
                }
                {
                    let log = self.out.lock().unwrap();
                    if let Some(end) = log.bytes.iter().position(|&b| b == b'\n') {
                        let address: SocketAddrV4 =
                            std::str::from_utf8(&log.bytes[..end])?.parse()?;
                        if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
                            return Err("unexpected fixture listener address".into());
                        }
                        return Ok(address.port());
                    }
                    if log.truncated {
                        return Err("service startup output exceeded fixture bound".into());
                    }
                }
                sleep(POLL).await;
            }
        })
        .await?
    }

    async fn exit(&mut self) -> Result<Exit> {
        timeout(PROCESS_DEADLINE, async {
            loop {
                if let Some(status) = self.child.try_wait()? {
                    let stdout = self.out.lock().unwrap();
                    let stderr = self.err.lock().unwrap();
                    if stdout.done && stderr.done {
                        if stdout.truncated || stderr.truncated {
                            return Err("child output exceeded fixture bound".into());
                        }
                        return Ok(Exit {
                            status,
                            stdout: std::str::from_utf8(&stdout.bytes)?.into(),
                            stderr: String::from_utf8_lossy(&stderr.bytes).into_owned(),
                        });
                    }
                }
                sleep(POLL).await;
            }
        })
        .await?
    }

    async fn finish(mut self) -> Result<Exit> {
        self.exit().await
    }

    async fn kill(mut self) -> Result<()> {
        self.child.kill()?;
        let exit = self.exit().await?;
        assert_eq!(exit.status.signal(), Some(9), "{exit:?}");
        Ok(())
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let until = Instant::now() + Duration::from_millis(250);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) if Instant::now() < until => std::thread::sleep(POLL),
                _ => {
                    self.root.preserve.store(true, Ordering::Relaxed);
                    return;
                }
            }
        }
    }
}
