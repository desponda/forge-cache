//! Process supervision and loopback observations for the RAM benchmarks.
use crate::Result;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read},
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::{sleep, timeout},
};

pub const CALL_TIMEOUT: Duration = Duration::from_secs(5);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const STARTUP_BYTES: u64 = 256;
const METRICS_BYTES: u64 = 16 * 1024;
const REAP_TIMEOUT: Duration = Duration::from_secs(3);
const DROP_TIMEOUT: Duration = Duration::from_millis(250);
const REAP_POLL: Duration = Duration::from_millis(10);

pub struct TrialDir(pub PathBuf, AtomicBool);

impl AsRef<std::path::Path> for TrialDir {
    fn as_ref(&self) -> &std::path::Path {
        &self.0
    }
}

impl TrialDir {
    pub fn new() -> io::Result<Self> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let root = env::temp_dir().canonicalize()?;
        for _ in 0..32 {
            let dir = root.join(format!(
                "forge-ram-load-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&dir) {
                Ok(()) => return Ok(Self(dir, AtomicBool::new(false))),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "could not reserve a private trial directory",
        ))
    }

    fn retain_unless_reaped(&self, until: Instant, mut try_reap: impl FnMut() -> io::Result<bool>) {
        loop {
            match try_reap() {
                Ok(true) => return,
                Ok(false) => {
                    let remaining = until.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    std::thread::sleep(REAP_POLL.min(remaining));
                }
                Err(_) => break,
            }
        }
        // A stuck child may still hold or write the store.
        self.1.store(true, Ordering::Relaxed);
    }
}

impl Drop for TrialDir {
    fn drop(&mut self) {
        if self.1.load(Ordering::Relaxed) {
            eprintln!(
                "benchmark child could not be reaped, preserving {}",
                self.0.display()
            );
            return;
        }
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("temporary trial cleanup failed: {error}");
        }
    }
}

// Constructed before waiting for startup so errors and signal cancellation
// still kill and reap the child before its disposable directory is removed.
pub struct Server {
    process: Child,
    dir: Arc<TrialDir>,
}

impl Server {
    pub fn command(binary: &Path, dir: &Path) -> Command {
        let mut cmd = Command::new(binary);
        cmd.current_dir(dir)
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        cmd
    }

    pub async fn start(
        mut command: Command,
        dir: &Arc<TrialDir>,
        diagnostic: Option<&str>,
    ) -> Result<(Self, SocketAddrV4, Option<SocketAddrV4>)> {
        let mut server = Self {
            process: command.spawn()?,
            dir: dir.clone(),
        };
        let stdout = server.process.stdout.take().ok_or("missing child stdout")?;
        let (send, receive) = oneshot::channel();
        std::thread::Builder::new()
            .name("ram-load-startup".into())
            .spawn(move || {
                let mut line = String::new();
                let result = BufReader::new(stdout)
                    .take(STARTUP_BYTES)
                    .read_line(&mut line)
                    .map(|_| line);
                let _ = send.send(result);
            })?;
        let line = timeout(STARTUP_TIMEOUT, receive).await??;
        let (address, diagnostic) = startup(&line?, diagnostic)?;
        Ok((server, address, diagnostic))
    }

    pub fn pid(&self) -> u32 {
        self.process.id()
    }

    pub fn running(&mut self) -> io::Result<()> {
        if let Some(status) = self.process.try_wait()? {
            return Err(io::Error::other(format!(
                "service exited during the trial ({status})"
            )));
        }
        Ok(())
    }

    pub async fn stop(mut self) -> Result<()> {
        // A normal exit cannot establish recovery after abrupt process loss.
        self.running()?;
        self.process.kill()?;
        let status = timeout(REAP_TIMEOUT, async {
            loop {
                if let Some(status) = self.process.try_wait()? {
                    return Ok::<_, io::Error>(status);
                }
                sleep(REAP_POLL).await;
            }
        })
        .await
        .map_err(|_| io::Error::other("benchmark child reap deadline expired"))??;
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            if status.signal() != Some(9) {
                return Err(format!("expected SIGKILL, got {status}").into());
            }
        }
        #[cfg(not(unix))]
        if status.success() {
            return Err("benchmark child exited successfully before interruption".into());
        }
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.process.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        let _ = self.process.kill();
        self.dir
            .retain_unless_reaped(Instant::now() + DROP_TIMEOUT, || {
                self.process.try_wait().map(|status| status.is_some())
            });
    }
}

fn loopback(text: &str) -> Result<SocketAddrV4> {
    let address: SocketAddrV4 = text.parse()?;
    if address.ip().octets() != [127, 0, 0, 1] || address.port() == 0 {
        return Err("expected a bound IPv4 loopback address".into());
    }
    Ok(address)
}

fn startup(text: &str, diagnostic: Option<&str>) -> Result<(SocketAddrV4, Option<SocketAddrV4>)> {
    let line = text
        .strip_suffix('\n')
        .ok_or("missing bounded service startup line")?;
    if let Some(diagnostic) = diagnostic {
        let (address, inventory) = line
            .split_once(diagnostic)
            .ok_or("missing diagnostic listener address")?;
        let address = loopback(address)?;
        let inventory = loopback(inventory)?;
        if address == inventory {
            return Err("diagnostic and gRPC addresses overlap".into());
        }
        Ok((address, Some(inventory)))
    } else {
        Ok((loopback(line)?, None))
    }
}

pub async fn owner_reads(address: SocketAddrV4) -> Result<[u64; 2]> {
    read_counters(&metrics(address, false).await?)
}

pub(crate) async fn metrics(address: SocketAddrV4, retry_busy: bool) -> Result<String> {
    timeout(CALL_TIMEOUT, async {
        loop {
            if let Some(body) = scrape(address, retry_busy).await? {
                return Ok(body);
            }
            sleep(REAP_POLL).await;
        }
    })
    .await?
}

async fn scrape(address: SocketAddrV4, retry_busy: bool) -> Result<Option<String>> {
    let mut stream = TcpStream::connect(address).await?;
    stream
        .write_all(format!("GET /metrics HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
        .await?;
    let mut response = Vec::new();
    stream
        .take(METRICS_BYTES + 1)
        .read_to_end(&mut response)
        .await?;
    if response.len() as u64 > METRICS_BYTES {
        return Err("owner metrics exceeded response limit".into());
    }
    let text = std::str::from_utf8(&response)?;
    let (headers, body) = text
        .split_once("\r\n\r\n")
        .ok_or("malformed owner metrics response")?;
    let mut lines = headers.lines();
    let status = lines.next().and_then(|line| {
        let mut parts = line.split_whitespace();
        match parts.next()? {
            "HTTP/1.0" | "HTTP/1.1" => parts.next(),
            _ => None,
        }
    });
    match status {
        Some("200") => {}
        Some("503") if retry_busy => return Ok(None),
        _ => return Err("metrics request failed".into()),
    }
    let length = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>())
    });
    if length.transpose()? != Some(body.len()) {
        return Err("incomplete metrics body".into());
    }
    Ok(Some(body.to_owned()))
}

pub(crate) fn counter(body: &str, prefix: &str) -> Result<u64> {
    let mut samples = body.lines().filter_map(|line| line.strip_prefix(prefix));
    let value = samples
        .next()
        .ok_or_else(|| format!("missing metrics sample {prefix}"))?
        .parse()?;
    if samples.next().is_some() {
        return Err(format!("duplicate metrics sample {prefix}").into());
    }
    Ok(value)
}

fn read_counters(body: &str) -> Result<[u64; 2]> {
    Ok([
        counter(body, "forge_cache_bytestream_reads_total{role=\"origin\"} ")?,
        counter(body, "forge_cache_bytestream_reads_total{role=\"joined\"} ")?,
    ])
}

pub struct FrontendReads {
    pub hits: u64,
    pub misses: u64,
    pub fills: u64,
    pub failures: u64,
    pub joins: u64,
}

impl FrontendReads {
    pub async fn scrape(address: SocketAddrV4) -> Result<Self> {
        let body = metrics(address, true).await?;
        let read = |name| counter(&body, name);
        Ok(Self {
            joins: read("forge_cache_frontend_ram_coalesced_joins_total ")
                .map_err(|err| format!("shared-v3 requires a coalescing-enabled service: {err}"))?,
            hits: read("forge_cache_frontend_ram_hits_total ")?,
            misses: read("forge_cache_frontend_ram_misses_total ")?,
            fills: read("forge_cache_frontend_ram_verified_fills_total ")?,
            failures: read("forge_cache_frontend_ram_failures_total ")?,
        })
    }

    pub fn since(&self, before: &Self) -> Result<Self> {
        let delta = |now: u64, start| now.checked_sub(start).ok_or("frontend counter reset");
        Ok(Self {
            hits: delta(self.hits, before.hits)?,
            misses: delta(self.misses, before.misses)?,
            fills: delta(self.fills, before.fills)?,
            failures: delta(self.failures, before.failures)?,
            joins: delta(self.joins, before.joins)?,
        })
    }
}

pub fn binary_hash(binary: &Path) -> io::Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut fs::File::open(binary)?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

pub fn rss(pids: [u32; 3]) -> Result<Option<[u64; 3]>> {
    proc_memory(pids, "VmRSS:")
}

pub fn high_water(pids: [u32; 3]) -> Result<Option<[u64; 3]>> {
    proc_memory(pids, "VmHWM:")
}

fn proc_memory(pids: [u32; 3], field: &str) -> Result<Option<[u64; 3]>> {
    if !cfg!(target_os = "linux") {
        return Ok(None);
    }
    let mut values = [0; 3];
    for (i, pid) in pids.into_iter().enumerate() {
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        values[i] = proc_kib(&status, field).ok_or_else(|| format!("missing {field}"))?;
        if values[i] == 0 {
            return Err("process has no reportable RSS".into());
        }
    }
    Ok(Some(values))
}

fn proc_kib(text: &str, field: &str) -> Option<u64> {
    let mut words = text
        .lines()
        .find_map(|line| line.strip_prefix(field))?
        .split_whitespace();
    let value = words.next()?.parse().ok()?;
    (words.next()? == "kB" && words.next().is_none()).then_some(value)
}

pub fn machine() -> Value {
    let release = fs::read_to_string("/proc/sys/kernel/osrelease").ok();
    let cpu = fs::read_to_string("/proc/cpuinfo").ok().and_then(|text| {
        text.lines()
            .filter_map(|line| line.split_once(':'))
            .find_map(|(name, value)| {
                matches!(name.trim(), "model name" | "Hardware").then(|| value.trim().to_owned())
            })
    });
    let memory = fs::read_to_string("/proc/meminfo")
        .ok()
        .as_deref()
        .and_then(|text| proc_kib(text, "MemTotal:"))
        .and_then(|kib| kib.checked_mul(1024));
    #[cfg(target_os = "linux")]
    let filesystem = rustix::fs::statfs(env::temp_dir())
        .ok()
        .map(|stat| stat.f_type);
    #[cfg(not(target_os = "linux"))]
    let filesystem: Option<i64> = None;
    json!({
        "arch": env::consts::ARCH, "os": env::consts::OS, "cpu": cpu, "release": release.as_deref().map(str::trim),
        "logicalCpus": std::thread::available_parallelism().ok().map(usize::from), "memoryBytes": memory,
        "fsType": filesystem
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_startup_and_metric_parsers_reject_ambiguous_replies() {
        assert!(
            startup(
                "127.0.0.1:9001 inventory=127.0.0.1:9002\n",
                Some(" inventory=")
            )
            .is_ok()
        );
        assert!(startup("127.0.0.1:9001 metrics=127.0.0.1:9002\n", Some(" metrics=")).is_ok());
        for bad in [
            "0.0.0.0:9001\n",
            "127.0.0.1:0\n",
            "127.0.0.1:9001",
            "127.0.0.1:9001 unexpected\n",
        ] {
            assert!(startup(bad, None).is_err());
        }
        assert!(
            startup(
                "127.0.0.1:9001 inventory=127.0.0.1:9001\n",
                Some(" inventory=")
            )
            .is_err()
        );
        let body = "forge_cache_bytestream_reads_total{role=\"origin\"} 8\nforge_cache_bytestream_reads_total{role=\"joined\"} 0\n";
        assert_eq!(read_counters(body).unwrap(), [8, 0]);
        assert!(read_counters(&body.repeat(2)).is_err());
        assert!(read_counters(body.lines().next().unwrap()).is_err());
        assert_eq!(proc_kib("VmRSS:\t1024 kB\n", "VmRSS:"), Some(1024));
        assert_eq!(proc_kib("VmRSS: 1 MiB\n", "VmRSS:"), None);
    }

    const HOLD_CHILD: &str = "FORGE_TEST_RAM_LOAD_HOLD_CHILD";
    const CHILD_READY: &str = "held-child.ready";

    #[test]
    #[ignore = "launched by the cleanup tests"]
    fn held_child() {
        if env::var_os(HOLD_CHILD).is_none() {
            return;
        }
        std::fs::File::create_new(CHILD_READY).unwrap();
        // The parent keeps stdin open without writing. If the parent goes
        // away, EOF lets this fixture exit without an orphaned sleeper.
        let _ = io::stdin().read(&mut [0]).unwrap();
    }

    fn running_child() -> (Server, PathBuf) {
        let dir = Arc::new(TrialDir::new().unwrap());
        let path = dir.0.clone();
        let marker = path.join(CHILD_READY);
        // This file is included at different nesting levels by the examples.
        // Libtest's exact name excludes the crate name from module_path!().
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = format!("{module}::held_child");
        let child = Command::new(env::current_exe().unwrap())
            .args(["--ignored", "--exact", &name])
            .current_dir(&path)
            .env(HOLD_CHILD, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut server = Server {
            process: child,
            dir,
        };
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        while !marker.try_exists().unwrap() {
            server
                .running()
                .expect("fixture child exited before readiness");
            assert!(
                Instant::now() < deadline,
                "fixture child readiness timed out"
            );
            std::thread::sleep(REAP_POLL);
        }
        server.running().unwrap();
        (server, path)
    }

    #[tokio::test]
    async fn a_normal_child_exit_is_not_a_benchmark_kill() {
        let (mut server, path) = running_child();
        // EOF lets the child exit cleanly before the requested interruption.
        drop(server.process.stdin.take());
        let status = timeout(REAP_TIMEOUT, async {
            loop {
                if let Some(status) = server.process.try_wait().unwrap() {
                    return status;
                }
                sleep(REAP_POLL).await;
            }
        })
        .await
        .unwrap();
        assert!(status.success());
        assert!(server.stop().await.is_err());
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn cleanup_reaps_a_running_child_before_removing_its_directory() {
        let (server, path) = running_child();
        assert!(path.is_dir());
        timeout(REAP_TIMEOUT + DROP_TIMEOUT, server.stop())
            .await
            .unwrap()
            .unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn cancelled_trial_drop_reaps_a_child_within_its_fallback_budget() {
        let (server, path) = running_child();
        let start = Instant::now();
        drop(server);
        assert!(start.elapsed() < REAP_TIMEOUT);
        assert!(!path.exists());
    }

    #[test]
    fn reap_deadline_preserves_directory_if_child_is_still_running() {
        let dir = TrialDir::new().unwrap();
        let path = dir.0.clone();
        let start = Instant::now();
        let budget = Duration::from_millis(25);
        dir.retain_unless_reaped(start + budget, || Ok(false));
        assert!(start.elapsed() >= budget && start.elapsed() < REAP_TIMEOUT);
        drop(dir);
        assert!(path.is_dir());
        fs::remove_dir(path).unwrap();
    }
}
