//! Process supervision and loopback observations for the mixed-v2 example.
use crate::Result;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read},
    net::SocketAddrV4,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::timeout,
};

pub const CALL_TIMEOUT: Duration = Duration::from_secs(5);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const STARTUP_BYTES: u64 = 256;
const METRICS_BYTES: u64 = 16 * 1024;

pub struct TrialDir(pub PathBuf);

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
                Ok(()) => return Ok(Self(dir)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "could not reserve a private trial directory",
        ))
    }
}

impl Drop for TrialDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("temporary trial cleanup failed: {error}");
        }
    }
}

// Constructed before waiting for startup so errors and signal cancellation
// still kill and reap the child before its disposable directory is removed.
pub struct Server {
    process: Child,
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
        owner: bool,
    ) -> Result<(Self, SocketAddrV4, Option<SocketAddrV4>)> {
        let mut server = Self {
            process: command.spawn()?,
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
        let (address, diagnostic) = startup(&line?, owner)?;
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
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        if let Err(error) = self.process.wait() {
            eprintln!("could not reap benchmark child: {error}");
        }
    }
}

fn loopback(text: &str) -> Result<SocketAddrV4> {
    let address: SocketAddrV4 = text.parse()?;
    if address.ip().octets() != [127, 0, 0, 1] || address.port() == 0 {
        return Err("expected a bound IPv4 loopback address".into());
    }
    Ok(address)
}

fn startup(text: &str, owner: bool) -> Result<(SocketAddrV4, Option<SocketAddrV4>)> {
    let line = text
        .strip_suffix('\n')
        .ok_or("missing bounded service startup line")?;
    if owner {
        let (address, inventory) = line
            .split_once(" inventory=")
            .ok_or("missing owner inventory address")?;
        let address = loopback(address)?;
        let inventory = loopback(inventory)?;
        if address == inventory {
            return Err("owner inventory and gRPC addresses overlap".into());
        }
        Ok((address, Some(inventory)))
    } else {
        Ok((loopback(line)?, None))
    }
}

pub async fn owner_reads(address: SocketAddrV4) -> Result<[u64; 2]> {
    timeout(CALL_TIMEOUT, async {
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
        if !matches!(lines.next(), Some("HTTP/1.0 200 OK" | "HTTP/1.1 200 OK")) {
            return Err("owner metrics request failed".into());
        }
        let length = lines.find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>())
        });
        if length.transpose()? != Some(body.len()) {
            return Err("incomplete owner metrics body".into());
        }
        read_counters(body)
    })
    .await?
}

fn read_counters(body: &str) -> Result<[u64; 2]> {
    fn counter(body: &str, prefix: &str) -> Result<u64> {
        let mut samples = body.lines().filter_map(|line| line.strip_prefix(prefix));
        let value = samples
            .next()
            .ok_or("missing owner read counter")?
            .parse()?;
        if samples.next().is_some() {
            return Err("duplicate owner read counter".into());
        }
        Ok(value)
    }
    Ok([
        counter(body, "forge_cache_bytestream_reads_total{role=\"origin\"} ")?,
        counter(body, "forge_cache_bytestream_reads_total{role=\"joined\"} ")?,
    ])
}

pub fn binary_hash(binary: &Path) -> io::Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut fs::File::open(binary)?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

pub fn rss(pids: [u32; 3]) -> Result<Option<[u64; 3]>> {
    if !cfg!(target_os = "linux") {
        return Ok(None);
    }
    let mut values = [0; 3];
    for (i, pid) in pids.into_iter().enumerate() {
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        values[i] = proc_kib(&status, "VmRSS:").ok_or("missing VmRSS")?;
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
        assert!(startup("127.0.0.1:9001 inventory=127.0.0.1:9002\n", true).is_ok());
        for bad in [
            "0.0.0.0:9001\n",
            "127.0.0.1:0\n",
            "127.0.0.1:9001",
            "127.0.0.1:9001 unexpected\n",
        ] {
            assert!(startup(bad, false).is_err());
        }
        assert!(startup("127.0.0.1:9001 inventory=127.0.0.1:9001\n", true).is_err());
        let body = "forge_cache_bytestream_reads_total{role=\"origin\"} 8\nforge_cache_bytestream_reads_total{role=\"joined\"} 0\n";
        assert_eq!(read_counters(body).unwrap(), [8, 0]);
        assert!(read_counters(&body.repeat(2)).is_err());
        assert!(read_counters(body.lines().next().unwrap()).is_err());
        assert_eq!(proc_kib("VmRSS:\t1024 kB\n", "VmRSS:"), Some(1024));
        assert_eq!(proc_kib("VmRSS: 1 MiB\n", "VmRSS:"), None);
    }
}
