//! Direct child lifecycle for a measured owner. The owner PID is required for
//! the historical VmHWM observation, and reopen follows a clean SIGTERM.
use crate::{
    Case, Mode, Result,
    evidence::{capacity, require},
};
use rustix::process::{Pid, Signal, kill_process};
use std::{
    cell::Cell,
    fs::{self, DirBuilder, File},
    io::{self, BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::{sleep, timeout},
};

const START: Duration = Duration::from_secs(10);
const EXIT: Duration = Duration::from_secs(3);

pub(super) struct StoreDir {
    path: PathBuf,
    preserve: Cell<bool>,
}

impl StoreDir {
    pub(super) fn new() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir().canonicalize()?;
        for _ in 0..128 {
            let serial = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!(
                "forge-retention-replay-{}-{serial}",
                std::process::id()
            ));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => {
                    return Ok(Self {
                        path,
                        preserve: Cell::new(false),
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err("could not create private retention directory".into())
    }
}

impl Drop for StoreDir {
    fn drop(&mut self) {
        if self.preserve.get() {
            eprintln!("owner did not reap, preserving {}", self.path.display());
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("could not remove {}: {error}", self.path.display());
        }
    }
}

pub(super) struct Owner<'a> {
    process: Child,
    store: &'a StoreDir,
    pub(super) address: SocketAddrV4,
    inventory: SocketAddrV4,
}

fn addresses(line: &str) -> Result<(SocketAddrV4, SocketAddrV4)> {
    let (address, inventory) = line
        .strip_suffix('\n')
        .ok_or("no complete owner startup line")?
        .split_once(" inventory=")
        .ok_or("missing owner metrics address")?;
    let parse = |text: &str| -> Result<SocketAddrV4> {
        let address: SocketAddrV4 = text.parse()?;
        require(
            *address.ip() == Ipv4Addr::LOCALHOST && address.port() != 0,
            "owner must bind IPv4 loopback",
        )?;
        Ok(address)
    };
    let pair = (parse(address)?, parse(inventory)?);
    require(pair.0 != pair.1, "owner listeners overlap")?;
    Ok(pair)
}

impl<'a> Owner<'a> {
    pub(super) async fn start(
        binary: &Path,
        store: &'a StoreDir,
        mode: Mode,
        case: Case,
    ) -> Result<Self> {
        let mut process = Command::new(binary);
        process
            .args([store.path.as_os_str(), std::ffi::OsStr::new("0")])
            .current_dir(&store.path)
            .env_clear()
            .env("FORGE_RETENTION", case.policy())
            .env("FORGE_MAX_BYTES", capacity(case.pressure).to_string())
            .env(
                "FORGE_MAX_OBJECTS",
                if mode == Mode::Churn { "16" } else { "256" },
            )
            .env(
                "FORGE_MAX_PARTS",
                if mode == Mode::Churn { "32" } else { "512" },
            )
            .env("FORGE_INVENTORY_PORT", "0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        // Install the child guard before any fallible or cancellable startup.
        let placeholder = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        let mut owner = Self {
            process: process.spawn()?,
            store,
            address: placeholder,
            inventory: placeholder,
        };
        let stdout = owner.process.stdout.take().ok_or("missing owner stdout")?;
        let (send, receive) = oneshot::channel();
        std::thread::Builder::new()
            .name("retention-startup".into())
            .spawn(move || {
                let mut line = String::new();
                let result = BufReader::new(stdout)
                    .take(256)
                    .read_line(&mut line)
                    .map(|_| line);
                let _ = send.send(result);
            })?;
        let line = timeout(START, receive).await???;
        (owner.address, owner.inventory) = addresses(&line)?;
        Ok(owner)
    }

    pub(super) async fn stop(mut self) -> Result<()> {
        require(
            self.process.try_wait()?.is_none(),
            "owner exited before requested shutdown",
        )?;
        let pid = Pid::from_raw(i32::try_from(self.process.id())?).ok_or("invalid owner PID")?;
        // An exited direct child remains ours until try_wait reaps it.
        kill_process(pid, Signal::TERM)?;
        let status = timeout(EXIT, async {
            loop {
                if let Some(status) = self.process.try_wait()? {
                    return Ok::<_, io::Error>(status);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        require(
            status.success() || status.signal() == Some(15),
            &format!("unexpected owner exit {status}"),
        )
    }

    pub(super) fn peak_rss(&self) -> Result<Option<u64>> {
        let path = format!("/proc/{}/status", self.process.id());
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let mut text = String::new();
        file.take((16 << 10) + 1).read_to_string(&mut text)?;
        require(
            text.len() <= 16 << 10,
            "owner proc status byte limit exceeded",
        )?;
        let Some(line) = text.lines().find_map(|line| line.strip_prefix("VmHWM:")) else {
            return Ok(None);
        };
        let mut fields = line.split_whitespace();
        let value = fields.next().ok_or("missing VmHWM")?.parse::<u64>()?;
        require(
            value > 0 && fields.next() == Some("kB") && fields.next().is_none(),
            "malformed VmHWM",
        )?;
        Ok(Some(value))
    }

    pub(super) async fn metrics(&self) -> Result<String> {
        timeout(Duration::from_secs(5), async {
            let mut socket = TcpStream::connect(self.inventory).await?;
            socket
                .write_all(
                    format!("GET /metrics HTTP/1.0\r\nHost: {}\r\n\r\n", self.inventory).as_bytes(),
                )
                .await?;
            let mut response = Vec::new();
            socket
                .take((16 << 10) + 1)
                .read_to_end(&mut response)
                .await?;
            require(response.len() <= 16 << 10, "metrics byte limit exceeded")?;
            let text = std::str::from_utf8(&response)?;
            let (head, body) = text
                .split_once("\r\n\r\n")
                .ok_or("malformed metrics reply")?;
            let mut lines = head.lines();
            let mut status = lines
                .next()
                .ok_or("missing HTTP status")?
                .split_whitespace();
            require(
                matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1"))
                    && status.next() == Some("200"),
                "metrics HTTP request failed",
            )?;
            let mut lengths = lines.filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then_some(value.trim())
            });
            let size = lengths
                .next()
                .ok_or("missing metrics content length")?
                .parse::<usize>()?;
            require(
                size == body.len() && lengths.next().is_none(),
                "ambiguous or incomplete metrics reply",
            )?;
            Ok(body.to_owned())
        })
        .await?
    }
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        if self.process.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        let _ = self.process.kill();
        let deadline = Instant::now() + EXIT;
        while Instant::now() < deadline {
            if self.process.try_wait().is_ok_and(|status| status.is_some()) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        self.store.preserve.set(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_requires_two_distinct_loopback_sockets() {
        assert!(addresses("127.0.0.1:8001 inventory=127.0.0.1:8002\n").is_ok());
        for line in [
            "0.0.0.0:8001 inventory=127.0.0.1:8002\n",
            "127.0.0.1:8001 inventory=127.0.0.1:8001\n",
            "127.0.0.1:8001 inventory=127.0.0.1:0\n",
            "127.0.0.1:8001 inventory=127.0.0.1:8002",
        ] {
            assert!(addresses(line).is_err());
        }
    }
}
