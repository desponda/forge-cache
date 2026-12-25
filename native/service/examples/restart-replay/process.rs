//! Bounded direct-child supervision for the restart measurements.
use crate::{Profile, Result};
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process, waitid};
use serde_json::Value;
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::{fs::DirBuilderExt, process::ExitStatusExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, time::timeout};

const READY: Duration = Duration::from_secs(20);
const EXIT: Duration = Duration::from_secs(35);
const DRAIN: Duration = Duration::from_secs(5);
const CAPTURE: u64 = 64 << 10;

#[derive(Clone, Copy)]
pub(super) enum Shutdown {
    Term,
    Kill,
}

impl Shutdown {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Term => "SIGTERM",
            Self::Kill => "SIGKILL",
        }
    }
}

pub(super) struct Volume {
    pub(super) root: PathBuf,
    preserve: AtomicBool,
}

impl Volume {
    pub(super) fn new() -> io::Result<Arc<Self>> {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let parent = env::temp_dir().canonicalize()?;
        for _ in 0..32 {
            let dir = parent.join(format!(
                "forge-owner-restart-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => {
                    return Ok(Arc::new(Self {
                        root: dir,
                        preserve: AtomicBool::new(false),
                    }));
                }
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
                Err(err) => return Err(err),
            }
        }
        Err(io::Error::other("cannot create a private restart volume"))
    }
}

impl Drop for Volume {
    fn drop(&mut self) {
        if self.preserve.load(Ordering::Relaxed) {
            eprintln!(
                "owner still holds the restart volume {}",
                self.root.display()
            );
        } else if let Err(error) = fs::remove_dir_all(&self.root) {
            eprintln!(
                "cannot remove restart volume {}: {error}",
                self.root.display()
            );
        }
    }
}

struct ChildGuard {
    child: Child,
    volume: Arc<Volume>,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }
        let _ = self.child.kill();
        let until = Instant::now() + Duration::from_millis(250);
        while Instant::now() < until {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
        self.volume.preserve.store(true, Ordering::Relaxed);
    }
}

type Receipt<T> = oneshot::Receiver<io::Result<T>>;

fn observe<T: Send + 'static>(
    task: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> io::Result<Receipt<T>> {
    let (send, receive) = oneshot::channel();
    thread::Builder::new().spawn(move || {
        let _ = send.send(task());
    })?;
    Ok(receive)
}

fn observe_exit(pid: Pid) -> io::Result<Instant> {
    loop {
        // Leave the child waitable. The supervisor owns the only reap and
        // can still signal the PID without a race against PID reuse.
        match waitid(
            WaitId::Pid(pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOWAIT,
        ) {
            Ok(Some(_)) => return Ok(Instant::now()),
            Ok(None) => return Err(io::Error::other("missing owner exit status")),
            Err(rustix::io::Errno::INTR) => (),
            Err(error) => return Err(error.into()),
        }
    }
}

fn address(line: &[u8], inventory: bool, requested: u16) -> Result<SocketAddrV4> {
    fn socket(text: &str) -> Result<SocketAddrV4> {
        let address: SocketAddrV4 = text.parse()?;
        if *address.ip() != Ipv4Addr::LOCALHOST
            || address.port() == 0
            || address.to_string() != text
        {
            return Err("invalid owner listener address".into());
        }
        Ok(address)
    }
    let line = std::str::from_utf8(line)?
        .strip_suffix('\n')
        .ok_or("unterminated owner readiness line")?;
    let line = line.strip_suffix('\r').unwrap_or(line);
    let grpc = if let Some((grpc, inventory_address)) = line.split_once(" inventory=") {
        if !inventory {
            return Err("unexpected inventory listener".into());
        }
        socket(inventory_address)?;
        grpc
    } else if inventory {
        return Err("missing inventory listener".into());
    } else {
        line
    };
    let grpc = socket(grpc)?;
    if requested != 0 && grpc.port() != requested {
        return Err("restarted owner did not bind the original port".into());
    }
    Ok(grpc)
}

pub(super) fn startup_phases(stderr: &[u8], profile: Profile, enabled: bool) -> Result<Value> {
    let text = std::str::from_utf8(stderr)?;
    let mut rows = text
        .lines()
        .filter(|line| line.contains("\"forge_owner_startup\""));
    let Some(row) = rows.next() else {
        return if enabled {
            Err("missing owner startup record".into())
        } else {
            Ok(Value::Null)
        };
    };
    if !enabled || rows.next().is_some() || row.len() > 512 {
        return Err("unexpected, duplicate or oversized owner startup record".into());
    }
    let report: Value = serde_json::from_str(row)?;
    let fields = report.as_object().ok_or("invalid owner startup record")?;
    if fields.len() != 10 || report["version"] != 1 || report["event"] != "forge_owner_startup" {
        return Err("incorrect owner startup schema".into());
    }
    let timing = |value: &Value| {
        value
            .as_u64()
            .filter(|&ns| ns < 1 << 53)
            .ok_or("invalid owner startup duration")
    };
    let mut sum = 0;
    for (field, expected) in [
        ("volume_open_ns", true),
        ("identity_ns", profile != Profile::Fifo),
        (
            "ownership_audit_ns",
            matches!(profile, Profile::Tracked | Profile::Fifo),
        ),
        ("inventory_scan_ns", profile == Profile::Inventory),
        ("retention_prepare_ns", profile == Profile::Fifo),
        ("grpc_bind_ns", true),
        ("inventory_bind_ns", profile != Profile::Default),
    ] {
        let value = fields.get(field).ok_or("missing owner startup phase")?;
        if expected {
            sum += timing(value)?;
        } else if !value.is_null() {
            return Err("unexpected owner startup timing".into());
        }
    }
    if timing(&report["total_ns"])? < sum {
        return Err("owner startup phases exceed total time".into());
    }
    Ok(report)
}

pub(super) struct Process {
    guard: ChildGuard,
    exited: Receipt<Instant>,
    stderr: Receipt<Vec<u8>>,
    profile: Profile,
    phases: bool,
    pub(super) started: Instant,
    pub(super) socket_at: Instant,
    pub(super) address: SocketAddrV4,
}

impl Process {
    pub(super) async fn start(
        binary: &Path,
        volume: &Arc<Volume>,
        profile: Profile,
        port: u16,
        phases: bool,
    ) -> Result<Self> {
        let mut command = Command::new(binary);
        command
            .arg(&volume.root)
            .arg(port.to_string())
            .current_dir(&volume.root)
            .env_clear()
            .envs(env::var_os("PATH").map(|path| ("PATH", path)))
            .envs(super::LIMITS)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if profile != Profile::Default {
            command.env("FORGE_INVENTORY_PORT", "0");
        }
        if profile == Profile::Tracked {
            command.env("FORGE_TRACK_OWNERS", "1");
        }
        if profile == Profile::Fifo {
            command.env("FORGE_RETENTION", "fifo");
        }
        if phases {
            command.env("FORGE_OWNER_STARTUP_PHASES", "1");
        }

        let started = Instant::now();
        let mut guard = ChildGuard {
            child: command.spawn()?,
            volume: volume.clone(),
        };
        let pid = Pid::from_child(&guard.child);
        let mut exited = observe(move || observe_exit(pid))?;
        let stdout = guard.child.stdout.take().ok_or("missing owner stdout")?;
        let stderr = guard.child.stderr.take().ok_or("missing owner stderr")?;
        let stderr = observe(move || {
            let mut bytes = Vec::new();
            stderr.take(CAPTURE + 1).read_to_end(&mut bytes)?;
            if bytes.len() as u64 > CAPTURE {
                return Err(io::Error::other("owner stderr exceeded 64 KiB"));
            }
            Ok(bytes)
        })?;
        let (tx, rx) = oneshot::channel();
        thread::Builder::new().spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = Vec::new();
            let ready = reader
                .by_ref()
                .take(257)
                .read_until(b'\n', &mut line)
                .map(|_| (line, Instant::now()));
            let _ = tx.send(ready);
            let _ = io::copy(&mut reader.take(CAPTURE), &mut io::sink());
        })?;
        let (line, socket_at) = timeout(READY, async {
            tokio::select! {
                biased;
                ready = rx => Ok::<_, Box<dyn std::error::Error + Send + Sync>>(ready??),
                exit = &mut exited => {
                    exit??;
                    Err("owner exited before listening".into())
                }
            }
        })
        .await??;
        let address = address(&line, profile != Profile::Default, port)?;
        Ok(Self {
            guard,
            exited,
            stderr,
            profile,
            phases,
            started,
            socket_at,
            address,
        })
    }

    pub(super) fn pid(&self) -> u32 {
        self.guard.child.id()
    }

    pub(super) async fn stop(mut self, shutdown: Shutdown) -> Result<(u64, Value)> {
        let signal = match shutdown {
            Shutdown::Term => Signal::TERM,
            Shutdown::Kill => Signal::KILL,
        };
        let dispatched = Instant::now();
        kill_process(Pid::from_child(&self.guard.child), signal)?;
        let exited = timeout(EXIT, &mut self.exited).await???;
        let status = self.guard.child.wait()?;
        let matches = match shutdown {
            Shutdown::Term => status.success(),
            Shutdown::Kill => status.signal() == Some(9),
        };
        let stderr = timeout(DRAIN, &mut self.stderr).await???;
        if !matches || exited < dispatched {
            return Err(format!(
                "expected {} exit, got {status}\n{}",
                shutdown.name(),
                String::from_utf8_lossy(&stderr)
            )
            .into());
        }
        for line in String::from_utf8_lossy(&stderr)
            .lines()
            .filter(|line| !line.contains("\"forge_owner_startup\""))
        {
            eprintln!("{line}");
        }
        Ok((
            super::ns(dispatched, exited),
            startup_phases(&stderr, self.profile, self.phases)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn startup_shapes_and_port_rebind_are_checked() {
        assert!(address(b"127.0.0.1:3000 inventory=127.0.0.1:3001\n", true, 3000).is_ok());
        assert!(address(b"127.0.0.1:3000\n", false, 3000).is_ok());
        assert!(address(b"127.0.0.1:3000\n", false, 3001).is_err());
        assert!(address(b"127.0.0.1:3000\n", true, 3000).is_err());
        assert!(address(b"127.0.0.1:3000 inventory=127.0.0.1:3001\n", false, 3000).is_err());
        assert!(address(b"127.0.0.2:3000\n", false, 0).is_err());
    }

    #[test]
    fn startup_observations_reject_bad_phase_availability_and_overlapping_timings() {
        let mut report = json!({
            "event":"forge_owner_startup", "version":1, "total_ns":40,
            "volume_open_ns":10, "identity_ns":null, "ownership_audit_ns":10,
            "inventory_scan_ns":null, "retention_prepare_ns":10, "grpc_bind_ns":5, "inventory_bind_ns":5,
        });
        let line = report.to_string();
        assert!(startup_phases(line.as_bytes(), Profile::Fifo, true).is_ok());
        assert!(startup_phases(line.as_bytes(), Profile::Tracked, true).is_err());
        assert!(startup_phases(line.as_bytes(), Profile::Fifo, false).is_err());
        assert!(
            startup_phases(format!("{line}\n{line}\n").as_bytes(), Profile::Fifo, true).is_err()
        );
        assert!(
            startup_phases(b"", Profile::Default, false)
                .unwrap()
                .is_null()
        );
        report["total_ns"] = json!(39);
        assert!(startup_phases(report.to_string().as_bytes(), Profile::Fifo, true).is_err());
    }
}
