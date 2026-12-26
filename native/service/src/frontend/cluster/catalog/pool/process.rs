use super::{Launch, Nonblocking, POLL, REAP, Result, SPOOL_SETTING, STABLE};
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    process::{Pid, Signal, getpid, kill_process},
};
use std::{
    fmt,
    io::{self, Read},
    net::SocketAddrV4,
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Child, ChildStderr, ChildStdout, Command, Stdio},
};
use tokio::time::{Instant, sleep, timeout};

const READY_LIMIT: usize = 128;
const STDERR_LIMIT: usize = 2048;
const STDERR_READS: usize = 4;

pub(super) struct Worker {
    slot: usize,
    child: Child,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    tail: Vec<u8>,
    line: Vec<u8>,
    announced: Option<Instant>,
    inventory: Option<SocketAddrV4>,
}

impl Worker {
    pub(super) fn spawn(launch: &Launch, slot: usize) -> Result<Self> {
        let fd = launch.listener.as_fd().try_clone_to_owned()?;
        #[cfg(feature = "guest-lab")]
        let verb = if crate::guest::router_active() {
            "guest-quorum-pool-worker"
        } else {
            "quorum-pool-worker"
        };
        #[cfg(not(feature = "guest-lab"))]
        let verb = "quorum-pool-worker";
        let mut command = Command::new(&launch.executable);
        command
            .process_group(0)
            .env_clear()
            .envs(launch.settings.env.iter().map(|(k, v)| (k, v)))
            .arg(verb)
            .arg(getpid().as_raw_nonzero().to_string())
            .arg(&launch.file)
            .arg(launch.addr.port().to_string())
            .arg(launch.inode.to_string());
        if let Some(scratch) = &launch.scratch {
            let (path, pin) = scratch.handoff(slot)?;
            command
                .env(SPOOL_SETTING, path)
                .arg(format!("{}:{pin}", launch.pin));
        } else {
            command.arg(&launch.pin);
        }
        let child = command
            .stdin(Stdio::from(fd))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("start quorum-pool worker {slot}: {error}"))?;
        Ok(Self::new(slot, child))
    }

    fn new(slot: usize, child: Child) -> Self {
        Self {
            slot,
            child,
            stdout: None,
            stderr: None,
            tail: Vec::new(),
            line: Vec::new(),
            announced: None,
            inventory: None,
        }
    }

    pub(super) fn configure(&mut self) -> Result<()> {
        // Register the child before doing any fallible pipe setup. Cleanup
        // reads only pipes whose nonblocking setup succeeded.
        self.stderr = self.child.stderr.take().map(nonblocking).transpose()?;
        self.stdout = self.child.stdout.take().map(nonblocking).transpose()?;
        Ok(())
    }

    pub(super) fn poll(&mut self, launch: &Launch) -> Result<()> {
        self.drain_stderr();
        if let Some(status) = self.child.try_wait()? {
            self.drain_stderr();
            return Err(self.error(format_args!("exited unexpectedly ({status})")));
        }
        let mut incoming = [0; READY_LIMIT + 1];
        let Some(stdout) = self.stdout.as_mut() else {
            return Ok(());
        };
        let count = match stdout.read(&mut incoming) {
            Ok(0) if self.is_ready() => {
                self.stdout.take();
                return Ok(());
            }
            Ok(0) => return Err(self.error("closed its readiness pipe")),
            Ok(n) => n,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                return Ok(());
            }
            Err(error) => return Err(self.error(error)),
        };
        if self.is_ready() || self.line.len() + count > READY_LIMIT {
            return Err(self.error("extra or oversized worker readiness bytes"));
        }
        self.line.extend_from_slice(&incoming[..count]);
        let Some(end) = self.line.iter().position(|&byte| byte == b'\n') else {
            return Ok(());
        };
        if end + 1 != self.line.len() {
            return Err(self.error("extra worker readiness bytes"));
        }
        if let Some(scratch) = &launch.scratch {
            scratch
                .handoff(self.slot)
                .map_err(|error| self.error(error))?;
        }
        self.inventory = ready_line(
            std::str::from_utf8(&self.line[..end])?,
            launch.addr,
            launch.settings.inventory,
        )
        .map_err(|error| self.error(error))?;
        self.announced = Some(Instant::now());
        match self.inventory {
            Some(address) => report(format_args!(
                "worker {} pid={} inventory={address}",
                self.slot,
                self.child.id()
            )),
            None => report(format_args!(
                "worker {} pid={} ready",
                self.slot,
                self.child.id()
            )),
        }
        Ok(())
    }

    fn drain_stderr(&mut self) {
        let mut buffer = [0; 1024];
        for _ in 0..STDERR_READS {
            let Some(pipe) = self.stderr.as_mut() else {
                break;
            };
            match pipe.read(&mut buffer) {
                Ok(0) => {
                    self.stderr = None;
                    break;
                }
                Ok(n) => {
                    let discard = (self.tail.len() + n).saturating_sub(STDERR_LIMIT);
                    self.tail.drain(..discard);
                    self.tail.extend_from_slice(&buffer[..n]);
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.stderr = None;
                    break;
                }
            }
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        self.announced.is_some()
    }

    pub(super) fn inventory(&self) -> Option<SocketAddrV4> {
        self.inventory
    }

    pub(super) fn stable(&self) -> bool {
        self.announced
            .is_some_and(|ready| ready.elapsed() >= STABLE)
    }

    fn error(&self, error: impl fmt::Display) -> Box<dyn std::error::Error> {
        let tail = String::from_utf8_lossy(&self.tail);
        if tail.trim().is_empty() {
            format!(
                "quorum-pool worker {} pid={}: {error}",
                self.slot,
                self.child.id()
            )
            .into()
        } else {
            format!(
                "quorum-pool worker {} pid={}: {error}\n{}",
                self.slot,
                self.child.id(),
                tail.trim_end()
            )
            .into()
        }
    }

    pub(super) fn reap(&mut self) -> Result<bool> {
        self.drain_stderr();
        Ok(self.child.try_wait()?.is_some())
    }

    pub(super) fn terminate(&mut self) -> Result<()> {
        if !self.reap()? {
            match kill_process(Pid::from_child(&self.child), Signal::TERM) {
                Ok(()) | Err(rustix::io::Errno::SRCH) => {}
                Err(error) => return Err(self.error(error)),
            }
        }
        Ok(())
    }

    pub(super) fn kill(&mut self) {
        let _ = self.child.kill();
    }

    pub(super) async fn kill_and_reap(&mut self) -> Result<()> {
        if !self.reap()? {
            self.kill();
        }
        timeout(REAP, async {
            while !self.reap()? {
                sleep(POLL).await;
            }
            Ok(())
        })
        .await
        .map_err(|_| self.error("missed the reap deadline"))?
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            self.kill();
        }
    }
}

fn nonblocking<F: AsFd>(pipe: F) -> io::Result<F> {
    fcntl_setfl(&pipe, fcntl_getfl(&pipe)? | OFlags::NONBLOCK)?;
    Ok(pipe)
}

pub(super) fn ready_line(
    line: &str,
    expected: SocketAddrV4,
    inventory: bool,
) -> Result<Option<SocketAddrV4>> {
    let (addr, metrics) = line
        .split_once(" inventory=")
        .map_or((line, None), |(a, m)| (a, Some(m)));
    if addr.parse::<SocketAddrV4>()? != expected {
        return Err("worker announced the wrong public listener".into());
    }
    match (inventory, metrics) {
        (false, None) => Ok(None),
        (true, Some(address)) => {
            let actual: SocketAddrV4 = address.parse()?;
            if actual.ip() != expected.ip()
                || actual.port() == 0
                || actual.port() == expected.port()
            {
                return Err("worker announced an invalid inventory listener".into());
            }
            Ok(Some(actual))
        }
        _ => Err("worker announced unexpected inventory settings".into()),
    }
}

pub(super) fn report(message: fmt::Arguments<'_>) {
    let Ok(stderr) = Nonblocking::new(io::stderr()) else {
        return;
    };
    let line = format!("quorum-pool: {message}");
    let mut end = line.len().min(STDERR_LIMIT - 1);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    let mut bytes = line.as_bytes()[..end].to_vec();
    bytes.push(b'\n');
    let _ = stderr.write(&bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_requires_the_public_address_and_distinct_ephemeral_metrics() {
        let expected = "127.0.0.1:44001".parse().unwrap();
        assert_eq!(
            ready_line("127.0.0.1:44001", expected, false).unwrap(),
            None
        );
        assert_eq!(
            ready_line("127.0.0.1:44001 inventory=127.0.0.1:44002", expected, true).unwrap(),
            Some("127.0.0.1:44002".parse().unwrap())
        );
        for line in [
            "0.0.0.0:44001 inventory=127.0.0.1:44002",
            "127.0.0.1:44002 inventory=127.0.0.1:44003",
            "127.0.0.1:44001 inventory=127.0.0.1:0",
            "127.0.0.1:44001 inventory=127.0.0.1:44001",
            "127.0.0.1:44001 inventory=127.0.0.2:44002",
            "127.0.0.1:44001 inventory=127.0.0.1:44002 extra",
            "127.0.0.1:44001",
        ] {
            assert!(ready_line(line, expected, true).is_err(), "{line}");
        }
        assert!(ready_line("127.0.0.1:44001 inventory=127.0.0.1:44002", expected, false).is_err());
    }

    #[tokio::test]
    async fn kills_and_reaps_an_unready_worker() {
        let child = Command::new("/bin/cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut worker = Worker::new(0, child);
        worker.configure().unwrap();
        assert!(!worker.reap().unwrap());
        worker.kill_and_reap().await.unwrap();
        assert!(worker.child.try_wait().unwrap().is_some());
    }
}

#[cfg(test)]
mod handoff_tests;
