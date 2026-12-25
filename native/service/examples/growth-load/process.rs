//! Direct child supervision using nonblocking capture as in the Rust service fixtures.
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::process::{Pid, Signal, kill_process};
use std::{
    fs::{self, DirBuilder},
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddrV4},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

pub const POLL: Duration = Duration::from_millis(10);
const DROP_REAP: Duration = Duration::from_millis(250);
const OUTPUT_LIMIT: usize = 8192;

pub struct Process {
    child: Option<Child>,
    root: PathBuf,
    stdout: ChildStdout,
    stderr: ChildStderr,
    out: Vec<u8>,
    err: Vec<u8>,
}

impl Process {
    pub fn pid(&self) -> u32 {
        self.child.as_ref().expect("tracked child").id()
    }

    pub fn start(command: &mut Command, root: &Path) -> io::Result<Self> {
        // The caller owns this disposable directory and normally removes it
        // after the child exits. A failed reap keeps the directory for review.
        let root = std::path::absolute(root)?;
        let mut child = command
            .current_dir(&root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let process = Self {
            stdout: child.stdout.take().expect("piped stdout"),
            stderr: child.stderr.take().expect("piped stderr"),
            child: Some(child),
            root,
            out: Vec::new(),
            err: Vec::new(),
        };
        for fd in [
            std::os::fd::AsFd::as_fd(&process.stdout),
            std::os::fd::AsFd::as_fd(&process.stderr),
        ] {
            fcntl_setfl(fd, fcntl_getfl(fd)? | OFlags::NONBLOCK)?;
        }
        Ok(process)
    }

    pub fn poll(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.as_mut().expect("tracked child").try_wait()?;
        self.drain_output()?;
        Ok(status)
    }

    pub fn drain_output(&mut self) -> io::Result<()> {
        drain(&mut self.stdout, &mut self.out)?;
        drain(&mut self.stderr, &mut self.err)
    }

    pub async fn ready(&mut self, requested: u16) -> io::Result<u16> {
        loop {
            if let Some(status) = self.poll()? {
                return Err(self.failure(status));
            }
            if let Some(end) = self.out.iter().position(|&b| b == b'\n') {
                let address: SocketAddrV4 = std::str::from_utf8(&self.out[..end])
                    .map_err(io::Error::other)?
                    .parse()
                    .map_err(io::Error::other)?;
                if *address.ip() == Ipv4Addr::LOCALHOST
                    && address.port() != 0
                    && (requested == 0 || address.port() == requested)
                {
                    return Ok(address.port());
                }
                return Err(io::Error::other(format!(
                    "unexpected ready address {address}"
                )));
            }
            tokio::time::sleep(POLL).await;
        }
    }

    #[allow(dead_code)] // Used by the prefill window observer.
    pub fn resumed(&self) -> bool {
        self.err
            .split(|b| *b == b'\n')
            .any(|line| line == b"prefill resumed from checkpoint")
    }

    pub fn report(&self, status: ExitStatus) -> io::Result<&str> {
        if !status.success() {
            return Err(self.failure(status));
        }
        std::str::from_utf8(&self.out).map_err(io::Error::other)
    }

    pub async fn wait(&mut self) -> io::Result<String> {
        loop {
            if let Some(status) = self.poll()? {
                return Ok(self.report(status)?.to_owned());
            }
            tokio::time::sleep(POLL).await;
        }
    }

    pub fn terminate(&mut self) -> io::Result<()> {
        if let Some(status) = self.poll()? {
            return Err(self.failure(status));
        }
        // No other thread can reap this direct child, so its PID still denotes it.
        let raw = i32::try_from(self.pid()).map_err(io::Error::other)?;
        let pid = Pid::from_raw(raw).ok_or_else(|| io::Error::other("invalid child PID"))?;
        kill_process(pid, Signal::TERM)?;
        Ok(())
    }

    #[allow(dead_code)] // Admission supplies its own reap allowance.
    pub fn stop(mut self, budget: Duration) -> io::Result<()> {
        self.reap(budget)
    }

    fn reap(&mut self, budget: Duration) -> io::Result<()> {
        let Some(mut child) = self.child.take() else {
            return Ok(());
        };
        if matches!(child.try_wait(), Ok(Some(_))) {
            return Ok(());
        }
        let started = Instant::now();
        let pid = child.id();
        let kill_error = child.kill().err();
        let Err(wait_error) = poll_exit(budget.saturating_sub(started.elapsed()), || {
            child.try_wait().map(|status| status.is_some())
        }) else {
            return Ok(());
        };
        let handoff = retain_and_reap(&self.root, pid, || {
            thread::Builder::new()
                .name("forge-fixture-reaper".into())
                .spawn(move || {
                    let _ = child.wait();
                })
                .map(drop)
        });
        let detail = kill_error
            .map(|error| format!("; SIGKILL failed: {error}"))
            .unwrap_or_default();
        Err(io::Error::new(
            wait_error.kind(),
            format!("child {pid}: {wait_error}{detail}; {handoff}"),
        ))
    }

    fn failure(&self, status: ExitStatus) -> io::Error {
        io::Error::other(format!(
            "child exited ({status})\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&self.out),
            String::from_utf8_lossy(&self.err),
        ))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Err(error) = self.reap(DROP_REAP) {
            let _ = writeln!(io::stderr().lock(), "{error}");
        }
    }
}

fn poll_exit(budget: Duration, mut exited: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    let started = Instant::now();
    loop {
        if exited()? {
            return Ok(());
        }
        let remaining = budget.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "SIGKILL reap deadline expired",
            ));
        }
        thread::sleep(POLL.min(remaining));
    }
}

fn retain_and_reap(root: &Path, pid: u32, reaper: impl FnOnce() -> io::Result<()>) -> String {
    // Callers remove the original scratch path when they unwind. Move the
    // directory before handing off the child, so it remains available even
    // if launching the reaper fails or the benchmark process exits first.
    let retained = match retain_root(root, pid) {
        Ok(Some(path)) => format!("preserved fixture at {}", path.display()),
        Ok(None) => format!("fixture path already absent: {}", root.display()),
        Err(error) => format!("could not preserve fixture at {}: {error}", root.display()),
    };
    match reaper() {
        Ok(()) => retained,
        Err(error) => format!("{retained}; could not start child reaper: {error}"),
    }
}

fn retain_root(root: &Path, pid: u32) -> io::Result<Option<PathBuf>> {
    let parent = root
        .parent()
        .ok_or_else(|| io::Error::other("fixture root has no parent"))?;
    let mut builder = DirBuilder::new();
    builder.mode(0o700);
    for suffix in 0..16 {
        let recovery = parent.join(format!(
            "forge-unreaped-{}-{pid}-{suffix}",
            std::process::id()
        ));
        match builder.create(&recovery) {
            Ok(()) => {
                let destination = recovery.join("fixture");
                if let Err(error) = fs::rename(root, &destination) {
                    fs::remove_dir(&recovery)?;
                    return if error.kind() == io::ErrorKind::NotFound && !root.try_exists()? {
                        Ok(None)
                    } else {
                        Err(error)
                    };
                }
                return Ok(Some(destination));
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other(
        "could not reserve a fixture recovery path",
    ))
}

fn drain(pipe: &mut impl Read, out: &mut Vec<u8>) -> io::Result<()> {
    let mut buffer = [0; 4096];
    loop {
        match pipe.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(n) if n <= OUTPUT_LIMIT - out.len() => out.extend_from_slice(&buffer[..n]),
            Ok(_) => return Err(io::Error::other("child output exceeds 8 KiB")),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_reap_budget_polls_once_and_requires_observed_exit() {
        let mut polls = 0;
        let error = poll_exit(Duration::ZERO, || {
            polls += 1;
            Ok(false)
        })
        .unwrap_err();
        assert_eq!(polls, 1);
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(poll_exit(Duration::ZERO, || Ok(true)).is_ok());
    }

    #[test]
    fn unreaped_fixture_survives_reaper_creation_failure() {
        let pid = std::process::id();
        let parent = std::env::temp_dir().join(format!("forge-process-test-{pid}"));
        DirBuilder::new().mode(0o700).create(&parent).unwrap();
        let root = parent.join("disposable");
        fs::create_dir(&root).unwrap();
        fs::write(root.join("payload"), b"fixture evidence").unwrap();
        let existing = parent.join(format!("forge-unreaped-{pid}-1-0"));
        fs::create_dir(&existing).unwrap();
        fs::write(existing.join("marker"), b"prior fixture").unwrap();
        let retained = parent.join(format!("forge-unreaped-{pid}-1-1/fixture"));
        let result = retain_and_reap(&root, 1, || {
            assert!(!root.exists());
            assert_eq!(fs::read(retained.join("payload"))?, b"fixture evidence");
            Err(io::Error::other("injected thread creation failure"))
        });
        assert_eq!(
            fs::read(retained.join("payload")).unwrap(),
            b"fixture evidence"
        );
        assert_eq!(fs::read(existing.join("marker")).unwrap(), b"prior fixture");
        assert!(result.contains("preserved fixture at"));
        assert!(result.contains("injected thread creation failure"));
        fs::remove_dir_all(parent).unwrap();
    }
}
