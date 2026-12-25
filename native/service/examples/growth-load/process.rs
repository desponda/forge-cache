//! Direct child supervision using nonblocking capture as in the Rust service fixtures.
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use rustix::process::{Pid, Signal, kill_process};
use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

pub const POLL: Duration = Duration::from_millis(10);
const DROP_REAP: Duration = Duration::from_millis(250);
const OUTPUT_LIMIT: usize = 8192;

type Fixture = Arc<dyn AsRef<Path> + Send + Sync>;

pub struct Process {
    child: Option<Child>,
    root: Option<Fixture>,
    stdout: ChildStdout,
    stderr: ChildStderr,
    out: Vec<u8>,
    err: Vec<u8>,
}

impl Process {
    pub fn pid(&self) -> u32 {
        self.child.as_ref().expect("tracked child").id()
    }

    #[cfg(test)]
    #[allow(dead_code)] // Only integration fixtures use borrowed action directories.
    pub fn start(command: &mut Command, directory: &Path) -> io::Result<Self> {
        Self::spawn(command, directory, None)
    }

    #[allow(dead_code)] // Shared by benchmarks and integration fixtures.
    pub fn start_in(
        command: &mut Command,
        root: &Arc<impl AsRef<Path> + Send + Sync + 'static>,
    ) -> io::Result<Self> {
        Self::spawn(command, root.as_ref().as_ref(), Some(root.clone()))
    }

    fn spawn(command: &mut Command, directory: &Path, root: Option<Fixture>) -> io::Result<Self> {
        // The directory guard is installed before any fallible pipe setup.
        let mut child = command
            .current_dir(directory)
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
        // Existing integration tests borrow an action directory without
        // owning its guard. They must still reap synchronously before that
        // directory leaves scope. All benchmark commands own a pin.
        let Some(root) = &self.root else {
            return child.wait().map(drop);
        };
        let handoff = retain_and_reap(root, |guard| {
            thread::Builder::new()
                .name("forge-fixture-reaper".into())
                .spawn(move || {
                    if child.wait().is_err() {
                        // Lost the ability to prove exit. Leave the disposable
                        // store in place even if the main task unwinds.
                        std::mem::forget(guard);
                    }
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

fn retain_and_reap(root: &Fixture, start: impl FnOnce(Fixture) -> io::Result<()>) -> String {
    // Pin the original directory, even on a full or stalled volume. Do
    // not rename it or depend on a second filesystem operation to retain it.
    let path = root.as_ref().as_ref().display();
    match start(root.clone()) {
        Ok(()) => format!("reaper holds fixture {path}"),
        Err(error) => {
            // The OS refused the reaper. Intentionally retain one guard until
            // process exit rather than deleting files a child may still use.
            std::mem::forget(root.clone());
            format!("preserved {path}; could not start child reaper: {error}")
        }
    }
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
    fn reaper_owns_the_fixture_until_it_observes_exit() {
        let root: Fixture = Arc::new(std::path::PathBuf::from("fixture"));
        let weak = Arc::downgrade(&root);
        let mut held = None;
        retain_and_reap(&root, |guard| {
            held = Some(guard);
            Ok(())
        });
        drop(root);
        assert!(weak.upgrade().is_some());
        drop(held);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn unreaped_fixture_survives_reaper_creation_failure() {
        let root: Fixture = Arc::new(std::path::PathBuf::from("fixture"));
        let weak = Arc::downgrade(&root);
        let detail = retain_and_reap(&root, |_| Err(io::Error::other("injected failure")));
        drop(root);
        assert!(weak.upgrade().is_some());
        assert!(detail.contains("injected failure"));
    }
}
