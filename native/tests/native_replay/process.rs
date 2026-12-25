#![forbid(unsafe_code)]

use crate::cas_dir::Dir;
use std::{
    ffi::OsStr,
    io::{self, ErrorKind, Read},
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::{
        Arc,
        mpsc::{self, Receiver},
    },
    thread,
    time::{Duration, Instant},
};

const BINARY: &str = env!("CARGO_BIN_EXE_forge-cas");
const POLL: Duration = Duration::from_millis(5);
const REAP: Duration = Duration::from_secs(2);
const LOG: usize = 4096;

struct Guard {
    child: Option<Child>,
    root: Arc<Dir>,
}

impl Guard {
    fn wait(&mut self, deadline: Instant) -> io::Result<ExitStatus> {
        loop {
            if let Some(status) = self.child.as_mut().unwrap().try_wait()? {
                return Ok(status);
            }
            thread::sleep(POLL.min(remaining(deadline)?));
        }
    }

    #[cfg(target_os = "linux")]
    fn stop(&mut self) -> io::Result<ExitStatus> {
        let child = self.child.as_mut().unwrap();
        if child.try_wait()?.is_some() {
            return Err(io::Error::other(
                "fixture server exited before requested stop",
            ));
        }
        child.kill()?;
        self.wait(Instant::now() + REAP)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let child = self.child.as_mut().unwrap();
        if child.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        let _ = child.kill();
        if self.wait(Instant::now() + REAP).is_ok() {
            return;
        }

        // The root must outlive a child that has not released its handles.
        let mut child = self.child.take().unwrap();
        let root = self.root.clone();
        let backup = root.clone();
        if thread::Builder::new()
            .name("native-replay-reaper".into())
            .spawn(move || {
                if child.wait().is_err() {
                    std::mem::forget(root);
                }
            })
            .is_err()
        {
            std::mem::forget(backup);
        }
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(io::Error::new(
            ErrorKind::TimedOut,
            "native replay child deadline",
        ))
    } else {
        Ok(left)
    }
}

type Capture = Receiver<io::Result<Vec<u8>>>;

fn capture(
    pipe: impl Read + Send + 'static,
    first_line: Option<mpsc::Sender<Vec<u8>>>,
) -> io::Result<Capture> {
    let (send, recv) = mpsc::channel();
    thread::Builder::new()
        .name("native-replay-output".into())
        .spawn(move || {
            let mut pipe = pipe.take(LOG as u64 + 1);
            let result = (|| {
                let mut kept = Vec::new();
                let mut first_line = first_line;
                let mut buf = [0; 512];
                loop {
                    let n = pipe.read(&mut buf)?;
                    if n == 0 {
                        return Ok(kept);
                    }
                    kept.extend_from_slice(&buf[..n]);
                    if kept.len() > LOG {
                        return Err(io::Error::other("child exceeded the 4 KiB output limit"));
                    }
                    if let Some(end) = kept.iter().position(|&byte| byte == b'\n')
                        && let Some(sender) = first_line.take()
                    {
                        let _ = sender.send(kept[..end].to_vec());
                    }
                }
            })();
            let _ = send.send(result);
        })?;
    Ok(recv)
}

pub(super) struct Process {
    guard: Guard,
    #[cfg(target_os = "linux")]
    ready: Receiver<Vec<u8>>,
    stdout: Capture,
    stderr: Capture,
}

impl Process {
    fn start(root: &Arc<Dir>, args: &[&OsStr]) -> io::Result<Self> {
        let child = Command::new(BINARY)
            .current_dir(&root.0)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut guard = Guard {
            child: Some(child),
            root: root.clone(),
        };
        let child = guard.child.as_mut().unwrap();
        let (first_line, ready) = mpsc::channel();
        let stdout = capture(child.stdout.take().unwrap(), Some(first_line))?;
        let stderr = capture(child.stderr.take().unwrap(), None)?;
        #[cfg(not(target_os = "linux"))]
        drop(ready);
        Ok(Self {
            guard,
            #[cfg(target_os = "linux")]
            ready,
            stdout,
            stderr,
        })
    }

    fn collect(&self, status: ExitStatus, deadline: Instant) -> io::Result<Output> {
        let receive = |pipe: &Capture| {
            pipe.recv_timeout(remaining(deadline)?)
                .map_err(|error| io::Error::other(format!("capture child output: {error}")))?
        };
        Ok(Output {
            status,
            stdout: receive(&self.stdout)?,
            stderr: receive(&self.stderr)?,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn server(
        root: &Arc<Dir>,
        cache: &std::path::Path,
    ) -> io::Result<(Self, std::net::SocketAddrV4)> {
        use std::net::{Ipv4Addr, SocketAddrV4};

        let mut process = Self::start(root, &[cache.as_os_str(), "0".as_ref()])?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(status) = process.guard.child.as_mut().unwrap().try_wait()? {
                let output = process.collect(status, deadline)?;
                return Err(io::Error::other(format!(
                    "forge-cas exited before readiness: {output:?}"
                )));
            }
            match process.ready.recv_timeout(POLL.min(remaining(deadline)?)) {
                Ok(bytes) => {
                    if bytes.len() > 64 {
                        return Err(io::Error::other("oversized readiness address"));
                    }
                    let address = std::str::from_utf8(&bytes)
                        .map_err(io::Error::other)?
                        .parse::<SocketAddrV4>()
                        .map_err(io::Error::other)?;
                    if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
                        return Err(io::Error::other(format!(
                            "unexpected readiness address {address}"
                        )));
                    }
                    return Ok((process, address));
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    // The pipe can close before the direct child is reaped.
                    let status = process.guard.wait(deadline)?;
                    let output = process.collect(status, deadline)?;
                    return Err(io::Error::other(format!(
                        "missing forge-cas readiness: {output:?}"
                    )));
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn stop(mut self) -> io::Result<Output> {
        let status = self.guard.stop()?;
        self.collect(status, Instant::now() + REAP)
    }

    pub(super) fn command(root: &Arc<Dir>, args: &[&OsStr]) -> io::Result<Output> {
        let start = Instant::now();
        let mut process = Self::start(root, args)?;
        let deadline = start + Duration::from_secs(15);
        let status = process.guard.wait(deadline)?;
        process.collect(status, deadline)
    }
}
