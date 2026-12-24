use crate::evidence::Result;
use std::{
    fs::File,
    io::{self, ErrorKind, Read, Seek, SeekFrom, Write},
    os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const POLL: Duration = Duration::from_millis(10);
const REAP_TIMEOUT: Duration = Duration::from_secs(5);
const OUTPUT_LIMIT: usize = 1024 * 1024;
const DRAIN_PER_POLL: usize = 64 * 1024;
const DIAGNOSTIC_BYTES: u64 = 4096;
const SIGKILL: i32 = 9;

unsafe extern "C" {
    fn killpg(group: i32, signal: i32) -> i32;
}

struct Capture {
    reader: UnixStream,
    file: File,
    path: PathBuf,
    written: usize,
    eof: bool,
}

impl Capture {
    fn new(path: &Path) -> io::Result<(Self, UnixStream)> {
        let (reader, writer) = UnixStream::pair()?;
        reader.set_nonblocking(true)?;
        let file = File::create_new(path)?;
        Ok((
            Self {
                reader,
                file,
                path: path.to_owned(),
                written: 0,
                eof: false,
            },
            writer,
        ))
    }

    fn drain(&mut self) -> io::Result<()> {
        if self.eof {
            return Ok(());
        }

        let mut buffer = [0; 8192];
        let mut budget = DRAIN_PER_POLL;
        while budget > 0 {
            let available = OUTPUT_LIMIT - self.written;
            let count = budget.min(buffer.len()).min(available + 1);
            match self.reader.read(&mut buffer[..count]) {
                Ok(0) => {
                    self.eof = true;
                    return Ok(());
                }
                Ok(count) => {
                    let retained = count.min(available);
                    self.file.write_all(&buffer[..retained])?;
                    self.written += retained;
                    budget -= count;
                    if retained < count {
                        return Err(io::Error::other(format!(
                            "capture exceeded {OUTPUT_LIMIT} bytes"
                        )));
                    }
                }
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

// A concurrent fork can inherit a fixture writer until exec even with
// CLOEXEC. Keep this test-only gate around script creation and spawn,
// never around a running subprocess or its capture loop.
#[cfg(test)]
pub(crate) static FIXTURE_EXEC: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(crate) struct Process {
    child: Child,
    name: String,
    captures: Vec<Capture>,
    status: Option<ExitStatus>,
    stopping: bool,
}

impl Process {
    pub(crate) fn start(
        mut command: Command,
        name: &str,
        stdout: &Path,
        stderr: Option<&Path>,
    ) -> Result<Self> {
        let (capture, output) =
            Capture::new(stdout).map_err(|e| format!("{}: {e}", stdout.display()))?;
        let mut captures = vec![capture];
        let errors = match stderr {
            Some(path) => {
                let (capture, writer) =
                    Capture::new(path).map_err(|e| format!("{}: {e}", path.display()))?;
                captures.push(capture);
                writer
            }
            None => output
                .try_clone()
                .map_err(|e| format!("{name}: open stderr: {e}"))?,
        };
        #[cfg(test)]
        let _guard = FIXTURE_EXEC.lock().unwrap();
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(Stdio::from(OwnedFd::from(output)))
            .stderr(Stdio::from(OwnedFd::from(errors)))
            .spawn()
            .map_err(|e| format!("{name}: start: {e}"))?;
        Ok(Self {
            child,
            name: name.to_owned(),
            captures,
            status: None,
            stopping: false,
        })
    }

    pub(crate) fn poll(&mut self) -> Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        for capture in &mut self.captures {
            capture
                .drain()
                .map_err(|e| format!("{}: {}: {e}", self.name, capture.path.display()))?;
        }

        // Keep the group ID reserved until inherited output descriptors close.
        // If a descendant outlives its leader and still holds either stream,
        // the caller's deadline can still terminate the whole group.
        if self.captures.iter().all(|capture| capture.eof) {
            self.reap()
        } else {
            Ok(None)
        }
    }

    fn reap(&mut self) -> Result<Option<ExitStatus>> {
        self.status = self
            .child
            .try_wait()
            .map_err(|e| format!("{}: wait: {e}", self.name))?;
        Ok(self.status)
    }

    pub(crate) fn require_running(&mut self) -> Result<()> {
        match self.poll()? {
            None => Ok(()),
            Some(status) => Err(format!("{} exited early with {status}", self.name)),
        }
    }

    pub(crate) fn finish(
        &mut self,
        timeout: Duration,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let error = loop {
            if let Err(error) = check() {
                break format!("{}: {error}", self.name);
            }
            match self.poll() {
                Ok(Some(status)) if status.success() => return Ok(()),
                Ok(Some(status)) => break format!("{} exited with {status}", self.name),
                Err(error) => break error,
                Ok(None) if Instant::now() >= deadline => {
                    break format!("{} timed out after {timeout:?}", self.name);
                }
                Ok(None) => pause(deadline),
            }
        };
        let error = match self.stop() {
            Ok(()) => error,
            Err(cleanup) => format!("{error}; {cleanup}"),
        };
        Err(self
            .captures
            .iter()
            .fold(error, |error, capture| with_log(error, &capture.path)))
    }

    pub(crate) fn stop(&mut self) -> Result<()> {
        if self.status.is_some() {
            return Ok(());
        }

        self.stopping = true;
        let group =
            i32::try_from(self.child.id()).map_err(|e| format!("{}: PID: {e}", self.name))?;
        // SAFETY: process_group(0) created this positive group ID. We have
        // not reaped its leader, so the kernel cannot reassign that PID.
        // Child::kill only signals the leader.
        if unsafe { killpg(group, SIGKILL) } != 0 {
            let error = io::Error::last_os_error();
            if self.reap()?.is_some() {
                return Ok(());
            }
            return Err(format!("{}: kill process group: {error}", self.name));
        }

        let deadline = Instant::now() + REAP_TIMEOUT;
        loop {
            if self.reap()?.is_some() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "{}: could not reap process within {REAP_TIMEOUT:?}",
                    self.name
                ));
            }
            pause(deadline);
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !self.stopping
            && let Err(error) = self.stop()
        {
            eprintln!("bazel-evidence: {error}");
        }
    }
}

pub(crate) fn pause(deadline: Instant) {
    thread::sleep(POLL.min(deadline.saturating_duration_since(Instant::now())));
}

pub(crate) fn with_log(error: String, log: &Path) -> String {
    let tail = (|| -> io::Result<_> {
        let mut file = File::open(log)?;
        file.seek(SeekFrom::Start(
            file.metadata()?.len().saturating_sub(DIAGNOSTIC_BYTES),
        ))?;
        let mut bytes = Vec::new();
        file.take(DIAGNOSTIC_BYTES).read_to_end(&mut bytes)?;
        Ok(bytes)
    })();
    match tail {
        Ok(bytes) if !bytes.is_empty() => {
            format!(
                "{error}\n{}:\n{}",
                log.display(),
                String::from_utf8_lossy(&bytes)
            )
        }
        _ => error,
    }
}
