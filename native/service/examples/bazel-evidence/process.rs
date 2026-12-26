use crate::evidence::Result;
#[cfg(target_os = "linux")]
use rustix::{
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};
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
#[cfg(not(target_os = "linux"))]
const SIGKILL: i32 = 9;

#[cfg(not(target_os = "linux"))]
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

        // Keep the group ID reserved while a descendant still holds either
        // output stream, so the caller's deadline can terminate the group.
        if self.captures.iter().any(|capture| !capture.eof) {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        {
            // A descendant can close both streams and continue running.
            // Kill the group while the exited leader still pins its ID.
            if self.leader_exited()? {
                self.stop()?;
            }
            Ok(self.status)
        }
        #[cfg(not(target_os = "linux"))]
        self.reap()
    }

    #[cfg(target_os = "linux")]
    fn leader_exited(&self) -> Result<bool> {
        let pid = Pid::from_child(&self.child);
        loop {
            match waitid(
                WaitId::Pid(pid),
                WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
            ) {
                Ok(status) => return Ok(status.is_some()),
                Err(Errno::INTR) => continue,
                Err(error) => return Err(format!("{}: observe process exit: {error}", self.name)),
            }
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
        self.stop_after_interrupt(Duration::ZERO)
    }

    /// A local Bazel action can run in a separate session. Give the build
    /// leader time to cancel those actions before stopping its own group.
    pub(crate) fn stop_after_interrupt(&mut self, grace: Duration) -> Result<()> {
        if self.status.is_some() {
            return Ok(());
        }
        #[cfg(not(target_os = "linux"))]
        let _ = grace;
        #[cfg(target_os = "linux")]
        if !grace.is_zero() && !self.leader_exited()? {
            // Keep the leader unreaped so its ID remains reserved. A full
            // capture can itself trigger cancellation. Drain to a sink at
            // the normal poll budget without extending the log or deadline.
            let pid = Pid::from_child(&self.child);
            if rustix::process::kill_process(pid, Signal::INT).is_ok() {
                let deadline = Instant::now() + grace;
                while Instant::now() < deadline && !self.leader_exited()? {
                    for capture in &mut self.captures {
                        let mut input = (&mut capture.reader).take(DRAIN_PER_POLL as u64);
                        let _ = io::copy(&mut input, &mut io::sink());
                    }
                    pause(deadline);
                }
            }
        }

        self.stopping = true;
        self.signal_group()?;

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

    #[cfg(target_os = "linux")]
    fn signal_group(&self) -> Result<()> {
        // Confirm the leader still belongs to us without consuming its status.
        self.leader_exited()?;
        match kill_process_group(Pid::from_child(&self.child), Signal::KILL) {
            Ok(()) | Err(Errno::SRCH) => Ok(()),
            Err(error) => Err(format!("{}: kill process group: {error}", self.name)),
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn signal_group(&mut self) -> Result<()> {
        let group =
            i32::try_from(self.child.id()).map_err(|e| format!("{}: PID: {e}", self.name))?;
        // SAFETY: process_group(0) created this positive group ID. The
        // leader has not been reaped, so the kernel cannot reassign that PID.
        if unsafe { killpg(group, SIGKILL) } != 0 {
            let error = io::Error::last_os_error();
            if self.reap()?.is_none() {
                return Err(format!("{}: kill process group: {error}", self.name));
            }
        }
        Ok(())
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::runner::Scratch;
    use std::{env, fs};

    #[test]
    fn successful_leader_cannot_leave_a_redirected_descendant() {
        let root = Scratch::new(&env::temp_dir()).unwrap();
        let stdout = root.path().join("stdout");
        let stderr = root.path().join("stderr");
        let mut command = Command::new("/bin/sh");
        command.current_dir(root.path()).arg("-c").arg(
            r#"
            (
                : > ready
                n=0
                while [ "$n" -lt 300 ]; do
                    if [ -e release ]; then
                        : > survived
                        exit 0
                    fi
                    n=$((n + 1))
                    sleep 0.02
                done
            ) </dev/null >/dev/null 2>&1 &
            n=0
            while [ ! -e ready ]; do
                [ "$n" -lt 100 ] || exit 21
                n=$((n + 1))
                sleep 0.02
            done
            printf 'leader stdout\n'
            printf 'leader stderr\n' >&2
            exit 0
        "#,
        );
        let mut process =
            Process::start(command, "redirected child", &stdout, Some(&stderr)).unwrap();
        process.finish(Duration::from_secs(3), || Ok(())).unwrap();
        assert_eq!(process.poll().unwrap().unwrap().code(), Some(0));
        assert_eq!(fs::read_to_string(stdout).unwrap(), "leader stdout\n");
        assert_eq!(fs::read_to_string(stderr).unwrap(), "leader stderr\n");

        // The gated descendant can write this marker only after finish returns.
        File::create(root.path().join("release")).unwrap();
        let survived = root.path().join("survived");
        let deadline = Instant::now() + Duration::from_millis(750);
        while Instant::now() < deadline && !survived.exists() {
            pause(deadline);
        }
        assert!(
            !survived.exists(),
            "redirected descendant outlived the successful leader"
        );
    }

    #[test]
    fn finished_process_preserves_the_leaders_nonzero_exit_code() {
        let root = Scratch::new(&env::temp_dir()).unwrap();
        let stdout = root.path().join("stdout");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exit 23"]);
        let mut process = Process::start(command, "failing child", &stdout, None).unwrap();
        let error = process
            .finish(Duration::from_secs(3), || Ok(()))
            .unwrap_err();
        assert!(error.contains("exit status: 23"), "{error}");
        assert_eq!(process.poll().unwrap().unwrap().code(), Some(23));
    }
}
