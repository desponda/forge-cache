use crate::evidence::Result;
use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, SeekFrom},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const POLL: Duration = Duration::from_millis(10);
const REAP_TIMEOUT: Duration = Duration::from_secs(5);
const OUTPUT_LIMIT: u64 = 1024 * 1024;
const DIAGNOSTIC_BYTES: u64 = 4096;
const SIGKILL: i32 = 9;

unsafe extern "C" {
    fn killpg(group: i32, signal: i32) -> i32;
}

pub(crate) struct Process {
    child: Child,
    name: String,
    reaped: bool,
}

impl Process {
    pub(crate) fn start(
        mut command: Command,
        name: &str,
        stdout: &Path,
        stderr: Option<&Path>,
    ) -> Result<Self> {
        let output = File::create_new(stdout).map_err(|e| format!("{}: {e}", stdout.display()))?;
        let errors = match stderr {
            Some(path) => File::create_new(path),
            None => output.try_clone(),
        }
        .map_err(|e| format!("{name}: open stderr: {e}"))?;
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(output)
            .stderr(errors)
            .spawn()
            .map_err(|e| format!("{name}: start: {e}"))?;
        Ok(Self {
            child,
            name: name.to_owned(),
            reaped: false,
        })
    }

    pub(crate) fn poll(&mut self) -> Result<Option<ExitStatus>> {
        let status = self
            .child
            .try_wait()
            .map_err(|e| format!("{}: wait: {e}", self.name))?;
        self.reaped = status.is_some();
        Ok(status)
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
        log: &Path,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let error = loop {
            if let Err(error) = check_log_limit(log).and_then(|()| check()) {
                break error;
            }
            match self.poll()? {
                Some(status) if status.success() => {
                    return check_log_limit(log).and_then(|()| check());
                }
                Some(status) => break format!("{} exited with {status}", self.name),
                None if Instant::now() >= deadline => {
                    break format!("{} timed out after {timeout:?}", self.name);
                }
                None => pause(deadline),
            }
        };
        let error = match self.stop() {
            Ok(()) => error,
            Err(cleanup) => format!("{error}; {cleanup}"),
        };
        Err(with_log(error, log))
    }

    pub(crate) fn stop(&mut self) -> Result<()> {
        if self.reaped {
            return Ok(());
        }

        // The leader has not been reaped, so its PID cannot have been reassigned.
        // Its private process group includes batch-mode Bazel's action children.
        let group =
            i32::try_from(self.child.id()).map_err(|e| format!("{}: PID: {e}", self.name))?;
        // SAFETY: killpg takes plain integers. This group was created at spawn.
        if unsafe { killpg(group, SIGKILL) } != 0 {
            let err = io::Error::last_os_error();
            if err.kind() != ErrorKind::NotFound && self.poll()?.is_none() {
                return Err(format!("{}: kill process group: {err}", self.name));
            }
        }

        let deadline = Instant::now() + REAP_TIMEOUT;
        loop {
            if self.poll()?.is_some() {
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
        if let Err(error) = self.stop() {
            eprintln!("bazel-evidence: {error}");
        }
    }
}

pub(crate) fn pause(deadline: Instant) {
    thread::sleep(POLL.min(deadline.saturating_duration_since(Instant::now())));
}

pub(crate) fn check_log_limit(path: &Path) -> Result<()> {
    let len = fs::metadata(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .len();
    if len > OUTPUT_LIMIT {
        return Err(format!(
            "{} exceeds {OUTPUT_LIMIT} diagnostic bytes",
            path.display()
        ));
    }
    Ok(())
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
        Ok(bytes) if !bytes.is_empty() => format!("{error}\n{}", String::from_utf8_lossy(&bytes)),
        _ => error,
    }
}
