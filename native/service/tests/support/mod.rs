#![forbid(unsafe_code)]

//! Supervise direct forge-service children on Linux. The supervisor owns the
//! child until it has reaped it, even when the test's wait deadline expires.
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    collections::VecDeque,
    fs::{self, DirBuilder},
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::{
        fd::AsFd,
        unix::fs::{DirBuilderExt, PermissionsExt},
    },
    path::{Component, Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        Arc,
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread,
    time::{Duration, Instant},
};

#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;
use cas_dir::Dir;

const POLL: Duration = Duration::from_millis(5);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(2);
const LOG_BYTES: usize = 8192;
const READY_BYTES: usize = 128;
const DRAIN_READS: usize = 4;
const EXIT_DRAIN_READS: usize = 256;

/// The supervisor retains the fixture directory until its child exits.
pub struct TestRoot(Arc<Dir>);

impl TestRoot {
    pub fn new() -> io::Result<Self> {
        let dir = Dir::new();
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700))?;
        Ok(Self(Arc::new(dir)))
    }

    #[allow(dead_code)] // The standalone CLI fixture also uses this directory.
    pub fn path(&self) -> &Path {
        &self.0.0
    }

    pub fn store(&self, name: &str) -> io::Result<PathBuf> {
        let mut parts = Path::new(name).components();
        if !matches!(parts.next(), Some(Component::Normal(_))) || parts.next().is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a store name",
            ));
        }
        let path = self.0.0.join(name);
        DirBuilder::new().mode(0o700).create(&path)?;
        Ok(path)
    }

    pub fn owner(&self, dir: &Path, port: u16) -> Command {
        let mut command = service_command();
        command.arg(dir).arg(port.to_string());
        command
    }

    pub fn router(&self, dir: &Path, port: u16, groups: &[[u16; 3]]) -> Command {
        let mut command = service_command();
        command.arg("cluster").arg(dir).arg(port.to_string());
        for [a, b, c] in groups {
            command.arg(format!("{a},{b},{c}"));
        }
        command
    }

    pub fn start(&self, command: Command, timeout: Duration) -> Result<Service, StartError> {
        self.start_process(command, timeout, None, None)
    }

    #[allow(dead_code)] // The standalone CLI fixture supplies a shared budget.
    pub fn start_until(
        &self,
        command: Command,
        timeout: Duration,
        deadline: Instant,
    ) -> Result<Service, StartError> {
        self.start_process(command, timeout, Some(deadline), None)
    }

    #[allow(dead_code)] // Used by the standalone shutdown fixture.
    pub fn start_watching_stderr(
        &self,
        command: Command,
        timeout: Duration,
        line: &'static [u8],
    ) -> Result<(Service, Receiver<()>), StartError> {
        let (seen, watch) = mpsc::channel();
        let service = self.start_process(
            command,
            timeout,
            None,
            Some(LineWatch {
                expected: line,
                seen,
                matched: Some(0),
            }),
        )?;
        Ok((service, watch))
    }

    // A report-only CLI must be able to block on an unread pipe. The
    // ordinary supervisor still owns the root, drains stderr and reaps.
    #[allow(dead_code)]
    pub fn start_report(&self, mut command: Command, writer: io::PipeWriter) -> io::Result<Report> {
        command.stdout(writer);
        self.launch(command, None, None).map(Report)
    }

    fn launch(
        &self,
        mut command: Command,
        deadline: Option<Instant>,
        watch: Option<LineWatch>,
    ) -> io::Result<Process> {
        if fixture_time_left(deadline).is_zero() {
            return Err(fixture_deadline_error());
        }
        command
            .current_dir(&self.0.0)
            .stdin(Stdio::null())
            .stderr(Stdio::piped());
        let (control, signals) = mpsc::channel();
        let (events, reports) = mpsc::channel();
        let root = Arc::clone(&self.0);
        // Spawn the supervisor first. Failure to allocate a thread cannot
        // leave an unsupervised child process.
        thread::Builder::new()
            .name("forge-fixture-child".into())
            .spawn(move || {
                let _root = root;
                let result = if fixture_time_left(deadline).is_zero() {
                    Err(fixture_deadline_error())
                } else {
                    supervise(command, signals, &events, watch)
                };
                let _ = events.send(Event::Exited(result));
            })?;
        Ok(Process {
            control,
            reports,
            finished: false,
            kill_requested: false,
            deadline,
        })
    }

    fn start_process(
        &self,
        mut command: Command,
        timeout: Duration,
        deadline: Option<Instant>,
        watch: Option<LineWatch>,
    ) -> Result<Service, StartError> {
        command.stdout(Stdio::piped());
        let mut process = self.launch(command, deadline, watch)?;
        let error = match process
            .reports
            .recv_timeout(timeout.min(fixture_time_left(deadline)))
        {
            Ok(Event::Ready(Ok(ready))) if !fixture_time_left(deadline).is_zero() => {
                return Ok(Service { ready, process });
            }
            Ok(Event::Ready(Ok(_))) => fixture_deadline_error(),
            Ok(Event::Ready(Err(error))) => error,
            Ok(Event::Exited(result)) => {
                process.finished = true;
                return match result {
                    Ok(exit) => Err(StartError {
                        error: io::Error::other("process exited before readiness"),
                        exit: Some(exit),
                        cleanup_error: None,
                    }),
                    Err(error) => Err(StartError::from(error)),
                };
            }
            Err(RecvTimeoutError::Timeout) if fixture_time_left(deadline).is_zero() => {
                fixture_deadline_error()
            }
            Err(error) => wait_error(error, "readiness"),
        };
        let cleanup = process.stop(Signal::Kill, CLEANUP_TIMEOUT);
        let (exit, cleanup_error) = match cleanup {
            Ok(exit) => (Some(exit), None),
            Err(error) => (None, Some(error)),
        };
        Err(StartError {
            error,
            exit,
            cleanup_error,
        })
    }
}

fn service_command() -> Command {
    // These convenience builders are for integration tests. The example
    // uses TestRoot::start with an executable explicitly supplied by its caller.
    let Some(binary) = option_env!("CARGO_BIN_EXE_forge-service") else {
        panic!("the integration-test owner and router builders need a service binary");
    };
    let mut command = Command::new(binary);
    command
        .env_clear()
        .env("FORGE_MAX_BYTES", (16 << 20).to_string())
        .env("FORGE_MAX_OBJECTS", "1024")
        .env("FORGE_MAX_PARTS", "4096");
    command
}

#[derive(Debug, PartialEq, Eq)]
pub struct Readiness {
    pub address: SocketAddrV4,
    pub inventory: Option<SocketAddrV4>,
}

impl Readiness {
    fn parse(line: &[u8]) -> io::Result<Self> {
        fn endpoint(value: &str) -> io::Result<SocketAddrV4> {
            let address = value.parse::<SocketAddrV4>().map_err(io::Error::other)?;
            if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected a bound IPv4 loopback address",
                ));
            }
            Ok(address)
        }
        let line = std::str::from_utf8(line).map_err(io::Error::other)?;
        let (address, inventory) = line
            .split_once(" inventory=")
            .map_or((line, None), |(address, inventory)| {
                (address, Some(inventory))
            });
        Ok(Self {
            address: endpoint(address)?,
            inventory: inventory.map(endpoint).transpose()?,
        })
    }
}

#[derive(Debug)]
pub struct Exit {
    pub status: ExitStatus,
    /// Bounded byte tails, decoded lossily for diagnostics.
    pub stdout: String,
    pub stderr: String,
}

#[derive(Debug)]
pub struct StartError {
    pub error: io::Error,
    pub exit: Option<Exit>,
    pub cleanup_error: Option<io::Error>,
}

impl From<io::Error> for StartError {
    fn from(error: io::Error) -> Self {
        Self {
            error,
            exit: None,
            cleanup_error: None,
        }
    }
}

impl std::fmt::Display for StartError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "{}", self.error)?;
        if let Some(exit) = &self.exit {
            write!(
                out,
                " ({})\nstdout: {}\nstderr: {}",
                exit.status, exit.stdout, exit.stderr
            )?;
        }
        if let Some(error) = &self.cleanup_error {
            write!(out, "\ncleanup: {error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

pub struct Service {
    pub ready: Readiness,
    process: Process,
}

impl Service {
    /// Send SIGTERM and return the real exit status. A timeout leaves the
    /// service supervised so the caller can observe it again or force a kill.
    pub fn terminate(&mut self, timeout: Duration) -> io::Result<Exit> {
        self.process.stop(Signal::Terminate(None), timeout)
    }

    #[allow(dead_code)] // Used by the standalone shutdown fixture.
    pub fn signal_terminate(&self, timeout: Duration) -> io::Result<()> {
        let (sent, response) = mpsc::channel();
        self.process
            .control
            .send(Signal::Terminate(Some(sent)))
            .map_err(|_| io::Error::other("process exited before SIGTERM"))?;
        if !response
            .recv_timeout(timeout)
            .map_err(|error| wait_error(error, "SIGTERM delivery"))?
        {
            return Err(io::Error::other("could not send SIGTERM"));
        }
        Ok(())
    }

    #[allow(dead_code)] // Used by the standalone shutdown fixture.
    pub fn wait(&mut self, timeout: Duration) -> io::Result<Exit> {
        self.process.wait(timeout)
    }

    pub fn crash(&mut self, timeout: Duration) -> io::Result<Exit> {
        self.process.stop(Signal::Kill, timeout)
    }
}

enum Event {
    Ready(io::Result<Readiness>),
    Exited(io::Result<Exit>),
}

enum Signal {
    Terminate(Option<Sender<bool>>),
    Kill,
}

#[allow(dead_code)]
pub struct Report(Process);

#[allow(dead_code)]
impl Report {
    pub fn wait(mut self, timeout: Duration) -> io::Result<Exit> {
        self.0.wait(timeout)
    }

    pub fn try_wait(&mut self) -> io::Result<Option<Exit>> {
        match self.0.wait(Duration::ZERO) {
            Ok(exit) => Ok(Some(exit)),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => Ok(None),
            Err(error) => Err(error),
        }
    }
}

struct Process {
    control: Sender<Signal>,
    reports: Receiver<Event>,
    finished: bool,
    kill_requested: bool,
    deadline: Option<Instant>,
}

impl Process {
    fn stop(&mut self, signal: Signal, timeout: Duration) -> io::Result<Exit> {
        if self.finished {
            return Err(io::Error::other("exit has already been collected"));
        }
        if matches!(signal, Signal::Terminate(_)) && fixture_time_left(self.deadline).is_zero() {
            return Err(fixture_deadline_error());
        }
        // A disconnected control channel may mean the exit is already queued.
        self.kill_requested |= matches!(signal, Signal::Kill);
        let _ = self.control.send(signal);
        self.wait(timeout)
    }

    fn wait(&mut self, timeout: Duration) -> io::Result<Exit> {
        if self.finished {
            return Err(io::Error::other("exit has already been collected"));
        }
        let started = Instant::now();
        loop {
            let remaining = timeout
                .saturating_sub(started.elapsed())
                .min(fixture_time_left(self.deadline));
            match self.reports.recv_timeout(remaining) {
                Ok(Event::Ready(_)) => {}
                Ok(Event::Exited(result)) => {
                    self.finished = true;
                    return result;
                }
                Err(RecvTimeoutError::Timeout) if fixture_time_left(self.deadline).is_zero() => {
                    return Err(fixture_deadline_error());
                }
                Err(error) => return Err(wait_error(error, "exit")),
            }
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !self.finished && !self.kill_requested {
            let _ = self.stop(Signal::Kill, CLEANUP_TIMEOUT);
        }
    }
}

fn fixture_time_left(deadline: Option<Instant>) -> Duration {
    deadline.map_or(Duration::MAX, |deadline| {
        deadline.saturating_duration_since(Instant::now())
    })
}

fn fixture_deadline_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "native CLI fixture deadline")
}

fn wait_error(error: RecvTimeoutError, phase: &str) -> io::Error {
    match error {
        RecvTimeoutError::Timeout => {
            io::Error::new(io::ErrorKind::TimedOut, format!("{phase} timed out"))
        }
        RecvTimeoutError::Disconnected => {
            io::Error::other(format!("supervisor closed before {phase}"))
        }
    }
}

// Only the supervisor can reap. An exited but unreaped direct child cannot
// have its PID reused while /bin/kill is sending SIGTERM.
struct ChildGuard(Option<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(child) = &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct LineWatch {
    expected: &'static [u8],
    seen: Sender<()>,
    matched: Option<usize>,
}

impl LineWatch {
    fn feed(&mut self, bytes: &[u8]) -> bool {
        for &byte in bytes {
            if byte == b'\n' {
                if self.matched == Some(self.expected.len()) {
                    let _ = self.seen.send(());
                    return true;
                }
                self.matched = Some(0);
            } else {
                self.matched = self
                    .matched
                    .filter(|&index| self.expected.get(index) == Some(&byte))
                    .map(|index| index + 1);
            }
        }
        false
    }
}

fn supervise(
    mut command: Command,
    signals: Receiver<Signal>,
    events: &Sender<Event>,
    mut watch: Option<LineWatch>,
) -> io::Result<Exit> {
    let mut guard = ChildGuard(Some(command.spawn()?));
    let child = guard.0.as_mut().unwrap();
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take().unwrap();
    if let Some(out) = &stdout {
        nonblocking(out)?;
    }
    nonblocking(&stderr)?;
    let mut announcement = Some(Vec::new());
    let mut out_tail = VecDeque::new();
    let mut err_tail = VecDeque::new();
    let mut observe_stderr = |bytes: &[u8]| {
        if watch.as_mut().is_some_and(|watch| watch.feed(bytes)) {
            watch = None;
        }
    };
    let status = loop {
        let mut ready = None;
        if let Some(out) = &mut stdout {
            drain(out, &mut out_tail, DRAIN_READS, |bytes| {
                if let Some(line) = &mut announcement {
                    let newline = bytes.iter().position(|&byte| byte == b'\n');
                    let end = newline.unwrap_or(bytes.len());
                    if line.len() + end > READY_BYTES {
                        ready = Some(Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "readiness line too long",
                        )));
                    } else {
                        line.extend_from_slice(&bytes[..end]);
                        if newline.is_some() {
                            ready = Some(Readiness::parse(line));
                        }
                    }
                    if ready.is_some() {
                        announcement = None;
                    }
                }
            })?;
        }
        drain(&mut stderr, &mut err_tail, DRAIN_READS, &mut observe_stderr)?;
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if let Some(ready) = ready {
            let _ = events.send(Event::Ready(ready));
        }
        match signals.recv_timeout(POLL) {
            Ok(Signal::Terminate(sent)) => {
                let status = Command::new("/bin/kill")
                    .args(["-TERM", &child.id().to_string()])
                    .env_clear()
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status()?;
                if let Some(sent) = sent {
                    let _ = sent.send(status.success());
                }
                if !status.success() && child.try_wait()?.is_none() {
                    return Err(io::Error::other("could not send SIGTERM"));
                }
            }
            Ok(Signal::Kill) | Err(RecvTimeoutError::Disconnected) => {
                if let Err(error) = child.kill() {
                    if let Some(status) = child.try_wait()? {
                        break status;
                    }
                    return Err(error);
                }
                break child.wait()?;
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
    };
    guard.0 = None;
    // Read pending output without waiting for pipe EOF from any inheritor.
    if let Some(out) = &mut stdout {
        drain(out, &mut out_tail, EXIT_DRAIN_READS, |_| {})?;
    }
    drain(&mut stderr, &mut err_tail, EXIT_DRAIN_READS, observe_stderr)?;
    Ok(Exit {
        status,
        stdout: String::from_utf8_lossy(out_tail.make_contiguous()).into_owned(),
        stderr: String::from_utf8_lossy(err_tail.make_contiguous()).into_owned(),
    })
}

fn nonblocking(stream: &impl AsFd) -> io::Result<()> {
    let flags = fcntl_getfl(stream)?;
    fcntl_setfl(stream, flags | OFlags::NONBLOCK)?;
    Ok(())
}

fn drain(
    stream: &mut impl Read,
    tail: &mut VecDeque<u8>,
    reads: usize,
    mut visit: impl FnMut(&[u8]),
) -> io::Result<()> {
    let mut buffer = [0; 4096];
    // Bound each drain so a noisy child cannot starve the other pipe or
    // delay delivery of a termination request.
    for _ in 0..reads {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(length) => {
                let bytes = &buffer[..length];
                visit(bytes);
                tail.extend(bytes);
                tail.drain(..tail.len().saturating_sub(LOG_BYTES));
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod stderr_watch_tests {
    use super::*;

    #[test]
    fn matches_one_complete_line_across_pipe_reads() {
        let (seen, reports) = mpsc::channel();
        let mut watch = LineWatch {
            expected: b"draining gRPC requests",
            seen,
            matched: Some(0),
        };
        assert!(!watch.feed(b"x draining gRPC requests\ndraining gRPC requests suffix\ndraining "));
        assert!(reports.try_recv().is_err());
        assert!(!watch.feed(b"gRPC requests"));
        assert!(reports.try_recv().is_err());
        assert!(watch.feed(b"\n"));
        assert_eq!(reports.try_recv(), Ok(()));
    }
}
