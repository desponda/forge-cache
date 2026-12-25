use std::{
    io::{self, Read},
    process::{Child, Command, Stdio},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const OUTPUT_LIMIT: usize = 16 * 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(10);

pub fn run(command: &mut Command, timeout: Duration) -> Result<Vec<u8>, String> {
    run_with_limit(command, timeout, OUTPUT_LIMIT)
}

pub fn run_with_limit(
    command: &mut Command,
    timeout: Duration,
    output_limit: usize,
) -> Result<Vec<u8>, String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let outcome = output(command, timeout, output_limit)?;
    if outcome.status.success() {
        return Ok(outcome.stdout);
    }
    let stdout = String::from_utf8_lossy(&outcome.stdout);
    let stderr = String::from_utf8_lossy(&outcome.stderr);
    let mut lines: Vec<_> = stdout
        .lines()
        .chain(stderr.lines())
        .rev()
        .take(60)
        .collect();
    lines.reverse();
    Err(format!(
        "{program} failed ({}):\n{}",
        outcome.status,
        lines.join("\n")
    ))
}

pub(super) fn output(
    command: &mut Command,
    timeout: Duration,
    output_limit: usize,
) -> Result<std::process::Output, String> {
    capture_output(command, timeout, None, output_limit, true)
}

#[cfg(target_os = "linux")]
pub(super) fn output_until(
    command: &mut Command,
    timeout: Duration,
    deadline: Instant,
    output_limit: usize,
) -> Result<std::process::Output, String> {
    capture_output(command, timeout, Some(deadline), output_limit, true)
}

/// The CLI worker already runs in a private process group. A per-command
/// timeout kills just its direct child, leaving the outer watchdog in charge
/// of the whole group.
#[cfg(target_os = "linux")]
pub(super) fn output_child_until(
    command: &mut Command,
    timeout: Duration,
    deadline: Instant,
    output_limit: usize,
) -> Result<std::process::Output, String> {
    capture_output(command, timeout, Some(deadline), output_limit, false)
}

fn capture_output(
    command: &mut Command,
    timeout: Duration,
    deadline: Option<Instant>,
    output_limit: usize,
    own_group: bool,
) -> Result<std::process::Output, String> {
    let program = command.get_program().to_string_lossy().into_owned();
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    if own_group {
        std::os::unix::process::CommandExt::process_group(command, 0);
    }
    let start = Instant::now();
    if deadline.is_some_and(|deadline| start >= deadline) {
        return Err(format!("{program}: native CLI fixture deadline"));
    }
    let mut child = command
        .spawn()
        .map_err(|error| format!("start {program}: {error}"))?;
    let stdout = capture(child.stdout.take().expect("piped stdout"), output_limit);
    let stderr = capture(child.stderr.take().expect("piped stderr"), output_limit);

    let outcome = collect(&mut child, stdout, stderr, start, timeout, deadline);
    if outcome.is_err() {
        terminate(child, deadline, own_group);
    }
    let (status, stdout, stderr) = outcome.map_err(|error| format!("{program}: {error}"))?;
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
}

type Reader = JoinHandle<io::Result<Vec<u8>>>;

fn capture(pipe: impl Read + Send + 'static, limit: usize) -> Reader {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        pipe.take(limit as u64 + 1).read_to_end(&mut bytes)?;
        if bytes.len() > limit {
            let label = if limit.is_multiple_of(1024 * 1024) {
                format!("{} MiB", limit / (1024 * 1024))
            } else {
                format!("{limit} byte")
            };
            return Err(io::Error::other(format!(
                "command exceeded the {label} output limit"
            )));
        }
        Ok(bytes)
    })
}

fn take_output(reader: &mut Option<Reader>) -> io::Result<Option<Vec<u8>>> {
    if !reader.as_ref().is_some_and(JoinHandle::is_finished) {
        return Ok(None);
    }
    reader
        .take()
        .expect("finished reader")
        .join()
        .map_err(|_| io::Error::other("command output reader panicked"))?
        .map(Some)
}

fn collect(
    child: &mut Child,
    stdout: Reader,
    stderr: Reader,
    start: Instant,
    timeout: Duration,
    deadline: Option<Instant>,
) -> io::Result<(std::process::ExitStatus, Vec<u8>, Vec<u8>)> {
    let (mut stdout, mut stderr) = (Some(stdout), Some(stderr));
    let (mut out, mut err) = (None, None);
    loop {
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "native CLI fixture deadline",
            ));
        }
        if let Some(bytes) = take_output(&mut stdout)? {
            out = Some(bytes);
        }
        if let Some(bytes) = take_output(&mut stderr)? {
            err = Some(bytes);
        }
        if let (Some(out), Some(err)) = (&mut out, &mut err)
            && let Some(status) = child.try_wait()?
        {
            return Ok((status, std::mem::take(out), std::mem::take(err)));
        }
        if start.elapsed() >= timeout {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("command exceeded {timeout:?}"),
            ));
        }
        thread::sleep(deadline.map_or(POLL_INTERVAL, |deadline| {
            deadline
                .saturating_duration_since(Instant::now())
                .min(POLL_INTERVAL)
        }));
    }
}

fn terminate(mut child: Child, deadline: Option<Instant>, own_group: bool) {
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = own_group;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if own_group {
        unsafe extern "C" {
            fn kill(pid: std::ffi::c_int, sig: std::ffi::c_int) -> std::ffi::c_int;
        }
        const SIGKILL: std::ffi::c_int = 9;
        if let Ok(pid) = i32::try_from(child.id()) {
            // The command started in its own process group. Signal Cargo and
            // its rustc/build-script children before removing the scratch tree.
            // SAFETY: kill takes integer process and signal identifiers only.
            unsafe { kill(-pid, SIGKILL) };
        }
    }
    let _ = child.kill();
    let start = Instant::now();
    while matches!(child.try_wait(), Ok(None)) && start.elapsed() < Duration::from_secs(1) {
        let remaining = deadline.map_or(POLL_INTERVAL, |deadline| {
            deadline
                .saturating_duration_since(Instant::now())
                .min(POLL_INTERVAL)
        });
        if remaining.is_zero() {
            // The signal is already sent. Reap without delaying the fixture.
            let _ = thread::Builder::new().spawn(move || child.wait());
            return;
        }
        thread::sleep(remaining);
    }
}
