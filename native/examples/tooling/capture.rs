//! Bounded Unix subprocess capture for offline deployment checks.
//! Read both streams without blocking, including when a subprocess inherits
//! one of the pipes. Keep the leader unreaped until group cleanup is done.
use rustix::{
    fs::{OFlags, fcntl_getfl, fcntl_setfl},
    io::Errno,
    process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid},
};
use std::{
    io::{self, Read},
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Child, Command, ExitStatus, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;

const POLL: Duration = Duration::from_millis(5);

fn drain(pipe: &mut impl Read, bytes: &mut Vec<u8>, limit: usize) -> io::Result<bool> {
    // Return to the sibling pipe and the clock even under continuous output.
    let mut buffer = [0; 8192];
    for _ in 0..8 {
        match pipe.read(&mut buffer) {
            Ok(0) => return Ok(true),
            Ok(n) if n > limit - bytes.len() => {
                return Err(io::Error::other(format!("output exceeded {limit} bytes")));
            }
            Ok(n) => bytes.extend_from_slice(&buffer[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(e) => return Err(e),
        }
    }
    Ok(false)
}

fn read_both(
    child: &mut Child,
    deadline: Instant,
    limits: [usize; 2],
) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    for fd in [stdout.as_fd(), stderr.as_fd()] {
        fcntl_setfl(fd, fcntl_getfl(fd)? | OFlags::NONBLOCK)?;
    }
    let mut out = Vec::new();
    let mut err = Vec::new();
    let pid = Pid::from_child(child);
    let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
    loop {
        let before = out.len() + err.len();
        let out_done = drain(&mut stdout, &mut out, limits[0])?;
        let err_done = drain(&mut stderr, &mut err, limits[1])?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if out_done && err_done {
            match waitid(WaitId::Pid(pid), options) {
                Ok(Some(_)) => return Ok((out, err)),
                Ok(None) | Err(Errno::INTR) => {}
                Err(error) => return Err(error.into()),
            }
        }
        if before == out.len() + err.len() {
            thread::sleep(POLL.min(remaining));
        }
    }
}

fn finish(child: &mut Child) -> io::Result<ExitStatus> {
    // No wait path has reaped this child. Its PID still identifies our
    // private process group even if all inherited pipes were closed.
    let group = kill_process_group(Pid::from_child(child), Signal::KILL);
    let failure = match group {
        Ok(()) | Err(Errno::SRCH) => None,
        // Darwin returns EPERM when the group contains only a zombie.
        // Accept that result only when the leader has demonstrably exited.
        #[cfg(target_vendor = "apple")]
        Err(Errno::PERM)
            if matches!(
                waitid(
                    WaitId::Pid(Pid::from_child(child)),
                    WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT
                ),
                Ok(Some(_))
            ) =>
        {
            None
        }
        Err(error) => {
            let _ = child.kill();
            Some(error)
        }
    };
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        if let Some(status) = child.try_wait()? {
            return failure.map_or(Ok(status), |error| Err(error.into()));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other("could not reap tool after shutdown"));
        }
        thread::sleep(POLL);
    }
}

pub(crate) fn capture(
    mut command: Command,
    timeout: Duration,
    limits: [usize; 2],
) -> io::Result<Output> {
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or_else(|| io::Error::other("tool timeout out of range"))?;
    let mut child = command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let result = read_both(&mut child, deadline, limits);
    let status = finish(&mut child)?;
    let (stdout, stderr) = result?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}
