//! Direct child supervision using nonblocking capture as in the Rust service fixtures.
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    process::{Child, ChildStderr, ChildStdout, Command, ExitStatus, Stdio},
    time::Duration,
};

pub const POLL: Duration = Duration::from_millis(10);
const OUTPUT_LIMIT: usize = 8192;

pub struct Process {
    child: Child,
    stdout: ChildStdout,
    stderr: ChildStderr,
    out: Vec<u8>,
    err: Vec<u8>,
}

impl Process {
    #[allow(dead_code)] // Used by the prefill window observer.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn start(command: &mut Command, root: &Path) -> io::Result<Self> {
        let mut child = command
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let process = Self {
            stdout: child.stdout.take().expect("piped stdout"),
            stderr: child.stderr.take().expect("piped stderr"),
            child,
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
        let status = self.child.try_wait()?;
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
        let signal = Command::new("/bin/kill")
            .args(["-TERM", &self.child.id().to_string()])
            .env_clear()
            .status()?;
        if !signal.success() {
            return Err(io::Error::other("failed to send SIGTERM"));
        }
        Ok(())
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
        // Also reaps children on error, cancellation and readiness timeout.
        let _ = self.child.kill();
        let _ = self.child.wait();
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
