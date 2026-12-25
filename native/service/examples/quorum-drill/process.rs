use std::{
    collections::VecDeque,
    fs,
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4},
    os::{
        fd::OwnedFd,
        unix::{net::UnixStream, process::ExitStatusExt},
    },
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const LOG_BYTES: usize = 8192;
const READY_BYTES: usize = 128;
const POLL: Duration = Duration::from_millis(20);

pub type Result<T> = io::Result<T>;

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub fn ready_port(line: &[u8]) -> Result<u16> {
    let line = std::str::from_utf8(line).map_err(|_| invalid("non-UTF-8 readiness line"))?;
    let endpoint = line
        .split_once(" inventory=")
        .map_or(line, |(address, _)| address);
    let address: SocketAddrV4 = endpoint
        .parse()
        .map_err(|_| invalid("invalid readiness address"))?;
    if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
        return Err(invalid(
            "readiness must announce a nonzero IPv4 loopback port",
        ));
    }
    Ok(address.port())
}

struct Capture {
    input: UnixStream,
    tail: VecDeque<u8>,
    ready: Option<Vec<u8>>,
    port: Option<u16>,
    truncated: bool,
}

impl Capture {
    fn pipe(want_ready: bool) -> Result<(Self, Stdio)> {
        let (input, output) = UnixStream::pair()?;
        input.set_nonblocking(true)?;
        let output = OwnedFd::from(output);
        Ok((
            Self {
                input,
                tail: VecDeque::new(),
                ready: want_ready.then(Vec::new),
                port: None,
                truncated: false,
            },
            Stdio::from(output),
        ))
    }

    fn drain(&mut self, reads: usize) -> Result<()> {
        let mut buffer = [0; 4096];
        for _ in 0..reads {
            let bytes = match self.input.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => &buffer[..count],
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            self.tail.extend(bytes);
            let excess = self.tail.len().saturating_sub(LOG_BYTES);
            self.truncated |= excess > 0;
            self.tail.drain(..excess);
            if let Some(line) = &mut self.ready {
                let newline = bytes.iter().position(|&byte| byte == b'\n');
                let count = newline.unwrap_or(bytes.len());
                if line.len() + count > READY_BYTES {
                    return Err(invalid("readiness line exceeds 128 bytes"));
                }
                line.extend_from_slice(&bytes[..count]);
                if newline.is_some() {
                    self.port = Some(ready_port(line)?);
                    self.ready = None;
                }
            }
        }
        Ok(())
    }

    fn text(&mut self) -> String {
        String::from_utf8_lossy(self.tail.make_contiguous()).into_owned()
    }
}

struct Process {
    name: String,
    child: Child,
    stdout: Capture,
    stderr: Capture,
}

impl Process {
    fn spawn(name: &str, mut command: Command, readiness: bool) -> Result<Self> {
        let (stdout, out) = Capture::pipe(readiness)?;
        let (stderr, err) = Capture::pipe(false)?;
        let child = command
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()
            .map_err(|error| io::Error::other(format!("start {name}: {error}")))?;
        Ok(Self {
            name: name.into(),
            child,
            stdout,
            stderr,
        })
    }

    fn drain(&mut self, reads: usize) -> Result<()> {
        self.stdout
            .drain(reads)
            .and_then(|()| self.stderr.drain(reads))
            .map_err(|error| self.error(error))
    }

    fn error(&mut self, message: impl std::fmt::Display) -> io::Error {
        io::Error::other(format!(
            "{}: {message}\nstdout tail: {}\nstderr tail: {}",
            self.name,
            self.stdout.text(),
            self.stderr.text()
        ))
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // Only direct children are accepted. Always reap, including on unwinding.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub struct Fleet {
    active: [Option<Process>; 8],
    deadline: Instant,
}

impl Fleet {
    pub fn new(total: Duration) -> Self {
        Self {
            active: std::array::from_fn(|_| None),
            deadline: Instant::now() + total,
        }
    }

    pub fn start(
        &mut self,
        slot: usize,
        name: &str,
        command: Command,
        readiness: bool,
    ) -> Result<()> {
        if self.active[slot].is_some() {
            return Err(invalid(format!("attempted to overwrite running {name}")));
        }
        self.check()?;
        self.active[slot] = Some(Process::spawn(name, command, readiness)?);
        Ok(())
    }

    pub fn pause(&mut self) -> Result<()> {
        self.check()?;
        thread::sleep(POLL);
        Ok(())
    }

    pub fn check(&mut self) -> Result<()> {
        if Instant::now() >= self.deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "drill exceeded its run budget",
            ));
        }
        for process in self.active.iter_mut().flatten() {
            process.drain(4)?;
            if let Some(status) = process.child.try_wait()? {
                process.drain(16)?;
                return Err(process.error(format!("unexpected exit ({status})")));
            }
        }
        Ok(())
    }

    pub fn readiness(&mut self, slot: usize, timeout: Duration) -> Result<u16> {
        let until = Instant::now() + timeout;
        loop {
            self.check()?;
            let process = self.active[slot]
                .as_mut()
                .ok_or_else(|| invalid("missing process"))?;
            if let Some(port) = process.stdout.port {
                return Ok(port);
            }
            if Instant::now() >= until {
                return Err(process.error("readiness deadline"));
            }
            thread::sleep(POLL);
        }
    }

    pub fn pid(&self, slot: usize) -> Result<u32> {
        self.active[slot]
            .as_ref()
            .map(|process| process.child.id())
            .ok_or_else(|| invalid("missing process"))
    }

    pub fn require_empty(&mut self) -> Result<()> {
        self.check()?;
        if self.active.iter().any(Option::is_some) {
            return Err(invalid(
                "cold restart requires every previous child to be reaped",
            ));
        }
        Ok(())
    }

    pub fn stop(&mut self, slot: usize) -> Result<()> {
        self.check()?;
        let mut process = self.active[slot]
            .take()
            .ok_or_else(|| invalid("missing process"))?;
        process.child.kill()?;
        let status = process.child.wait()?;
        process.drain(16)?;
        if status.signal() != Some(9) {
            return Err(process.error(format!("expected SIGKILL, got {status}")));
        }
        Ok(())
    }

    pub fn command(
        &mut self,
        name: &str,
        command: Command,
        timeout: Duration,
    ) -> Result<Completed> {
        self.check()?;
        let mut job = Process::spawn(name, command, false)?;
        let until = Instant::now() + timeout;
        loop {
            self.check().map_err(|error| job.error(error))?;
            job.drain(4)?;
            if let Some(status) = job.child.try_wait()? {
                job.drain(16)?;
                return Ok(Completed { job, status });
            }
            if Instant::now() >= until {
                return Err(job.error("command deadline"));
            }
            thread::sleep(POLL);
        }
    }
}

pub struct Completed {
    job: Process,
    status: ExitStatus,
}

impl Completed {
    pub fn success(&self) -> bool {
        self.status.success()
    }

    pub fn require_success(mut self) -> Result<()> {
        if self.success() {
            Ok(())
        } else {
            Err(self.failure())
        }
    }

    pub fn failure(&mut self) -> io::Error {
        self.job.error(self.status)
    }

    pub fn success_stdout(mut self) -> Result<Vec<u8>> {
        if !self.success() {
            return Err(self.failure());
        }
        if self.job.stdout.truncated {
            return Err(self.job.error("stdout exceeded the receipt capture limit"));
        }
        Ok(std::mem::take(&mut self.job.stdout.tail).into())
    }
}

// On Linux, confirm an ephemeral port belongs to the exact direct child before
// making a request. /proc/<pid>/net/tcp alone lists the entire network namespace.
pub fn owns_listener(pid: u32, port: u16) -> Result<bool> {
    let file = fs::File::open(format!("/proc/{pid}/net/tcp"))?;
    let mut table = String::new();
    let limit = 256 * 1024;
    file.take(limit).read_to_string(&mut table)?;
    if table.len() as u64 == limit {
        return Err(invalid("TCP listener table exceeds inspection limit"));
    }
    let Some(inode) = listener_inode(&table, port) else {
        return Ok(false);
    };
    let target = PathBuf::from(format!("socket:[{inode}]"));
    for (index, fd) in fs::read_dir(format!("/proc/{pid}/fd"))?.enumerate() {
        if index >= 2048 {
            return Err(invalid("child fd table exceeds inspection limit"));
        }
        match fs::read_link(fd?.path()) {
            Ok(link) if link == target => return Ok(true),
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

pub fn listener_inode(table: &str, port: u16) -> Option<&str> {
    let address = format!("0100007F:{port:04X}");
    table.lines().skip(1).find_map(|line| {
        let mut fields = line.split_whitespace().skip(1);
        if fields.next()? != address || fields.nth(1)? != "0A" {
            return None;
        }
        fields.nth(5).filter(|inode| *inode != "0")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn capture(ready: bool) -> (Capture, UnixStream) {
        let (input, output) = UnixStream::pair().unwrap();
        input.set_nonblocking(true).unwrap();
        (
            Capture {
                input,
                tail: VecDeque::new(),
                ready: ready.then(Vec::new),
                port: None,
                truncated: false,
            },
            output,
        )
    }

    #[test]
    fn capture_accepts_split_readiness_and_keeps_only_the_tail() {
        let (mut capture, mut output) = capture(true);
        output.write_all(b"127.0.0.").unwrap();
        capture.drain(2).unwrap();
        assert_eq!(capture.port, None);
        output.write_all(b"1:4321\n").unwrap();
        capture.drain(2).unwrap();
        assert_eq!(capture.port, Some(4321));
        for fill in [b'A', b'B', b'C'] {
            output.write_all(&[fill; 4096]).unwrap();
            capture.drain(2).unwrap();
        }
        let tail = capture.text();
        assert_eq!(tail.len(), LOG_BYTES);
        assert!(capture.truncated);
        assert_eq!(tail[..4096].as_bytes(), &[b'B'; 4096]);
        assert_eq!(tail[4096..].as_bytes(), &[b'C'; 4096]);
    }

    #[test]
    fn oversized_ready_line_and_elapsed_budget_fail_closed() {
        let (mut capture, mut output) = capture(true);
        output.write_all(&[b'x'; READY_BYTES + 1]).unwrap();
        assert_eq!(
            capture.drain(1).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            Fleet::new(Duration::ZERO).check().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }
}
