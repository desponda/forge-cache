use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{
    Pid, PidfdFlags, Signal, WaitId, WaitIdOptions, WaitIdStatus, kill_process_group, pidfd_open,
    pidfd_send_signal, waitid,
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, Read},
    os::{fd::OwnedFd, unix::process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

const CAP: u64 = 16 * 1024;
const POLL: Duration = Duration::from_millis(20);

pub(super) async fn until<T>(
    duration: Duration,
    label: &str,
    mut sample: impl FnMut() -> Option<T>,
) -> T {
    tokio::time::timeout(duration, async {
        loop {
            if let Some(value) = sample() {
                return value;
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
}

pub(super) struct Managed {
    child: Child,
    stdout: PathBuf,
    stderr: PathBuf,
}

impl Managed {
    pub(super) fn start(root: &Path, name: &str, command: &mut Command) -> Self {
        let stdout = root.join(format!("{name}.out"));
        let stderr = root.join(format!("{name}.err"));
        let child = command
            .process_group(0)
            .stdin(Stdio::null())
            .stdout(File::create_new(&stdout).unwrap())
            .stderr(File::create_new(&stderr).unwrap())
            .spawn()
            .unwrap();
        Self {
            child,
            stdout,
            stderr,
        }
    }

    pub(super) fn pid(&self) -> u32 {
        self.child.id()
    }

    fn exit(&self) -> Option<WaitIdStatus> {
        let id = Pid::from_raw(self.pid() as i32).unwrap();
        waitid(
            WaitId::Pid(id),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        )
        .unwrap()
    }

    pub(super) fn output(&self) -> (String, String) {
        let read = |file: &Path| {
            let mut bytes = Vec::new();
            File::open(file)
                .unwrap()
                .take(CAP + 1)
                .read_to_end(&mut bytes)
                .unwrap();
            assert!(
                bytes.len() as u64 <= CAP,
                "fixture output exceeded cap: {file:?}"
            );
            String::from_utf8_lossy(&bytes).into_owned()
        };
        (read(&self.stdout), read(&self.stderr))
    }

    pub(super) fn alive(&self) {
        assert!(
            self.exit().is_none(),
            "subprocess exited: {:?}",
            self.output()
        );
    }

    pub(super) async fn stop(&self) {
        let status = self.signal_and_wait(Signal::TERM).await;
        assert_eq!(
            status.exit_status(),
            Some(0),
            "pool shutdown failed: {:?}",
            self.output()
        );
    }

    pub(super) async fn kill(&self) {
        let status = self.signal_and_wait(Signal::KILL).await;
        assert_eq!(
            status.terminating_signal(),
            Some(Signal::KILL.as_raw_nonzero().get()),
            "disposable voter did not exit by SIGKILL"
        );
    }

    async fn signal_and_wait(&self, signal: Signal) -> WaitIdStatus {
        self.alive();
        Process::open(self.pid()).unwrap().send(signal);
        until(Duration::from_secs(10), "subprocess exit", || self.exit()).await
    }
}

impl Drop for Managed {
    fn drop(&mut self) {
        // The unreaped group leader prevents group ID reuse during cleanup.
        if let Some(group) = Pid::from_raw(self.child.id() as i32) {
            let _ = kill_process_group(group, Signal::KILL);
        }
        let _ = self.child.wait();
    }
}

pub(super) struct Process {
    pub(super) pid: u32,
    fd: OwnedFd,
}

impl Process {
    pub(super) fn open(pid: u32) -> io::Result<Self> {
        let id = Pid::from_raw(pid as i32).ok_or_else(|| io::Error::other("invalid PID"))?;
        Ok(Self {
            pid,
            fd: pidfd_open(id, PidfdFlags::empty())?,
        })
    }

    pub(super) fn send(&self, signal: Signal) {
        pidfd_send_signal(&self.fd, signal).unwrap();
    }

    pub(super) fn holds_listener(&self, parent: u32, socket: &Path) -> io::Result<bool> {
        if !matches!(stat(self.pid), Ok((state, ppid)) if !matches!(state, b'Z' | b'X') && ppid == parent)
            || !holds_socket(self.pid, socket)
        {
            return Ok(false);
        }
        // The original process may have exited during the numeric /proc reads.
        // Its pidfd stays readable after exit, even before reaping or PID reuse.
        Ok(!self.has_exited()?)
    }

    pub(super) async fn pause(&self, duration: Duration) -> Paused<'_> {
        self.send(Signal::STOP);
        let guard = Paused(self);
        until(duration, "original process stopped", || {
            stopped(self.pid).then_some(())
        })
        .await;
        guard
    }

    pub(super) fn listener_diagnosis(&self, parent: u32, socket: &Path) -> String {
        let parent_fds = (|| -> io::Result<_> {
            let mut matches = Vec::new();
            for (index, fd) in fs::read_dir(format!("/proc/{parent}/fd"))?.enumerate() {
                assert!(index < 512, "parent fd scan exceeds fixture bound");
                let fd = fd?;
                match fs::read_link(fd.path()) {
                    Ok(link) if link == socket => matches.push(fd.file_name()),
                    Ok(_) => {}
                    Err(error) => {
                        matches.push(format!("fd {:?}: {error:?}", fd.file_name()).into())
                    }
                }
            }
            Ok(matches)
        })();
        format!(
            "pidfd_exited={:?} stat={:?} stdin={:?} parent_stat={:?} parent_listener_fds={parent_fds:?} socket={socket:?}",
            self.has_exited(),
            stat(self.pid),
            fs::read_link(format!("/proc/{}/fd/0", self.pid)),
            stat(parent),
        )
    }

    pub(super) fn has_exited(&self) -> io::Result<bool> {
        let mut descriptors = [PollFd::new(&self.fd, PollFlags::IN)];
        Ok(poll(&mut descriptors, Some(&Timespec::default()))? != 0)
    }
}

pub(super) struct Paused<'a>(&'a Process);

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        if let Err(error) = pidfd_send_signal(&self.0.fd, Signal::CONT)
            && error != rustix::io::Errno::SRCH
        {
            eprintln!("could not resume fixture pid {}: {error}", self.0.pid);
        }
    }
}

fn stat(pid: u32) -> io::Result<(u8, u32)> {
    let line = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let (_, tail) = line
        .rsplit_once(") ")
        .ok_or_else(|| io::Error::other("invalid stat"))?;
    let mut fields = tail.split_ascii_whitespace();
    let state = fields
        .next()
        .and_then(|value| value.bytes().next())
        .ok_or_else(|| io::Error::other("invalid process state"))?;
    let parent = fields
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::other("invalid process parent"))?;
    Ok((state, parent))
}

pub(super) fn exited(pid: u32) -> bool {
    matches!(stat(pid), Ok((b'Z' | b'X', _))) || missing(pid)
}

pub(super) fn missing(pid: u32) -> bool {
    stat(pid).is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
}

pub(super) fn stopped(pid: u32) -> bool {
    matches!(stat(pid), Ok((b'T', _)))
}

pub(super) fn workers(parent: u32, socket: &Path) -> BTreeSet<u32> {
    let mut result = BTreeSet::new();
    for (count, task) in fs::read_dir(format!("/proc/{parent}/task"))
        .unwrap()
        .enumerate()
    {
        assert!(count < 128, "process task scan exceeds fixture bound");
        let path = task.unwrap().path().join("children");
        let Ok(list) = fs::read_to_string(path) else {
            continue;
        };
        for pid in list
            .split_ascii_whitespace()
            .map(|value| value.parse().unwrap())
        {
            if matches!(stat(pid), Ok((state, ppid)) if state != b'Z' && ppid == parent)
                && holds_socket(pid, socket)
            {
                result.insert(pid);
            }
        }
    }
    result
}

fn holds_socket(pid: u32, socket: &Path) -> bool {
    let Ok(fds) = fs::read_dir(format!("/proc/{pid}/fd")) else {
        return false;
    };
    fds.enumerate().any(|(i, fd)| {
        assert!(i < 512, "worker fd scan exceeds fixture bound");
        fd.ok()
            .and_then(|fd| fs::read_link(fd.path()).ok())
            .as_deref()
            == Some(socket)
    })
}

pub(super) fn listener(port: u16) -> PathBuf {
    let addr = format!("0100007F:{port:04X}");
    let table = io::BufReader::new(File::open("/proc/net/tcp").unwrap());
    fixture_listener(table, &addr).expect("expected a unique pool listener")
}

// Repeated real-voter fixtures leave many closed connections in TIME_WAIT.
// Keep a single bounded row and still require uniqueness through EOF.
fn fixture_listener(mut table: impl io::BufRead, addr: &str) -> io::Result<PathBuf> {
    use io::BufRead;
    let mut line = String::new();
    let mut found = None;
    for _ in 0..65_536 {
        line.clear();
        if table.by_ref().take(1024).read_line(&mut line)? == 0 {
            return found.ok_or_else(|| io::Error::other("missing fixture listener"));
        }
        if !line.ends_with('\n') {
            return Err(io::Error::other("incomplete fixture socket row"));
        }
        let mut fields = line.split_ascii_whitespace();
        if fields.nth(1) == Some(addr) && fields.nth(1) == Some("0A") {
            let id = fields
                .nth(5)
                .ok_or_else(|| io::Error::other("missing socket inode"))?;
            if found.is_some() {
                return Err(io::Error::other("multiple fixture listeners"));
            }
            found = Some(PathBuf::from(format!("socket:[{id}]")));
        }
    }
    Err(io::Error::other("fixture socket table exceeds row limit"))
}

#[test]
fn listener_witness_still_checks_the_last_row_after_many_connections() {
    let address = "0100007F:1234";
    let row = "0: 0100007F:1234 0 0A 0 0 0 0 0 765\n";
    let closed = row.replace(" 0A ", " 06 ");
    let mut table = closed.repeat(9000);
    assert!(table.len() > 256 * 1024);
    table.push_str(row);
    assert_eq!(
        fixture_listener(table.as_bytes(), address).unwrap(),
        PathBuf::from("socket:[765]")
    );
    table.push_str(row);
    assert!(fixture_listener(table.as_bytes(), address).is_err());
    assert!(fixture_listener(row.trim_end().as_bytes(), address).is_err());
    assert!(fixture_listener(closed.as_bytes(), address).is_err());
    let oversized = format!("{row}{}\n", "x".repeat(1024));
    assert!(fixture_listener(oversized.as_bytes(), address).is_err());
}
