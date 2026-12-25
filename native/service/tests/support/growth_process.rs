//! Bounded capture and reaping for direct fixture children.
use crate::cas_dir::Dir;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    io::{self, Read},
    os::{fd::AsFd, unix::process::ExitStatusExt},
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

const POLL: Duration = Duration::from_millis(5);
const OUTPUT_LIMIT: usize = 16 << 10;

#[derive(Default)]
struct OutputLog {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

pub(super) struct Process {
    label: String,
    stop: mpsc::Sender<()>,
    exited: mpsc::Receiver<io::Result<ExitStatus>>,
    log: Arc<Mutex<OutputLog>>,
}

impl Process {
    pub(super) fn start(root: &Arc<Dir>, label: &str, mut command: Command) -> Self {
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        let (stop, stopping) = mpsc::channel();
        let (finished, exited) = mpsc::channel();
        let log = Arc::new(Mutex::new(OutputLog::default()));
        let child_log = Arc::clone(&log);
        let held_root = Arc::clone(root);
        thread::Builder::new()
            .name(format!("fixture-{label}"))
            .spawn(move || {
                // A deadline drops the stop sender. The supervisor keeps the
                // paths alive until it has killed and reaped the direct child.
                let _root = held_root;
                let result = command.spawn().and_then(|mut child| {
                    let result = supervise(&mut child, &stopping, &child_log);
                    if result.is_err() {
                        let _ = kill_and_reap(&mut child);
                    }
                    result
                });
                let _ = finished.send(result);
            })
            .expect("start fixture child supervisor");
        Self {
            label: label.to_owned(),
            stop,
            exited,
            log,
        }
    }

    pub(super) fn stdout(&self) -> Vec<u8> {
        self.log.lock().unwrap().stdout.clone()
    }

    pub(super) fn stderr(&self) -> String {
        String::from_utf8_lossy(&self.log.lock().unwrap().stderr).into_owned()
    }

    pub(super) fn try_output(&self) -> Option<Output> {
        match self.exited.try_recv() {
            Ok(result) => Some(self.output(result)),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => panic!("{} supervisor exited", self.label),
        }
    }

    pub(super) fn wait(self, limit: Duration) -> Output {
        let result = self.exited.recv_timeout(limit).unwrap_or_else(|error| {
            panic!(
                "{} exit wait failed: {error}: {}",
                self.label,
                self.stderr()
            )
        });
        self.output(result)
    }

    /// Kill and reap the child, returning its final drained output.
    pub(super) fn crash(self, limit: Duration) -> Output {
        self.stop
            .send(())
            .unwrap_or_else(|_| panic!("{} exited before the planned crash", self.label));
        let label = self.label.clone();
        let output = self.wait(limit);
        assert_eq!(output.status.signal(), Some(9), "{label}: {output:?}");
        output
    }

    fn output(&self, result: io::Result<ExitStatus>) -> Output {
        let status = result.unwrap_or_else(|error| {
            panic!(
                "{} failed to supervise child: {error}: {}",
                self.label,
                self.stderr()
            )
        });
        let log = self.log.lock().unwrap();
        Output {
            status,
            stdout: log.stdout.clone(),
            stderr: log.stderr.clone(),
        }
    }
}

fn supervise(
    child: &mut Child,
    stopping: &mpsc::Receiver<()>,
    log: &Mutex<OutputLog>,
) -> io::Result<ExitStatus> {
    let mut stdout = child.stdout.take().expect("piped fixture stdout");
    let mut stderr = child.stderr.take().expect("piped fixture stderr");
    for pipe in [&stdout as &dyn AsFd, &stderr] {
        fcntl_setfl(pipe, fcntl_getfl(pipe)? | OFlags::NONBLOCK)?;
    }
    let capture = |stdout: &mut _, stderr: &mut _| {
        let mut log = log.lock().unwrap();
        drain(stdout, &mut log.stdout)?;
        drain(stderr, &mut log.stderr)
    };
    loop {
        capture(&mut stdout, &mut stderr)?;
        if let Some(status) = child.try_wait()? {
            capture(&mut stdout, &mut stderr)?;
            return Ok(status);
        }
        if !matches!(
            stopping.recv_timeout(POLL),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            let status = kill_and_reap(child)?;
            capture(&mut stdout, &mut stderr)?;
            return Ok(status);
        }
    }
}

fn drain(pipe: &mut impl Read, output: &mut Vec<u8>) -> io::Result<()> {
    let mut bytes = [0; 4096];
    loop {
        match pipe.read(&mut bytes) {
            Ok(0) => return Ok(()),
            Ok(n) if output.len() + n <= OUTPUT_LIMIT => output.extend_from_slice(&bytes[..n]),
            Ok(_) => return Err(io::Error::other("fixture child output exceeded 16 KiB")),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn kill_and_reap(child: &mut Child) -> io::Result<ExitStatus> {
    let kill = child.kill();
    let status = child.wait()?;
    kill?;
    Ok(status)
}
