//! Keep the current reconcile child available for checked cleanup even when
//! the future observing its output is cancelled.
use crate::support::TestRoot;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use std::{
    io::{self, PipeReader, Read},
    process::{Child, Command, Output, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tokio::time::sleep;

const POLL: Duration = Duration::from_millis(1);
const STDOUT_LIMIT: usize = 4096;
const STDERR_LIMIT: usize = 8192;

pub(super) struct PageChild {
    child: Option<Child>,
    stdout: PipeReader,
    stderr: PipeReader,
    root: Arc<TestRoot>,
}

fn pipe() -> io::Result<(PipeReader, io::PipeWriter)> {
    let (reader, writer) = io::pipe()?;
    fcntl_setfl(&reader, fcntl_getfl(&reader)? | OFlags::NONBLOCK)?;
    Ok((reader, writer))
}

impl PageChild {
    pub(super) fn start(mut command: Command, root: Arc<TestRoot>) -> io::Result<Self> {
        let (stdout, out) = pipe()?;
        let (stderr, err) = pipe()?;
        let child = command
            .current_dir(root.path())
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()?;
        Ok(Self {
            child: Some(child),
            stdout,
            stderr,
            root,
        })
    }

    pub(super) async fn output(&mut self) -> io::Result<Output> {
        let child = self.child.as_mut().expect("tracked reconcile child");
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        loop {
            let out = drain(&mut self.stdout, &mut stdout, STDOUT_LIMIT)?;
            let err = drain(&mut self.stderr, &mut stderr, STDERR_LIMIT)?;
            if let Some(status) = child.try_wait()?
                && out
                && err
            {
                return Ok(Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            sleep(POLL).await;
        }
    }

    pub(super) async fn stop(&mut self, deadline: Instant) -> io::Result<()> {
        let child = self.child.as_mut().expect("tracked reconcile child");
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        if let Err(error) = child.kill() {
            return if child.try_wait()?.is_some() {
                Ok(())
            } else {
                Err(error)
            };
        }
        loop {
            if child.try_wait()?.is_some() {
                return Ok(());
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "reconcile child reap timed out",
                ));
            }
            sleep(left.min(POLL)).await;
        }
    }

    #[cfg(test)]
    pub(super) fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }
}

impl Drop for PageChild {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if matches!(child.try_wait(), Ok(Some(_))) {
            return;
        }
        // Last resort after a reported cleanup failure or unwinding. Keep
        // the directory pinned for the child until the reap completes.
        let _ = child.kill();
        let root = Arc::clone(&self.root);
        let _ = thread::Builder::new()
            .name("reconcile-page-reaper".into())
            .spawn(move || {
                let _root = root;
                let _ = child.wait();
            });
    }
}

fn drain(pipe: &mut PipeReader, bytes: &mut Vec<u8>, limit: usize) -> io::Result<bool> {
    let mut chunk = [0; 4096];
    for _ in 0..4 {
        match pipe.read(&mut chunk) {
            Ok(0) => return Ok(true),
            Ok(read) if bytes.len() + read <= limit => bytes.extend_from_slice(&chunk[..read]),
            Ok(_) => {
                return Err(io::Error::other(format!(
                    "reconcile command output exceeded {limit} bytes"
                )));
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}
