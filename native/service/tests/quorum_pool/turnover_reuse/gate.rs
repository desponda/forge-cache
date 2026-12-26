use super::{CAPTURE, Command, Result, START};
use std::{
    io::{self, Read as _},
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Child, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::UnixStream as AsyncSocket,
    time::{Instant, sleep, timeout_at},
};

pub(super) struct SweepGate {
    child: Child,
    socket: AsyncSocket,
    deadline: Instant,
}

impl SweepGate {
    pub(super) fn start(mut command: Command) -> Result<Self> {
        let (controller, operator) = UnixStream::pair()?;
        controller.set_nonblocking(true)?;
        let socket = AsyncSocket::from_std(controller)?;
        let deadline = Instant::now() + START;
        let child = command
            .env("FORGE_TEST_SWEEP_POST_ABSENCE", "1")
            .stdin(Stdio::from(OwnedFd::from(operator)))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        // Drop Command's copy of the operator endpoint so exit closes it.
        Ok(Self {
            child,
            socket,
            deadline,
        })
    }

    pub(super) async fn after_absence(&mut self) -> Result<i64> {
        let revision = timeout_at(self.deadline, self.socket.read_i64()).await??;
        assert!(revision > 0, "invalid sweep barrier revision");
        Ok(revision)
    }

    pub(super) async fn release(mut self) -> Result<Vec<u8>> {
        timeout_at(self.deadline, self.socket.write_all(b"R")).await??;
        let status = timeout_at(self.deadline, async {
            loop {
                if let Some(status) = self.child.try_wait()? {
                    break Ok::<_, io::Error>(status);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        let bounded = |pipe: &mut dyn io::Read| -> io::Result<Vec<u8>> {
            let mut bytes = Vec::new();
            pipe.take(CAPTURE as u64 + 1).read_to_end(&mut bytes)?;
            assert!(bytes.len() <= CAPTURE, "sweep diagnostics exceeded cap");
            Ok(bytes)
        };
        let output = bounded(&mut self.child.stdout.take().unwrap())?;
        let errors = bounded(&mut self.child.stderr.take().unwrap())?;
        assert!(
            status.success() && errors.is_empty(),
            "sweep exit {status}: {}",
            String::from_utf8_lossy(&errors)
        );
        Ok(output)
    }
}

impl Drop for SweepGate {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
