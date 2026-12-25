//! Capture Docker CLI output without letting the child or its pipes hold the check open.
use std::time::Duration;

pub(crate) struct Output {
    pub(crate) code: Option<i32>,
    pub(crate) stdout: String,
    pub(crate) stderr: String,
}

#[derive(Debug)]
pub(crate) enum Failure {
    Timeout,
    Other(String),
}

pub(crate) trait Docker {
    fn invoke(&mut self, args: &[&str], timeout: Duration) -> Result<Output, Failure>;
}

#[cfg(unix)]
pub(crate) use process::Cli;

#[cfg(unix)]
mod process {
    use super::{Docker, Duration, Failure, Output};
    use std::{
        io::{self, Read},
        path::Path,
        process::{Child, Command, Stdio},
        sync::mpsc::{self, Receiver, TryRecvError},
        thread,
        time::Instant,
    };

    const OUTPUT_LIMIT: usize = 1 << 20;
    const POLL: Duration = Duration::from_millis(10);
    const REAP: Duration = Duration::from_secs(1);

    fn drain(reader: impl Read + Send + 'static) -> io::Result<Receiver<Result<Vec<u8>, Failure>>> {
        let (sender, receiver) = mpsc::sync_channel(1);
        thread::Builder::new().spawn(move || {
            let mut bytes = Vec::new();
            let result = reader
                .take((OUTPUT_LIMIT + 1) as u64)
                .read_to_end(&mut bytes)
                .map_err(|err| Failure::Other(format!("could not read Docker output: {err}")))
                .and_then(|_| {
                    if bytes.len() > OUTPUT_LIMIT {
                        Err(Failure::Other(format!(
                            "output exceeded {OUTPUT_LIMIT} bytes"
                        )))
                    } else {
                        Ok(bytes)
                    }
                });
            let _ = sender.send(result);
        })?;
        Ok(receiver)
    }

    fn poll_output(rx: &Receiver<Result<Vec<u8>, Failure>>) -> Result<Option<Vec<u8>>, Failure> {
        match rx.try_recv() {
            Ok(result) => result.map(Some),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => {
                Err(Failure::Other("Docker output reader exited".into()))
            }
        }
    }

    fn capture(child: &mut Child, deadline: Instant) -> Result<Output, Failure> {
        let stdout = drain(child.stdout.take().expect("piped stdout")).map_err(|err| {
            Failure::Other(format!("could not start Docker output reader: {err}"))
        })?;
        let stderr = drain(child.stderr.take().expect("piped stderr")).map_err(|err| {
            Failure::Other(format!("could not start Docker output reader: {err}"))
        })?;
        let (mut out, mut err) = (None, None);
        loop {
            if out.is_none() {
                out = poll_output(&stdout)?;
            }
            if err.is_none() {
                err = poll_output(&stderr)?;
            }
            let status = child
                .try_wait()
                .map_err(|err| Failure::Other(format!("could not wait for Docker: {err}")))?;
            if Instant::now() >= deadline {
                return Err(Failure::Timeout);
            }
            if let (Some(status), Some(stdout), Some(stderr)) = (status, &out, &err) {
                return Ok(Output {
                    code: status.code(),
                    stdout: String::from_utf8_lossy(stdout).trim().to_owned(),
                    stderr: String::from_utf8_lossy(stderr).trim().to_owned(),
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            thread::sleep(POLL.min(remaining));
        }
    }

    fn terminate(child: &mut Child) -> bool {
        if matches!(child.try_wait(), Ok(Some(_))) {
            return true;
        }
        let _ = child.kill();
        let deadline = Instant::now() + REAP;
        loop {
            match child.try_wait() {
                Ok(Some(_)) => return true,
                Err(_) => return false,
                Ok(None) => {}
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            thread::sleep(POLL.min(remaining));
        }
    }

    fn execute(mut command: Command, timeout: Duration) -> Result<Output, Failure> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Failure::Other("Docker command timeout out of range".into()))?;
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|err| {
                if err.kind() == io::ErrorKind::NotFound {
                    Failure::Other("Docker CLI is not installed".into())
                } else {
                    Failure::Other(format!("could not start Docker: {err}"))
                }
            })?;
        let result = capture(&mut child, deadline);
        if result.is_err() && !terminate(&mut child) {
            return Err(Failure::Other(format!(
                "could not reap Docker process {} after failure",
                child.id()
            )));
        }
        result
    }

    pub(crate) struct Cli {
        endpoint: String,
    }

    fn unix_endpoint(endpoint: &str) -> bool {
        endpoint
            .strip_prefix("unix://")
            .is_some_and(|path| Path::new(path).is_absolute())
    }

    impl Cli {
        pub(crate) fn local() -> Result<Self, String> {
            // Context inspection reads the CLI's configuration without opening a
            // connection. Pin the result so a context change cannot retarget cleanup.
            let mut command = Command::new("docker");
            command.args([
                "context",
                "inspect",
                "--format",
                "{{.Endpoints.docker.Host}}",
            ]);
            let result =
                execute(command, Duration::from_secs(5)).map_err(|failure| match failure {
                    Failure::Timeout => "docker context inspect exceeded 5s".into(),
                    Failure::Other(message) => message,
                })?;
            if result.code != Some(0) {
                return Err(format!(
                    "docker context inspect failed ({:?}): {}",
                    result.code, result.stderr
                ));
            }
            if !unix_endpoint(&result.stdout) {
                return Err("image smoke requires a local Unix Docker socket".into());
            }
            Ok(Self {
                endpoint: result.stdout,
            })
        }
    }

    impl Docker for Cli {
        fn invoke(&mut self, args: &[&str], timeout: Duration) -> Result<Output, Failure> {
            let mut command = Command::new("docker");
            command
                .env_remove("DOCKER_CONTEXT")
                .args(["--host", &self.endpoint])
                .args(args);
            execute(command, timeout)
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn local_context_accepts_only_absolute_unix_sockets() {
            assert!(unix_endpoint("unix:///var/run/docker.sock"));
            for host in [
                "",
                "tcp://localhost:2375",
                "ssh://server",
                "unix://relative.sock",
            ] {
                assert!(!unix_endpoint(host), "{host:?}");
            }
        }

        #[test]
        fn output_collection_refuses_overflow() {
            let bounded = drain(&[42; 4][..]).unwrap();
            assert_eq!(bounded.recv_timeout(REAP).unwrap().unwrap(), [42; 4]);
            let oversized = drain(io::Cursor::new(vec![42; OUTPUT_LIMIT + 1])).unwrap();
            assert!(matches!(
                oversized.recv_timeout(REAP).unwrap(),
                Err(Failure::Other(_))
            ));
        }
    }
}
