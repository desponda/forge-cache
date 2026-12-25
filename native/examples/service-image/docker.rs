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
    use std::{io, path::Path, process::Command};

    fn execute(command: Command, timeout: Duration) -> Result<Output, Failure> {
        let out =
            crate::capture::capture(command, timeout, [1 << 20; 2]).map_err(|err| {
                match err.kind() {
                    io::ErrorKind::NotFound => Failure::Other("Docker CLI is not installed".into()),
                    io::ErrorKind::TimedOut => Failure::Timeout,
                    _ => Failure::Other(format!("Docker command: {err}")),
                }
            })?;
        Ok(Output {
            code: out.status.code(),
            stdout: String::from_utf8(out.stdout)
                .map_err(|e| Failure::Other(format!("Docker stdout: {e}")))?,
            stderr: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        })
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
            let endpoint = result.stdout.strip_suffix('\n').unwrap_or(&result.stdout);
            if endpoint.contains(['\n', '\r']) || !unix_endpoint(endpoint) {
                return Err("image smoke requires a local Unix Docker socket".into());
            }
            Ok(Self {
                endpoint: endpoint.to_owned(),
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
        fn output_preserves_marker_whitespace() {
            let mut command = Command::new("/bin/sh");
            command.args(["-c", "printf ' marker  \\n'"]);
            let out = execute(command, Duration::from_secs(1)).unwrap();
            assert_eq!(out.stdout, " marker  \n");
        }
    }
}
