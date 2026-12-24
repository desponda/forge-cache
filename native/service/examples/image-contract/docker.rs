use std::{
    io::Read,
    path::PathBuf,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

const OUTPUT_LIMIT: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub status: i32,
    pub stdout: String,
    pub stderr: String,
}

pub trait Docker {
    fn invoke(&self, args: &[String], timeout: Duration) -> Result<Output, String>;
}

#[derive(Clone, Debug)]
pub struct DockerCli {
    binary: PathBuf,
}

impl DockerCli {
    pub fn discover() -> Result<Self, String> {
        Self::discover_from_path(std::env::var_os("PATH"))
    }

    pub fn discover_from_path(path: Option<std::ffi::OsString>) -> Result<Self, String> {
        let path = path.ok_or("PATH is not set")?;
        for directory in std::env::split_paths(&path) {
            let candidate = directory.join("docker");
            if candidate.is_file() {
                return Ok(Self { binary: candidate });
            }
        }
        Err("Docker CLI is not installed".into())
    }

    fn collect<R: Read + Send + 'static>(reader: R) -> mpsc::Receiver<(Vec<u8>, bool)> {
        let (send, receive) = mpsc::sync_channel(1);
        thread::spawn(move || {
            let mut reader = reader;
            let mut retained = Vec::with_capacity(OUTPUT_LIMIT);
            let mut overflow = false;
            let mut buffer = [0_u8; 8192];
            loop {
                match reader.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => {
                        let room = OUTPUT_LIMIT.saturating_sub(retained.len());
                        retained.extend_from_slice(&buffer[..count.min(room)]);
                        overflow |= count > room;
                    }
                }
            }
            let _ = send.send((retained, overflow));
        });
        receive
    }
}

impl Docker for DockerCli {
    fn invoke(&self, args: &[String], timeout: Duration) -> Result<Output, String> {
        let mut child = Command::new(&self.binary)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("could not start docker: {error}"))?;
        let stdout = Self::collect(child.stdout.take().ok_or("missing docker stdout")?);
        let stderr = Self::collect(child.stderr.take().ok_or("missing docker stderr")?);
        let deadline = Instant::now() + timeout;
        let status = loop {
            if let Some(status) = child
                .try_wait()
                .map_err(|error| format!("docker wait failed: {error}"))?
            {
                break status;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "docker {} exceeded {}s",
                    args.join(" "),
                    timeout.as_secs_f64()
                ));
            }
            thread::sleep(Duration::from_millis(10));
        };
        let (stdout, stdout_overflow) = stdout
            .recv_timeout(Duration::from_secs(1))
            .map_err(|_| "docker stdout drain timed out")?;
        let (stderr, stderr_overflow) = stderr
            .recv_timeout(Duration::from_secs(1))
            .map_err(|_| "docker stderr drain timed out")?;
        if stdout_overflow || stderr_overflow {
            return Err(format!(
                "docker {} output exceeded {} bytes",
                args.join(" "),
                OUTPUT_LIMIT
            ));
        }
        Ok(Output {
            status: status.code().unwrap_or(128),
            stdout: String::from_utf8_lossy(&stdout).trim().to_owned(),
            stderr: String::from_utf8_lossy(&stderr).trim().to_owned(),
        })
    }
}

pub fn checked(docker: &impl Docker, args: &[String], timeout: Duration) -> Result<String, String> {
    let output = docker.invoke(args, timeout)?;
    if output.status != 0 {
        return Err(format!(
            "docker {} failed ({}): {}",
            args.join(" "),
            output.status,
            output.stderr
        ));
    }
    Ok(output.stdout)
}

pub fn words(words: &[&str]) -> Vec<String> {
    words.iter().map(|word| (*word).to_owned()).collect()
}
