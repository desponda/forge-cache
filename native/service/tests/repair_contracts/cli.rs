use super::{EXIT, Path, Value, sleep, timeout};
use std::{
    io::Read,
    process::{Child, Command, Output, Stdio},
    time::Duration,
};

pub(super) const ABSENT: &str = "cannot contact the live action authority";
const LIMIT: u64 = 8192;
const POLL: Duration = Duration::from_millis(10);

pub(super) struct Call(Child);

impl Call {
    pub(super) fn start(path: &Path) -> Self {
        Self(
            Command::new(env!("CARGO_BIN_EXE_forge-service"))
                .env_clear()
                .env("TOKIO_WORKER_THREADS", "2")
                .arg("repair-status")
                .arg(path)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start repair-status"),
        )
    }

    pub(super) fn signal(&mut self, signal: &str) {
        assert!(
            self.0.try_wait().unwrap().is_none(),
            "diagnostic exited before {signal}"
        );
        assert!(
            Command::new("/bin/kill")
                .env_clear()
                .args([signal, &self.0.id().to_string()])
                .status()
                .expect("signal fixture diagnostic")
                .success()
        );
    }

    pub(super) async fn finish(mut self) -> Output {
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = self.0.try_wait().expect("wait for repair-status") {
                    let stdout = bounded(self.0.stdout.take().expect("piped stdout"));
                    let stderr = bounded(self.0.stderr.take().expect("piped stderr"));
                    return Output {
                        status,
                        stdout,
                        stderr,
                    };
                }
                sleep(POLL).await;
            }
        })
        .await
        .expect("repair-status child deadline")
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|state| state.is_some()) {
            return;
        }
        let _ = self.0.kill();
        let limit = std::time::Instant::now() + EXIT;
        while std::time::Instant::now() < limit {
            if self.0.try_wait().is_ok_and(|state| state.is_some()) {
                return;
            }
            std::thread::sleep(POLL);
        }
    }
}

fn bounded(pipe: impl Read) -> Vec<u8> {
    let mut bytes = Vec::new();
    pipe.take(LIMIT + 1).read_to_end(&mut bytes).unwrap();
    assert!(bytes.len() as u64 <= LIMIT, "oversized diagnostic output");
    bytes
}

pub(super) fn sample(output: Output) -> Result<Value, String> {
    if output.status.success() {
        assert!(output.stderr.is_empty(), "{output:?}");
        Ok(serde_json::from_slice(&output.stdout).expect("repair status JSON"))
    } else {
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        Err(String::from_utf8(output.stderr).expect("repair status stderr"))
    }
}

pub(super) fn busy(error: &str) -> bool {
    error.contains("repair status busy") || error.contains("action store busy")
}

pub(super) async fn fails(path: &Path, message: &str) {
    let error =
        sample(Call::start(path).finish().await).expect_err("unexpected diagnostic success");
    assert!(error.contains(message), "expected {message}: {error}");
}
