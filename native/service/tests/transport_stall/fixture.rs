use super::{RUN, rpc::Client};
use crate::support::{Service, TestRoot};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use std::{
    fs::File,
    io::Read,
    os::fd::OwnedFd,
    process::Command,
    time::{Duration, Instant},
};
use tokio::time::{sleep, timeout};

const START: Duration = Duration::from_secs(10);
const STOP_EVENT: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(10);
const PROC_LIMIT: u64 = 16 << 10;

pub(super) struct Fixture {
    root: TestRoot,
    deadline: Instant,
}

impl Fixture {
    pub(super) fn new() -> Self {
        Self {
            root: TestRoot::new().expect("isolated fixture directory"),
            deadline: Instant::now() + RUN,
        }
    }

    pub(super) async fn owner(&self, name: &str) -> Owner {
        let dir = self.root.store(name).expect("owner directory");
        let pid_file = self.root.path().join(format!("{name}.pid"));
        // Record the supervised child's PID before replacing the shell with Forge.
        let mut command = Command::new("/bin/sh");
        command
            .env_clear()
            .env("TOKIO_WORKER_THREADS", "2")
            .args([
                "-c",
                r#"printf '%s\n' "$$" > "$1" || exit 1; shift; exec "$@""#,
                "stall-owner",
            ])
            .arg(&pid_file)
            .arg(env!("CARGO_BIN_EXE_forge-service"))
            .arg(dir)
            .arg("0");
        let service = self
            .root
            .start_until(command, START, self.deadline)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        let address = service.ready.address;
        assert_eq!(service.ready.inventory, None);
        let mut text = String::new();
        File::open(pid_file)
            .expect("fixture owner PID file")
            .take(32)
            .read_to_string(&mut text)
            .expect("read fixture owner PID");
        let pid = Pid::from_raw(text.trim().parse().expect("positive owner PID"))
            .expect("positive owner PID");
        assert!(pid.as_raw_nonzero().get() > 0);
        let handle = pidfd_open(pid, PidfdFlags::empty()).expect("pin fixture owner process");
        Owner {
            _service: service,
            port: address.port(),
            client: Client::connect(address).await,
            pid,
            handle,
        }
    }

    pub(super) async fn router(&self, ports: [u16; 3]) -> (Service, Client) {
        let dir = self.root.store("router").expect("router directory");
        let mut command = self.root.router(&dir, 0, &[ports]);
        // Match the owner's ordinary limits and the original two-ack fixture.
        command
            .env_remove("FORGE_MAX_BYTES")
            .env_remove("FORGE_MAX_OBJECTS")
            .env_remove("FORGE_MAX_PARTS")
            .env("FORGE_MIRROR_ACKS", "2")
            .env("TOKIO_WORKER_THREADS", "2");
        let service = self
            .root
            .start_until(command, START, self.deadline)
            .expect("start two-ack router");
        assert_eq!(service.ready.inventory, None);
        let client = Client::connect(service.ready.address).await;
        (service, client)
    }
}

pub(super) struct Owner {
    _service: Service,
    pub port: u16,
    pub client: Client,
    pid: Pid,
    handle: OwnedFd,
}

impl Owner {
    pub(super) async fn pause(&self) -> Paused<'_> {
        let paused = Paused(Some(&self.handle));
        pidfd_send_signal(&self.handle, Signal::STOP).expect("stop exact fixture owner");
        let path = format!("/proc/{}/status", self.pid.as_raw_nonzero());
        timeout(STOP_EVENT, async {
            loop {
                let mut status = String::new();
                File::open(&path)
                    .expect("fixture owner proc status")
                    .take(PROC_LIMIT + 1)
                    .read_to_string(&mut status)
                    .expect("read owner state");
                assert!(
                    status.len() as u64 <= PROC_LIMIT,
                    "owner proc status exceeded fixture cap"
                );
                let state = status
                    .lines()
                    .find_map(|line| line.strip_prefix("State:"))
                    .and_then(|line| line.split_whitespace().next())
                    .expect("owner state field");
                if state == "T" {
                    break;
                }
                assert!(
                    !matches!(state, "Z" | "X"),
                    "owner exited instead of stopping"
                );
                sleep(POLL).await;
            }
        })
        .await
        .expect("owner did not enter the stopped state");
        paused
    }
}

pub(super) struct Paused<'a>(Option<&'a OwnedFd>);

impl Paused<'_> {
    pub(super) fn resume(mut self) {
        pidfd_send_signal(self.0.expect("paused owner"), Signal::CONT)
            .expect("resume exact fixture owner");
        self.0 = None;
    }
}

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.0 {
            let _ = pidfd_send_signal(handle, Signal::CONT);
        }
    }
}
