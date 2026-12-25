use super::{
    Client, Result, check,
    local::{Server, TrialDir},
    remaining,
};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use std::{
    fs::{DirBuilder, File},
    io::Read,
    net::SocketAddrV4,
    os::{fd::OwnedFd, unix::fs::DirBuilderExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};

const START: Duration = Duration::from_secs(10);
const PROC_LIMIT: u64 = 16 << 10;

pub(super) struct Fixture<'a> {
    pub root: Arc<TrialDir>,
    pub binary: &'a Path,
    pub until: Instant,
}

impl<'a> Fixture<'a> {
    pub(super) fn new(binary: &'a Path, until: Instant) -> Result<Self> {
        Ok(Self {
            root: Arc::new(TrialDir::new()?),
            binary,
            until,
        })
    }

    fn directory(&self, name: &str) -> Result<PathBuf> {
        let path = self.root.0.join(name);
        if !path.is_dir() {
            DirBuilder::new().mode(0o700).create(&path)?;
        }
        Ok(path)
    }

    pub(super) async fn start(
        &self,
        name: &str,
        port: u16,
        groups: &[[u16; 3]],
        profile: Profile,
    ) -> Result<Node> {
        let directory = self.directory(name)?;
        let router = !groups.is_empty();
        let mut command = Server::command(self.binary, &directory);
        if router {
            command.arg("cluster");
        }
        command.arg(&directory).arg(port.to_string());
        for &[a, b, c] in groups {
            command.arg(format!("{a},{b},{c}"));
        }
        let dashboard = match profile {
            Profile::Stagger(acks) => {
                command
                    .env("FORGE_MAX_BYTES", (16 << 20).to_string())
                    .env("FORGE_MAX_OBJECTS", "1024")
                    .env("FORGE_MAX_PARTS", "4096");
                if router && acks == 2 {
                    command.env("FORGE_MIRROR_ACKS", "2");
                }
                false
            }
            Profile::Fallback(enabled) => {
                if router {
                    command.env("FORGE_INVENTORY_PORT", "0").env(
                        "FORGE_CLUSTER_READ_FALLBACK",
                        if enabled { "1" } else { "0" },
                    );
                }
                router
            }
        };
        let (server, address, metrics) = timeout(
            START.min(remaining(self.until)?),
            Server::start(command, &self.root, dashboard.then_some(" inventory=")),
        )
        .await
        .map_err(|_| format!("{name} did not announce its listener"))??;
        check!(port == 0 || port == address.port(), "{name} changed ports");
        Ok(Node {
            server,
            port: address.port(),
            client: Client::new(address)?,
            metrics,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) enum Profile {
    Stagger(usize),
    Fallback(bool),
}

pub(super) struct Node {
    server: Server,
    pub port: u16,
    pub client: Client,
    pub metrics: Option<SocketAddrV4>,
}

impl Node {
    pub(super) async fn stop(self) -> Result<()> {
        self.server.stop().await
    }

    pub(super) async fn pause(&self) -> Result<Paused> {
        let raw_pid = i32::try_from(self.server.pid())?;
        let pid = Pid::from_raw(raw_pid).ok_or("invalid fixture owner PID")?;
        let guard = Paused(Some(pidfd_open(pid, PidfdFlags::empty())?));
        pidfd_send_signal(guard.0.as_ref().unwrap(), Signal::STOP)?;
        let status = format!("/proc/{raw_pid}/status");
        timeout(Duration::from_millis(1500), async {
            loop {
                let mut text = String::new();
                File::open(&status)?
                    .take(PROC_LIMIT + 1)
                    .read_to_string(&mut text)?;
                check!(
                    text.len() as u64 <= PROC_LIMIT,
                    "owner proc status exceeds its byte limit"
                );
                let state = text
                    .lines()
                    .find_map(|line| line.strip_prefix("State:"))
                    .and_then(|line| line.split_whitespace().next())
                    .ok_or("missing fixture owner process state")?;
                if state == "T" {
                    return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
                }
                check!(
                    !matches!(state, "Z" | "X"),
                    "owner exited instead of stopping"
                );
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| "owner did not stop")??;
        Ok(guard)
    }
}

pub(super) struct Paused(Option<OwnedFd>);

impl Paused {
    pub(super) fn resume(mut self) -> Result<()> {
        pidfd_send_signal(self.0.as_ref().unwrap(), Signal::CONT)?;
        self.0.take();
        Ok(())
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        if let Some(fd) = &self.0 {
            let _ = pidfd_send_signal(fd, Signal::CONT);
        }
    }
}

pub(super) async fn stop_all(nodes: impl IntoIterator<Item = Node>) -> Result<()> {
    let mut tasks = JoinSet::new();
    for node in nodes {
        tasks.spawn(node.stop());
    }
    let mut first = None;
    while let Some(result) = tasks.join_next().await {
        let result = match result {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        if let Err(error) = result {
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(()), Err)
}
