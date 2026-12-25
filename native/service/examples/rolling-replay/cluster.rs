use super::{
    Result, remaining,
    wire::{AUDIT_BATCH, Blob, Client, OK, RPC},
};
use std::{
    env,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::{JoinHandle, JoinSet, spawn_blocking};

#[allow(dead_code)]
#[path = "../../tests/support/mod.rs"]
mod support;
use support::{Service, TestRoot};

const READY: Duration = Duration::from_secs(10);
const REAP: Duration = Duration::from_secs(3);
const ROUTER: usize = 3;

pub(super) struct Cluster {
    root: Arc<TestRoot>,
    dirs: [PathBuf; 4],
    binary: PathBuf,
    acks: u8,
    until: Instant,
    nodes: [Option<Service>; 4],
    starting: Option<JoinHandle<std::result::Result<Service, support::StartError>>>,
}

impl Cluster {
    pub(super) fn new(binary: &Path, acks: u8, until: Instant) -> Result<Self> {
        let root = Arc::new(TestRoot::new()?);
        let dirs = [
            root.store("owner-0")?,
            root.store("owner-1")?,
            root.store("owner-2")?,
            root.store("router")?,
        ];
        Ok(Self {
            root,
            dirs,
            binary: binary.to_owned(),
            acks,
            until,
            nodes: [None, None, None, None],
            starting: None,
        })
    }

    pub(super) fn deadline(&self) -> Instant {
        self.until
    }

    pub(super) async fn start(&mut self, index: usize, port: u16) -> Result<Client> {
        check!(
            self.nodes[index].is_none() && self.starting.is_none(),
            "duplicate process start"
        );
        let mut command = Command::new(&self.binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", (16 << 20).to_string())
            .env("FORGE_MAX_OBJECTS", "1024")
            .env("FORGE_MAX_PARTS", "4096");
        if let Some(path) = env::var_os("PATH") {
            command.env("PATH", path);
        }
        if index == ROUTER {
            command.arg("cluster");
            if self.acks == 2 {
                command.env("FORGE_MIRROR_ACKS", "2");
            }
        }
        command.arg(&self.dirs[index]).arg(port.to_string());
        if index == ROUTER {
            let [a, b, c] = [0, 1, 2].map(|owner| self.port(owner));
            command.arg(format!("{},{},{}", a?, b?, c?));
        }
        let root = Arc::clone(&self.root);
        let startup = READY.min(remaining(self.until)?);
        let start = self
            .starting
            .insert(spawn_blocking(move || root.start(command, startup)));
        let outcome = start.await;
        self.starting.take();
        let node = outcome??;
        let address = node.ready.address;
        let inventory = node.ready.inventory;
        self.nodes[index] = Some(node);
        check!(
            port == 0 || address.port() == port,
            "node {index} changed ports"
        );
        check!(inventory.is_none(), "unexpected inventory listener");
        Client::new(address)
    }

    pub(super) fn port(&self, index: usize) -> Result<u16> {
        Ok(self.nodes[index]
            .as_ref()
            .ok_or("expected running node")?
            .ready
            .address
            .port())
    }

    pub(super) async fn start_all(&mut self) -> Result<([Client; 3], Client)> {
        let owners = [
            self.start(0, 0).await?,
            self.start(1, 0).await?,
            self.start(2, 0).await?,
        ];
        let router = self.start(ROUTER, 0).await?;
        Ok((owners, router))
    }

    pub(super) async fn crash(&mut self, index: usize) -> Result<()> {
        let mut node = self.nodes[index]
            .take()
            .ok_or("expected running owner to stop")?;
        let wait = REAP.min(remaining(self.until)?);
        let exit = spawn_blocking(move || node.crash(wait)).await??;
        check!(
            exit.status.signal() == Some(9),
            "owner {index} exited before SIGKILL: {}\n{}",
            exit.status,
            exit.stderr
        );
        Ok(())
    }

    pub(super) async fn cleanup(mut self) -> Result<()> {
        let mut reapers = JoinSet::new();
        for mut node in self.nodes.into_iter().flatten() {
            reapers.spawn_blocking(move || node.crash(REAP).map(|_| ()));
        }
        if let Some(start) = self.starting.take() {
            // Cancellation during startup still leaves a bounded wait for the
            // supervisor. Reap a late successful start along with the others.
            if let Ok(Ok(mut node)) = start.await {
                reapers.spawn_blocking(move || node.crash(REAP).map(|_| ()));
            }
        }
        let mut failure = None;
        while let Some(result) = reapers.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failure.get_or_insert_with(|| error.to_string());
                }
                Err(error) => {
                    failure.get_or_insert_with(|| error.to_string());
                }
            }
        }
        let root_path = self.root.path().to_owned();
        drop(self.root);
        if let Some(failure) = failure {
            return Err(failure.into());
        }
        tokio::time::timeout(REAP, async {
            while root_path.try_exists()? {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, std::io::Error>(())
        })
        .await
        .map_err(|_| {
            format!(
                "temporary trial directory was retained: {}",
                root_path.display()
            )
        })??;
        Ok(())
    }
}

pub(super) async fn verify_copies(
    owner: &Client,
    entries: &[Blob],
    until: Instant,
    verified: &mut usize,
) -> Result<()> {
    for batch in entries.chunks(AUDIT_BATCH) {
        let replies = owner.read(batch, RPC, until).await?;
        check!(
            replies.iter().all(|reply| reply.code == OK),
            "owner is missing acknowledged bytes"
        );
        *verified += replies.len();
    }
    Ok(())
}
