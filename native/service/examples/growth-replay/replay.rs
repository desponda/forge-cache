#[path = "load.rs"]
mod load;
#[allow(dead_code)]
#[path = "../prefill-load/oracle.rs"]
mod oracle;
#[path = "plan.rs"]
mod plan;
#[allow(dead_code)]
#[path = "../growth-load/process.rs"]
mod process;
#[path = "../prefill-replay/shake.rs"]
mod shake;
#[allow(dead_code)]
#[path = "../../tests/support/mod.rs"]
mod support;

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    env, io,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};
use support::{Service, TestRoot};

impl AsRef<std::path::Path> for TestRoot {
    fn as_ref(&self) -> &std::path::Path {
        self.path()
    }
}

use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};
use wire::build::bazel::remote::execution::v2 as api;

pub(super) type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const OBJECT_BYTES: usize = 65_536; // Fixed shared SHAKE output. Short outputs are prefixes.
const BUCKETS: usize = 65_536;
const START: Duration = Duration::from_secs(10);
const STOP: Duration = Duration::from_secs(3);
const RPC: Duration = Duration::from_secs(10);
const SUITE: Duration = Duration::from_secs(600);

type Client = api::content_addressable_storage_client::ContentAddressableStorageClient<Channel>;

fn require(condition: bool, message: impl std::fmt::Display) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::other(message.to_string()).into())
    }
}

struct Blob {
    data: Vec<u8>,
    key: [u8; 32],
    digest: api::Digest,
}

impl Blob {
    fn new(label: &str, size: usize) -> Self {
        let mut data = shake::digest(label.as_bytes());
        data.truncate(size);
        let digest = Sha256::digest(&data);
        Self {
            digest: api::Digest {
                hash: format!("{digest:x}"),
                size_bytes: size as i64,
            },
            key: digest.into(),
            data,
        }
    }

    fn bucket(&self) -> usize {
        u16::from_le_bytes([self.key[0], self.key[1]]) as usize
    }
}

struct Lab<'a> {
    binary: &'a Path,
    root: std::sync::Arc<TestRoot>,
    action: PathBuf,
    limits: bool,
}

struct Server {
    process: Service,
    port: u16,
    cas: Client,
}

impl Server {
    fn stop(mut self) -> Result<()> {
        let exit = self.process.crash(STOP)?;
        require(
            exit.status.signal() == Some(9),
            format_args!("expected SIGKILL on port {}: {exit:?}", self.port),
        )
    }
}

impl<'a> Lab<'a> {
    fn new(binary: &'a Path, limits: bool) -> Result<Self> {
        let root = std::sync::Arc::new(TestRoot::new()?);
        let action = root.store("actions")?.canonicalize()?;
        Ok(Self {
            binary,
            root,
            action,
            limits,
        })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(self.binary);
        command.env_clear();
        if let Some(path) = env::var_os("PATH") {
            command.env("PATH", path);
        }
        if self.limits {
            command
                .env("FORGE_MAX_BYTES", (32 << 20).to_string())
                .env("FORGE_MAX_OBJECTS", "2048")
                .env("FORGE_MAX_PARTS", "4096");
        }
        command
    }

    fn owner(&self, directory: &Path, port: u16, prefill: bool) -> Result<Server> {
        let mut command = self.command();
        command.arg(directory).arg(port.to_string());
        if prefill {
            command.env("FORGE_PREFILL_SOURCE", "1");
        }
        self.start(command, port)
    }

    fn router(&self, port: u16, ports: &[u16]) -> Result<Server> {
        let mut command = self.command();
        command
            .arg("cluster")
            .arg(&self.action)
            .arg(port.to_string())
            .args(triples(ports));
        self.start(command, port)
    }

    fn start(&self, command: Command, port: u16) -> Result<Server> {
        let process = self.root.start(command, START)?;
        let bound = process.ready.address.port();
        require(
            port == 0 || bound == port,
            "service listened on the wrong port",
        )?;
        let endpoint = Endpoint::from_shared(format!("http://{}", process.ready.address))?;
        let cas = Client::new(endpoint.connect_timeout(RPC).connect_lazy())
            .max_decoding_message_size(4 << 20);
        Ok(Server {
            process,
            port: bound,
            cas,
        })
    }

    fn directories(&self, prefix: &str, count: usize) -> Result<Vec<PathBuf>> {
        (0..count)
            .map(|index| {
                self.root
                    .store(&format!("{prefix}-{index}"))
                    .and_then(|path| path.canonicalize())
                    .map_err(Into::into)
            })
            .collect()
    }

    fn scratch_ports(&self, prefix: &str) -> Result<[u16; 3]> {
        let dirs = self.directories(prefix, 3)?;
        let mut owners = self.owners(&dirs, &[], false)?;
        let ports = std::array::from_fn(|index| owners[index].port);
        while let Some(owner) = owners.pop() {
            owner.stop()?;
        }
        Ok(ports)
    }

    fn owners(&self, dirs: &[PathBuf], ports: &[u16], prefill: bool) -> Result<Vec<Server>> {
        require(
            ports.is_empty() || dirs.len() == ports.len(),
            "owner and port counts differ",
        )?;
        dirs.iter()
            .enumerate()
            .map(|(i, dir)| self.owner(dir, ports.get(i).copied().unwrap_or(0), prefill))
            .collect()
    }

    async fn report(&self, mut command: Command, limit: Duration) -> Result<(String, f64)> {
        // Time only the maintenance process from spawn through exit and capture.
        let began = Instant::now();
        let mut child = process::Process::start_in(&mut command, &self.root)?;
        let text = timeout(limit, child.wait()).await??;
        let ms = began.elapsed().as_secs_f64() * 1e3;
        Ok((text.trim().to_owned(), ms))
    }
}

fn triple(ports: &[u16]) -> String {
    ports
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn triples(ports: &[u16]) -> Vec<String> {
    assert_eq!(ports.len() % 3, 0);
    ports.as_chunks::<3>().0.iter().map(|g| triple(g)).collect()
}

fn stop_all(services: Vec<Server>) -> Result<()> {
    for service in services {
        service.stop()?;
    }
    Ok(())
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(RPC);
    request
}

async fn write(server: &mut Server, items: &[&Blob], page: usize) -> Result<()> {
    for batch in items.chunks(page) {
        let response = timeout(
            RPC,
            server
                .cas
                .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
                    digest_function: 1,
                    requests: batch
                        .iter()
                        .map(|item| api::batch_update_blobs_request::Request {
                            digest: Some(item.digest.clone()),
                            data: item.data.clone(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })),
        )
        .await??
        .into_inner();
        require(
            response.responses.len() == batch.len(),
            "wrong upload item count",
        )?;
        for (row, item) in response.responses.iter().zip(batch) {
            require(
                row.digest.as_ref() == Some(&item.digest)
                    && row.status.as_ref().is_none_or(|status| status.code == 0),
                format_args!(
                    "incorrect acknowledgement on port {} for {}",
                    server.port, item.digest.hash
                ),
            )?;
        }
    }
    Ok(())
}

async fn read(
    server: &mut Server,
    items: &[&Blob],
    page: usize,
    present: impl Fn(usize, &Blob) -> bool,
) -> Result<()> {
    for (offset, batch) in items.chunks(page).enumerate() {
        let response = timeout(
            RPC,
            server
                .cas
                .batch_read_blobs(request(api::BatchReadBlobsRequest {
                    digest_function: 1,
                    digests: batch.iter().map(|item| item.digest.clone()).collect(),
                    ..Default::default()
                })),
        )
        .await??
        .into_inner();
        require(
            response.responses.len() == batch.len(),
            "wrong read item count",
        )?;
        for (index, (row, item)) in response.responses.iter().zip(batch).enumerate() {
            let found = present(offset * page + index, item);
            require(
                row.digest.as_ref() == Some(&item.digest)
                    && row.compressor == 0
                    && row.status.as_ref().map_or(0, |status| status.code)
                        == if found { 0 } else { 5 }
                    && row.data.as_ref() == if found { item.data.as_slice() } else { &[] },
                format_args!(
                    "incorrect direct or routed read on port {} for {}",
                    server.port, item.digest.hash
                ),
            )?;
        }
    }
    Ok(())
}

fn growth_report(
    generation: usize,
    scanned: usize,
    moved: usize,
    bytes: usize,
    caught: usize,
) -> String {
    format!(
        "generation={generation} scanned_entries={scanned} moved_objects={moved} logical_bytes={bytes} copies=3 caught_up={caught}"
    )
}

const USAGE: &str = "usage: growth-replay load|plan FORGE_SERVICE_BINARY";

pub(super) async fn run() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(mode), Some(binary), None) = (args.next(), args.next(), args.next()) else {
        return Err(USAGE.into());
    };
    let binary = PathBuf::from(binary).canonicalize()?;
    require(binary.is_file(), "service binary is not a file")?;
    let replay = async {
        match mode.to_str() {
            Some("load") => load::run(&binary).await,
            Some("plan") => plan::run(&binary).await,
            _ => Err(USAGE.into()),
        }
    };
    let mut int = signal(SignalKind::interrupt())?;
    let mut term = signal(SignalKind::terminate())?;
    let value: Value = tokio::select! {
        report = timeout(SUITE, replay) => report??,
        _ = int.recv() => return Err("growth replay interrupted".into()),
        _ = term.recv() => return Err("growth replay terminated".into()),
    };
    println!("{value}");
    Ok(())
}
