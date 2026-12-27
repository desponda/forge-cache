//! Real Bazel final-output handoff on an isolated one-copy cache.
//!
//! FORGE_TEST_BAZEL=/absolute/path/to/standalone-bazel-7.6.1 \
//!   cargo test --offline --locked --manifest-path native/service/Cargo.toml \
//!   --test disposable_bazel_deferred -- --ignored --nocapture
#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

#[allow(dead_code)]
#[path = "../examples/forge-verify/process.rs"]
mod process;
#[allow(dead_code)]
mod support;
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::Frame;
use prost::Message;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::{
    convert::Infallible,
    env, fs,
    io::{self, Read},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream},
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};
use support::{Service, TestRoot};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle, time::timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Channel, Endpoint, Server},
};
use tower::{ServiceExt, service_fn};
use wire::{build::bazel::remote::execution::v2 as api, google::bytestream::ReadRequest};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const START: Duration = Duration::from_secs(10);
const PROBE: Duration = Duration::from_secs(2);
const BUILD_TIME: Duration = Duration::from_secs(95);
const RPC_LIMIT: usize = 64 << 10;
const CAPTURE: usize = 128 << 10;
const FILE_NAME: &str = "handoff.bin";
const ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const STREAM: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const BUILD: &str = r#"
genrule(
    name = "artifact",
    outs = ["handoff.bin"],
    cmd = "printf 'forge deferred handoff\\n' > $@; head -c 8192 /dev/zero >> $@",
)
"#;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    WaitingForHit,
    Hit,
    Held,
    Released,
    Failed,
}

fn advance(state: &watch::Sender<Phase>, from: Phase, to: Phase) -> Option<()> {
    let mut matched = false;
    state.send_modify(|phase| {
        matched = *phase == from;
        *phase = if matched { to } else { Phase::Failed };
    });
    matched.then_some(())
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Option<M> {
    // Match the existing deferred observer's single uncompressed gRPC frame.
    let (header, data) = bytes.split_first_chunk::<5>()?;
    let [compressed, length @ ..] = *header;
    if compressed != 0 || u32::from_be_bytes(length) as usize != data.len() {
        return None;
    }
    M::decode(data).ok()
}

fn exact_read(path: &str, bytes: &[u8], expected: &api::Digest) -> Option<()> {
    match path {
        STREAM => {
            let read = decode::<ReadRequest>(bytes)?;
            let resource = format!("blobs/{}/{}", expected.hash, expected.size_bytes);
            (read.resource_name == resource
                && read.read_offset == 0
                && (read.read_limit == 0 || read.read_limit == expected.size_bytes))
                .then_some(())
        }
        BATCH => {
            let read = decode::<api::BatchReadBlobsRequest>(bytes)?;
            (read.digests.as_slice() == std::slice::from_ref(expected)).then_some(())
        }
        _ => None,
    }
}

async fn forward(
    mut request: http::Request<Body>,
    router: Channel,
    expected: &api::Digest,
    state: &watch::Sender<Phase>,
) -> Option<http::Response<Body>> {
    let path = request.uri().path().to_owned();
    match path.as_str() {
        STREAM | BATCH => {
            let body = std::mem::replace(request.body_mut(), Body::empty());
            let body = Limited::new(body, RPC_LIMIT).collect().await.ok()?;
            if body.trailers().is_some() {
                return None;
            }
            let bytes = body.to_bytes();
            exact_read(&path, &bytes, expected)?;
            let mut release = state.subscribe();
            advance(state, Phase::Hit, Phase::Held)?;
            // The selected request has not reached Forge. Only the test
            // controller can release it after reaping the owner.
            let phase = *release
                .wait_for(|phase| matches!(phase, Phase::Released | Phase::Failed))
                .await
                .ok()?;
            if phase != Phase::Released {
                return None;
            }
            *request.body_mut() = Body::new(Full::new(bytes));
        }
        ACTION | "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities" => {}
        _ => return None, // The read-only build has no upload path through the relay.
    }

    let reply = router.oneshot(request).await.ok()?;
    if path != ACTION {
        return Some(reply);
    }

    // Observe the exact positive unary result and its terminal success.
    // Bazel receives the original message and trailers.
    let (parts, body) = reply.into_parts();
    let collected = Limited::new(body, RPC_LIMIT).collect().await.ok()?;
    let trailers = collected.trailers()?.clone();
    let status_headers = trailers.get_all("grpc-status");
    let mut statuses = status_headers.iter();
    if parts.headers.contains_key("grpc-status")
        || statuses.next().is_none_or(|status| status != "0")
        || statuses.next().is_some()
    {
        return None;
    }
    let bytes = collected.to_bytes();
    let result = decode::<api::ActionResult>(&bytes)?;
    let [file] = result.output_files.as_slice() else {
        return None;
    };
    if result.exit_code != 0
        || file.path.rsplit('/').next() != Some(FILE_NAME)
        || file.digest.as_ref() != Some(expected)
        || !file.contents.is_empty()
        || !result.output_directories.is_empty()
    {
        return None;
    }
    advance(state, Phase::WaitingForHit, Phase::Hit)?;
    let body = tokio_stream::iter([
        Ok::<_, Infallible>(Frame::data(bytes)),
        Ok(Frame::trailers(trailers)),
    ]);
    Some(http::Response::from_parts(
        parts,
        Body::new(StreamBody::new(body)),
    ))
}

struct Relay {
    task: JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    addr: SocketAddr,
    state: watch::Sender<Phase>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.state.send_replace(Phase::Failed);
        self.task.abort();
    }
}

impl Relay {
    async fn start(addr: SocketAddrV4, expected: api::Digest) -> Result<Self> {
        let router = Endpoint::from_shared(format!("http://{addr}"))?
            .connect_timeout(PROBE)
            .connect()
            .await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let (state, _) = watch::channel(Phase::WaitingForHit);
        let observer = state.clone();
        let service = service_fn(move |request| {
            let (router, expected, state) = (router.clone(), expected.clone(), observer.clone());
            async move {
                let response = timeout(START, forward(request, router, &expected, &state))
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| {
                        state.send_replace(Phase::Failed);
                        Status::internal("deferred handoff observer rejected the exchange")
                            .into_http()
                    });
                Ok::<_, Infallible>(response)
            }
        });
        let task = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(8)
                .serve_with_incoming(service, TcpListenerStream::new(listener))
                .await
        });
        Ok(Self { task, addr, state })
    }

    async fn wait_for_read(&self) -> Result<()> {
        let mut state = self.state.subscribe();
        let phase = *timeout(
            Duration::from_secs(60),
            state.wait_for(|phase| matches!(phase, Phase::Held | Phase::Failed)),
        )
        .await??;
        if phase != Phase::Held {
            return Err("relay did not observe an exact hit followed by its output read".into());
        }
        Ok(())
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().env("TOKIO_WORKER_THREADS", "2");
    command
}

fn start_owner(root: &TestRoot, dir: &Path) -> Result<Service> {
    let mut owner = root.owner(dir, 0);
    owner.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    Ok(root.start(owner, START)?)
}

struct Lab {
    scratch: PathBuf,
    workspace: PathBuf,
    bazel: PathBuf,
}

impl Lab {
    fn new(root: &TestRoot) -> Result<Self> {
        let bazel = PathBuf::from(env::var_os("FORGE_TEST_BAZEL").ok_or("set FORGE_TEST_BAZEL")?);
        if !bazel.is_absolute() || !bazel.is_file() {
            return Err("expected an absolute local standalone Bazel executable".into());
        }
        let scratch = root.path().canonicalize()?;
        let workspace = root.store("workspace")?.canonicalize()?;
        root.store("home")?;
        root.store("tmp")?;
        let lab = Self {
            scratch,
            workspace,
            bazel,
        };
        if process::run_with_limit(lab.command().arg("--version"), START, CAPTURE)?
            != b"bazel 7.6.1\n"
        {
            return Err("expected Bazel 7.6.1".into());
        }
        fs::write(
            lab.workspace.join("WORKSPACE"),
            "workspace(name = \"handoff_fixture\")\n",
        )?;
        fs::write(lab.workspace.join("BUILD.bazel"), BUILD)?;
        Ok(lab)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.bazel);
        command
            .current_dir(&self.workspace)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .env("HOME", self.scratch.join("home"))
            .env("TMPDIR", self.scratch.join("tmp"));
        command
    }

    fn build(
        &self,
        phase: &str,
        addr: SocketAddr,
        warm: bool,
    ) -> JoinHandle<std::result::Result<Output, String>> {
        let mut command = self.command();
        command
            .args([
                "--batch",
                "--ignore_all_rc_files",
                "--host_jvm_args=-Xmx512m",
            ])
            .arg(format!(
                "--output_user_root={}",
                self.scratch.join("user").display()
            ))
            .arg(format!(
                "--output_base={}",
                self.scratch.join(phase).display()
            ))
            .args([
                "build",
                "//:artifact",
                "--noenable_bzlmod",
                "--repository_disable_download",
                "--spawn_strategy=local",
                "--jobs=2",
                "--color=no",
                "--curses=no",
                "--noshow_progress",
                "--remote_download_outputs=all",
                "--remote_accept_cached",
                "--noremote_local_fallback",
                "--noremote_cache_compression",
                "--noexperimental_remote_cache_async",
                if warm {
                    "--noremote_upload_local_results"
                } else {
                    "--remote_upload_local_results"
                },
            ])
            .arg(format!("--remote_cache=grpc://{addr}"))
            .arg(format!(
                "--execution_log_json_file={}",
                self.scratch.join(format!("{phase}.json")).display()
            ));
        tokio::task::spawn_blocking(move || process::output(&mut command, BUILD_TIME, CAPTURE))
    }

    fn check(&self, phase: &str, warm: bool, output: Output, bytes: &[u8]) -> Result<()> {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success()
            || stdout.lines().chain(stderr.lines()).any(|line| {
                let lower = line.to_ascii_lowercase();
                lower.contains("error:")
                    || lower.contains("falling back")
                    || (lower.contains("warning:")
                        && (lower.contains("remote") || lower.contains("cache")))
            })
        {
            return Err(format!(
                "Bazel {phase} failed ({}):\n{stdout}\n{stderr}",
                output.status
            )
            .into());
        }
        let bin = self.workspace.join("bazel-bin").canonicalize()?;
        let parent = bin.strip_prefix(self.scratch.join(phase).join("execroot/handoff_fixture"))?;
        if !parent.starts_with("bazel-out") || !parent.ends_with("bin") {
            return Err("materialization escaped the fresh Bazel output directory".into());
        }
        let mut actual = Vec::new();
        fs::File::open(bin.join(FILE_NAME))?
            .take(bytes.len() as u64 + 1)
            .read_to_end(&mut actual)?;
        if actual != bytes {
            return Err("materialized file differs from the fixture bytes".into());
        }
        let mut log = Vec::new();
        fs::File::open(self.scratch.join(format!("{phase}.json")))?
            .take(CAPTURE as u64 + 1)
            .read_to_end(&mut log)?;
        if log.len() > CAPTURE {
            return Err("Bazel execution log exceeded its bound".into());
        }
        let listed = serde_json::json!([parent.join(FILE_NAME)]);
        let mut seen = false;
        for (index, row) in serde_json::Deserializer::from_slice(&log)
            .into_iter::<Value>()
            .enumerate()
        {
            let row = row?;
            if index >= 16 || !row.is_object() {
                return Err("unexpected Bazel execution log size or record".into());
            }
            let hit = match row.get("cacheHit") {
                None => false,
                Some(Value::Bool(hit)) => *hit,
                _ => return Err("unexpected cacheHit field".into()),
            };
            if row["mnemonic"] != "Genrule" && !hit {
                continue;
            }
            if seen
                || row["mnemonic"] != "Genrule"
                || row["listedOutputs"] != listed
                || hit != warm
                || row["runner"] != if warm { "remote cache hit" } else { "local" }
                || row
                    .get("exitCode")
                    .is_some_and(|value| value.as_i64() != Some(0))
            {
                return Err(format!("unexpected {phase} Bazel execution log: {row}").into());
            }
            seen = true;
        }
        if !seen {
            return Err("missing Bazel output action record".into());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires standalone Bazel 7.6.1 and executable Linux scratch"]
async fn bazel_handoff_materializes_final_output_after_owner_loss() -> Result<()> {
    let root = TestRoot::new()?;
    let lab = Lab::new(&root)?;
    let authority = root.store("authority")?;
    let mut bytes = b"forge deferred handoff\n".to_vec();
    bytes.resize(bytes.len() + 8192, 0);
    let hash = Sha256::digest(&bytes);
    // Four independent one-copy slots. Derive the artifact's slot from the
    // fixture bytes, independently of enrollment and the router.
    let slot = usize::from(u16::from_le_bytes([hash[0], hash[1]])) % 4;
    let expected = api::Digest {
        hash: format!("{hash:x}"),
        size_bytes: bytes.len() as i64,
    };
    let mut owners = Vec::new();
    for slot in 0..4 {
        let dir = root.store(&format!("owner-{slot}"))?;
        process::run_with_limit(command().arg("prepare-member").arg(&dir), START, CAPTURE)?;
        owners.push(start_owner(&root, &dir)?);
    }
    let port = owners[slot].ready.address;
    let mut init = command();
    init.arg("disposable-init").arg(&authority);
    for owner in &owners {
        init.arg(owner.ready.address.port().to_string());
    }
    process::run_with_limit(&mut init, START, CAPTURE)?;
    let mut router = command();
    router
        .arg("disposable-router")
        .arg(&authority)
        .arg("0")
        .env("FORGE_DISPOSABLE_HANDOFF", "1");
    let mut router = root.start(router, START)?;
    let addr = router.ready.address;
    let cold = lab.build("seed", addr.into(), false).await??;
    lab.check("seed", false, cold, &bytes)?;

    let relay = Relay::start(addr, expected.clone()).await?;
    let mut warm = lab.build("handoff", relay.addr, true);
    let gate = tokio::select! {
        result = &mut warm => return Err(format!("Bazel finished before holding the output read: {result:?}").into()),
        gate = relay.wait_for_read() => gate,
    };
    let witness: Result<()> = (|| {
        gate?;
        let exit = owners[slot].crash(PROBE)?;
        if exit.status.signal() != Some(rustix::process::Signal::KILL.as_raw()) {
            return Err(format!("affected owner did not exit from SIGKILL: {exit:?}").into());
        }
        if !matches!(
            TcpStream::connect_timeout(&port.into(), PROBE),
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused
        ) {
            return Err("affected owner port still accepted connections after reap".into());
        }
        advance(&relay.state, Phase::Held, Phase::Released).ok_or("output read no longer held")?;
        Ok(())
    })();
    if witness.is_err() {
        relay.state.send_replace(Phase::Failed);
    }
    // Join the bounded subprocess even if the owner or relay witness failed.
    let output = warm.await;
    witness?;
    lab.check("handoff", true, output??, &bytes)?;
    if *relay.state.borrow() != Phase::Released {
        return Err("relay observed another request or failed after release".into());
    }
    drop(relay);
    if !router.terminate(START)?.status.success() {
        return Err("router did not stop cleanly".into());
    }
    // Keep the same outage and stored roster for the negative control. An
    // empty, default-off router must miss on this exact public download.
    let mut control = root.start(
        {
            let mut command = command();
            command.arg("disposable-router").arg(&authority).arg("0");
            command
        },
        START,
    )?;
    let channel = Endpoint::from_shared(format!("http://{}", control.ready.address))?
        .connect_timeout(PROBE)
        .connect()
        .await?;
    let mut client = wire::google::bytestream::byte_stream_client::ByteStreamClient::new(channel);
    let request = ReadRequest {
        resource_name: format!("blobs/{}/{}", expected.hash, expected.size_bytes),
        ..Default::default()
    };
    match timeout(START, client.read(request)).await? {
        Err(status) if status.code() == tonic::Code::NotFound => {}
        Err(status) => return Err(format!("default-off read returned {status}").into()),
        Ok(_) => return Err("default-off router served output with its sole owner stopped".into()),
    }
    if !control.terminate(START)?.status.success() {
        return Err("default-off router did not stop cleanly".into());
    }
    for (index, owner) in owners.iter_mut().enumerate() {
        if index != slot && !owner.terminate(START)?.status.success() {
            return Err(format!("surviving owner {index} did not stop cleanly").into());
        }
    }
    println!(
        "verified Bazel remote hit and materialized {}/{} after reaping owner {slot}",
        expected.hash, expected.size_bytes
    );
    Ok(())
}
