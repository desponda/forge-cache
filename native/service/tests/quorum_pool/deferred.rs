//! Opt-in Bazel 7.6.1 deferred download across a planned owner shutdown.
use super::{CALL, Result, START, api, catalog::Catalog, connect, process, rpc};
use crate::{support::TestRoot, wire::google::bytestream::ReadRequest};
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::Frame;
use prost::Message;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    env, fs,
    io::{self, Read},
    net::{Ipv4Addr, SocketAddrV4, TcpStream},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Status,
    body::Body,
    codegen::http,
    transport::{Channel, Server},
};
use tower::{ServiceExt, service_fn};

const BUILD_TIME: Duration = Duration::from_secs(95);
const GATE_TIME: Duration = Duration::from_secs(50);
const CAPTURE: usize = 128 << 10;
const LOG_LIMIT: usize = 1 << 20;
const ROW_LIMIT: usize = 64;
const RPC_LIMIT: usize = 64 << 10;
const COUNT: usize = 16;
const STOP_SLOT: usize = 1;
const ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const STREAM: &str = "/google.bytestream.ByteStream/Read";
const BATCH: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";

const FIXTURE: &str = r#"
genrule(
    name = "gate",
    outs = ["prerequisite.txt"],
    tags = ["no-cache", "no-sandbox", "local"],
    cmd = "printf 'seed\n' > $@",
)

[genrule(
    name = "target_%s" % ("0" + str(i))[-2:],
    outs = ["result_%s.txt" % ("0" + str(i))[-2:]],
    srcs = [":gate"],
    cmd = "printf 'item=%s\n' > $@; cat \"$<\" >> $@; head -c 8192 /dev/zero >> $@" % ("0" + str(i))[-2:],
) for i in range(16)]

genrule(
    name = "pause",
    outs = ["ready"],
    tags = ["no-cache", "no-sandbox", "local"],
    cmd = """
      gate="$${FORGE_DEFERRED_GATE}"
      if [ -f "$$gate/hold" ]; then
        : > "$$gate/entered"
        while [ -f "$$gate/hold" ]; do sleep .05; done
      fi
      printf 'ready\n' > $@
    """,
)

genrule(
    name = "consume",
    srcs = [":pause"] + [":target_%s" % ("0" + str(i))[-2:] for i in range(16)],
    outs = ["manifest"],
    tags = ["no-cache", "local"],
    cmd = "for p in $(SRCS); do case \"$$p\" in */result_*.txt) sha256sum \"$$p\" | sed 's!  .*/!  !';; esac; done > $@",
)
"#;

#[derive(Default)]
struct Observed {
    hits: BTreeSet<usize>,
    reads: BTreeSet<usize>,
    released: bool,
    early: bool,
}

struct Relay {
    task: JoinHandle<std::result::Result<(), tonic::transport::Error>>,
    addr: SocketAddrV4,
    observed: Arc<Mutex<Observed>>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Option<M> {
    let (header, payload) = bytes.split_first_chunk::<5>()?;
    let [compressed, length @ ..] = *header;
    if compressed != 0 || u32::from_be_bytes(length) as usize != payload.len() {
        return None;
    }
    M::decode(payload).ok()
}

fn output_index(digests: &[api::Digest; COUNT], digest: &api::Digest) -> Option<usize> {
    digests.iter().position(|candidate| candidate == digest)
}

fn observe_request(
    path: &str,
    bytes: &[u8],
    digests: &[api::Digest; COUNT],
    state: &Mutex<Observed>,
) -> Option<()> {
    let mut observed = state.lock().unwrap();
    match path {
        STREAM => {
            let request = decode::<ReadRequest>(bytes)?;
            for (index, digest) in digests.iter().enumerate() {
                let resource = format!("blobs/{}/{}", digest.hash, digest.size_bytes);
                if request.resource_name == resource {
                    let full = request.read_offset == 0
                        && (request.read_limit == 0 || request.read_limit >= digest.size_bytes);
                    record_read(&mut observed, index, full);
                    break;
                }
            }
        }
        BATCH => {
            let request = decode::<api::BatchReadBlobsRequest>(bytes)?;
            for digest in &request.digests {
                if let Some(index) = output_index(digests, digest) {
                    record_read(&mut observed, index, true);
                }
            }
        }
        _ => return None,
    }
    Some(())
}

fn record_read(observed: &mut Observed, index: usize, full: bool) {
    if !observed.released {
        observed.early = true;
    } else if full {
        observed.reads.insert(index);
    }
}

async fn forward(
    mut request: http::Request<Body>,
    upstream: Channel,
    digests: &[api::Digest; COUNT],
    observed: &Mutex<Observed>,
) -> Option<http::Response<Body>> {
    let action = request.uri().path() == ACTION;
    if matches!(request.uri().path(), STREAM | BATCH) {
        let body = Limited::new(
            std::mem::replace(request.body_mut(), Body::empty()),
            RPC_LIMIT,
        )
        .collect()
        .await
        .ok()?;
        if body.trailers().is_some() {
            return None;
        }
        let bytes = body.to_bytes();
        observe_request(request.uri().path(), &bytes, digests, observed)?;
        *request.body_mut() = Body::new(Full::new(bytes));
    }
    let reply = upstream.oneshot(request).await.ok()?;
    if !action {
        return Some(reply);
    }

    // Buffer one small unary response to observe its terminal success.
    // Forward the original bytes and trailers, including real cache misses.
    let (parts, body) = reply.into_parts();
    let collected = Limited::new(body, RPC_LIMIT).collect().await.ok()?;
    let trailers = collected.trailers().cloned();
    let bytes = collected.to_bytes();
    if !parts.headers.contains_key("grpc-status")
        && trailers.as_ref().is_some_and(|trailers| {
            let all = trailers.get_all("grpc-status");
            let mut statuses = all.iter();
            statuses.next().is_some_and(|value| value == "0") && statuses.next().is_none()
        })
    {
        let result = decode::<api::ActionResult>(&bytes)?;
        if result.exit_code == 0
            && let [file] = result.output_files.as_slice()
            && file.contents.is_empty()
            && let Some(digest) = &file.digest
            && let Some(index) = output_index(digests, digest)
            && file.path.rsplit('/').next() == Some(output_name(index).as_str())
        {
            observed.lock().unwrap().hits.insert(index);
        }
    }
    let body = tokio_stream::iter(
        std::iter::once(Ok::<_, Infallible>(Frame::data(bytes)))
            .chain(trailers.map(|headers| Ok(Frame::trailers(headers)))),
    );
    Some(http::Response::from_parts(
        parts,
        Body::new(StreamBody::new(body)),
    ))
}

impl Relay {
    async fn start(upstream: SocketAddrV4, digests: [api::Digest; COUNT]) -> Result<Self> {
        let upstream = connect(upstream).await?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let std::net::SocketAddr::V4(addr) = listener.local_addr()? else {
            return Err("expected a loopback IPv4 relay".into());
        };
        let observed = Arc::new(Mutex::new(Observed::default()));
        let state = observed.clone();
        let digests = Arc::new(digests);
        let service = service_fn(move |request| {
            let (upstream, digests, state) = (upstream.clone(), digests.clone(), state.clone());
            async move {
                let reply =
                    tokio::time::timeout(CALL, forward(request, upstream, &digests, &state))
                        .await
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| {
                            Status::internal("deferred probe relay failed").into_http()
                        });
                Ok::<_, Infallible>(reply)
            }
        });
        let task = tokio::spawn(async move {
            Server::builder()
                .concurrency_limit_per_connection(16)
                .serve_with_incoming(service, TcpListenerStream::new(listener))
                .await
        });
        Ok(Self {
            task,
            addr,
            observed,
        })
    }

    fn validate(&self) -> Result<()> {
        let seen = self.observed.lock().unwrap();
        if seen.early || seen.hits.len() != COUNT || seen.reads.len() != COUNT {
            return Err(format!(
                "deferred witness: {} verified action results, {} late digests, early read={}",
                seen.hits.len(),
                seen.reads.len(),
                seen.early
            )
            .into());
        }
        Ok(())
    }
}

fn output_name(index: usize) -> String {
    format!("result_{index:02}.txt")
}

fn expected() -> [rpc::Blob; COUNT] {
    std::array::from_fn(|index| {
        let mut bytes = format!("item={index:02}\nseed\n").into_bytes();
        bytes.extend([0; 8192]);
        rpc::Blob::new(bytes)
    })
}

fn read_bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let info = fs::symlink_metadata(path)?;
    if !info.is_file() || info.len() > limit as u64 {
        return Err(format!("invalid or oversized fixture file: {}", path.display()).into());
    }
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(format!("fixture file grew beyond its limit: {}", path.display()).into());
    }
    Ok(bytes)
}

fn verify_log(bytes: &[u8], directory: &str, warm: bool) -> Result<()> {
    let mut expected: BTreeMap<String, bool> = (0..COUNT)
        .map(|index| (output_name(index), warm))
        .chain(["prerequisite.txt", "ready", "manifest"].map(|name| (name.to_owned(), false)))
        .collect();
    for (index, row) in serde_json::Deserializer::from_slice(bytes)
        .into_iter::<Value>()
        .enumerate()
    {
        if index >= ROW_LIMIT {
            return Err("Bazel execution log exceeded its row limit".into());
        }
        let row = row?;
        let hit = match row.get("cacheHit") {
            None => false,
            Some(Value::Bool(value)) => *value,
            _ => return Err("invalid Bazel cache-hit field".into()),
        };
        if row["mnemonic"] != "Genrule" {
            if hit || !row.is_object() {
                return Err(format!("unexpected Bazel execution record: {row}").into());
            }
            continue;
        }
        let Some([output]) = row["listedOutputs"].as_array().map(Vec::as_slice) else {
            return Err("Bazel genrule did not list exactly one output".into());
        };
        let (parent, name) = output
            .as_str()
            .and_then(|path| path.rsplit_once('/'))
            .unwrap_or_default();
        let local = matches!(
            row["runner"].as_str(),
            Some("local" | "linux-sandbox" | "processwrapper-sandbox")
        );
        if parent != directory
            || expected.remove(name) != Some(hit)
            || (hit && row["runner"] != "remote cache hit")
            || (!hit && !local)
            || row
                .get("exitCode")
                .is_some_and(|value| value.as_i64() != Some(0))
        {
            return Err(format!(
                "unexpected Bazel genrule result: {name}, hit={hit}, runner={}",
                row["runner"]
            )
            .into());
        }
    }
    if !expected.is_empty() {
        return Err(format!("missing Bazel genrule results: {expected:?}").into());
    }
    Ok(())
}

struct Lab {
    scratch: PathBuf,
    workspace: PathBuf,
    bazel: PathBuf,
}

impl Lab {
    fn start(root: &TestRoot, bazel: PathBuf) -> Result<Self> {
        if !bazel.is_absolute() || !bazel.is_file() {
            return Err(
                "FORGE_TEST_BAZEL must name a local Bazel executable by absolute path".into(),
            );
        }
        let version = process::output(
            Command::new(&bazel).env_clear().arg("--version"),
            CALL,
            CAPTURE,
        )?;
        if !version.status.success() || version.stdout != b"bazel 7.6.1\n" {
            return Err("FORGE_TEST_BAZEL must report Bazel 7.6.1".into());
        }
        let scratch = root.store("deferred")?.canonicalize()?;
        let workspace = scratch.join("workspace");
        fs::create_dir(&workspace)?;
        for directory in ["home", "tmp", "gate"] {
            fs::create_dir(scratch.join(directory))?;
        }
        fs::write(
            workspace.join("WORKSPACE"),
            "workspace(name = \"deferred_fixture\")\n",
        )?;
        fs::write(workspace.join("BUILD.bazel"), FIXTURE)?;
        Ok(Self {
            scratch,
            workspace,
            bazel,
        })
    }

    fn build(
        &self,
        phase: &str,
        endpoint: SocketAddrV4,
        warm: bool,
    ) -> JoinHandle<std::result::Result<Output, String>> {
        let mut command = Command::new(&self.bazel);
        command
            .current_dir(&self.workspace)
            .env_clear()
            .env("HOME", self.scratch.join("home"))
            .env("TMPDIR", self.scratch.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("LC_ALL", "C")
            .args([
                "--ignore_all_rc_files",
                "--batch",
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
                "--noenable_bzlmod",
                "--repository_disable_download",
                "--jobs=4",
                "--noshow_progress",
                "--color=no",
                "--remote_download_outputs=minimal",
                "--noremote_cache_compression",
                "--noexperimental_remote_cache_async",
                if warm {
                    "--noremote_upload_local_results"
                } else {
                    "--remote_upload_local_results"
                },
            ])
            .arg(format!("--remote_cache=grpc://{endpoint}"))
            .arg(format!(
                "--action_env=FORGE_DEFERRED_GATE={}",
                self.scratch.join("gate").display()
            ))
            .arg(format!(
                "--execution_log_json_file={}",
                self.scratch.join(format!("{phase}.json")).display()
            ))
            .arg("//:consume");
        tokio::task::spawn_blocking(move || process::output(&mut command, BUILD_TIME, CAPTURE))
    }

    fn verify(
        &self,
        phase: &str,
        warm: bool,
        output: Output,
        blobs: &[rpc::Blob; COUNT],
    ) -> Result<()> {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !output.status.success()
            || stdout.lines().chain(stderr.lines()).any(|line| {
                let lower = line.to_ascii_lowercase();
                lower.contains("error:")
                    || (lower.contains("warning:")
                        && (lower.contains("remote") || lower.contains("cache")))
                    || lower.contains("falling back")
            })
        {
            return Err(format!(
                "Bazel {phase} failed: {}\n{stdout}\n{stderr}",
                output.status
            )
            .into());
        }

        let execroot = self.scratch.join(phase).join("execroot/deferred_fixture");
        let bin = self.workspace.join("bazel-bin").canonicalize()?;
        let directory = bin
            .strip_prefix(execroot)?
            .to_str()
            .ok_or("non-UTF-8 fixture bin path")?;
        if !directory.starts_with("bazel-out/") || !directory.ends_with("/bin") {
            return Err("Bazel outputs did not resolve beneath the fresh output base".into());
        }
        verify_log(
            &read_bounded(&self.scratch.join(format!("{phase}.json")), LOG_LIMIT)?,
            directory,
            warm,
        )?;
        let manifest: String = blobs
            .iter()
            .enumerate()
            .map(|(index, blob)| format!("{}  {}\n", blob.digest.hash, output_name(index)))
            .collect();
        if read_bounded(&bin.join("manifest"), manifest.len())? != manifest.as_bytes() {
            return Err("Bazel consumer did not verify every expected intermediate".into());
        }
        Ok(())
    }
}

async fn wait_for_gate(relay: &Relay, entered: &Path) -> Result<()> {
    tokio::time::timeout(GATE_TIME, async {
        loop {
            {
                let seen = relay.observed.lock().unwrap();
                if seen.early {
                    return Err("Bazel requested an intermediate before the owner shutdown".into());
                }
                if seen.hits.len() == COUNT && entered.is_file() {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

/// Run on a fresh two-copy catalog, with all three owners live and an already
/// bound loopback router or pool. The caller keeps voters and routing alive
/// and allows two bounded Bazel invocations plus strict owner startup.
pub(super) async fn run(
    root: &TestRoot,
    catalog: &mut Catalog,
    router: SocketAddrV4,
) -> Result<()> {
    let bazel = env::var_os("FORGE_TEST_BAZEL").ok_or("set FORGE_TEST_BAZEL")?;
    if *router.ip() != Ipv4Addr::LOCALHOST || router.port() == 0 {
        return Err("deferred fixture requires an existing loopback router".into());
    }
    let lab = Lab::start(root, bazel.into())?;
    let blobs = expected();
    let outputs = blobs.each_ref();
    let cold = lab.build("cold", router, false).await??;
    lab.verify("cold", false, cold, &blobs)?;
    rpc::Client::connect(&catalog.owners[STOP_SLOT])
        .await?
        .verify(&outputs, &[])
        .await?;
    let relay = Relay::start(router, blobs.each_ref().map(|blob| blob.digest.clone())).await?;

    let hold = lab.scratch.join("gate/hold");
    let entered = lab.scratch.join("gate/entered");
    fs::File::create_new(&hold)?;
    let mut job = lab.build("deferred", relay.addr, true);
    let gate = tokio::select! {
        outcome = &mut job => {
            let _ = fs::remove_file(&hold);
            return Err(format!("Bazel exited before the deferred shutdown gate: {outcome:?}").into());
        }
        gate = wait_for_gate(&relay, &entered) => gate,
    };

    let address = catalog.owners[STOP_SLOT].ready.address;
    let mut stopped = false;
    let release = gate.and_then(|()| {
        let exit = catalog.owners[STOP_SLOT].terminate(START)?;
        stopped = true;
        if !exit.status.success() {
            return Err(format!("planned owner shutdown failed: {exit:?}").into());
        }
        match TcpStream::connect_timeout(&address.into(), CALL) {
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {}
            result => {
                return Err(
                    format!("stopped owner did not refuse a fresh connection: {result:?}").into(),
                );
            }
        }
        let mut seen = relay.observed.lock().unwrap();
        if seen.early {
            return Err("an intermediate was requested before owner shutdown finished".into());
        }
        seen.released = true;
        Ok(())
    });

    // Always release the local gate and join the bounded Bazel subprocess
    // before restoring the owner, including on a failed witness.
    let unhold = fs::remove_file(&hold);
    let outcome = job.await;
    let witness = (|| {
        release?;
        unhold?;
        lab.verify("deferred", true, outcome??, &blobs)?;
        relay.validate()
    })();

    if stopped {
        let path = root.path().join(format!("owner-{STOP_SLOT}"));
        let mut command = root.owner(&path, address.port());
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        let restored = root.start(command, START);
        match (witness, restored) {
            (Ok(()), Ok(owner)) => {
                catalog.owners[STOP_SLOT] = owner;
                rpc::Client::connect(&catalog.owners[STOP_SLOT])
                    .await?
                    .verify(&outputs, &[])
                    .await?;
            }
            (Err(error), Ok(owner)) => {
                catalog.owners[STOP_SLOT] = owner;
                return Err(error);
            }
            (Ok(()), Err(error)) => return Err(error.into()),
            (Err(witness), Err(reopen)) => {
                return Err(format!("{witness}; strict owner reopen also failed: {reopen}").into());
            }
        }
    } else {
        witness?;
    }
    println!("verified {COUNT} Bazel cache hits and deferred downloads across owner shutdown");
    Ok(())
}
