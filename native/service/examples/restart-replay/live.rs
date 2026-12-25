use crate::wire::build::bazel::remote::execution::v2 as api;
use crate::{Corpus, Options, PROFILES, Profile, Result, WORKLOAD, emit, payload};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use serde_json::{Value, json};
use std::{
    env, fs,
    io::{self, Read},
    net::SocketAddrV4,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

#[path = "process.rs"]
mod process;
use process::{Process, Shutdown, Volume};

const LANES: usize = 4;
const WAVES: usize = 16;
const BATCH: usize = 64;
const RPC_LIMIT: Duration = Duration::from_secs(8);
const RUN_LIMIT: Duration = Duration::from_secs(240);
const MESSAGE_LIMIT: usize = 2 << 20;
const LIMITS: [(&str, &str); 3] = [
    ("FORGE_MAX_BYTES", "134217728"),
    ("FORGE_MAX_OBJECTS", "16384"),
    ("FORGE_MAX_PARTS", "32768"),
];

fn ns(start: Instant, end: Instant) -> u64 {
    end.duration_since(start).as_nanos() as u64
}

fn cap_text(path: impl AsRef<Path>, limit: u64) -> io::Result<String> {
    let mut text = String::new();
    fs::File::open(path)?
        .take(limit + 1)
        .read_to_string(&mut text)?;
    if text.len() as u64 > limit {
        return Err(io::Error::other(
            "procfs observation exceeds its byte limit",
        ));
    }
    Ok(text)
}

fn proc_field<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines()
        .filter_map(|line| line.split_once(':'))
        .find_map(|(key, value)| (key.trim() == name).then(|| value.trim()))
}

fn startup_io(pid: u32) -> Result<Value> {
    let text = match cap_text(format!("/proc/{pid}/io"), 4096) {
        Ok(text) => text,
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) || err.raw_os_error() == Some(3) =>
        {
            return Ok(Value::Null);
        }
        Err(err) => return Err(err.into()),
    };
    let mut result = serde_json::Map::new();
    for key in ["rchar", "syscr", "read_bytes"] {
        let Some(value) = proc_field(&text, key)
            .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        else {
            return Ok(Value::Null);
        };
        result.insert(key.to_owned(), json!(value));
    }
    Ok(Value::Object(result))
}

fn machine() -> Result<Value> {
    let cpuinfo = cap_text("/proc/cpuinfo", 4 << 20)?;
    let meminfo = cap_text("/proc/meminfo", 64 << 10)?;
    let stat = cap_text("/proc/stat", 4 << 20)?;
    let cpus = stat
        .lines()
        .filter_map(|line| line.split_ascii_whitespace().next())
        .filter(|name| {
            name.strip_prefix("cpu")
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
        })
        .count();
    let memory = proc_field(&meminfo, "MemTotal")
        .and_then(|field| field.strip_suffix(" kB"))
        .ok_or("missing MemTotal in procfs")?
        .trim()
        .parse::<u64>()?
        .checked_mul(1024)
        .ok_or("invalid total memory")?;
    let arch = match env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        "x86" => "ia32",
        arch => arch,
    };
    let filesystem = rustix::fs::statfs(env::temp_dir())?.f_type;
    // Preserve the v1 machine fields. There is no Node runtime in this client.
    Ok(json!({
        "arch": arch, "kernel": cap_text("/proc/sys/kernel/osrelease", 4096)?.trim(),
        "cpus": cpus, "cpuModel": proc_field(&cpuinfo, "model name").or_else(|| proc_field(&cpuinfo, "Hardware")),
        "memoryBytes": memory, "node": null, "filesystemMagic": format!("{filesystem:x}"),
    }))
}

fn footprint(dir: &Path, logical: usize) -> Result<Value> {
    let index = fs::metadata(dir.join("index.v1.redb"))?;
    let segment = fs::metadata(dir.join("payload.v1.seg"))?;
    if segment.len() != logical as u64 {
        return Err("payload segment length differs from the seeded corpus".into());
    }
    let size = |stat: fs::Metadata| {
        json!({
            "lengthBytes": stat.len().to_string(), "allocatedBytes": (u128::from(stat.blocks()) * 512).to_string(),
        })
    };
    Ok(json!({"index": size(index), "segment": size(segment)}))
}

struct Item {
    digest: api::Digest,
    bytes: Vec<u8>,
}

impl Item {
    fn at(corpus: &Corpus, index: usize) -> Self {
        Self {
            digest: api::Digest {
                hash: corpus.ledger[index].clone(),
                size_bytes: corpus.size as i64,
            },
            bytes: payload(index, corpus.size),
        }
    }
}

fn client(address: SocketAddrV4) -> Result<Channel> {
    Ok(Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(RPC_LIMIT)
        .connect_lazy())
}

fn cas(channel: Channel) -> ContentAddressableStorageClient<Channel> {
    ContentAddressableStorageClient::new(channel)
        .max_decoding_message_size(MESSAGE_LIMIT)
        .max_encoding_message_size(MESSAGE_LIMIT)
}

fn request<T>(body: T) -> Request<T> {
    let mut request = Request::new(body);
    request.set_timeout(RPC_LIMIT);
    request
}

async fn write_batch(channel: &Channel, items: Vec<Item>) -> Result<()> {
    let mut expected = Vec::with_capacity(items.len());
    let mut requests = Vec::with_capacity(items.len());
    for item in items {
        expected.push(item.digest.clone());
        requests.push(api::batch_update_blobs_request::Request {
            digest: Some(item.digest),
            data: item.bytes,
            compressor: 0,
        });
    }
    let mut client = cas(channel.clone());
    let reply = timeout(
        RPC_LIMIT,
        client.batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests,
            ..Default::default()
        })),
    )
    .await??
    .into_inner();
    if reply.responses.len() != expected.len()
        || reply.responses.iter().zip(&expected).any(|(row, digest)| {
            row.digest.as_ref() != Some(digest)
                || row.status.as_ref().is_some_and(|status| status.code != 0)
        })
    {
        return Err("owner refused a seed write or returned an incorrect digest".into());
    }
    Ok(())
}

fn check_read(items: &[Item], reply: api::BatchReadBlobsResponse) -> Result<()> {
    if reply.responses.len() != items.len() {
        return Err("wrong owner read response count".into());
    }
    for (row, item) in reply.responses.iter().zip(items) {
        if row.digest.as_ref() != Some(&item.digest)
            || row.status.as_ref().is_some_and(|status| status.code != 0)
            || row.compressor != 0
            || row.data.as_ref() != item.bytes.as_slice()
        {
            return Err(format!("invalid or refused read for {}", item.digest.hash).into());
        }
    }
    Ok(())
}

async fn read(channel: &Channel, items: &[Item]) -> Result<()> {
    let mut client = cas(channel.clone());
    let query = request(api::BatchReadBlobsRequest {
        digest_function: 1,
        digests: items.iter().map(|item| item.digest.clone()).collect(),
        ..Default::default()
    });
    let reply = timeout(RPC_LIMIT, client.batch_read_blobs(query))
        .await??
        .into_inner();
    check_read(items, reply)
}

async fn cell(
    binary: &Path,
    profile: Profile,
    shutdown: Shutdown,
    trial: usize,
    corpus: &Corpus,
    phases: bool,
) -> Result<Value> {
    let volume = Volume::new()?;
    let objects = corpus.ledger.len();
    let logical = objects * corpus.size;
    let batches = || {
        (0..objects).step_by(BATCH).map(|start| {
            (start..(start + BATCH).min(objects))
                .map(|index| Item::at(corpus, index))
                .collect::<Vec<_>>()
        })
    };
    let owner = Process::start(binary, &volume, profile, 0, false).await?;
    let channel = client(owner.address)?;
    for batch in batches() {
        write_batch(&channel, batch).await?;
    }
    let port = owner.address.port();
    drop(channel);
    let (shutdown_ns, _) = owner.stop(shutdown).await?;
    let before = footprint(&volume.root, logical)?;

    let probe = Item::at(corpus, 0);
    let hot: Vec<_> = (1..=LANES * WAVES)
        .map(|i| Item::at(corpus, i % objects))
        .collect();
    let owner = Process::start(binary, &volume, profile, port, phases).await?;
    let io = startup_io(owner.pid())?;
    let channel = client(owner.address)?;
    let dispatch = Instant::now();
    read(&channel, std::slice::from_ref(&probe)).await?;
    let first_verified = Instant::now();
    let mut wave_ns = [0; WAVES];
    let mut phase = first_verified;
    for (sample, wave) in wave_ns.iter_mut().zip(hot.chunks_exact(LANES)) {
        let [a, b, c, d] = wave else {
            unreachable!("four lanes per wave")
        };
        tokio::try_join!(
            read(&channel, std::slice::from_ref(a)),
            read(&channel, std::slice::from_ref(b)),
            read(&channel, std::slice::from_ref(c)),
            read(&channel, std::slice::from_ref(d)),
        )?;
        let end = Instant::now();
        *sample = ns(phase, end);
        phase = end;
    }
    let audit_started = Instant::now();
    for batch in batches() {
        read(&channel, &batch).await?;
    }
    let audit_ns = ns(audit_started, Instant::now());
    let after = footprint(&volume.root, logical)?;
    let (started, socket_at) = (owner.started, owner.socket_at);
    drop(channel);
    let (_, owner_phases) = owner.stop(Shutdown::Term).await?;
    let mut row = json!({
        "workload": WORKLOAD, "trial": trial, "profile": profile.name(), "signal": shutdown.name(),
        "objects": objects, "objectBytes": corpus.size, "corpusSha256": corpus.fingerprint,
        "logicalBytes": logical, "sourceWork": profile.source_work(objects, corpus.size),
        "shutdownNs": shutdown_ns, "socketNs": ns(started, socket_at), "readDispatchNs": ns(started, dispatch),
        "firstVerifiedNs": ns(started, first_verified), "firstReadRpcNs": ns(dispatch, first_verified),
        "firstWaveVerifiedNs": ns(started, first_verified) + wave_ns[0],
        "sustainedVerifiedNs": ns(started, phase), "sustainedWindowNs": ns(first_verified, phase),
        "lanes": LANES, "waves": WAVES, "waveNs": wave_ns, "startupIo": io, "ownerStartupPhases": owner_phases,
        "verifiedObjects": objects, "verifiedBytes": logical, "auditNs": audit_ns,
        "beforeRestart": before, "afterAudit": after,
    });
    for (key, value) in LIMITS {
        row[key] = json!(value);
    }
    Ok(row)
}

async fn matrix(binary: &Path, options: &Options) -> Result<()> {
    let name = binary
        .file_name()
        .ok_or("expected a service binary name")?
        .to_string_lossy();
    let machine = machine()?;
    let treatments: Vec<_> = PROFILES
        .into_iter()
        .flat_map(|profile| [Shutdown::Term, Shutdown::Kill].map(|shutdown| (profile, shutdown)))
        .collect();
    let mut counts = options.counts.clone();
    let mut treatments = treatments;
    for trial in 1..=options.trials {
        for &objects in &counts {
            let corpus = Corpus::new(objects, options.size)?;
            for &(profile, shutdown) in &treatments {
                let mut row = cell(binary, profile, shutdown, trial, &corpus, options.phases)
                    .await
                    .map_err(|error| {
                        format!(
                            "trial {trial} {objects} objects, {} {}: {error}",
                            profile.name(),
                            shutdown.name()
                        )
                    })?;
                row["binary"] = json!(name);
                row["machine"] = machine.clone();
                emit(&mut std::io::stdout().lock(), &row)?;
            }
        }
        counts.reverse();
        treatments.reverse();
    }
    Ok(())
}

pub(super) async fn run(options: Options) -> Result<()> {
    let supplied = options.binary.as_ref().ok_or("missing owner binary")?;
    // Resolve relative to the caller before each command switches to its store.
    let binary = if supplied.is_absolute() {
        supplied.clone()
    } else {
        env::current_dir()?.join(supplied)
    };
    if !fs::metadata(&binary)?.is_file() {
        return Err("expected an owner binary file".into());
    }
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = timeout(RUN_LIMIT, matrix(&binary, &options)) => result.map_err(|_| "owner restart matrix exceeded 240 seconds")?,
        _ = interrupt.recv() => Err("owner restart matrix interrupted".into()),
        _ = terminate.recv() => Err("owner restart matrix terminated".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readback_requires_order_status_identity_encoding_and_exact_bytes() {
        let corpus = Corpus::new(2, 4096).unwrap();
        let items = [Item::at(&corpus, 0), Item::at(&corpus, 1)];
        let reply = || api::BatchReadBlobsResponse {
            responses: items
                .iter()
                .map(|item| api::batch_read_blobs_response::Response {
                    digest: Some(item.digest.clone()),
                    data: item.bytes.clone().into(),
                    ..Default::default()
                })
                .collect(),
        };
        check_read(&items, reply()).unwrap();
        let mut wrong = reply();
        wrong.responses.swap(0, 1);
        assert!(check_read(&items, wrong).is_err());
        let mut wrong = reply();
        wrong.responses[0].status = Some(crate::wire::google::rpc::Status {
            code: 8,
            ..Default::default()
        });
        assert!(check_read(&items, wrong).is_err());
        let mut wrong = reply();
        wrong.responses[0].compressor = 1;
        assert!(check_read(&items, wrong).is_err());
        let mut wrong = reply();
        wrong.responses[0].data = items[1].bytes.clone().into();
        assert!(check_read(&items, wrong).is_err());
    }
}
