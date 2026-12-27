use crate::{
    Result,
    block::Block,
    local::{self, Server, TrialDir},
    sample::Sample,
    wire::build::bazel::remote::execution::v2::{
        GetCapabilitiesRequest, capabilities_client::CapabilitiesClient,
    },
    workload::{self, Blob, Client},
};
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    future::Future,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    time::timeout,
};
use tonic::transport::Endpoint;

const VERSION: &str = "streamed-owner-cost-v1";
const USAGE: &str = "[FORGE_COST_BLOCK_STAT=1] streamed-owner-cost FORGE_SERVICE [--case=16|16+37|64+37|128]\n\
                    FORGE_COST_BLOCK_STAT=1 streamed-owner-cost contention FORGE_SERVICE --dedicated-volume read|write|mixed|fresh|fresh-mixed\n\
                    FORGE_COST_BLOCK_STAT=1 streamed-owner-cost writeback FORGE_SERVICE --dedicated-volume\n\
                    streamed-owner-cost duplicate FORGE_SERVICE 4|128 1|4 hot|disjoint\n\
                    streamed-owner-cost fresh FORGE_SERVICE 1|4|8\n\
                    streamed-owner-cost mixed FORGE_SERVICE 1|4|8\n\
                    streamed-owner-cost audit-fresh BASE_JSON BASE_OWNER_SHA256 CANDIDATE_JSON CANDIDATE_OWNER_SHA256 KERNEL\n\
                    streamed-owner-cost cache-device-cost BASE_JSON BASE_OWNER_SHA256 CANDIDATE_JSON CANDIDATE_OWNER_SHA256 PAIR_ID";
const MIB: usize = 1 << 20;
const MAX_BLOB: usize = 128 * MIB;
const MAX_SEGMENT: usize = 256 * MIB;
const START_LIMIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    size: usize,
}

const CASES: [Case; 4] = [
    Case {
        name: "16",
        size: 16 * MIB,
    },
    Case {
        name: "16+37",
        size: 16 * MIB + 37,
    },
    Case {
        name: "64+37",
        size: 64 * MIB + 37,
    },
    Case {
        name: "128",
        size: MAX_BLOB,
    },
];

struct Options {
    binary: PathBuf,
    cases: Vec<Case>,
    block_stat: bool,
}

fn select_cases(option: Option<OsString>) -> Result<Vec<Case>> {
    match option {
        None => Ok(CASES.to_vec()),
        Some(option) => {
            let label = option
                .to_str()
                .and_then(|text| text.strip_prefix("--case="))
                .ok_or(USAGE)?;
            let case = CASES
                .iter()
                .copied()
                .find(|case| case.name == label)
                .ok_or(USAGE)?;
            Ok(vec![case])
        }
    }
}

impl Options {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let supplied = PathBuf::from(args.next().ok_or(USAGE)?);
        let cases = select_cases(args.next())?;
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        let binary = supplied.canonicalize().map_err(|error| {
            format!("resolve service executable {}: {error}", supplied.display())
        })?;
        let metadata = binary.metadata()?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            return Err("FORGE_SERVICE must name an executable regular file".into());
        }
        let block_stat = match std::env::var_os("FORGE_COST_BLOCK_STAT") {
            None => false,
            Some(value) if value == "0" => false,
            Some(value) if value == "1" => true,
            _ => return Err("FORGE_COST_BLOCK_STAT must be 0 or 1".into()),
        };
        Ok(Self {
            binary,
            cases,
            block_stat,
        })
    }
}

pub(super) async fn start(
    binary: &Path,
    root: &Arc<TrialDir>,
    store: &Path,
    reopen: bool,
) -> Result<(Server, Client)> {
    let (owner, client, _) = launch(binary, root, store, reopen, false).await?;
    Ok((owner, client))
}

pub(super) async fn launch(
    binary: &Path,
    root: &Arc<TrialDir>,
    store: &Path,
    reopen: bool,
    contention: bool,
) -> Result<(Server, Client, String)> {
    let mut command = Server::command(binary, &root.0);
    command
        .arg(store)
        .arg("0")
        .env("FORGE_LARGE_BLOBS", "1")
        .env("FORGE_MAX_BYTES", MAX_SEGMENT.to_string())
        .env("FORGE_MAX_OBJECTS", "8")
        .env("FORGE_MAX_PARTS", "16384");
    if contention {
        // Both seeds plus eight distinct 64 MiB objects, including all
        // minimum-sized CDC parts. Keep this profile fixed across controls.
        command
            .env("FORGE_MAX_BYTES", (768 * MIB).to_string())
            .env("FORGE_MAX_OBJECTS", "16")
            .env("FORGE_MAX_PARTS", "65536");
    }
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let (server, address, _) = Server::start(command, root, None).await?;
    let channel = timeout(
        START_LIMIT,
        Endpoint::from_shared(format!("http://{address}"))?
            .connect_timeout(START_LIMIT)
            .connect(),
    )
    .await??;
    let caps = timeout(
        START_LIMIT,
        CapabilitiesClient::new(channel.clone())
            .max_decoding_message_size(4096)
            .get_capabilities(workload::request(GetCapabilitiesRequest::default())),
    )
    .await??
    .into_inner();
    if caps
        .cache_capabilities
        .is_none_or(|caps| caps.max_cas_blob_size_bytes != MAX_BLOB as i64)
    {
        return Err("owner did not advertise the 128 MiB direct profile".into());
    }
    let client = Client::new(channel)
        .max_decoding_message_size(workload::MAX_READ_FRAME + 16)
        .max_encoding_message_size(workload::MAX_READ_FRAME + 256);
    Ok((server, client, format!("http://{address}")))
}

async fn phase(
    server: &mut Server,
    store: &Path,
    block: Option<&Block>,
    name: &str,
    expected_segment: [u64; 2],
    call: impl Future<Output = Result<usize>>,
) -> Result<Value> {
    let result = async {
        server.running()?;
        let before = Sample::capture(server.pid(), store)?;
        if before.segment != expected_segment[0] {
            return Err(format!(
                "segment before {} bytes, expected {}",
                before.segment, expected_segment[0]
            )
            .into());
        }
        let block_before = block
            .map(|observer| -> Result<_> { Ok((observer, observer.capture()?)) })
            .transpose()?;
        let started = Instant::now();
        let bytes = timeout(workload::RPC_LIMIT, call).await??;
        let elapsed = started.elapsed();
        let guest_block = block_before
            .map(|(observer, before)| observer.finish(before))
            .transpose()?;
        server.running()?;
        let after = Sample::capture(server.pid(), store)?;
        if after.segment != expected_segment[1] {
            return Err(format!(
                "segment after {} bytes, expected {}",
                after.segment, expected_segment[1]
            )
            .into());
        }
        let mut result = json!({
            "phase": name,
            "logical_bytes": bytes,
            "elapsed_ns": elapsed.as_nanos() as u64,
            "owner": after.since(&before)?,
        });
        if let Some(guest_block) = guest_block {
            result["guest_block"] = guest_block;
        }
        Ok::<_, Box<dyn std::error::Error>>(result)
    };
    result
        .await
        .map_err(|error| format!("{name}: {error}").into())
}

async fn trial(binary: &Path, case: Case, block_stat: bool) -> Result<Value> {
    let started = Instant::now();
    let blob = Blob::new(case.size);
    let fixture_ns = started.elapsed().as_nanos() as u64;
    let root = Arc::new(TrialDir::new()?);
    let store = root.0.join("owner");
    fs::create_dir(&store)?;
    let block = block_stat.then(|| Block::for_store(&store)).transpose()?;
    let filesystem = rustix::fs::statfs(&store)?.f_type;
    let original = "original";
    let duplicate = "duplicate";
    let stored = case.size as u64;
    let unchanged = [stored; 2];
    let range = blob.range();

    let started = Instant::now();
    let (mut owner, mut client) = start(binary, &root, &store, false)
        .await
        .map_err(|err| format!("initial owner startup: {err}"))?;
    let initial_start_ns = started.elapsed().as_nanos() as u64;
    timeout(
        workload::RPC_LIMIT,
        blob.query(&mut client, original, false),
    )
    .await??;
    let unique = phase(
        &mut owner,
        &store,
        block.as_ref(),
        "unique_write",
        [0, stored],
        blob.upload(&mut client, original),
    )
    .await?;
    timeout(workload::RPC_LIMIT, blob.query(&mut client, original, true)).await??;
    let duplicate = phase(
        &mut owner,
        &store,
        block.as_ref(),
        "duplicate_write",
        unchanged,
        blob.upload(&mut client, duplicate),
    )
    .await?;
    let slice = phase(
        &mut owner,
        &store,
        block.as_ref(),
        "range_read",
        unchanged,
        blob.read(&mut client, range.clone()),
    )
    .await?;

    drop(client);
    owner.running()?;
    let started = Instant::now();
    owner
        .stop()
        .await
        .map_err(|err| format!("stop initial owner: {err}"))?;
    let stop_ns = started.elapsed().as_nanos() as u64;
    let started = Instant::now();
    let (mut owner, mut client) = start(binary, &root, &store, true)
        .await
        .map_err(|err| format!("strict owner reopen: {err}"))?;
    let strict_start_ns = started.elapsed().as_nanos() as u64;
    timeout(workload::RPC_LIMIT, blob.query(&mut client, original, true)).await??;
    let full = phase(
        &mut owner,
        &store,
        block.as_ref(),
        "reopened_full_read",
        unchanged,
        blob.read(&mut client, 0..case.size),
    )
    .await?;
    let replay = phase(
        &mut owner,
        &store,
        block.as_ref(),
        "reopened_replay",
        unchanged,
        blob.upload(&mut client, original),
    )
    .await?;
    timeout(workload::RPC_LIMIT, blob.query(&mut client, original, true)).await??;
    drop(client);
    owner.running()?;
    owner
        .stop()
        .await
        .map_err(|err| format!("stop reopened owner: {err}"))?;

    Ok(json!({
        "case": case.name,
        "object_bytes": case.size,
        "object_sha256": blob.hash,
        "object_path": if case.size <= 16 * MIB { "buffered" } else { "staged" },
        "filesystem_type": filesystem,
        "fixture_hash_ns": fixture_ns,
        "initial_start_ns": initial_start_ns,
        "stop_reap_ns": stop_ns,
        "strict_start_ns": strict_start_ns,
        "range_offset": range.start,
        "range_bytes": range.len(),
        "phases": [unique, duplicate, slice, full, replay],
    }))
}

async fn execute(options: Options) -> Result<()> {
    let binary_sha256 = local::binary_hash(&options.binary)?;
    println!(
        "{}",
        json!({
            "type": "workload", "version": VERSION,
            "service_sha256": binary_sha256,
            "arch": std::env::consts::ARCH,
            "kernel": fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
            "max_segment_bytes": MAX_SEGMENT,
            "max_blob_bytes": MAX_BLOB,
            "seed": format!("0x{:016x}", workload::SEED),
            "upload_frame_pattern_bytes": workload::FRAGMENTS,
            "cases": options.cases.iter().map(|case| case.name).collect::<Vec<_>>(),
            "restart": "kill_reap_then_require_existing_store",
        })
    );
    for case in options.cases {
        let result = trial(&options.binary, case, options.block_stat)
            .await
            .map_err(|err| format!("case {}: {err}", case.name))?;
        println!(
            "{}",
            json!({"type": "case", "version": VERSION, "result": result})
        );
    }
    Ok(())
}

pub async fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let mut args = args.peekable();
    if args.peek().is_some_and(|arg| arg == "--help") {
        args.next();
        if args.next().is_some() {
            return Err(USAGE.into());
        }
        println!("{USAGE}");
        return Ok(());
    }
    if args.next_if(|arg| arg == "audit-fresh").is_some() {
        return crate::audit_fresh::run(args);
    }
    if args.next_if(|arg| arg == "cache-device-cost").is_some() {
        return crate::audit_fresh::cost(args);
    }
    let profile = args.next_if(|arg| {
        matches!(
            arg.to_str(),
            Some("contention" | "writeback" | "duplicate" | "fresh" | "mixed")
        )
    });
    let work = async {
        match profile.as_deref().and_then(|arg| arg.to_str()) {
            Some("contention") => crate::contention::run(args).await,
            Some("writeback") => crate::writeback::run(args).await,
            Some("duplicate") => crate::duplicate::run(args).await,
            Some("fresh") => crate::fresh::run(crate::fresh::Mode::Fresh, args).await,
            Some("mixed") => crate::fresh::run(crate::fresh::Mode::Mixed, args).await,
            _ => execute(Options::parse(args)?).await,
        }
    };
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = work => result,
        _ = interrupt.recv() => Err("interrupted by SIGINT".into()),
        _ = terminate.recv() => Err("interrupted by SIGTERM".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_fixed_workload_sizes_are_accepted() {
        let sizes: Vec<_> = select_cases(None)
            .unwrap()
            .iter()
            .map(|case| case.size)
            .collect();
        assert_eq!(sizes, [16_777_216, 16_777_253, 67_108_901, 134_217_728]);
        assert_eq!(
            select_cases(Some("--case=128".into())).unwrap()[0].size,
            134_217_728
        );
        for option in ["--case=128+37", "--case=64", "--case=0", "--repeat=10000"] {
            assert!(select_cases(Some(option.into())).is_err());
        }
    }
}
