//! Direct standard-owner fresh uploads on a private Linux filesystem.
use crate::{
    Result,
    block::Block,
    duplicate::{connect, connect_channel, owner_counters},
    local::{Server, TrialDir, binary_hash},
    sample,
    workload::{Blob, Client, FRAGMENTS, RPC_LIMIT},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs::{self, File},
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    task::{JoinSet, spawn_blocking},
    time::{Instant, timeout, timeout_at},
};
use tonic::{Code, Status, transport::Channel};

mod mixed;
mod observed;
use mixed::{Body, Kind};
pub(crate) use observed::consistent as mixed_counters_consistent;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Fresh,
    Mixed,
}

impl Mode {
    fn version(self) -> &'static str {
        match self {
            Self::Fresh => "owner-stream-fresh-v1",
            Self::Mixed => "owner-stream-mixed-v1",
        }
    }

    fn command(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Mixed => "mixed",
        }
    }

    fn kind(self, id: usize) -> Kind {
        if self == Self::Mixed && !id.is_multiple_of(2) {
            Kind::Batch
        } else {
            Kind::Stream
        }
    }

    pub(crate) fn lane(self, id: usize, lanes: usize) -> usize {
        let lane = id % lanes;
        // Swap adjacent lanes every other round so mixed lanes each run
        // both RPC kinds while retaining one object per lane per round.
        if self == Self::Mixed && lanes > 1 && !(id / lanes).is_multiple_of(2) {
            lane ^ 1
        } else {
            lane
        }
    }
}

const OBJECT: usize = 131_072;
const COUNT: usize = 3200;
const WINDOW: usize = 128;
const CAPACITY: u64 = 1 << 30;
const PHASE: Duration = Duration::from_secs(600);
const AUDIT_RPC: Duration = Duration::from_secs(5);
const SYNC_LIMIT: Duration = Duration::from_secs(60);

struct Corpus {
    blobs: Vec<Blob>,
    sha256: String,
    chunks: usize,
}

fn corpus(count: usize) -> Result<Corpus> {
    let mut ordered = Sha256::new();
    let mut chunks = BTreeSet::new();
    let mut blobs = Vec::with_capacity(count);
    for id in 0..count {
        let blob = Blob::variant(OBJECT, id as u64);
        ordered.update(blob.hash.as_bytes());
        // Check the actual framed fixture against the digest and the native
        // CDC splitter. Only one object is retained for this preflight.
        let bytes: Vec<_> = blob
            .frames("preflight")
            .flat_map(|frame| frame.data)
            .collect();
        if bytes.len() != OBJECT || format!("{:x}", Sha256::digest(&bytes)) != blob.hash {
            return Err(format!("corpus frame mismatch for object {id}").into());
        }
        for chunk in forge_storage::split(&bytes) {
            let key: [u8; 32] = Sha256::digest(chunk).into();
            if !chunks.insert(key) {
                return Err(format!("unexpected shared CDC chunk at object {id}").into());
            }
        }
        blobs.push(blob);
    }
    Ok(Corpus {
        blobs,
        sha256: format!("{:x}", ordered.finalize()),
        chunks: chunks.len(),
    })
}

async fn start(
    binary: &Path,
    root: &Arc<TrialDir>,
    store: &Path,
    reopen: bool,
    observe: bool,
) -> Result<(Server, String, Option<std::net::SocketAddrV4>)> {
    let mut command = Server::command(binary, &root.0);
    command
        .arg(store)
        .arg("0")
        .env("FORGE_MAX_BYTES", CAPACITY.to_string())
        .env("FORGE_MAX_OBJECTS", "4096")
        .env("FORGE_MAX_PARTS", "32768");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    if observe {
        command.env("FORGE_INVENTORY_PORT", "0");
    }
    let (owner, address, inventory) =
        Server::start(command, root, observe.then_some(" inventory=")).await?;
    Ok((owner, format!("http://{address}"), inventory))
}

async fn sync_store(root: &Arc<TrialDir>, store: &Path) -> Result<u64> {
    let root = root.clone();
    let store = store.to_owned();
    let start = Instant::now();
    timeout(
        SYNC_LIMIT,
        spawn_blocking(move || {
            let _keep_directory = root;
            rustix::fs::syncfs(File::open(store)?).map_err(std::io::Error::from)
        }),
    )
    .await???;
    Ok(ns(start))
}

fn ns(start: Instant) -> u64 {
    start.elapsed().as_nanos() as u64
}

#[derive(Debug)]
enum Outcome {
    Acknowledged,
    Rpc(Code),
    Item(Code),
    InvalidAcknowledgement,
    ClientTimeout,
    Unattempted,
}

struct Attempt {
    id: usize,
    elapsed_ns: Option<u64>,
    outcome: Outcome,
}

impl Attempt {
    fn row(&self, mode: Mode) -> Value {
        let (outcome, code) = match self.outcome {
            Outcome::Acknowledged => ("acknowledged", Some(Code::Ok as i32)),
            Outcome::Rpc(code) => ("rpc_error", Some(code as i32)),
            Outcome::Item(code) => ("item_error", Some(code as i32)),
            Outcome::InvalidAcknowledgement => ("invalid_acknowledgement", None),
            Outcome::ClientTimeout => ("client_timeout", None),
            Outcome::Unattempted => ("unattempted", None),
        };
        let mut row = json!({
            "object": self.id, "elapsed_ns": self.elapsed_ns, "outcome": outcome, "rpc_code": code,
        });
        if mode == Mode::Mixed {
            row["rpc_kind"] = json!(mode.kind(self.id).name());
        }
        row
    }
}

struct Write {
    id: usize,
    body: Body,
}

struct Lane {
    stream: Client,
    mixed: Channel,
}

async fn window(
    blobs: &Arc<Vec<Blob>>,
    clients: Vec<Lane>,
    offset: usize,
    deadline: Instant,
    mode: Mode,
) -> Result<(Vec<Lane>, Vec<Attempt>, Value)> {
    let count = clients.len();
    let start = Instant::now();
    let mut queues: Vec<Vec<Write>> = (0..count).map(|_| Vec::new()).collect();
    for id in offset..offset + WINDOW {
        if Instant::now() >= deadline {
            break;
        }
        let body = match mode.kind(id) {
            Kind::Stream => Body::Stream(blobs[id].frames(&format!("fresh-{id}")).collect()),
            Kind::Batch => Body::Batch(mixed::input(&blobs[id])),
        };
        queues[mode.lane(id, count)].push(Write { id, body });
    }
    let prepared_ns = ns(start);
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for (lane, (mut client, queue)) in clients.into_iter().zip(queues).enumerate() {
        let blobs = blobs.clone();
        tasks.spawn(async move {
            let mut attempts = Vec::with_capacity(queue.len());
            for Write { id, body } in queue {
                let start = Instant::now();
                if start >= deadline {
                    break;
                }
                let outcome = timeout_at(deadline.min(start + RPC_LIMIT), async {
                    if mode == Mode::Mixed {
                        return mixed::upload(&client.mixed, body, blobs[id].size)
                            .await
                            .unwrap_or_else(|status| Outcome::Rpc(status.code()));
                    }
                    match body {
                        Body::Stream(frames) => match blobs[id]
                            .upload_frames(&mut client.stream, frames.into_iter())
                            .await
                        {
                            Ok(_) => Outcome::Acknowledged,
                            Err(error) => match error.downcast_ref::<Status>() {
                                Some(status) => Outcome::Rpc(status.code()),
                                None => Outcome::InvalidAcknowledgement,
                            },
                        },
                        Body::Batch(_) => unreachable!("fresh mode always issues streams"),
                    }
                })
                .await
                .unwrap_or(Outcome::ClientTimeout);
                attempts.push(Attempt {
                    id,
                    elapsed_ns: Some(ns(start)),
                    outcome,
                });
            }
            (lane, client, attempts)
        });
    }
    let mut clients = Vec::with_capacity(count);
    let mut attempts = Vec::with_capacity(WINDOW);
    while let Some(result) = tasks.join_next().await {
        let (lane, client, mut batch) = result?;
        clients.push((lane, client));
        attempts.append(&mut batch);
    }
    let elapsed_ns = ns(start);
    let row = json!({
        "start_object": offset, "prepared_ns": prepared_ns, "upload_ns": elapsed_ns,
        "attempted": attempts.len(),
    });
    clients.sort_unstable_by_key(|(lane, _)| *lane);
    Ok((
        clients.into_iter().map(|(_, client)| client).collect(),
        attempts,
        row,
    ))
}

fn account(mut rows: Vec<Attempt>, count: usize) -> Result<Vec<Attempt>> {
    let mut seen: Vec<Option<Attempt>> = (0..count).map(|_| None).collect();
    for row in rows.drain(..) {
        let slot = seen
            .get_mut(row.id)
            .ok_or("attempt object is outside the corpus")?;
        if slot.replace(row).is_some() {
            return Err("duplicate attempt for one logical object".into());
        }
    }
    Ok(seen
        .into_iter()
        .enumerate()
        .map(|(id, row)| {
            row.unwrap_or(Attempt {
                id,
                elapsed_ns: None,
                outcome: Outcome::Unattempted,
            })
        })
        .collect())
}

fn tails(mut values: Vec<u64>) -> Value {
    values.sort_unstable();
    let rank = |p: usize| values.get((values.len() * p).div_ceil(100).saturating_sub(1));
    json!({"count": values.len(), "p50_ns": rank(50), "p99_ns": rank(99)})
}

async fn audit(binary: &Path, root: &Arc<TrialDir>, store: &Path, blobs: &[Blob]) -> Result<Value> {
    let started = Instant::now();
    let (owner, address, _) = start(binary, root, store, true, false).await?;
    let mut reader = connect(&address).await?;
    let deadline = Instant::now() + PHASE;
    let mut verified = 0;
    let mut failures = Vec::new();
    for (id, blob) in blobs.iter().enumerate() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        match timeout_at(
            deadline.min(now + AUDIT_RPC),
            blob.read(&mut reader, 0..OBJECT),
        )
        .await
        {
            Ok(Ok(_)) => verified += 1,
            Ok(Err(error)) => {
                let code = error
                    .downcast_ref::<Status>()
                    .map(|status| status.code() as i32);
                let detail: String = error.to_string().chars().take(160).collect();
                failures.push(json!({"object": id, "rpc_code": code, "error": detail}));
            }
            Err(_) => failures.push(json!({"object": id, "error": "audit client timeout"})),
        }
    }
    drop(reader);
    owner.stop().await?;
    let segment = fs::metadata(store.join("payload.v1.seg"))?.len();
    Ok(json!({
        "verified_objects": verified, "verified_bytes": verified * OBJECT,
        "unchecked_objects": blobs.len() - verified - failures.len(), "failures": failures,
        "reopen_segment_bytes": segment, "elapsed_ns": ns(started),
        "error": null,
    }))
}

pub(super) async fn run(mode: Mode, mut args: impl Iterator<Item = OsString>) -> Result<()> {
    let command = mode.command();
    let binary = PathBuf::from(args.next().ok_or("missing owner executable")?).canonicalize()?;
    let lanes = match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("1") => 1,
        Some("4") => 4,
        Some("8") => 8,
        _ => return Err(format!("{command} requires FORGE_SERVICE 1|4|8").into()),
    };
    if args.next().is_some() || !binary.metadata()?.is_file() {
        return Err(
            format!("{command} requires an executable regular file and one lane count").into(),
        );
    }
    let owner_sha256 = binary_hash(&binary)?;
    let started = Instant::now();
    let Corpus {
        blobs,
        sha256,
        chunks,
    } = corpus(COUNT)?;
    let preflight_ns = ns(started);
    let blobs = Arc::new(blobs);
    let root = Arc::new(TrialDir::new()?);
    let store = root.0.join("owner");
    fs::create_dir(&store)?;
    let block = Block::for_store(&store)?;
    let started = Instant::now();
    let (mut owner, address, inventory) =
        start(&binary, &root, &store, false, mode == Mode::Mixed).await?;
    if let Some(port) = inventory {
        let counters = observed::observe(port.into()).await?;
        if counters
            .as_object()
            .ok_or("missing initial metrics")?
            .values()
            .any(|v| v.as_u64().is_some_and(|x| x != 0))
        {
            return Err("mixed trial must begin with idle counters".into());
        }
    }
    let owner_ready_ns = ns(started);
    let segment = store.join("payload.v1.seg");
    if fs::metadata(&segment)?.len() != 0 {
        return Err("fresh owner segment was not empty".into());
    }
    let started = Instant::now();
    let mut clients = Vec::with_capacity(lanes);
    for _ in 0..lanes {
        let channel = connect_channel(&address).await?;
        clients.push(Lane {
            stream: Client::new(channel.clone()),
            mixed: channel,
        });
    }
    let client_connect_ns = ns(started);
    let initial_sync_ns = sync_store(&root, &store).await?;
    let block_before = block.capture()?;
    let (cpu_before, io_before) = owner_counters(&mut owner)?;
    let started = Instant::now();
    let deadline = started + PHASE;
    let mut windows = Vec::new();
    let mut attempts = Vec::with_capacity(COUNT);
    for offset in (0..COUNT).step_by(WINDOW) {
        if Instant::now() >= deadline {
            break;
        }
        let (persistent, mut batch, receipt) =
            window(&blobs, clients, offset, deadline, mode).await?;
        clients = persistent;
        attempts.append(&mut batch);
        windows.push(receipt);
    }
    let turnaround_ns = ns(started);
    let (cpu_after, io_after) = owner_counters(&mut owner)?;
    let [user_ticks, system_ticks] = cpu_after.since(&cpu_before)?;
    let proc_io = sample::delta(io_before, io_after)?;
    let drain_sync_ns = sync_store(&root, &store).await?;
    let device = block.finish(block_before)?;
    // Outside all measured windows. No requests remain at a passing cut.
    let counters = match inventory {
        Some(port) => Some(observed::observe(port.into()).await?),
        None => None,
    };
    let measured_segment = fs::metadata(&segment)?.len();
    drop(clients);
    owner.stop().await?;

    let started = Instant::now();
    let audit = audit(&binary, &root, &store, &blobs)
        .await
        .unwrap_or_else(|error| {
            json!({
                "verified_objects": 0, "verified_bytes": 0, "unchecked_objects": COUNT,
                "failures": [], "reopen_segment_bytes": null, "elapsed_ns": ns(started),
                "error": error.to_string(),
            })
        });
    let attempts = account(attempts, COUNT)?;
    let attempted = attempts
        .iter()
        .filter(|row| row.elapsed_ns.is_some())
        .count();
    let accepted: Vec<_> = attempts
        .iter()
        .filter_map(|row| {
            matches!(row.outcome, Outcome::Acknowledged)
                .then_some(row.elapsed_ns)
                .flatten()
        })
        .collect();
    let acknowledged = accepted.len();
    let elapsed_ns: u64 = windows
        .iter()
        .map(|row| row["upload_ns"].as_u64().unwrap())
        .sum();
    let logical_bytes = (COUNT * OBJECT) as u64;
    if binary_hash(&binary)? != owner_sha256 {
        return Err("owner executable changed during trial".into());
    }
    let evidence = mode != Mode::Mixed || counters.as_ref().is_some_and(observed::consistent);
    let passed = evidence
        && acknowledged == COUNT
        && elapsed_ns > 0
        && measured_segment == logical_bytes
        && audit["verified_objects"] == COUNT
        && audit["reopen_segment_bytes"] == logical_bytes;
    let mut report = json!({
        "workload": {
            "version": mode.version(), "lanes": lanes, "object_bytes": OBJECT, "objects": COUNT,
            "logical_bytes": logical_bytes, "capacity_bytes": CAPACITY, "ordered_sha256": sha256,
            "unique_chunks": chunks, "frame_pattern_bytes": FRAGMENTS, "window_objects": WINDOW,
        },
        "environment": {
            "owner_sha256": owner_sha256, "arch": std::env::consts::ARCH,
            "kernel": sample::bounded("/proc/sys/kernel/osrelease")?.trim(),
            "filesystem_type": rustix::fs::statfs(&store)?.f_type,
        },
        "timing": {
            "preflight_ns": preflight_ns, "owner_ready_ns": owner_ready_ns,
            "client_connect_ns": client_connect_ns, "initial_sync_ns": initial_sync_ns,
            "upload_windows_ns": elapsed_ns, "upload_phase_ns": turnaround_ns,
            "post_upload_sync_ns": drain_sync_ns, "windows": windows,
            "all_attempts": tails(attempts.iter().filter_map(|row| row.elapsed_ns).collect()),
            "acknowledged_attempts": tails(accepted),
        },
        "acknowledged_objects": acknowledged, "acknowledged_bytes": acknowledged * OBJECT,
        "attempted_objects": attempted, "unattempted_objects": COUNT - attempted,
        "acknowledged_calls_per_second": NonZeroU64::new(elapsed_ns)
            .map(|elapsed| acknowledged as f64 * 1e9 / elapsed.get() as f64),
        "segment_after_sync_bytes": measured_segment,
        "attempts": attempts.iter().map(|row| row.row(mode)).collect::<Vec<_>>(),
        "owner_during_upload_phase": { "user_ticks": user_ticks, "system_ticks": system_ticks, "proc_io_delta": proc_io },
        "guest_device_through_post_upload_sync": device, "strict_reopen": audit, "passed": passed,
    });
    if mode == Mode::Mixed {
        report["by_rpc"] = mixed::summarize(&attempts);
        report["owner_uploads"] = counters.ok_or("missing mixed owner counters")?;
        report["counters_reconciled"] = json!(evidence);
    }
    println!("{report}");
    if passed {
        Ok(())
    } else {
        let workload = if mode == Mode::Fresh {
            "fresh ByteStream"
        } else {
            "mixed"
        };
        Err(format!("{workload} workload or strict readback incomplete").into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_preserves_exact_digest_order_for_every_lane_count() {
        let fixture = corpus(16).unwrap();
        assert_eq!(fixture.blobs.len(), 16);
        assert!(fixture.chunks >= 16);
        assert_eq!(
            fixture.sha256,
            "a7f733b02b359eb44aec606c704594603af00f2fb104319b3534e9d0cf607fea"
        );
        for lanes in [1, 4, 8] {
            let mut plan: Vec<_> = (0..lanes)
                .flat_map(|lane| (lane..fixture.blobs.len()).step_by(lanes))
                .collect();
            plan.sort_unstable();
            let mut ordered = Sha256::new();
            for id in plan {
                assert_eq!(fixture.blobs[id].size, OBJECT);
                ordered.update(fixture.blobs[id].hash.as_bytes());
            }
            assert_eq!(format!("{:x}", ordered.finalize()), fixture.sha256);
        }
        assert_eq!(COUNT * OBJECT, 400 << 20);
        assert_eq!(COUNT % WINDOW, 0);
    }

    #[test]
    fn incomplete_accounting_distinguishes_unattempted_and_failed_objects() {
        let ack = |id| Attempt {
            id,
            elapsed_ns: Some(7),
            outcome: Outcome::Acknowledged,
        };
        let timed_out = Attempt {
            id: 2,
            elapsed_ns: Some(9),
            outcome: Outcome::ClientTimeout,
        };
        let rows = account(vec![timed_out, ack(0)], 3).unwrap();
        assert!(matches!(rows[0].outcome, Outcome::Acknowledged));
        assert!(matches!(rows[1].outcome, Outcome::Unattempted));
        assert_eq!(rows[1].elapsed_ns, None);
        assert!(matches!(rows[2].outcome, Outcome::ClientTimeout));
        assert!(account(vec![ack(0), ack(0)], 2).is_err());
        assert!(account(vec![ack(2)], 2).is_err());
    }
}
