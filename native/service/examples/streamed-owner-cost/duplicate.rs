//! Bounded duplicate-only work against an independently launched standard owner.
use crate::{
    Result,
    local::{Server, TrialDir, binary_hash},
    sample::{self, IO},
    wire::google::bytestream::WriteRequest,
    workload::{self, Blob, Client},
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    ffi::OsString,
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::{task::JoinSet, time::timeout};
use tonic::{
    Code,
    transport::{Channel, Endpoint},
};

const CALLS: usize = 4096;
const KEYS_PER_LANE: usize = 32;
const CAPACITY: u64 = 32 << 20;
const PHASE_LIMIT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
struct Plan {
    bytes: usize,
    lanes: usize,
    hot: bool,
}

impl Plan {
    fn parse(args: &[OsString]) -> Result<Self> {
        let value = |i: usize| args.get(i).and_then(|arg| arg.to_str());
        match (args.len(), value(0), value(1), value(2)) {
            (
                3,
                Some(size @ ("4" | "128")),
                Some(lanes @ ("1" | "4")),
                Some(cohort @ ("hot" | "disjoint")),
            ) => Ok(Self {
                bytes: size.parse::<usize>()? << 10,
                lanes: lanes.parse()?,
                hot: cohort == "hot",
            }),
            _ => Err("duplicate requires FORGE_SERVICE 4|128 1|4 hot|disjoint".into()),
        }
    }

    fn keys(self) -> usize {
        if self.hot {
            1
        } else {
            self.lanes * KEYS_PER_LANE
        }
    }

    fn key(self, lane: usize, request: usize) -> usize {
        if self.hot {
            0
        } else {
            lane * KEYS_PER_LANE + request % KEYS_PER_LANE
        }
    }
}

#[derive(Debug)]
pub(super) struct Cpu {
    start: u64,
    user: u64,
    system: u64,
}

impl Cpu {
    fn parse(text: &str) -> Result<Self> {
        // Fields after comm, which may itself contain spaces or parentheses.
        let (_, tail) = text.rsplit_once(')').ok_or("missing process name")?;
        let mut tail = tail.split_whitespace();
        let state = tail.next().ok_or("missing process state")?;
        if matches!(state, "Z" | "X" | "x") {
            return Err("owner process exited".into());
        }
        let user = tail.nth(10).ok_or("missing owner utime")?.parse()?;
        let system = tail.next().ok_or("missing owner stime")?.parse()?;
        let start = tail.nth(6).ok_or("missing owner starttime")?.parse()?;
        Ok(Self {
            start,
            user,
            system,
        })
    }

    pub(super) fn since(&self, before: &Self) -> Result<[u64; 2]> {
        if self.start != before.start {
            return Err("owner changed during measurement".into());
        }
        Ok([
            self.user
                .checked_sub(before.user)
                .ok_or("owner utime regressed")?,
            self.system
                .checked_sub(before.system)
                .ok_or("owner stime regressed")?,
        ])
    }
}

pub(super) fn owner_counters(owner: &mut Server) -> Result<(Cpu, [u64; IO.len()])> {
    owner.running()?;
    let pid = owner.pid();
    let cpu = Cpu::parse(&sample::bounded(&format!("/proc/{pid}/stat"))?)?;
    let io = sample::counters(&sample::bounded(&format!("/proc/{pid}/io"))?)?;
    owner.running()?;
    Ok((cpu, io))
}

async fn start(
    binary: &Path,
    root: &Arc<TrialDir>,
    store: &Path,
    reopen: bool,
) -> Result<(Server, String)> {
    let mut command = Server::command(binary, &root.0);
    command
        .arg(store)
        .arg("0")
        .env("TOKIO_WORKER_THREADS", "4")
        .env("FORGE_MAX_BYTES", CAPACITY.to_string())
        .env("FORGE_MAX_OBJECTS", "256")
        .env("FORGE_MAX_PARTS", "4096");
    if reopen {
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
    }
    let (owner, address, _) = Server::start(command, root, None).await?;
    Ok((owner, format!("http://{address}")))
}

pub(super) async fn connect(address: &str) -> Result<Client> {
    Ok(Client::new(connect_channel(address).await?))
}

pub(super) async fn connect_channel(address: &str) -> Result<Channel> {
    let limit = Duration::from_secs(5);
    Ok(timeout(
        limit,
        Endpoint::from_shared(address.to_owned())?
            .connect_timeout(limit)
            .connect(),
    )
    .await??)
}

async fn measure(
    plan: Plan,
    blobs: Arc<[Blob]>,
    templates: Arc<[Vec<WriteRequest>]>,
    clients: Vec<Client>,
) -> Result<(u64, usize, Vec<u64>)> {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let mut tasks = JoinSet::new();
    let started = Instant::now();
    for (lane, mut client) in clients.into_iter().enumerate() {
        let (blobs, templates, active, peak) = (
            blobs.clone(),
            templates.clone(),
            active.clone(),
            peak.clone(),
        );
        tasks.spawn(async move {
            let mut samples = Vec::with_capacity(CALLS / plan.lanes);
            for n in 0..CALLS / plan.lanes {
                let key = plan.key(lane, n);
                let frames = templates[key].clone().into_iter();
                let call = Instant::now();
                peak.fetch_max(active.fetch_add(1, Relaxed) + 1, Relaxed);
                let outcome = blobs[key]
                    .upload_frames(&mut client, frames)
                    .await
                    .map_err(|error| format!("repeat lane={lane} request={n} key={key}: {error}"));
                active.fetch_sub(1, Relaxed);
                outcome?;
                samples.push(call.elapsed().as_nanos() as u64);
            }
            Ok::<_, String>(samples)
        });
    }
    let mut samples = Vec::with_capacity(CALLS);
    while let Some(result) = tasks.join_next().await {
        samples.extend(result??);
    }
    let elapsed = started.elapsed().as_nanos() as u64;
    let peak = peak.load(Relaxed);
    if samples.len() != CALLS || !(1..=plan.lanes).contains(&peak) || (plan.lanes > 1 && peak == 1)
    {
        return Err("duplicate window did not achieve the required call count and overlap".into());
    }
    Ok((elapsed, peak, samples))
}

fn segment(path: &Path, expected_bytes: u64) -> Result<String> {
    if path.metadata()?.len() != expected_bytes {
        return Err("segment length differs from the deterministic seed length".into());
    }
    Ok(binary_hash(path)?)
}

pub(super) async fn run(mut args: impl Iterator<Item = OsString>) -> Result<()> {
    let binary =
        std::path::PathBuf::from(args.next().ok_or("missing owner executable")?).canonicalize()?;
    if !binary.metadata()?.is_file() || binary.metadata()?.permissions().mode() & 0o111 == 0 {
        return Err("FORGE_SERVICE must name an executable regular file".into());
    }
    let rest: Vec<_> = args.take(4).collect();
    let plan = Plan::parse(&rest)?;
    let owner_sha256 = binary_hash(&binary)?;
    let keys = plan.keys();
    let blobs: Arc<[Blob]> = (0..keys)
        .map(|id| Blob::variant(plan.bytes, id as u64))
        .collect();
    if blobs
        .iter()
        .map(|blob| &blob.hash)
        .collect::<BTreeSet<_>>()
        .len()
        != keys
    {
        return Err("duplicate seed digest".into());
    }
    let templates = blobs
        .iter()
        .enumerate()
        .map(|(id, blob)| blob.frames(&format!("repeat-{id}")).collect())
        .collect();
    let root = Arc::new(TrialDir::new()?);
    let store = root.0.join("owner");
    fs::create_dir(&store)?;
    let segment_path = store.join("payload.v1.seg");
    let segment_bytes = (keys * plan.bytes) as u64;
    let (mut owner, address) = start(&binary, &root, &store, false).await?;
    let mut seed = connect(&address).await?;
    timeout(PHASE_LIMIT, async {
        for blob in blobs.iter() {
            blob.query(&mut seed, "seed", false).await?;
            blob.upload(&mut seed, "seed").await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    drop(seed);

    let mut clients = Vec::with_capacity(plan.lanes);
    for lane in 0..plan.lanes {
        let mut client = connect(&address).await?;
        timeout(
            Duration::from_secs(5),
            blobs[plan.key(lane, 0)].upload(&mut client, "warm"),
        )
        .await??;
        clients.push(client);
    }
    let original_digest = segment(&segment_path, segment_bytes)?;
    let (cpu_before, io_before) = owner_counters(&mut owner)?;
    let (elapsed, peak, mut samples) = timeout(
        PHASE_LIMIT,
        measure(plan, blobs.clone(), templates, clients),
    )
    .await??;
    let (cpu_after, io_after) = owner_counters(&mut owner)?;
    let [owner_user_ticks, owner_system_ticks] = cpu_after.since(&cpu_before)?;
    let proc_io_delta = sample::delta(io_before, io_after)?;
    // Do not attribute procfs rchar to verification. It includes all
    // process reads, unlike the expected logical bytes of resident data.
    if segment(&segment_path, segment_bytes)? != original_digest {
        return Err("duplicate writes changed the segment".into());
    }

    let mut check = connect(&address).await?;
    let blob = &blobs[0];
    let bad = WriteRequest {
        resource_name: format!("uploads/bad/blobs/{}/{}", blob.hash, blob.size),
        finish_write: true,
        data: vec![0; blob.size],
        ..Default::default()
    };
    let outcome = timeout(
        Duration::from_secs(5),
        check.write(workload::request(tokio_stream::iter([bad]))),
    )
    .await?;
    if !outcome.is_err_and(|status| status.code() == Code::InvalidArgument) {
        return Err("counterfeit duplicate did not return InvalidArgument".into());
    }
    drop(check);
    owner.stop().await?;
    let (owner, address) = start(&binary, &root, &store, true).await?;
    let mut reader = connect(&address).await?;
    timeout(PHASE_LIMIT, async {
        for blob in blobs.iter() {
            blob.query(&mut reader, "reopen", true).await?;
            blob.read(&mut reader, 0..blob.size).await?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    drop(reader);
    owner.stop().await?;
    if segment(&segment_path, segment_bytes)? != original_digest
        || binary_hash(&binary)? != owner_sha256
    {
        return Err("segment or executable changed during the trial".into());
    }

    samples.sort_unstable();
    let rank = |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1];
    println!(
        "{}",
        json!({
            "workload": {
                "version": "owner-stream-duplicate-v1",
                "profile": "standard",
                "size_bytes": plan.bytes,
                "lanes": plan.lanes,
                "cohort": if plan.hot { "hot" } else { "disjoint" },
                "calls": CALLS,
                "calls_per_key": CALLS / keys,
                "keys": blobs.iter().map(|blob| &blob.hash).collect::<Vec<_>>(),
                "frame_pattern_bytes": workload::FRAGMENTS,
                "owner_workers": 4,
                "segment_limit_bytes": CAPACITY,
            },
            "checks": {
                "acknowledged": samples.len(),
                "supplied_payload_bytes": CALLS * plan.bytes,
                "expected_resident_verification_bytes": CALLS * plan.bytes,
                "counterfeit_status": Code::InvalidArgument as i32,
                "reopened_verified_bytes": segment_bytes,
                "unchanged_segment_sha256": original_digest,
            },
            "environment": {
                "owner_sha256": owner_sha256,
                "arch": std::env::consts::ARCH,
                "kernel": fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
                "filesystem_type": rustix::fs::statfs(&store)?.f_type,
            },
            "sample": {
                "elapsed_ns": elapsed,
                "max_concurrent_client_calls": peak,
                "nearest_rank_ns": {"p50": rank(50), "p95": rank(95), "p99": rank(99)},
                "owner_user_ticks": owner_user_ticks,
                "owner_system_ticks": owner_system_ticks,
                "owner_proc_io_delta": proc_io_delta,
            },
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plans_have_exact_call_counts_and_disjoint_lane_keys() {
        for lanes in ["1", "4"] {
            for cohort in ["hot", "disjoint"] {
                let plan = Plan::parse(&["128".into(), lanes.into(), cohort.into()]).unwrap();
                let mut counts = vec![0; plan.keys()];
                for lane in 0..plan.lanes {
                    for n in 0..CALLS / plan.lanes {
                        counts[plan.key(lane, n)] += 1;
                    }
                }
                assert_eq!(counts, vec![CALLS / plan.keys(); plan.keys()]);
                if !plan.hot {
                    assert_ne!(plan.key(0, 0), plan.key(0, 1));
                    for lane in 1..plan.lanes {
                        assert_eq!(plan.key(lane, 0), plan.key(lane - 1, 31) + 1);
                    }
                }
            }
        }
        assert!(Plan::parse(&["4".into(), "5".into(), "hot".into()]).is_err());
    }

    #[test]
    fn owner_ticks_bind_identity_and_require_monotonic_counters() {
        let cpu = |user, system, start| Cpu {
            user,
            system,
            start,
        };
        let before = cpu(3, 6, 92);
        assert_eq!(cpu(8, 7, 92).since(&before).unwrap(), [5, 1]);
        assert!(cpu(8, 7, 93).since(&before).is_err());
        assert!(cpu(8, 5, 92).since(&before).is_err());
        let line = "123 (proc ) name) S 1 2 3 4 5 6 7 8 9 10 3 6 13 14 15 16 17 18 92";
        let parsed = Cpu::parse(line).unwrap();
        assert_eq!((parsed.user, parsed.system, parsed.start), (3, 6, 92));
        assert!(Cpu::parse(&line.replace(") S ", ") Z ")).is_err());
    }
}
