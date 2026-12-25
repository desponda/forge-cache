use forge_service::store::{Placement, RetainingStore, RetentionPolicy, Store};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read},
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant},
};

#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;

type Key = [u8; 32];
const WARM: usize = 12;
const TURNS: usize = 96;
const PREFIX: usize = 384 << 10;
const DEADLINE: Duration = Duration::from_secs(45);
const MAX_OBJECTS: u64 = 128;
const MAX_PARTS: u64 = 4096;
const IO_FIELDS: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];
const REFILL_TURNS: usize = 48;
const REFILL_BLOCK: usize = 256 << 10;

struct Blob {
    key: Key,
    data: Vec<u8>,
}

impl Blob {
    fn new(data: Vec<u8>) -> Self {
        Self {
            key: Sha256::digest(&data).into(),
            data,
        }
    }

    fn item(&self) -> (Key, &[u8]) {
        (self.key, &self.data)
    }

    fn size(&self) -> u64 {
        self.data.len() as u64
    }
}

fn random(seed: u64, bytes: usize) -> impl Iterator<Item = u8> {
    let mut state = seed;
    (0..bytes).map(move |_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 24) as u8
    })
}

fn chunks(blob: &Blob) -> impl Iterator<Item = (Key, usize)> {
    forge_storage::split(&blob.data).map(|chunk| (Sha256::digest(chunk).into(), chunk.len()))
}

fn corpus() -> (Vec<Blob>, u64, usize) {
    let prefix: Vec<_> = random(11, PREFIX).collect();
    let blobs: Vec<_> = (0..WARM + 2 * TURNS)
        .map(|id| {
            let tail = [48 << 10, 56 << 10, 64 << 10, 96 << 10][id % 4];
            let mut data = Vec::with_capacity(PREFIX + tail + 1);
            if id % 4 == 1 {
                data.push(0x9d);
            }
            data.extend_from_slice(&prefix);
            data.extend(random(id as u64 + 1024, tail));
            Blob::new(data)
        })
        .collect();
    let plain: BTreeMap<_, _> = chunks(&blobs[0]).collect();
    let shifted_reuse: usize = chunks(&blobs[1])
        .filter(|(key, _)| plain.contains_key(key))
        .map(|(_, size)| size)
        .sum();
    assert!(shifted_reuse > 0 && shifted_reuse < PREFIX);
    let capacity = blobs[..WARM]
        .iter()
        .flat_map(chunks)
        .collect::<BTreeMap<_, _>>()
        .values()
        .sum::<usize>() as u64;
    (blobs, capacity, shifted_reuse)
}

fn directory() -> io::Result<cas_dir::Dir> {
    let dir = cas_dir::Dir::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700))?;
    Ok(dir)
}

fn open(path: &Path, capacity: u64) -> io::Result<Store> {
    Store::open(path, capacity, MAX_OBJECTS, MAX_PARTS)
}

fn retaining(store: Store, policy: RetentionPolicy) -> io::Result<RetainingStore> {
    store.into_retaining(|_| Err(io::Error::other("unexpected action")), policy)
}

#[derive(Clone, Copy)]
enum Api {
    Put,
    Batch,
}

impl Api {
    fn name(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Batch => "put_batch",
        }
    }

    fn write(self, store: &mut RetainingStore, items: &[(Key, &[u8])]) -> io::Result<Vec<bool>> {
        match self {
            Self::Put => {
                let [(key, data)] = items else {
                    unreachable!("one put item")
                };
                Ok(vec![store.put(*key, data)?.placement != Placement::Full])
            }
            Self::Batch => {
                let results = store.put_batch(items)?;
                assert_eq!(results.len(), items.len());
                results
                    .into_iter()
                    .map(|result| match result {
                        Ok(()) => Ok(true),
                        Err(error) if error.kind() == io::ErrorKind::StorageFull => Ok(false),
                        Err(error) => Err(error),
                    })
                    .collect()
            }
        }
    }
}

// A 14 KiB object must join the 8 KiB victim to the adjacent 8 KiB gap.
// The two 4 KiB neighbors cannot satisfy it, even if joined with the gap.
fn check_join(policy: RetentionPolicy, api: Api) -> io::Result<()> {
    let dir = directory()?;
    let capacity = 24 << 10;
    let sizes = [4, 8, 8, 4, 14];
    let [left, hole, victim, right, replacement] =
        std::array::from_fn(|i| Blob::new(vec![i as u8 + 1; sizes[i] << 10]));
    let mut raw = open(&dir.0, capacity)?;
    for blob in [&left, &hole, &victim, &right] {
        raw.put(blob.key, &blob.data)?;
    }
    drop(raw);
    assert_eq!(
        open(&dir.0, capacity)?.evict(hole.key, |_| unreachable!())?,
        Some((0, 0))
    );
    let raw = open(&dir.0, capacity)?;
    let mut store = retaining(raw, policy)?;
    let mut items = vec![replacement.item()];
    if matches!(api, Api::Batch) {
        items.push(left.item());
    }
    assert_eq!(api.write(&mut store, &items)?, vec![true; items.len()]);
    assert_eq!(store.monitor().snapshot().gap, 1);
    drop(store);
    let reopened = open(&dir.0, capacity)?;
    reopened.audit(None)?;
    for blob in [&left, &replacement, &right] {
        assert_eq!(
            reopened.get(blob.key, blob.size())?.as_deref(),
            Some(blob.data.as_slice())
        );
    }
    for blob in [&hole, &victim] {
        assert!(reopened.get(blob.key, blob.size())?.is_none());
    }
    Ok(())
}

struct Process {
    cpu: [u64; 2],
    io: [i64; 7],
}

impl Process {
    fn sample() -> io::Result<Self> {
        let stat = fs::read_to_string("/proc/self/stat")?;
        let fields = stat
            .rsplit_once(')')
            .ok_or_else(|| io::Error::other("invalid proc stat"))?
            .1;
        // The first field after comm is field 3. utime and stime are 14 and 15.
        let mut cpu = fields.split_whitespace().skip(11);
        let mut tick = || {
            cpu.next()
                .and_then(|n| n.parse().ok())
                .ok_or_else(|| io::Error::other("missing proc CPU ticks"))
        };
        let cpu = [tick()?, tick()?];
        let file = fs::read_to_string("/proc/self/io")?;
        let values: BTreeMap<_, _> = file
            .lines()
            .filter_map(|line| line.split_once(':'))
            .collect();
        let mut counters = [0; 7];
        for (field, counter) in IO_FIELDS.into_iter().zip(&mut counters) {
            *counter = values
                .get(field)
                .and_then(|s| s.trim().parse().ok())
                .ok_or_else(|| io::Error::other(format!("missing proc I/O counter {field}")))?;
        }
        Ok(Self { cpu, io: counters })
    }

    fn delta(&self, before: &Self) -> Value {
        json!({
            "user_ticks": self.cpu[0] - before.cpu[0],
            "system_ticks": self.cpu[1] - before.cpu[1],
            "io": IO_FIELDS.into_iter().zip(self.io.into_iter().zip(before.io).map(|(a, b)| a - b))
                .collect::<BTreeMap<_, _>>(),
        })
    }
}

fn footprint(store: &Store) -> io::Result<BTreeMap<&'static str, u64>> {
    let rows = store.inventory_summary()?;
    let files = store.inventory_files().observe();
    let required =
        |value: Option<u64>| value.ok_or_else(|| io::Error::other("missing file observation"));
    Ok(BTreeMap::from([
        ("indexed_payload", required(rows.indexed_bytes)?),
        ("committed_end", rows.committed_end),
        ("unpublished_tail", rows.tail_bytes),
        ("segment_apparent", required(files.segment.apparent_bytes)?),
        (
            "segment_allocated",
            required(files.segment.allocated_bytes)?,
        ),
        ("index_apparent", required(files.index.apparent_bytes)?),
        ("index_allocated", required(files.index.allocated_bytes)?),
    ]))
}

fn check_deadline(deadline: Instant) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "retention workload deadline",
        ));
    }
    Ok(())
}

fn profile(
    blobs: &[Blob],
    capacity: u64,
    policy: RetentionPolicy,
    api: Api,
    deadline: Instant,
) -> io::Result<Value> {
    check_join(policy, api)?;
    let dir = directory()?;
    let mut raw = open(&dir.0, capacity)?;
    for blob in &blobs[..WARM] {
        raw.put(blob.key, &blob.data)?;
    }
    let mut store = retaining(raw, policy)?;
    let start_space = footprint(store.store())?;
    assert_eq!(start_space["committed_end"], capacity);
    assert_eq!(start_space["indexed_payload"], capacity);
    let mut acknowledged = vec![false; blobs.len()];
    acknowledged[..WARM].fill(true);
    let mut turn_results = Vec::with_capacity(TURNS);
    let mut attempted_bytes = 0u64;
    let mut committed_bytes = 0u64;
    let mut committed = 0;
    let mut refused = 0;
    let mut read_hits = 0;
    let mut last_commit = Vec::new();
    let mut write_ns = Vec::with_capacity(TURNS);
    let counters = Process::sample()?;
    let start = Instant::now();
    for turn in 0..TURNS {
        check_deadline(deadline)?;
        let hot = turn % 3;
        let blob = &blobs[hot];
        let read = store.get(blob.key, blob.size())?;
        if let Some(bytes) = &read {
            assert_eq!(bytes.as_slice(), blob.data.as_slice());
            read_hits += 1;
        }
        let cold = WARM + 2 * turn;
        let batch = [cold, hot, cold + 1];
        let ids = match api {
            Api::Put => &batch[..1],
            Api::Batch => &batch[..],
        };
        let items: Vec<_> = ids.iter().map(|&id| blobs[id].item()).collect();
        let started_write = Instant::now();
        let results = api.write(&mut store, &items)?;
        write_ns.push(started_write.elapsed().as_nanos());
        last_commit.clear();
        for (&id, &success) in ids.iter().zip(&results) {
            attempted_bytes += blobs[id].size();
            if success {
                acknowledged[id] = true;
                last_commit.push(id);
                committed += 1;
                committed_bytes += blobs[id].size();
            } else {
                refused += 1;
            }
        }
        turn_results.push((read.is_some(), results));
    }
    let elapsed = start.elapsed();
    let process = Process::sample()?.delta(&counters);
    write_ns.sort_unstable();
    let percentile = |p: usize| write_ns[(p * write_ns.len()).div_ceil(100) - 1];
    let end_space = footprint(store.store())?;
    let storage_delta: BTreeMap<_, _> = end_space
        .iter()
        .map(|(&name, &value)| (name, i128::from(value) - i128::from(start_space[name])))
        .collect();
    let counts = store.monitor().snapshot();
    assert_eq!(counts.full, refused);
    assert_eq!(counts.stored + counts.tail + counts.gap, committed);
    assert_eq!(counts.invalid, 0);
    assert!(
        counts.tail + counts.gap > 0 && counts.candidates > 0,
        "fixture did not pressure replacement"
    );
    if policy == RetentionPolicy::SecondChance {
        assert!(counts.rotations > 0, "fixture must exercise second chance");
    }
    assert!(!store.requires_reopen());
    drop(store);

    let raw = open(&dir.0, capacity)?;
    let audit = raw.audit(None)?;
    assert_eq!(audit.actions, 0);
    assert_eq!(audit.end, end_space["committed_end"]);
    assert_eq!(end_space["unpublished_tail"], 0);
    let mut residents = Vec::new();
    for (id, blob) in blobs.iter().enumerate() {
        check_deadline(deadline)?;
        if let Some(bytes) = raw.get(blob.key, blob.size())? {
            assert!(acknowledged[id], "unacknowledged resident id {id}");
            assert_eq!(bytes, blob.data, "wrong bytes for id {id}");
            residents.push(id);
        }
    }
    assert_eq!(raw.inventory_summary()?.objects, residents.len() as u64);
    assert!(
        last_commit
            .iter()
            .all(|id| residents.binary_search(id).is_ok())
    );
    let outcome_hash = Sha256::digest(serde_json::to_vec(&(turn_results, residents.clone()))?);
    Ok(json!({
        "policy": match policy { RetentionPolicy::Fifo => "fifo", RetentionPolicy::SecondChance => "second_chance" },
        "api": api.name(),
        "warm_objects": WARM,
        "turns": TURNS,
        "capacity_bytes": capacity,
        "elapsed_ns": elapsed.as_nanos(),
        "write_latency_ns": { "p50": percentile(50), "p95": percentile(95), "p99": percentile(99) },
        "process": process,
        "storage_before": start_space,
        "storage_delta": storage_delta,
        "outcomes": {
            "committed": committed, "storage_full": refused,
            "attempted_logical_bytes": attempted_bytes, "committed_logical_bytes": committed_bytes,
            "hot_read_hits": read_hits, "tail": counts.tail, "gap": counts.gap,
            "inspections": counts.inspections, "candidates": counts.candidates, "rotations": counts.rotations,
            "joined_gap_preflight": true, "reopened_audit_parts": audit.parts,
            "reopened_resident_ids": residents, "trace_sha256": format!("{outcome_hash:x}"),
        },
    }))
}

fn load_report(path: &str) -> io::Result<Value> {
    const MAX_REPORT: u64 = 64 << 10;
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take(MAX_REPORT + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_REPORT {
        return Err(io::Error::other("retention report exceeds 64 KiB"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn thread_cpu_ns() -> io::Result<u64> {
    fs::read_to_string("/proc/thread-self/schedstat")?
        .split_whitespace()
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::other("missing thread CPU runtime"))
}

fn refill_profile(api: Api, deadline: Instant) -> io::Result<Value> {
    let dir = directory()?;
    let blocks = match api {
        Api::Put => 16,
        // The existing anchor also consumes one block of the 3 MiB request limit.
        Api::Batch => 11,
    };
    let capacity = blocks * REFILL_BLOCK;
    let anchor = Blob::new(vec![1; REFILL_BLOCK]);
    let objects = [16, 17].map(|fresh| {
        let mut data = Vec::with_capacity(capacity);
        // The changed block comes first. The rest includes the anchor and
        // chunks whose last references are removed with the victim.
        for block in std::iter::once(fresh).chain(1..blocks as u8) {
            data.extend(std::iter::repeat_n(block, REFILL_BLOCK));
        }
        assert!(forge_storage::split(&data).eq(data.chunks(REFILL_BLOCK)));
        Blob::new(data)
    });
    let mut raw = open(&dir.0, capacity as u64)?;
    for blob in [&anchor, &objects[0]] {
        raw.put(blob.key, &blob.data)?;
    }
    let mut store = retaining(raw, RetentionPolicy::Fifo)?;
    let mut incoming = 1;
    let mut latency = Vec::with_capacity(REFILL_TURNS);
    let proc_before = Process::sample()?;
    let cpu_before = thread_cpu_ns()?;
    let started = Instant::now();
    for _ in 0..REFILL_TURNS {
        check_deadline(deadline)?;
        let item = objects[incoming].item();
        let write_started = Instant::now();
        match api {
            Api::Put => assert_eq!(
                store.put(item.0, item.1)?.placement,
                Placement::Tail(objects[1 - incoming].key)
            ),
            Api::Batch => {
                let replies = store.put_batch(&[item, anchor.item()])?;
                assert_eq!(replies.len(), 2);
                replies.into_iter().collect::<io::Result<()>>()?;
            }
        }
        latency.push(write_started.elapsed().as_nanos());
        incoming = 1 - incoming;
    }
    let elapsed = started.elapsed();
    let cpu = thread_cpu_ns()?
        .checked_sub(cpu_before)
        .filter(|&ns| ns != 0)
        .ok_or_else(|| io::Error::other("thread CPU runtime did not advance"))?;
    let process = Process::sample()?.delta(&proc_before);
    let counts = store.monitor().snapshot();
    let duplicates = if matches!(api, Api::Batch) {
        REFILL_TURNS
    } else {
        0
    };
    assert_eq!(counts.tail, REFILL_TURNS as u64);
    assert_eq!(counts.stored, duplicates as u64);
    assert_eq!((counts.full, counts.gap, counts.invalid), (0, 0, 0));
    assert!(!store.requires_reopen());
    drop(store);

    check_deadline(deadline)?;
    let mut store = open(&dir.0, capacity as u64)?;
    let audit = store.audit(None)?;
    assert_eq!((audit.parts, audit.actions), (blocks as u64 + 1, 0));
    assert_eq!(audit.end, capacity as u64);
    store.enable_occupancy()?;
    let summary = store.inventory_summary()?;
    assert_eq!(summary.indexed_bytes, Some(capacity as u64));
    assert_eq!(
        (summary.objects, summary.chunks, summary.tail_bytes),
        (2, blocks as u64, 0)
    );
    for blob in [&anchor, &objects[1 - incoming]] {
        assert!(
            store.get(blob.key, blob.size())?.as_deref() == Some(blob.data.as_slice()),
            "reopened payload differed from fixture"
        );
    }
    assert!(
        store
            .get(objects[incoming].key, objects[incoming].size())?
            .is_none()
    );
    latency.sort_unstable();
    let percentile = |p: usize| latency[(p * latency.len()).div_ceil(100) - 1];
    Ok(json!({
        "policy": "fifo",
        "api": api.name(),
        "capacity_bytes": capacity,
        "turns": REFILL_TURNS,
        "warm_objects": 2,
        "elapsed_ns": elapsed.as_nanos(),
        "thread_cpu_ns": cpu,
        "write_latency_ns": {"p50": percentile(50), "p95": percentile(95), "p99": percentile(99)},
        "process": process,
        "outcomes": {
            "tail_replacements": counts.tail,
            "duplicate_acks": counts.stored,
            "full": counts.full,
            "candidates": counts.candidates,
            "inspections": counts.inspections,
            "verified_residents": summary.objects,
            "reopen_audit_parts": audit.parts,
        }
    }))
}

fn compare(base: &str, candidate: &str) -> io::Result<()> {
    let base = load_report(base)?;
    let candidate = load_report(candidate)?;
    let profile_count = match base["workload"].as_str() {
        Some("retention-cost-v1") => 4,
        Some("refill-cost-v1") => 2,
        _ => return Err(io::Error::other("unknown retention workload")),
    };
    if base["workload"] != candidate["workload"]
        || base["shifted_shared_chunk_bytes"] != candidate["shifted_shared_chunk_bytes"]
    {
        return Err(io::Error::other(
            "retention workload or shifted chunk reuse differs",
        ));
    }
    let mut pairs = Vec::new();
    for report in [&base, &candidate] {
        if !report["revision"].is_string()
            || !report["profiles"]
                .as_array()
                .is_some_and(|p| p.len() == profile_count)
        {
            return Err(io::Error::other(
                "unexpected revision or retention profile count",
            ));
        }
    }
    for (old, new) in base["profiles"]
        .as_array()
        .unwrap()
        .iter()
        .zip(candidate["profiles"].as_array().unwrap())
    {
        for key in [
            "policy",
            "api",
            "capacity_bytes",
            "turns",
            "warm_objects",
            "outcomes",
        ] {
            if old[key].is_null() || old[key] != new[key] {
                return Err(io::Error::other(format!(
                    "retention parity failed for {}/{} field {key}",
                    old["policy"], old["api"]
                )));
            }
        }
        let elapsed = |value: &Value| {
            value["elapsed_ns"]
                .as_f64()
                .filter(|&ns| ns > 0.0)
                .ok_or_else(|| io::Error::other("missing or invalid elapsed time"))
        };
        pairs.push(json!({
            "policy": old["policy"], "api": old["api"],
            "candidate_to_baseline_elapsed": elapsed(new)? / elapsed(old)?,
        }));
    }
    println!(
        "{}",
        json!({"baseline": base["revision"], "candidate": candidate["revision"], "profiles": pairs})
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let deadline = Instant::now() + DEADLINE;
    let args: Vec<_> = env::args().skip(1).collect();
    let (revision, refill) = match args.as_slice() {
        [revision] => (revision, false),
        [mode, revision] if mode == "--refill" => (revision, true),
        [mode, baseline, candidate] if mode == "compare" => return compare(baseline, candidate),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "usage: retention-cost [--refill] REVISION | retention-cost compare BASELINE.json CANDIDATE.json",
            ));
        }
    };
    if revision.is_empty() || revision.len() > 80 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a revision label of 1–80 bytes",
        ));
    }
    Process::sample()?;
    if refill {
        let profiles = [
            refill_profile(Api::Put, deadline)?,
            refill_profile(Api::Batch, deadline)?,
        ];
        check_deadline(deadline)?;
        println!(
            "{}",
            json!({"workload": "refill-cost-v1", "revision": revision, "profiles": profiles})
        );
        return Ok(());
    }
    let (blobs, capacity, shifted_reuse) = corpus();
    let mut records = Vec::new();
    for policy in [RetentionPolicy::Fifo, RetentionPolicy::SecondChance] {
        for api in [Api::Put, Api::Batch] {
            records.push(profile(&blobs, capacity, policy, api, deadline)?);
        }
    }
    check_deadline(deadline)?;
    println!(
        "{}",
        json!({
            "workload": "retention-cost-v1", "revision": revision,
            "shifted_shared_chunk_bytes": shifted_reuse, "profiles": records,
        })
    );
    Ok(())
}
