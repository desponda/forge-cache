//! Run on Linux with procfs mounted and a private, local TMPDIR.
//! cargo run --offline --locked --release --manifest-path native/service/Cargo.toml --example refusal-cost
//!
//! Six 2.5-second windows measure synchronous singleton puts. Setup, warmup,
//! integrity checks and reopening are outside the windows. CPU time is the
//! calling thread's scheduler runtime from /proc/thread-self/schedstat.
//! One resident and its pin fill the object, part and byte quotas. The resident
//! is the only candidate. A write above the 4 MiB retry limit returns Full in
//! both modes, while eligible writes require action tracking.

use forge_service::store::{Placement, Store};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs::{self, DirBuilder};
use std::io::{self, ErrorKind};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

type Key = [u8; 32];

const CHUNK: usize = 256 << 10;
const REPLACEMENT_LIMIT: usize = 4 << 20;
const WINDOW: Duration = Duration::from_millis(2500);
const RESIDENT: [u8; 4096] = [0; 4096];
const ACTION: Key = [0xac; 32];
const ACTION_SIZE: u64 = 1;
const BYTES: u64 = (RESIDENT.len() + 32) as u64;
const OBJECTS: u64 = 2;
const PARTS: u64 = 2;

struct Scratch(PathBuf);

impl Scratch {
    fn create() -> io::Result<Self> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "forge-refusal-cost-{}-{timestamp}",
            std::process::id()
        ));
        DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Input<'a> {
    name: &'static str,
    data: &'a [u8],
    key: Key,
    chunks: usize,
}

fn decode_pin(data: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let key = data.try_into().map_err(|_| ErrorKind::InvalidData)?;
    Ok(vec![(key, RESIDENT.len() as u64)])
}

fn verify_state(dir: &Path, store: &Store, resident: Key, inputs: &[Input<'_>]) -> io::Result<()> {
    let audit = store.audit_with_actions(None, |key, size, data| {
        assert_eq!(
            (key, size, data),
            (ACTION, ACTION_SIZE, resident.as_slice())
        );
        Ok(())
    })?;
    assert_eq!(audit.actions, 1);
    assert_eq!(audit.action_bytes, 32);
    assert_eq!(audit.parts, 1);
    assert_eq!(audit.end, RESIDENT.len() as u64);
    assert_eq!(fs::metadata(dir.join("payload.v1.seg"))?.len(), audit.end);
    assert_eq!(
        store.get(resident, RESIDENT.len() as u64)?.as_deref(),
        Some(RESIDENT.as_slice())
    );
    for input in inputs {
        assert!(!store.contains(input.key, input.data.len() as u64)?);
    }
    Ok(())
}

fn thread_cpu_ns() -> io::Result<u64> {
    fs::read_to_string("/proc/thread-self/schedstat")?
        .split_whitespace()
        .next()
        .and_then(|field| field.parse().ok())
        .ok_or_else(|| ErrorKind::InvalidData.into())
}

fn measure(
    store: &mut Store,
    tracked: bool,
    resident: Key,
    input: &Input<'_>,
) -> io::Result<serde_json::Value> {
    let eligible = input.data.len() <= REPLACEMENT_LIMIT;
    let unsupported = eligible && !tracked;
    let expected = if unsupported {
        Err(ErrorKind::Unsupported)
    } else {
        Ok(Placement::Full)
    };
    let mut submit = |offers: &mut u64| {
        let candidates = std::iter::once_with(|| {
            *offers += 1;
            resident
        });
        let outcome = store.put_with_coalescing(input.key, input.data, candidates);
        assert_eq!(
            outcome.map_err(|error| error.kind()),
            expected,
            "{} with tracked={tracked}",
            input.name
        );
    };
    let mut warmup_offers = 0;
    submit(&mut warmup_offers);
    assert_eq!(warmup_offers, u64::from(eligible && tracked));

    let mut attempts = 0;
    let mut offers = 0;
    let cpu_start = thread_cpu_ns()?;
    let start = Instant::now();
    let wall = loop {
        submit(&mut offers);
        attempts += 1;
        let elapsed = start.elapsed();
        if elapsed >= WINDOW {
            break elapsed;
        }
    };
    let cpu = thread_cpu_ns()?
        .checked_sub(cpu_start)
        .filter(|&elapsed| elapsed != 0)
        .ok_or_else(|| io::Error::other("thread CPU clock did not advance"))?;
    assert_eq!(offers, attempts * u64::from(eligible && tracked));
    Ok(json!({
        "schema_version": 1,
        "tracking": if tracked { "actions" } else { "untracked" },
        "workload": input.name,
        "bytes_per_attempt": input.data.len(),
        "chunks_per_object": input.chunks,
        "max_bytes": BYTES,
        "max_objects": OBJECTS,
        "max_parts": PARTS,
        "attempts": attempts,
        "full": if unsupported { 0 } else { attempts },
        "unsupported": if unsupported { attempts } else { 0 },
        "candidates_offered": offers,
        "thread_cpu_ns": cpu,
        "wall_ns": wall.as_nanos() as u64,
        "thread_cpu_ns_per_attempt": cpu as f64 / attempts as f64,
        "wall_ns_per_attempt": wall.as_nanos() as f64 / attempts as f64,
    }))
}

fn run(dir: &Path, tracked: bool, inputs: &[Input<'_>]) -> io::Result<()> {
    DirBuilder::new().mode(0o700).create(dir)?;
    let open = || Store::open(dir, BYTES, OBJECTS, PARTS);
    let resident = Sha256::digest(RESIDENT).into();
    let mut store = open()?;
    store.put(resident, &RESIDENT)?;
    store.put_action(ACTION, ACTION_SIZE, &resident)?;
    if tracked {
        store.enable_ownership_with_actions(decode_pin)?;
    }
    verify_state(dir, &store, resident, inputs)?;

    let mut reports = Vec::with_capacity(inputs.len());
    for input in inputs {
        reports.push(measure(&mut store, tracked, resident, input)?);
        verify_state(dir, &store, resident, inputs)?;
    }
    drop(store);
    verify_state(dir, &open()?, resident, inputs)?;
    for report in reports {
        println!("{report}");
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let scratch = Scratch::create()?;
    let single = [0x80; 16 << 10];
    let mut multi = Vec::with_capacity(REPLACEMENT_LIMIT + 1);
    for byte in 1..=16 {
        multi.extend(std::iter::repeat_n(byte, CHUNK));
    }
    multi.push(17);
    let inputs = [
        ("single_chunk", single.as_slice(), 1),
        ("at_replacement_limit", &multi[..REPLACEMENT_LIMIT], 16),
        ("above_replacement_limit", multi.as_slice(), 17),
    ]
    .map(|(name, data, chunks)| {
        assert!(forge_storage::split(data).eq(data.chunks(CHUNK)));
        assert_eq!(data.chunks(CHUNK).len(), chunks);
        Input {
            name,
            data,
            key: Sha256::digest(data).into(),
            chunks,
        }
    });
    run(&scratch.0.join("tracked"), true, &inputs)?;
    run(&scratch.0.join("untracked"), false, &inputs)
}
