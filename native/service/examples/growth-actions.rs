//! Measure stopped growth with matched CAS contents and different action sharing.
#![forbid(unsafe_code)]
use forge_service::store::Store;
use prost::Message;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::{BTreeMap, HashSet},
    env, fs,
    io::{self, Read},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Key = [u8; 32];
const BLOCK: usize = 64 << 10;
const RETAINED: usize = 8;
const BASE: [u16; 3] = [9101, 9102, 9103];
const INCOMING: [u16; 3] = [9201, 9202, 9203];
const MAX_BYTES: u64 = 96 << 20;
const MAX_OBJECTS: u64 = 2048;
const MAX_PARTS: u64 = 8192;
const CUTOVER_LIMIT: Duration = Duration::from_secs(30);
const REAP_LIMIT: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(2);
const OUTPUT_LIMIT: usize = 8192;
const SEED: u64 = 0x9036_8338_2b85_dad1;

struct Scratch {
    path: PathBuf,
    preserve: Cell<bool>,
}

impl Scratch {
    fn new() -> Result<Self> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = env::temp_dir().join(format!(
            "forge-growth-actions-{}-{nonce}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self {
            path,
            preserve: Cell::new(false),
        })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if self.preserve.get() {
            eprintln!(
                "cutover child could not be reaped, preserving {}",
                self.path.display()
            );
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("growth fixture cleanup failed: {error}");
        }
    }
}

struct CutoverChild<'a> {
    child: Child,
    scratch: &'a Scratch,
    reaped: bool,
}

impl Drop for CutoverChild<'_> {
    fn drop(&mut self) {
        if self.reaped {
            return;
        }
        let _ = self.child.kill();
        let deadline = Instant::now() + REAP_LIMIT;
        while Instant::now() < deadline {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => thread::sleep(POLL),
                Err(_) => break,
            }
        }
        self.scratch.preserve.set(true);
    }
}

fn key(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn mix(mut n: u64) -> u64 {
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    n ^ (n >> 31)
}

// With weights 1,1, each group receives exactly half the buckets. Rank
// all initial buckets instead of calling the service's placement code.
fn route_oracle() -> Vec<bool> {
    let mut ranked: Vec<u16> = (0..=u16::MAX).collect();
    ranked.sort_unstable_by_key(|&bucket| {
        mix(((2u64 << 32) | u64::from(bucket)).wrapping_add(0x9e37_79b9_7f4a_7c15))
    });
    let mut moved = vec![false; ranked.len()];
    for &bucket in &ranked[ranked.len() / 2..] {
        moved[usize::from(bucket)] = true;
    }
    moved
}

fn payload(id: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(BLOCK);
    for word in 0..(BLOCK as u64 / 8) {
        let n = (SEED ^ (id << 32)).wrapping_add(word.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        bytes.extend(mix(n).to_le_bytes());
    }
    bytes
}

struct Blob {
    id: u64,
    key: Key,
}

struct Fixture {
    moved: Vec<Blob>,
    retained: Vec<Blob>,
}

impl Fixture {
    fn new(actions: usize) -> Result<Self> {
        let oracle = route_oracle();
        let mut fixture = Self {
            moved: Vec::new(),
            retained: Vec::new(),
        };
        let mut keys = HashSet::new();
        for id in 0..(actions as u64 * 12) {
            let key = key(&payload(id));
            let bucket = usize::from(u16::from_le_bytes([key[0], key[1]]));
            let (blobs, limit) = if oracle[bucket] {
                (&mut fixture.moved, actions * 2)
            } else {
                (&mut fixture.retained, RETAINED)
            };
            if blobs.len() < limit {
                assert!(keys.insert(key), "duplicate fixture digest");
                blobs.push(Blob { id, key });
            }
            if fixture.moved.len() == actions * 2 && fixture.retained.len() == RETAINED {
                return Ok(fixture);
            }
        }
        Err("bounded fixture search did not fill both placement classes".into())
    }

    fn all(&self) -> impl Iterator<Item = &Blob> {
        self.moved.iter().chain(&self.retained)
    }

    fn action(&self, ordinal: usize, shared: bool) -> Vec<u8> {
        let base = if shared { 0 } else { ordinal * 2 };
        let digest = |offset: usize| {
            Some(WireDigest {
                hash: format!(
                    "{:x}",
                    sha2::digest::Output::<Sha256>::from(self.moved[base + offset].key)
                ),
                size_bytes: BLOCK as i64,
            })
        };
        WireAction {
            exit_code: ordinal as i32,
            stdout_digest: digest(0),
            stderr_digest: digest(1),
        }
        .encode_to_vec()
    }

    fn fingerprint(&self) -> String {
        let mut hash = Sha256::new();
        for (role, blobs) in [(0u8, &self.moved), (1, &self.retained)] {
            for blob in blobs {
                hash.update([role]);
                hash.update(blob.key);
            }
        }
        format!("{:x}", hash.finalize())
    }
}

#[derive(Clone, Message)]
struct WireDigest {
    #[prost(string, tag = "1")]
    hash: String,
    #[prost(int64, tag = "2")]
    size_bytes: i64,
}

#[derive(Message)]
struct WireAction {
    #[prost(int32, tag = "4")]
    exit_code: i32,
    #[prost(message, optional, tag = "6")]
    stdout_digest: Option<WireDigest>,
    #[prost(message, optional, tag = "8")]
    stderr_digest: Option<WireDigest>,
}

fn action_key(ordinal: usize) -> (Key, u64) {
    let input = (ordinal as u64).to_le_bytes();
    (key(&input), input.len() as u64)
}

fn triple([a, b, c]: [u16; 3]) -> String {
    format!("{a},{b},{c}")
}

fn open(dir: &Path) -> io::Result<Store> {
    Store::open(dir, MAX_BYTES, MAX_OBJECTS, MAX_PARTS)
}

struct Cluster {
    actions: PathBuf,
    owners: [PathBuf; 6],
    initial_ids: [Key; 3],
    action_bytes: usize,
}

impl Cluster {
    fn seed(root: &Path, fixture: &Fixture, actions: usize, shared: bool) -> Result<Self> {
        let path = root.join("actions");
        let owners = std::array::from_fn(|i| root.join(format!("owner-{i}")));
        for dir in owners.iter().chain([&path]) {
            fs::create_dir(dir)?;
        }
        let layout_body = format!("forge-static-v1\n[[{}]]\n", triple(BASE));
        let placement = format!(
            "{layout_body}{:x}\n",
            Sha256::digest(layout_body.as_bytes())
        );
        fs::write(path.join("placement.v1"), &placement)?;
        let mut members = b"forge-members-v1\0".to_vec();
        members.extend(1u64.to_le_bytes());
        let mut sources = Vec::new();
        let mut ids = [[0; 32]; 3];
        for (dir, id) in owners.iter().zip(&mut ids) {
            let mut store = open(dir)?;
            *id = store.ensure_member_id()?;
            members.extend(*id);
            sources.push(store);
        }
        let seal = Sha256::new()
            .chain_update(placement.as_bytes())
            .chain_update(&members)
            .finalize();
        members.extend(seal);
        fs::write(path.join("members.v1"), &members)?;
        let blobs: Vec<_> = fixture.all().collect();
        for batch in blobs.chunks(32) {
            let data: Vec<_> = batch.iter().map(|blob| payload(blob.id)).collect();
            let items: Vec<_> = batch
                .iter()
                .zip(&data)
                .map(|(blob, bytes)| (blob.key, bytes.as_slice()))
                .collect();
            for store in &mut sources {
                for item in store.put_batch(&items)? {
                    item?;
                }
            }
        }
        let mut authority = open(&path)?;
        authority.accept_placement(1, key(&members))?;
        let mut action_bytes = 0;
        for ordinal in 0..actions {
            let (key, size) = action_key(ordinal);
            let result = fixture.action(ordinal, shared);
            authority.put_action(key, size, &result)?;
            action_bytes += result.len();
        }
        Ok(Self {
            actions: path,
            owners,
            initial_ids: ids,
            action_bytes,
        })
    }

    fn command(&self, binary: &Path) -> Command {
        let mut command = Command::new(binary);
        command
            .env_clear()
            .env("FORGE_MAX_BYTES", MAX_BYTES.to_string())
            .env("FORGE_MAX_OBJECTS", MAX_OBJECTS.to_string())
            .env("FORGE_MAX_PARTS", MAX_PARTS.to_string())
            .arg("grow")
            .arg(&self.actions)
            .arg("1")
            .arg(triple(INCOMING))
            .args(&self.owners);
        command
    }

    fn verify(&self, fixture: &Fixture, actions: usize, shared: bool) -> Result<()> {
        let mut member_ids = Vec::new();
        for (i, dir) in self.owners.iter().enumerate() {
            let owner = open(dir)?;
            member_ids.push(owner.member_id()?.ok_or("unassigned member after grow")?);
            let expected = fixture.moved.len() + if i < 3 { RETAINED } else { 0 };
            let summary = owner.inventory_summary()?;
            assert_eq!(
                (summary.objects, summary.actions),
                (expected as u64, 0),
                "owner {i}"
            );
            for blob in &fixture.moved {
                assert_eq!(
                    owner.get(blob.key, BLOCK as u64)?.as_deref(),
                    Some(payload(blob.id).as_slice()),
                    "owner {i}, moved object {}",
                    blob.id
                );
            }
            for blob in &fixture.retained {
                let actual = owner.get(blob.key, BLOCK as u64)?;
                if i < 3 {
                    assert_eq!(
                        actual.as_deref(),
                        Some(payload(blob.id).as_slice()),
                        "source {i}, retained object {}",
                        blob.id
                    );
                } else {
                    assert!(
                        actual.is_none(),
                        "target {i} adopted retained object {}",
                        blob.id
                    );
                }
            }
        }
        assert_eq!(member_ids[..3], self.initial_ids);
        assert_eq!(member_ids.iter().collect::<HashSet<_>>().len(), 6);
        let authority = open(&self.actions)?;
        let members = fs::read(self.actions.join("members.v1"))?;
        let mut expected_prefix = b"forge-members-v2\0".to_vec();
        expected_prefix.extend(2u64.to_le_bytes());
        expected_prefix.push(1);
        for field in INCOMING.into_iter().chain([1]) {
            expected_prefix.extend(field.to_le_bytes());
        }
        expected_prefix.extend(member_ids.into_iter().flatten());
        assert_eq!(
            &members[..members.len().checked_sub(32).ok_or("short membership")?],
            expected_prefix
        );
        assert_eq!(authority.placement_receipt()?, Some((2, key(&members))));
        let summary = authority.inventory_summary()?;
        assert_eq!(
            (summary.objects, summary.actions, summary.action_bytes),
            (0, actions as u64, self.action_bytes as u64)
        );
        for ordinal in 0..actions {
            let (key, size) = action_key(ordinal);
            assert_eq!(
                authority.get_action(key, size)?.as_deref(),
                Some(fixture.action(ordinal, shared).as_slice()),
                "action {ordinal}"
            );
        }
        Ok(())
    }
}

fn field<T: std::str::FromStr>(text: &str, name: &str) -> Option<T> {
    text.lines()
        .find_map(|line| line.strip_prefix(name))?
        .split_ascii_whitespace()
        .next()?
        .parse()
        .ok()
}

fn proc_io(text: &str) -> Result<BTreeMap<&'static str, u64>> {
    let names = [
        "rchar",
        "wchar",
        "syscr",
        "syscw",
        "read_bytes",
        "write_bytes",
        "cancelled_write_bytes",
    ];
    names
        .into_iter()
        .map(|name| {
            let value = field::<u64>(text, &format!("{name}:"))
                .ok_or_else(|| format!("missing or invalid /proc io counter {name}"))?;
            Ok((name, value))
        })
        .collect()
}

fn drain(pipe: &mut impl Read, output: &mut Vec<u8>) -> io::Result<()> {
    let mut bytes = [0; 4096];
    loop {
        match pipe.read(&mut bytes) {
            Ok(0) => return Ok(()),
            Ok(n) if output.len() + n <= OUTPUT_LIMIT => output.extend_from_slice(&bytes[..n]),
            Ok(_) => return Err(io::Error::other("cutover output exceeds 8 KiB")),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn cutover(mut command: Command, scratch: &Scratch) -> Result<(String, Value)> {
    let start = Instant::now();
    let mut run = CutoverChild {
        child: command
            .current_dir(&scratch.path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?,
        scratch,
        reaped: false,
    };
    let mut out = run.child.stdout.take().expect("piped stdout");
    let mut err = run.child.stderr.take().expect("piped stderr");
    fcntl_setfl(&out, fcntl_getfl(&out)? | OFlags::NONBLOCK)?;
    fcntl_setfl(&err, fcntl_getfl(&err)? | OFlags::NONBLOCK)?;
    let proc = PathBuf::from(format!("/proc/{}", run.child.id()));
    let status_path = proc.join("status");
    let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
    let (mut peak_rss, mut peak_hwm, mut samples) = (None, None, 0);
    let ended = loop {
        if start.elapsed() >= CUTOVER_LIMIT {
            return Err("grow exceeded cutover deadline".into());
        }
        drain(&mut out, &mut stdout)?;
        drain(&mut err, &mut stderr)?;
        let status = fs::read_to_string(&status_path)?;
        let state = field::<char>(&status, "State:").ok_or("missing child process state")?;
        if state == 'Z' {
            break Instant::now();
        }
        if let Some(rss) = field::<u64>(&status, "VmRSS:").filter(|&n| n > 0) {
            peak_rss = peak_rss.max(Some(rss));
            samples += 1;
        }
        if let Some(hwm) = field::<u64>(&status, "VmHWM:").filter(|&n| n > 0) {
            peak_hwm = peak_hwm.max(Some(hwm));
        }
        thread::sleep(POLL);
    };
    // A direct child stays waitable. Reading its final counters before wait
    // avoids sampling away the final writes or following a reused PID.
    let counters = proc_io(&fs::read_to_string(proc.join("io"))?)?;
    let status = run.child.wait()?;
    run.reaped = true;
    drain(&mut out, &mut stdout)?;
    drain(&mut err, &mut stderr)?;
    if !status.success() {
        return Err(format!("grow exited {status}: {}", String::from_utf8_lossy(&stderr)).into());
    }
    Ok((
        String::from_utf8(stdout)?,
        json!({
            "elapsed_ns": ended.duration_since(start).as_nanos() as u64,
            "io": counters, "rss_sample_count": samples,
            "peak_sampled_rss_kib": peak_rss, "max_observed_vm_hwm_kib": peak_hwm,
        }),
    ))
}

fn verify_report(report: &str, moved: usize) -> Result<()> {
    let numbers: BTreeMap<_, _> = report
        .split_whitespace()
        .filter_map(|field| field.split_once('='))
        .collect();
    for (field, expected) in [
        ("generation", 2),
        ("copies", 3),
        ("moved_objects", moved),
        ("logical_bytes", moved * BLOCK),
        ("scanned_entries", (moved + RETAINED) * 3),
    ] {
        if numbers
            .get(field)
            .and_then(|number| number.parse::<usize>().ok())
            != Some(expected)
        {
            return Err(format!(
                "unexpected {field} in grow report, expected {expected}: {report}"
            )
            .into());
        }
    }
    Ok(())
}

fn trial(
    binary: &Path,
    binary_hash: &str,
    fixture: &Fixture,
    actions: usize,
    shared: bool,
    pair: usize,
) -> Result<()> {
    let scratch = Scratch::new()?;
    let cluster = Cluster::seed(&scratch.path, fixture, actions, shared)?;
    let (report, measurement) = cutover(cluster.command(binary), &scratch)?;
    verify_report(&report, fixture.moved.len())?;
    cluster.verify(fixture, actions, shared)?;
    println!(
        "{}",
        json!({
            "type": "trial", "pair": pair, "binary_sha256": binary_hash,
            "references": if shared { "shared" } else { "disjoint" },
            "action_bytes": cluster.action_bytes, "actions": actions,
            "dependency_references": 2 * actions,
            "distinct_moved_dependencies": if shared { 2 } else { 2 * actions },
            "moved_objects": fixture.moved.len(), "retained_objects": fixture.retained.len(),
            "logical_bytes_per_new_replica": fixture.moved.len() * BLOCK,
            "verified_source_copies": (fixture.moved.len() + fixture.retained.len()) * 3,
            "verified_target_copies": fixture.moved.len() * 3,
            "verified_actions": actions, "cutover": measurement,
        })
    );
    Ok(())
}

fn executable(path: &Path) -> Result<(PathBuf, String)> {
    let path = path.canonicalize()?;
    if !path.metadata()?.is_file() {
        return Err("expected a regular forge-service binary".into());
    }
    let mut hash = Sha256::new();
    io::copy(&mut fs::File::open(&path)?, &mut hash)?;
    Ok((path, format!("{:x}", hash.finalize())))
}

fn main() -> Result<()> {
    let usage = "usage: growth-actions FORGE_SERVICE [--compare FORGE_SERVICE] [--full]";
    let mut args = env::args_os().skip(1);
    let first = args.next().ok_or(usage)?;
    let mut compare = None;
    let mut full = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--compare") if compare.is_none() => compare = Some(args.next().ok_or(usage)?),
            Some("--full") if !full => full = true,
            _ => return Err(usage.into()),
        }
    }
    let mut binaries = vec![executable(Path::new(&first))?];
    if let Some(compare) = compare {
        binaries.push(executable(Path::new(&compare))?);
    }
    let (actions, pairs) = if full { (512, 5) } else { (32, 1) };
    let fixture = Fixture::new(actions)?;
    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let fs_type = rustix::fs::statfs(env::temp_dir())?.f_type;
    println!(
        "{}",
        json!({
            "type": "workload", "version": "growth-actions-v1", "profile": if full { "full" } else { "small" },
            "actions": actions, "pairs": pairs, "object_bytes": BLOCK, "corpus_sha256": fixture.fingerprint(),
            "seed": format!("0x{SEED:016x}"), "arch": env::consts::ARCH, "kernel": kernel.trim(), "fs_type": fs_type,
            "binary_sha256": binaries.iter().map(|(_, hash)| hash).collect::<Vec<_>>(),
        })
    );
    for pair in 0..pairs {
        for shared in [pair % 2 == 0, pair % 2 != 0] {
            for index in 0..binaries.len() {
                let (path, hash) = &binaries[(index + pair) % binaries.len()];
                trial(path, hash, &fixture, actions, shared, pair + 1)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corpus_and_action_references_match_the_control() -> Result<()> {
        let fixture = Fixture::new(32)?;
        assert_eq!(fixture.moved.len(), 64);
        assert_eq!(fixture.retained.len(), 8);
        let mut shared_refs = HashSet::new();
        let mut disjoint_refs = HashSet::new();
        for ordinal in 0..32 {
            let shared = fixture.action(ordinal, true);
            let disjoint = fixture.action(ordinal, false);
            assert_eq!(shared.len(), disjoint.len());
            for (encoded, seen) in [(shared, &mut shared_refs), (disjoint, &mut disjoint_refs)] {
                let action = WireAction::decode(encoded.as_slice())?;
                assert_eq!(action.exit_code, ordinal as i32);
                for digest in [action.stdout_digest.unwrap(), action.stderr_digest.unwrap()] {
                    assert_eq!(digest.size_bytes, BLOCK as i64);
                    seen.insert(digest.hash);
                }
            }
        }
        assert_eq!((shared_refs.len(), disjoint_refs.len()), (2, 64));
        assert!(shared_refs.is_subset(&disjoint_refs));
        Ok(())
    }

    #[test]
    fn reads_final_proc_io_after_a_short_child_exits() -> Result<()> {
        let scratch = Scratch::new()?;
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "printf 'final child output'"]);
        let (output, report) = cutover(cmd, &scratch)?;
        assert_eq!(output, "final child output");
        assert!(report["io"]["wchar"].as_u64().unwrap() >= output.len() as u64);
        assert!(report["io"]["syscw"].as_u64().unwrap() > 0);
        Ok(())
    }
}
