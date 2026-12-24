//! Measure cold Store range reads in freshly executed, read-only workers.
#![forbid(unsafe_code)]
use forge_service::store::Store;
use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::BTreeMap,
    env, fs,
    hint::black_box,
    io::{self, BufRead, Read, Write},
    ops::Range,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Key = [u8; 32];
const OBJECT: usize = 16 << 20;
const CHUNK: usize = 256 << 10;
const SLICE: usize = 4 << 10;
const OBJECTS: usize = 4;
const SEED: u64 = 0x4da5_f907_31cb_d924;
const LIMIT: Duration = Duration::from_secs(15);
const REAP: Duration = Duration::from_millis(500);
const POLL: Duration = Duration::from_millis(2);
const OUTPUT_LIMIT: usize = 4096;
const IO_FIELDS: [&str; 7] = [
    "rchar",
    "wchar",
    "syscr",
    "syscw",
    "read_bytes",
    "write_bytes",
    "cancelled_write_bytes",
];

#[derive(Clone, Copy)]
enum Pattern {
    Random,
    Repeated,
}

impl Pattern {
    fn name(self) -> &'static str {
        match self {
            Self::Random => "random",
            Self::Repeated => "repeated",
        }
    }

    fn parse(name: &str) -> Result<Self> {
        match name {
            "random" => Ok(Self::Random),
            "repeated" => Ok(Self::Repeated),
            _ => Err("invalid fixture pattern".into()),
        }
    }

    fn word(self, id: usize, index: usize) -> [u8; 8] {
        match self {
            Self::Repeated if index == OBJECT / 8 - 1 => (id as u64).to_le_bytes(),
            Self::Repeated => [7; 8],
            Self::Random => {
                // Counter-based SplitMix64 so the worker can compute any slice
                // independently without allocating or reading a full object.
                let mut x = (SEED ^ ((id as u64) << 32))
                    .wrapping_add((index as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
                x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                (x ^ (x >> 31)).to_le_bytes()
            }
        }
    }

    fn bytes(self, id: usize, range: Range<usize>) -> Vec<u8> {
        let mut out = Vec::with_capacity(range.len());
        for index in range.start / 8..range.end.div_ceil(8) {
            let base = index * 8;
            let word = self.word(id, index);
            out.extend_from_slice(
                &word[range.start.saturating_sub(base)..(range.end - base).min(8)],
            );
        }
        out
    }
}

fn slice(id: usize) -> Range<usize> {
    let start = (5 + 11 * id) * CHUNK - 17;
    start..start + SLICE
}

struct Scratch {
    path: PathBuf,
    preserve: Cell<bool>,
}

impl Scratch {
    fn new() -> Result<Self> {
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = env::temp_dir().join(format!("forge-cold-rss-{}-{nonce}", std::process::id()));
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
            eprintln!("worker did not reap, preserving {}", self.path.display());
        } else if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!("fixture cleanup failed: {error}");
        }
    }
}

struct Worker<'a> {
    child: Child,
    scratch: &'a Scratch,
}

impl Drop for Worker<'_> {
    fn drop(&mut self) {
        if self.child.try_wait().is_ok_and(|status| status.is_some()) {
            return;
        }
        let _ = self.child.kill();
        let deadline = Instant::now() + REAP;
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

fn open(path: &Path) -> io::Result<Store> {
    Store::open(path, 80 << 20, 8, 8192)
}

fn seed(root: &Path, pattern: Pattern) -> Result<Value> {
    let store_dir = root.join(pattern.name());
    fs::create_dir(&store_dir)?;
    let mut store = open(&store_dir)?;
    let mut keys = Vec::with_capacity(OBJECTS * 32);
    let mut distinct = std::collections::HashSet::new();
    let mut parts = Vec::with_capacity(OBJECTS);
    for id in 0..OBJECTS {
        let bytes = pattern.bytes(id, 0..OBJECT);
        let key: Key = Sha256::digest(&bytes).into();
        let mut count = 0;
        for chunk in forge_storage::split(&bytes) {
            count += 1;
            let hash: Key = Sha256::digest(chunk).into();
            let new = distinct.insert(hash);
            match pattern {
                Pattern::Random => assert!(new, "random fixture repeated a chunk"),
                Pattern::Repeated => assert_eq!(chunk.len(), CHUNK),
            }
        }
        assert!(count > 1, "fixture must be multi-chunk");
        parts.push(count);
        store.put(key, &bytes)?;
        keys.extend(key);
    }
    if matches!(pattern, Pattern::Repeated) {
        assert_eq!(distinct.len(), OBJECTS + 1);
    }
    fs::write(root.join(format!("{}.keys", pattern.name())), &keys)?;
    Ok(
        json!({"pattern": pattern.name(), "keys_sha256": format!("{:x}", Sha256::digest(&keys)), "parts_per_object": parts, "distinct_chunks": distinct.len()}),
    )
}

fn worker(root: &Path, pattern: Pattern, count: usize) -> Result<()> {
    if !matches!(count, 1 | OBJECTS) {
        return Err("invalid retained slice count".into());
    }
    let mut keys = [0; OBJECTS * 32];
    fs::File::open(root.join(format!("{}.keys", pattern.name())))?.read_exact(&mut keys)?;
    let store = open(&root.join(pattern.name()))?;
    let expected: Vec<_> = (0..count).map(|id| pattern.bytes(id, slice(id))).collect();
    let mut retained = Vec::with_capacity(count);
    let mut times = Vec::with_capacity(count);
    let mut control = io::stdin().lock();
    let mut output = io::stdout().lock();
    writeln!(output, "ready")?;
    output.flush()?;
    let mut byte = [0];
    control.read_exact(&mut byte)?;
    if byte != *b"g" {
        return Err("invalid worker start signal".into());
    }
    for (id, &key) in keys.as_chunks::<32>().0[..count].iter().enumerate() {
        let range = slice(id);
        let start = Instant::now();
        let data = store
            .get_range(key, OBJECT as u64, range)?
            .ok_or("missing fixture object")?;
        times.push(start.elapsed().as_nanos() as u64);
        retained.push(data);
    }
    for (id, (actual, expected)) in retained.iter().zip(expected).enumerate() {
        if actual != &expected {
            return Err(format!("incorrect range bytes for object {id}").into());
        }
    }
    let capacities: Vec<_> = retained.iter().map(Vec::capacity).collect();
    writeln!(
        output,
        "{}",
        json!({
            "read_ns": times, "range_start_bytes": (0..count).map(|id| slice(id).start).collect::<Vec<_>>(),
            "returned_bytes": count * SLICE, "required_authenticated_logical_bytes": count * OBJECT,
            "total_read_ns": times.iter().sum::<u64>(),
            "capacities_bytes": capacities, "total_retained_capacity_bytes": capacities.iter().sum::<usize>(),
        })
    )?;
    output.flush()?;
    control.read_exact(&mut byte)?;
    if byte != *b"q" {
        return Err("invalid worker release signal".into());
    }
    black_box(&retained);
    Ok(())
}

fn receive(pipe: &mut impl BufRead, deadline: Instant) -> Result<String> {
    let mut bytes = Vec::new();
    while Instant::now() < deadline {
        match pipe.fill_buf() {
            Ok([]) => return Err("worker exited before sending a report".into()),
            Ok(buf) => {
                let newline = buf.iter().position(|&byte| byte == b'\n');
                let used = newline.map_or(buf.len(), |n| n + 1);
                if bytes.len() + used > OUTPUT_LIMIT {
                    return Err("worker output exceeded 4 KiB".into());
                }
                bytes.extend_from_slice(&buf[..used]);
                pipe.consume(used);
                if newline.is_some() {
                    return Ok(String::from_utf8(bytes)?);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(POLL),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err("worker deadline expired while waiting for its report".into())
}

fn field(text: &str, name: &str) -> Result<u64> {
    Ok(text
        .lines()
        .find_map(|line| line.strip_prefix(name))
        .and_then(|line| line.split_ascii_whitespace().next())
        .ok_or_else(|| format!("missing procfs field {name}"))?
        .parse()?)
}

struct Sample {
    rss: u64,
    high_water: u64,
    io: [u64; IO_FIELDS.len()],
}

impl Sample {
    fn read(pid: u32) -> Result<Self> {
        let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
        let io = fs::read_to_string(format!("/proc/{pid}/io"))?;
        let mut counters = [0; IO_FIELDS.len()];
        for (value, name) in counters.iter_mut().zip(IO_FIELDS) {
            *value = field(&io, &format!("{name}:"))?;
        }
        Ok(Self {
            rss: field(&status, "VmRSS:")?,
            high_water: field(&status, "VmHWM:")?,
            io: counters,
        })
    }

    fn report(&self, after: &Self) -> Result<Value> {
        let mut delta = BTreeMap::new();
        for (name, (start, end)) in IO_FIELDS.into_iter().zip(self.io.into_iter().zip(after.io)) {
            delta.insert(
                name,
                end.checked_sub(start).ok_or("procfs counter regressed")?,
            );
        }
        Ok(json!({
            "rss_before_kib": self.rss, "rss_retained_kib": after.rss,
            "hwm_before_kib": self.high_water, "hwm_after_kib": after.high_water,
            "raw_io_delta": delta,
        }))
    }
}

fn trial(
    binary: &Path,
    scratch: &Scratch,
    pattern: Pattern,
    count: usize,
) -> Result<(Value, Value)> {
    let deadline = Instant::now() + LIMIT;
    let child = Command::new(binary)
        .arg("--child")
        .arg(&scratch.path)
        .arg(pattern.name())
        .arg(count.to_string())
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut worker = Worker { child, scratch };
    let mut input = worker.child.stdin.take().expect("piped stdin");
    let output = worker.child.stdout.take().expect("piped stdout");
    fcntl_setfl(&output, fcntl_getfl(&output)? | OFlags::NONBLOCK)?;
    let mut output = io::BufReader::new(output);
    if receive(&mut output, deadline)? != "ready\n" {
        return Err("unexpected worker readiness marker".into());
    }
    let pid = worker.child.id();
    let before = Sample::read(pid)?;
    input.write_all(b"g")?;
    let read = receive(&mut output, deadline)?;
    let after = Sample::read(pid)?;
    let measurement = before.report(&after)?;
    input.write_all(b"q")?;
    while Instant::now() < deadline {
        if let Some(status) = worker.child.try_wait()? {
            if !status.success() {
                return Err(format!("worker exited {status}").into());
            }
            return Ok((serde_json::from_str(&read)?, measurement));
        }
        thread::sleep(POLL);
    }
    Err("worker deadline expired while reaping".into())
}

fn executable(path: &Path) -> Result<(PathBuf, String)> {
    let path = path.canonicalize()?;
    if !path.metadata()?.is_file() {
        return Err("expected a regular cold-rss executable".into());
    }
    let mut hash = Sha256::new();
    io::copy(&mut fs::File::open(&path)?, &mut hash)?;
    Ok((path, format!("{:x}", hash.finalize())))
}

fn main() -> Result<()> {
    let usage = "usage: cold-rss [--compare COLD_RSS_EXECUTABLE] [--quick]";
    let mut args = env::args_os().skip(1).peekable();
    if args.peek().is_some_and(|arg| arg == "--child") {
        args.next();
        let root = args.next().ok_or("missing child root")?;
        let pattern = args
            .next()
            .and_then(|arg| arg.into_string().ok())
            .ok_or("missing child pattern")?;
        let count = args
            .next()
            .and_then(|arg| arg.into_string().ok())
            .ok_or("missing child count")?
            .parse()?;
        if args.next().is_some() {
            return Err("unexpected child arguments".into());
        }
        return worker(Path::new(&root), Pattern::parse(&pattern)?, count);
    }
    let mut compare = None;
    let mut quick = false;
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--compare") if compare.is_none() => compare = Some(args.next().ok_or(usage)?),
            Some("--quick") if !quick => quick = true,
            _ => return Err(usage.into()),
        }
    }
    let mut binaries = vec![executable(&env::current_exe()?)?];
    if let Some(path) = compare {
        binaries.push(executable(Path::new(&path))?);
    }
    let scratch = Scratch::new()?;
    let fixtures = [
        seed(&scratch.path, Pattern::Random)?,
        seed(&scratch.path, Pattern::Repeated)?,
    ];
    let trials = if quick { 1 } else { 5 };
    println!(
        "{}",
        json!({
            "type": "workload", "version": "cold-rss-v1", "trials": trials,
            "seed": format!("0x{SEED:016x}"), "object_bytes": OBJECT, "range_bytes": SLICE,
            "fixtures": fixtures, "arch": env::consts::ARCH,
            "kernel": fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
            "fs_type": rustix::fs::statfs(&scratch.path)?.f_type,
            "binary_sha256": binaries.iter().map(|(_, hash)| hash).collect::<Vec<_>>(),
        })
    );
    for pair in 0..trials {
        let patterns = if pair % 2 == 0 {
            [Pattern::Random, Pattern::Repeated]
        } else {
            [Pattern::Repeated, Pattern::Random]
        };
        for count in [1, OBJECTS] {
            for pattern in patterns {
                for index in 0..binaries.len() {
                    let slot = (index + pair) % binaries.len();
                    let (binary, hash) = &binaries[slot];
                    let (read, process) = trial(binary, &scratch, pattern, count)?;
                    println!(
                        "{}",
                        json!({
                            "type": "trial", "pair": pair + 1, "pattern": pattern.name(), "retained_slices": count,
                            "binary_slot": slot, "binary_sha256": hash, "read": read, "process": process,
                        })
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::FileExt;

    #[test]
    fn fixture_counter_bytes_are_random_access() {
        for pattern in [Pattern::Random, Pattern::Repeated] {
            let boundary = slice(0);
            let surrounding = boundary.start - 5..boundary.end + 3;
            let block = pattern.bytes(0, surrounding.clone());
            assert_eq!(pattern.bytes(0, boundary.clone()), block[5..5 + SLICE]);
            assert_eq!(boundary.start / CHUNK + 1, (boundary.end - 1) / CHUNK);
            assert_ne!(
                pattern.bytes(0, OBJECT - 8..OBJECT),
                pattern.bytes(1, OBJECT - 8..OBJECT)
            );
        }
    }

    #[test]
    fn cold_nonempty_and_empty_ranges_authenticate_an_untouched_chunk() -> Result<()> {
        let scratch = Scratch::new()?;
        let bytes = [vec![7; CHUNK], vec![8; CHUNK]].concat();
        let key: Key = Sha256::digest(&bytes).into();
        let mut store = open(&scratch.path)?;
        store.put(key, &bytes)?;
        drop(store);
        let path = scratch.path.join("payload.v1.seg");
        let segment = fs::OpenOptions::new().read(true).write(true).open(path)?;
        let end = segment.metadata()?.len();
        assert_eq!(end, bytes.len() as u64);
        let mut byte = [0];
        segment.read_exact_at(&mut byte, end - 1)?;
        assert_eq!(byte, [8]);
        segment.write_all_at(&[9], end - 1)?;
        segment.sync_all()?;
        drop(segment);
        for range in [0..SLICE, SLICE..SLICE] {
            let store = open(&scratch.path)?;
            let error = store.get_range(key, bytes.len() as u64, range).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }
        Ok(())
    }
}
