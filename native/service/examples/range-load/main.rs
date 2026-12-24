//! Paired Store range-read benchmark with a Linux process I/O sample.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "../../../tests/support/cas_dir.rs"]
mod cas_dir;

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    bench::run()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other(
        "range-load requires Linux and /proc/self/io",
    ))
}

#[cfg(any(target_os = "linux", test))]
mod workload {
    use sha2::{Digest, Sha256};
    use std::{collections::HashSet, io, ops::Range};

    pub const OBJECT_BYTES: usize = 16 << 20;
    pub const RANGE_BYTES: usize = 4096;
    pub const REQUESTS: usize = 4096;
    pub const DATA_SEED: u32 = 42;
    pub const OFFSET_SEED: u32 = 0x8be3_f307;
    pub const TRACE_SHA256: &str =
        "9c197dd33c55ea27c3a70c4e26c92cb4046ffc3681448a8f194ed94cd0e720b5";

    pub type Key = [u8; 32];

    pub struct Request {
        pub start: usize,
        pub forced_crossing: bool,
    }

    impl Request {
        pub fn range(&self) -> Range<usize> {
            self.start..self.start + RANGE_BYTES
        }
    }

    pub struct Fixture {
        pub bytes: Vec<u8>,
        pub key: Key,
        pub requests: Vec<Request>,
        pub chunk_ends: Vec<usize>,
    }

    impl Fixture {
        pub fn new() -> io::Result<Self> {
            let mut bytes = Vec::with_capacity(OBJECT_BYTES);
            let mut data_state = DATA_SEED;
            for _ in 0..OBJECT_BYTES / 4 {
                bytes.extend_from_slice(&next(&mut data_state).to_le_bytes());
            }
            let key = Sha256::digest(&bytes).into();
            let mut end = 0;
            let chunk_ends: Vec<_> = forge_storage::split(&bytes)
                .map(|chunk| {
                    end += chunk.len();
                    end
                })
                .collect();
            let boundaries: Vec<_> = chunk_ends
                .iter()
                .copied()
                .filter(|end| (RANGE_BYTES..=OBJECT_BYTES - RANGE_BYTES).contains(end))
                .collect();
            if boundaries.is_empty() {
                return Err(io::Error::other(
                    "fixture has no eligible interior CDC boundary",
                ));
            }

            let mut offset_state = OFFSET_SEED;
            let mut seen = HashSet::with_capacity(REQUESTS);
            let mut requests = Vec::with_capacity(REQUESTS);
            for i in 0..REQUESTS {
                let forced_crossing = i % 2 == 1;
                let start = (0..32)
                    .find_map(|_| {
                        let start = if forced_crossing {
                            let boundary =
                                boundaries[next(&mut offset_state) as usize % boundaries.len()];
                            boundary - (1 + next(&mut offset_state) as usize % (RANGE_BYTES - 1))
                        } else {
                            next(&mut offset_state) as usize % (OBJECT_BYTES - RANGE_BYTES + 1)
                        };
                        seen.insert(start).then_some(start)
                    })
                    .ok_or_else(|| {
                        io::Error::other("failed to generate a distinct range offset")
                    })?;
                requests.push(Request {
                    start,
                    forced_crossing,
                });
            }
            Ok(Self {
                bytes,
                key,
                requests,
                chunk_ends,
            })
        }

        pub fn crosses_boundary(&self, request: &Request) -> bool {
            let range = request.range();
            let first = self.chunk_ends.partition_point(|&end| end <= range.start);
            self.chunk_ends[first] < range.end
        }

        pub fn trace_hash(&self) -> String {
            let mut hash = Sha256::new();
            hash.update(b"range-load-v1\0");
            hash.update(self.key);
            for request in &self.requests {
                hash.update((request.start as u64).to_le_bytes());
                hash.update((request.range().end as u64).to_le_bytes());
                hash.update([u8::from(request.forced_crossing)]);
            }
            format!("{:x}", hash.finalize())
        }
    }

    fn next(state: &mut u32) -> u32 {
        *state ^= *state << 13;
        *state ^= *state >> 17;
        *state ^= *state << 5;
        *state
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn trace_has_distinct_offsets_and_half_cross_real_cdc_boundaries() {
            let fixture = Fixture::new().unwrap();
            assert_eq!(fixture.bytes.len(), OBJECT_BYTES);
            assert_eq!(fixture.requests.len(), REQUESTS);
            assert_eq!(fixture.chunk_ends.last(), Some(&OBJECT_BYTES));
            let ranges: HashSet<_> = fixture.requests.iter().map(Request::range).collect();
            assert_eq!(ranges.len(), REQUESTS);
            assert!(
                ranges
                    .iter()
                    .all(|range| range.len() == RANGE_BYTES && range.end <= OBJECT_BYTES)
            );
            let forced: Vec<_> = fixture
                .requests
                .iter()
                .filter(|r| r.forced_crossing)
                .collect();
            assert_eq!(forced.len(), REQUESTS / 2);
            assert!(forced.iter().all(|r| fixture.crosses_boundary(r)));
            assert_eq!(fixture.chunk_ends.len(), 202);
            assert_eq!(
                format!("{:x}", Sha256::digest(&fixture.bytes)),
                "9d78f2a3a16df5d8c1b7a411a3abee2cf76b48e699a96c7ef02824eaf9b7b769"
            );
            assert_eq!(fixture.trace_hash(), TRACE_SHA256);
        }
    }
}

#[cfg(any(target_os = "linux", test))]
mod proc_io {
    use std::io;
    #[cfg(target_os = "linux")]
    use std::{fs::File, io::Read};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Counts {
        pub rchar: u64,
        pub syscr: u64,
    }

    impl Counts {
        fn minus(self, earlier: Self) -> io::Result<Self> {
            let invalid = || {
                io::Error::other("process I/O counters regressed or sample adjustment underflowed")
            };
            Ok(Self {
                rchar: self.rchar.checked_sub(earlier.rchar).ok_or_else(invalid)?,
                syscr: self.syscr.checked_sub(earlier.syscr).ok_or_else(invalid)?,
            })
        }
    }

    pub struct Sample {
        counts: Counts,
        bytes: u64,
    }

    impl Sample {
        fn parse(text: &str) -> io::Result<Self> {
            fn field(text: &str, name: &str) -> io::Result<u64> {
                let mut lines = text.lines().filter_map(|line| line.strip_prefix(name));
                let value = lines.next().and_then(|line| line.trim().parse().ok());
                match (value, lines.next()) {
                    (Some(value), None) => Ok(value),
                    _ => Err(io::Error::other(format!(
                        "missing, duplicate or invalid {name}"
                    ))),
                }
            }
            if !text.ends_with('\n') {
                return Err(io::Error::other("incomplete process I/O sample"));
            }
            Ok(Self {
                counts: Counts {
                    rchar: field(text, "rchar:")?,
                    syscr: field(text, "syscr:")?,
                },
                bytes: text.len() as u64,
            })
        }

        #[cfg(target_os = "linux")]
        pub fn read() -> io::Result<Self> {
            // One successful read. No second read to detect EOF.
            let mut buf = [0; 1024];
            let n = File::open("/proc/self/io")?.read(&mut buf)?;
            if n == buf.len() {
                return Err(io::Error::other("process I/O sample exceeded its limit"));
            }
            Self::parse(std::str::from_utf8(&buf[..n]).map_err(io::Error::other)?)
        }

        pub fn overhead(&self) -> Counts {
            Counts {
                rchar: self.bytes,
                syscr: 1,
            }
        }

        pub fn deltas(&self, after: &Self) -> io::Result<(Counts, Counts)> {
            let raw = after.counts.minus(self.counts)?;
            Ok((raw, raw.minus(self.overhead())?))
        }
    }

    #[cfg(target_os = "linux")]
    pub fn calibrate() -> io::Result<[u64; 3]> {
        let first = Sample::read()?;
        let mut previous = first;
        let mut measurements = [0; 3];
        for bytes in &mut measurements {
            let next = Sample::read()?;
            let (observed, _) = previous.deltas(&next)?;
            if observed != previous.overhead() {
                return Err(io::Error::other(format!(
                    "process I/O sample calibration mismatch: observed {observed:?}, expected {:?}",
                    previous.overhead()
                )));
            }
            *bytes = observed.rchar;
            previous = next;
        }
        Ok(measurements)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn subtracts_the_actual_first_sample_not_a_constant_byte_length() {
            let before = Sample::parse("rchar: 912\nsyscr: 9\n").unwrap();
            let after = Sample::parse(&format!(
                "rchar: {}\nsyscr: 12\n",
                912 + before.bytes + 4096
            ))
            .unwrap();
            let (raw, measured) = before.deltas(&after).unwrap();
            assert_eq!(
                raw,
                Counts {
                    rchar: 4096 + before.bytes,
                    syscr: 3
                }
            );
            assert_eq!(
                measured,
                Counts {
                    rchar: 4096,
                    syscr: 2
                }
            );
            assert!(after.deltas(&before).is_err());
            assert!(Sample::parse("rchar: 1\nsyscr: 2").is_err());
            assert!(Sample::parse("rchar: 1\nrchar: 2\nsyscr: 3\n").is_err());
        }
    }
}

#[cfg(target_os = "linux")]
mod bench {
    use super::{
        cas_dir,
        proc_io::{self, Counts, Sample},
        workload::{self, Fixture, OBJECT_BYTES, RANGE_BYTES, REQUESTS, Request},
    };
    use forge_service::store::Store;
    use serde_json::{Value, json};
    use std::{
        env, fs, io,
        os::unix::fs::PermissionsExt,
        time::{Duration, Instant},
    };

    const STORE_BYTES: u64 = 32 << 20;
    const WARMUP: usize = 16;
    const PHASE_LIMIT: Duration = Duration::from_secs(180);

    #[derive(Clone, Copy)]
    enum Mode {
        FullThenSlice,
        Range,
    }

    impl Mode {
        fn name(self) -> &'static str {
            match self {
                Self::FullThenSlice => "full-then-slice",
                Self::Range => "get-range",
            }
        }

        fn verify(self, store: &Store, fixture: &Fixture, request: &Request) -> io::Result<()> {
            let range = request.range();
            let got = match self {
                Self::FullThenSlice => store.get(fixture.key, OBJECT_BYTES as u64)?,
                Self::Range => store.get_range(fixture.key, OBJECT_BYTES as u64, range.clone())?,
            }
            .ok_or_else(|| io::Error::other("known fixture unexpectedly missed"))?;
            let expected = &fixture.bytes[range.clone()];
            let correct = match self {
                Self::FullThenSlice => got.len() == OBJECT_BYTES && &got[range.clone()] == expected,
                Self::Range => got == expected,
            };
            if !correct {
                return Err(io::Error::other(format!(
                    "{} returned incorrect bytes for {range:?}",
                    self.name()
                )));
            }
            Ok(())
        }
    }

    pub fn run() -> io::Result<()> {
        let args: Vec<_> = env::args().skip(1).collect();
        let pairs = match args.as_slice() {
            [] => 1,
            [count] => count
                .parse::<usize>()
                .ok()
                .filter(|n| (1..=4).contains(n))
                .ok_or_else(|| io::Error::other("usage: range-load [PAIRS=1..4]"))?,
            _ => return Err(io::Error::other("usage: range-load [PAIRS=1..4]")),
        };
        let fixture = Fixture::new()?;
        let trace_hash = fixture.trace_hash();
        if trace_hash != workload::TRACE_SHA256 {
            return Err(io::Error::other(
                "range-load-v1 trace differs from its known answer",
            ));
        }
        let crossing = fixture
            .requests
            .iter()
            .filter(|r| fixture.crosses_boundary(r))
            .count();
        let fs_type = rustix::fs::statfs(env::temp_dir())
            .ok()
            .map(|stat| stat.f_type);
        for pair in 1..=pairs {
            let mut order = [Mode::FullThenSlice, Mode::Range];
            if pair % 2 == 0 {
                order.reverse();
            }
            let first = measure(order[0], &fixture)?;
            let second = measure(order[1], &fixture)?;
            println!(
                "{}",
                json!({
                    "workload": "range-load-v1", "traceSha256": trace_hash, "pair": pair,
                    "dataSeed": workload::DATA_SEED, "offsetSeed": workload::OFFSET_SEED,
                    "objectBytes": OBJECT_BYTES, "rangeBytes": RANGE_BYTES, "requestsPerMode": REQUESTS,
                "forcedCrossings": REQUESTS / 2, "traceBoundaryCrossings": crossing,
                    "chunks": fixture.chunk_ends.len(), "fsType": fs_type,
                "arch": env::consts::ARCH, "trials": [first, second]
                })
            );
        }
        Ok(())
    }

    fn measure(mode: Mode, fixture: &Fixture) -> io::Result<Value> {
        let dir = cas_dir::Dir::new();
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700))?;
        let open = || Store::open(&dir.0, STORE_BYTES, 4, 4096);
        let mut store = open()?;
        store.put(fixture.key, &fixture.bytes)?;
        drop(store);
        let store = open()?;

        let warmup_started = Instant::now();
        for request in &fixture.requests[..WARMUP] {
            mode.verify(&store, fixture, request)?;
            check_deadline(warmup_started)?;
        }

        let mut random = Vec::with_capacity(REQUESTS / 2);
        let mut crossing = Vec::with_capacity(REQUESTS / 2);
        let mut all = Vec::with_capacity(REQUESTS);
        let calibration_before = proc_io::calibrate()?;
        let before = Sample::read()?;
        let start = Instant::now();
        for request in &fixture.requests {
            let began = Instant::now();
            mode.verify(&store, fixture, request)?;
            let ended = Instant::now();
            let latency = ended.duration_since(began).as_nanos();
            all.push(latency);
            if request.forced_crossing {
                crossing.push(latency);
            } else {
                random.push(latency);
            }
            if ended.duration_since(start) >= PHASE_LIMIT {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "range benchmark phase deadline exceeded",
                ));
            }
        }
        let elapsed = start.elapsed();
        let after = Sample::read()?;
        let calibration_after = proc_io::calibrate()?;
        let (raw, measured) = before.deltas(&after)?;
        Ok(json!({
            "mode": mode.name(), "warmupRequests": WARMUP, "verifiedRequests": all.len(),
            "elapsedNs": elapsed.as_nanos(),
            "verifiedMiBPerSecond": (REQUESTS * RANGE_BYTES) as f64 / (1 << 20) as f64 / elapsed.as_secs_f64(),
            "latencyNs": latency(&mut all), "randomLatencyNs": latency(&mut random),
            "forcedCrossingLatencyNs": latency(&mut crossing),
            "processIo": {
                "raw": counts(raw), "sampleOverhead": counts(before.overhead()), "adjusted": counts(measured),
                "calibrationBeforeRchar": calibration_before, "calibrationAfterRchar": calibration_after
            }
        }))
    }

    fn check_deadline(start: Instant) -> io::Result<()> {
        if start.elapsed() >= PHASE_LIMIT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "range benchmark warmup deadline exceeded",
            ));
        }
        Ok(())
    }

    fn counts(counts: Counts) -> Value {
        json!({"rchar": counts.rchar, "syscr": counts.syscr})
    }

    fn latency(samples: &mut [u128]) -> Value {
        samples.sort_unstable();
        let rank = |percent: usize| samples[(percent * samples.len()).div_ceil(100) - 1];
        json!({"p50": rank(50), "p95": rank(95), "p99": rank(99), "samples": samples.len()})
    }
}
