//! Measure complete Store reads of three fixed 16 MiB manifests.

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    bench::run()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "repeat-extent requires Linux and /proc/self/io",
    ))
}

#[cfg(any(target_os = "linux", all(unix, test)))]
mod bench {
    use forge_service::store::Store;
    use forge_storage::split;
    #[cfg(target_os = "linux")]
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::fs::{self, DirBuilder};
    #[cfg(target_os = "linux")]
    use std::{fs::File, io::Read, os::unix::fs::MetadataExt};
    use std::{
        io::{self, ErrorKind},
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        time::Instant,
    };

    const CHUNK: usize = 256 << 10;
    const PARTS: usize = 64;
    const BYTES: usize = CHUNK * PARTS;
    #[cfg(target_os = "linux")]
    const WARMUP: usize = 3;
    #[cfg(target_os = "linux")]
    const SAMPLES: usize = 32;

    const CASES: [(&str, usize); 3] = [("same", 1), ("alternating", 2), ("unique", PARTS)];

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> io::Result<Self> {
            let root = std::env::temp_dir();
            for suffix in 0..64 {
                let path = root.join(format!(
                    "forge-repeat-extent-{}-{suffix}",
                    std::process::id()
                ));
                match DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Ok(Self(path)),
                    Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error),
                }
            }
            Err(io::Error::other(
                "could not create private benchmark directory",
            ))
        }

        fn open(&self) -> io::Result<Store> {
            Store::open(&self.0, BYTES as u64, 8, 128)
        }

        fn segment_bytes(&self) -> io::Result<u64> {
            Ok(fs::metadata(self.0.join("payload.v1.seg"))?.len())
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            if let Err(error) = fs::remove_dir_all(&self.0) {
                eprintln!("could not remove {}: {error}", self.0.display());
            }
        }
    }

    struct Fixture {
        name: &'static str,
        key: [u8; 32],
        bytes: Vec<u8>,
        stored: u64,
    }

    impl Fixture {
        fn new(name: &'static str, distinct: usize) -> io::Result<Self> {
            let mut bytes = vec![0; BYTES];
            for (index, block) in bytes.as_chunks_mut::<CHUNK>().0.iter_mut().enumerate() {
                block.fill(0x40 + (index % distinct) as u8);
            }
            if !split(&bytes)
                .map(|chunk| chunk.len())
                .eq(std::iter::repeat_n(CHUNK, PARTS))
            {
                return Err(io::Error::other(format!(
                    "{name}: fixture CDC boundaries changed"
                )));
            }
            Ok(Self {
                name,
                key: Sha256::digest(&bytes).into(),
                bytes,
                stored: (distinct * CHUNK) as u64,
            })
        }

        fn prepare(&self) -> io::Result<Scratch> {
            let dir = Scratch::new()?;
            dir.open()?.put(self.key, &self.bytes)?;
            if dir.segment_bytes()? != self.stored {
                return Err(io::Error::other(format!(
                    "{}: unexpected segment length",
                    self.name
                )));
            }
            Ok(dir)
        }

        fn checked_get(&self, store: &Store) -> io::Result<u128> {
            let start = Instant::now();
            let got = store.get(self.key, BYTES as u64)?;
            let elapsed = start.elapsed().as_nanos();
            if got.as_deref() != Some(self.bytes.as_slice()) {
                return Err(io::Error::other(format!(
                    "{}: read missed or returned incorrect bytes",
                    self.name
                )));
            }
            Ok(elapsed)
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Counts {
        rchar: u64,
        syscr: u64,
    }

    struct Sample {
        counts: Counts,
        bytes: u64,
    }

    impl Sample {
        fn parse(text: &str) -> io::Result<Self> {
            let field = |name: &str| {
                let mut values = text.lines().filter_map(|line| line.strip_prefix(name));
                match (
                    values.next().and_then(|n| n.trim().parse().ok()),
                    values.next(),
                ) {
                    (Some(n), None) => Ok(n),
                    _ => Err(io::Error::other(format!(
                        "invalid /proc/self/io field {name}"
                    ))),
                }
            };
            if !text.ends_with('\n') {
                return Err(io::Error::other("incomplete /proc/self/io sample"));
            }
            Ok(Self {
                counts: Counts {
                    rchar: field("rchar:")?,
                    syscr: field("syscr:")?,
                },
                bytes: text.len() as u64,
            })
        }

        #[cfg(target_os = "linux")]
        fn read() -> io::Result<Self> {
            let mut buf = [0; 1024];
            // Sample in a single read to make its overhead explicit.
            let len = File::open("/proc/self/io")?.read(&mut buf)?;
            if len == buf.len() {
                return Err(io::Error::other("oversized /proc/self/io sample"));
            }
            Self::parse(std::str::from_utf8(&buf[..len]).map_err(io::Error::other)?)
        }

        fn delta(&self, after: &Self) -> io::Result<Counts> {
            let adjusted = |end: u64, begin, overhead| {
                end.checked_sub(begin)
                    .and_then(|raw| raw.checked_sub(overhead))
                    .ok_or_else(|| {
                        io::Error::other("process I/O counters regressed or overhead underflowed")
                    })
            };
            Ok(Counts {
                rchar: adjusted(after.counts.rchar, self.counts.rchar, self.bytes)?,
                syscr: adjusted(after.counts.syscr, self.counts.syscr, 1)?,
            })
        }
    }

    #[cfg(target_os = "linux")]
    fn measure(fixture: &Fixture, store: &Store, reads: usize) -> io::Result<(Vec<u128>, Counts)> {
        let mut times = Vec::with_capacity(reads);
        let before = Sample::read()?;
        for _ in 0..reads {
            times.push(fixture.checked_get(store)?);
        }
        let after = Sample::read()?;
        Ok((times, before.delta(&after)?))
    }

    #[cfg(target_os = "linux")]
    pub fn run() -> io::Result<()> {
        let before = Sample::read()?;
        if before.delta(&Sample::read()?)? != (Counts { rchar: 0, syscr: 0 }) {
            return Err(io::Error::other(
                "process I/O sampling overhead did not calibrate",
            ));
        }
        for (name, distinct) in CASES {
            let fixture = Fixture::new(name, distinct)?;
            let dir = fixture.prepare()?;
            let store = dir.open()?;
            let (cold_times, cold) = measure(&fixture, &store, 1)?;
            for _ in 0..WARMUP {
                fixture.checked_get(&store)?;
            }
            let (mut times, warm) = measure(&fixture, &store, SAMPLES)?;
            drop(store);
            let segment = fs::metadata(dir.0.join("payload.v1.seg"))?;
            if segment.len() != fixture.stored {
                return Err(io::Error::other(format!(
                    "{name}: segment length changed during reads"
                )));
            }
            let index = fs::metadata(dir.0.join("index.v1.redb"))?;
            times.sort_unstable();
            let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1] as u64;
            println!(
                "{}",
                json!({
                    "workload": "repeat-extent-v1",
                    "pattern": name,
                    "digest": format!("{:x}", sha2::digest::Output::<Sha256>::from(fixture.key)),
                    "logical_bytes": BYTES,
                    "chunk_bytes": CHUNK,
                    "manifest_parts": PARTS,
                    "unique_parts": distinct,
                    "segment_apparent_bytes": segment.len(),
                    "segment_allocated_bytes": segment.blocks() * 512,
                    "index_apparent_bytes": index.len(),
                    "index_allocated_bytes": index.blocks() * 512,
                    "cold": {"reads": 1, "ns": cold_times[0] as u64, "rchar": cold.rchar, "syscr": cold.syscr},
                    "warmup_reads_after_cold": WARMUP,
                    "warm": {
                        "reads": SAMPLES, "p50_ns": percentile(50), "p95_ns": percentile(95),
                        "rchar": warm.rchar, "syscr": warm.syscr,
                    },
                })
            );
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn fixed_manifests_store_only_distinct_full_chunks_and_reopen_byte_exactly() {
            for ((name, distinct), expected) in
                CASES.into_iter().zip([262_144, 524_288, 16_777_216])
            {
                let fixture = Fixture::new(name, distinct).unwrap();
                let dir = fixture.prepare().unwrap();
                let store = dir.open().unwrap();
                fixture.checked_get(&store).unwrap();
                fixture.checked_get(&store).unwrap();
                assert_eq!(dir.segment_bytes().unwrap(), expected);
            }
        }

        #[test]
        fn counters_exclude_the_first_sample_using_its_actual_text_length() {
            let before = Sample::parse("rchar: 99\nsyscr: 7\n").unwrap();
            let after =
                Sample::parse(&format!("rchar: {}\nsyscr: 10\n", 99 + before.bytes + 256)).unwrap();
            assert_eq!(
                before.delta(&after).unwrap(),
                Counts {
                    rchar: 256,
                    syscr: 2
                }
            );
            assert!(after.delta(&before).is_err());
            assert!(Sample::parse("rchar: 1\nsyscr: 2").is_err());
            assert!(Sample::parse("rchar: 1\nrchar: 2\nsyscr: 3\n").is_err());
        }
    }
}
