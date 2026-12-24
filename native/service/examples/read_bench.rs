#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
// One invocation is one trial per size. Alternate revisions externally.
// Samples include the store's digest verification and an independent byte comparison.
#[cfg(target_os = "linux")]
fn main() {
    bench::measure(60 * 1024);
    bench::measure(4 * 1024 * 1024);
}

#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("read_bench requires Linux");
}

#[cfg(target_os = "linux")]
mod bench {
    use forge_service::store::Store;
    use std::fs::File;
    use std::io::Read;
    use std::time::Instant;

    const MIB: usize = 1 << 20;
    const SEED: u32 = 42;

    // One successful read per observation. Avoid read_to_string's extra EOF read.
    fn syscr() -> Option<u64> {
        let mut buf = [0; 1024];
        let n = File::open("/proc/thread-self/io")
            .ok()?
            .read(&mut buf)
            .ok()?;
        std::str::from_utf8(&buf[..n])
            .ok()?
            .lines()
            .find_map(|s| s.strip_prefix("syscr:")?.trim().parse().ok())
    }

    fn fixture(size: usize) -> ([u8; 32], Vec<u8>) {
        // Fixed SHA-256 answers computed independently from the seed-42 byte stream.
        let hex = match size {
            61440 => "f352ad845b6c82318cb9e2c75f92b76ef86c4afc67f72e4ff538e3e43c526466",
            4194304 => "4cd9999028d1fa91df9100f6c4c8697d2407fa5697482d89bad6fe924aeb29bc",
            _ => unreachable!(),
        };
        let key = std::array::from_fn(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap());
        let mut state = SEED;
        let mut bytes = vec![0; size];
        for byte in &mut bytes {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            *byte = (state >> 24) as u8;
        }
        (key, bytes)
    }

    pub fn measure(size: usize) {
        let dir = crate::cas_dir::Dir::new();
        let mut db = Store::open(&dir.0, 16 << 20, 16, 4096).unwrap();
        let (key, bytes) = fixture(size);
        db.put(key, &bytes).unwrap();
        let verify = || {
            let got = db.get(key, size as u64).unwrap().expect("unexpected miss");
            assert!(got == bytes, "incorrect bytes for {size}-byte object");
        };
        let warm = 8 * MIB / size;
        for _ in 0..warm {
            verify();
        }
        let n = 128 * MIB / size;
        let mut samples = Vec::with_capacity(n);
        let before = syscr();
        let start = Instant::now();
        for _ in 0..n {
            let call = Instant::now();
            verify();
            samples.push(call.elapsed().as_nanos());
        }
        let elapsed = start.elapsed();
        let calls = syscr()
            .zip(before)
            .and_then(|(end, begin)| end.checked_sub(begin)?.checked_sub(1))
            .map_or_else(|| "null".to_owned(), |n| n.to_string());
        samples.sort_unstable();
        let q = |p: usize| samples[(n * p).div_ceil(100) - 1];
        let rate = (size * n) as f64 / MIB as f64 / elapsed.as_secs_f64();
        println!(
            r#"{{"version":1,"seed":{SEED},"bytes":{size},"warmup":{warm},"n":{n},"insufficient":{},"elapsedNs":{},"p50Ns":{},"p95Ns":{},"p99Ns":{},"mibPerSecond":{rate:.3},"threadSyscr":{calls}}}"#,
            n < 100,
            elapsed.as_nanos(),
            q(50),
            q(95),
            q(99)
        );
    }
}
