#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("admission requires Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    experiment::run();
}

#[cfg(target_os = "linux")]
mod experiment {
    // Linux, fresh stores. Seed outside the timing interval in one transaction.
    use forge_storage::cas::Cas;
    use rusqlite::{Connection, params};
    use sha2::{Digest, Sha256};
    use std::{
        fs::{self, OpenOptions},
        io::{BufWriter, Write},
        path::Path,
        time::Instant,
    };

    const SIZE: usize = 1024;
    const N: usize = 256;
    const CAP: u64 = 128 * 1024 * 1024;
    const LIMIT: u64 = 131072;

    fn fixture(i: u64) -> ([u8; 32], [u8; SIZE]) {
        let mut state = 42u32;
        let mut data = [0; SIZE];
        for byte in &mut data {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            *byte = (state >> 24) as u8;
        }
        data[..8].copy_from_slice(&i.to_le_bytes());
        (Sha256::digest(data).into(), data)
    }

    fn seed(path: &Path, count: usize) {
        drop(Cas::open(path, CAP, LIMIT, LIMIT).unwrap());
        let mut db = Connection::open(path.join("index.db")).unwrap();
        db.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;")
            .unwrap();
        let journal: String = db
            .query_row("PRAGMA journal_mode", [], |r| r.get(0))
            .unwrap();
        assert_eq!(journal, "wal");
        let mut out = BufWriter::new(
            OpenOptions::new()
                .append(true)
                .open(path.join("payload.seg"))
                .unwrap(),
        );
        let tx = db.transaction().unwrap();
        {
            let mut o = tx.prepare("INSERT INTO objects VALUES (?1,?2)").unwrap();
            let mut c = tx.prepare("INSERT INTO chunks VALUES (?1,?2,?3)").unwrap();
            let mut p = tx.prepare("INSERT INTO parts VALUES (?1,0,?1)").unwrap();
            for i in 0..count {
                let (key, data) = fixture(i as u64);
                out.write_all(&data).unwrap();
                o.execute(params![key, SIZE]).unwrap();
                c.execute(params![key, i * SIZE, SIZE]).unwrap();
                p.execute([key]).unwrap();
            }
        }
        out.flush().unwrap();
        out.get_ref().sync_all().unwrap();
        tx.commit().unwrap();
    }

    fn cpu() -> Option<u64> {
        fs::read_to_string("/proc/thread-self/schedstat")
            .ok()?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    }

    fn trial(round: usize, count: usize) {
        let root =
            std::env::temp_dir().join(format!("admit-{}-{round}-{count}", std::process::id()));
        fs::create_dir(&root).unwrap();
        seed(&root, count);
        let open = || Cas::open(&root, CAP, LIMIT, LIMIT).unwrap();
        let mut db = open();
        let inputs: Vec<_> = (0..N).map(|i| fixture(1_000_000 + i as u64)).collect();
        for (key, _) in &inputs {
            assert!(db.get(*key).unwrap().is_none());
        }
        let mut samples = Vec::with_capacity(N);
        let start = cpu();
        for (key, data) in &inputs {
            let now = Instant::now();
            db.put(*key, data).unwrap();
            samples.push(now.elapsed().as_nanos());
        }
        let cpu_ns = cpu().zip(start).map(|(end, start)| end - start);
        drop(db);
        let reopened = open();
        for (key, data) in &inputs {
            assert_eq!(reopened.get(*key).unwrap().unwrap(), data);
        }
        if count > 0 {
            for i in [0, count / 2, count - 1] {
                let (key, data) = fixture(i as u64);
                assert_eq!(reopened.get(key).unwrap().unwrap(), data);
            }
        }
        assert_eq!(
            fs::metadata(root.join("payload.seg")).unwrap().len(),
            ((count + N) * SIZE) as u64
        );
        drop(reopened);
        fs::remove_dir_all(root).unwrap();
        let mut times = samples.clone();
        times.sort_unstable();
        let q = |p: usize| times[(p * N).div_ceil(100) - 1];
        println!(
            r#"{{"round":{round},"seeded":{count},"bytes":{SIZE},"n":{N},"cpuTotalNs":{},"p50Ns":{},"p95Ns":{},"p99Ns":{},"samplesNs":{samples:?}}}"#,
            cpu_ns.map_or("null".into(), |n| n.to_string()),
            q(50),
            q(95),
            q(99)
        );
    }
    pub fn run() {
        let mut counts = [0, 4096, 65536];
        for round in 1..=3 {
            for n in counts {
                trial(round, n);
            }
            counts.rotate_left(1);
        }
    }
}
