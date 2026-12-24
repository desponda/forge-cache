//! Linux tail reclamation benchmark. Emit one JSON line per fresh store.
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{env, fs, io, time::Instant};

const SIZE: usize = 60 * 1024;
const SURVIVORS: usize = 512;

fn blob(i: usize) -> Vec<u8> {
    let mut bytes = vec![7; SIZE];
    bytes[..4].copy_from_slice(&(i as u32).to_le_bytes());
    bytes
}

fn rchar() -> u64 {
    fs::read_to_string("/proc/self/io")
        .unwrap()
        .lines()
        .find_map(|s| s.strip_prefix("rchar: ")?.parse().ok())
        .unwrap()
}

fn measure<T>(f: impl FnOnce() -> io::Result<T>) -> io::Result<(T, Value)> {
    let before = rchar();
    let started = Instant::now();
    let ret = f()?;
    let ns = started.elapsed().as_nanos() as u64;
    let delta = rchar() - before;
    Ok((ret, json!({"ns":ns,"rchar":delta})))
}

fn trial(keys: &[[u8; 32]], pair: usize, n: usize, tracked: bool) -> io::Result<()> {
    let tmp = cas_dir::Dir::new();
    let dir = &tmp.0;
    let victim_key = keys[SURVIVORS];
    let open = || Store::open(dir, ((n + 1) * SIZE) as u64, 1024, 2048);
    let len = || fs::metadata(dir.join("payload.v1.seg")).unwrap().len() as usize;
    let mut db = open()?;
    for first in (0..n).step_by(48) {
        let batch: Vec<_> = (first..n.min(first + 48))
            .map(|i| (keys[i], blob(i)))
            .collect();
        let items: Vec<_> = batch.iter().map(|(k, v)| (*k, v.as_slice())).collect();
        let results = db.put_batch(&items)?;
        assert_eq!(results.len(), items.len());
        for r in results {
            r?
        }
    }
    drop(db);
    let mut db = open()?;
    assert_eq!(len(), n * SIZE);
    let setup = if tracked {
        measure(|| db.enable_ownership_with_actions(|_| unreachable!()))?.1
    } else {
        Value::Null
    };
    let victim = blob(SURVIVORS);
    let mut cycles = Vec::with_capacity(5);
    for _ in 0..5 {
        let (_, append) = measure(|| db.put(victim_key, &victim))?;
        assert_eq!(len(), (n + 1) * SIZE);
        let (released, evict) = measure(|| {
            if tracked {
                db.evict_tail(victim_key, 1)
            } else {
                db.evict(victim_key, |_| unreachable!()).map(|entry| {
                    entry.map(|(actions, bytes)| {
                        assert_eq!(actions, 0);
                        bytes
                    })
                })
            }
        })?;
        assert_eq!(released, Some(SIZE as u64));
        assert_eq!(len(), n * SIZE);
        assert!(db.get(victim_key, SIZE as u64)?.is_none());
        cycles.push(json!({"append":append,"evict":evict}));
    }
    drop(db);
    let db = open()?;
    assert_eq!(len(), n * SIZE);
    assert!(db.get(victim_key, SIZE as u64)?.is_none());
    for (i, &key) in keys[..n].iter().enumerate() {
        assert!(db.get(key, SIZE as u64)?.is_some_and(|v| v == blob(i)));
    }
    let report = db.audit(None)?;
    assert_eq!(report.parts, n as u64);
    assert_eq!(report.end, (n * SIZE) as u64);
    assert_eq!(report.actions, 0);
    println!(
        "{}",
        json!({
            "version": 1, "pair": pair, "survivors": n, "tracked": tracked,
            "setup": setup, "cycles": cycles, "verified": n, "reclaimedPerCycle": SIZE
        })
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let pairs: usize = env::args().nth(1).map_or(1, |s| s.parse().unwrap());
    assert!((1..=16).contains(&pairs));
    let keys: Vec<[u8; 32]> = (0..=SURVIVORS)
        .map(|i| Sha256::digest(blob(i)).into())
        .collect();
    // SHA-256 of the concatenated binary digests, independently generated with hashlib.
    assert_eq!(
        format!("{:x}", Sha256::digest(keys.as_flattened())),
        "ab8780b8101663a7674bd82b12232a0d41ecec332374f60671f46dd5b643df17"
    );
    let (_, probe) = measure(|| Ok(()))?;
    eprintln!("no-op probe {probe}");
    for pair in 1..=pairs {
        for n in if pair % 2 == 1 {
            [1, SURVIVORS]
        } else {
            [SURVIVORS, 1]
        } {
            for tracked in [pair % 2 == 0, pair % 2 == 1] {
                trial(&keys, pair, n, tracked)?;
            }
        }
    }
    Ok(())
}
