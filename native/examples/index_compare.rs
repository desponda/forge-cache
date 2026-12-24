#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("index_compare requires Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    experiment::run();
}

#[cfg(target_os = "linux")]
mod experiment {
    use forge_storage::{
        cas::Cas,
        segment::{Location, Segment},
        split,
    };
    use sha2::{Digest, Sha256};
    use std::{collections::HashMap, fs, hint::black_box, mem::size_of, time::Instant};
    type Key = [u8; 32];
    fn trial(n: u64, data: &[u8], key: Key, run: impl Fn(&Key) -> Vec<u8>) -> u128 {
        let get = || {
            let got = run(black_box(&key));
            assert_eq!(got.as_slice(), data);
        };
        for _ in 0..n / 16 {
            get();
        }
        let start = Instant::now();
        for _ in 0..n {
            get();
        }
        start.elapsed().as_nanos() / n as u128
    }
    pub fn run() {
        eprintln!(
            "loc={} tuple={} map={}",
            size_of::<Location>(),
            size_of::<(Key, Location)>(),
            size_of::<HashMap<Key, Location>>()
        );
        for (len, n) in [(4096, 32768), (61440, 4096)] {
            let mut state = 42u32;
            let data: Vec<_> = (0..len)
                .map(|_| {
                    state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                    (state >> 24) as u8
                })
                .collect();
            assert_eq!(split(&data).count(), 1);
            let key: Key = Sha256::digest(&data).into();
            let root =
                std::env::temp_dir().join(format!("index-bench-{}-{len}", std::process::id()));
            fs::create_dir(&root).unwrap();
            {
                let mut db = Cas::open(&root, 1 << 24, 10, 500).unwrap();
                db.put(key, &data).unwrap();
                assert_eq!(db.get(key).unwrap().unwrap(), data);
            }
            let loc = Location {
                offset: 0,
                len: len as u32,
                digest: key,
            };
            let map: HashMap<Key, Location> = HashMap::from([(key, loc)]);
            for round in 0..5 {
                let mut order = ["sqlite", "ram"];
                if round % 2 == 1 {
                    order.reverse();
                }
                for v in order {
                    let t = if v == "sqlite" {
                        let db = Cas::open(&root, 1 << 24, 10, 500).unwrap();
                        trial(n, &data, key, |k| db.get(*k).unwrap().unwrap())
                    } else {
                        let seg = Segment::open(&root.join("payload.seg"), 1 << 24).unwrap();
                        trial(n, &data, key, |k| {
                            let loc = map.get(k).unwrap();
                            assert_eq!(&loc.digest, k);
                            assert_eq!(loc.len as usize, len);
                            seg.read(loc).unwrap()
                        })
                    };
                    println!("{len} {round} {v} {t}");
                }
            }
            fs::remove_dir_all(root).unwrap();
        }
    }
}
