//! Offline retention v1. Run each policy with a fresh private directory.
//! Admitted bytes are logical. Trace segment pwrite64 separately for syscall bytes.
use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, env, fs, io, path::Path};

type Key = [u8; 32];
type Queue = VecDeque<(u8, bool)>;
const SLOTS: usize = 12;
const PAYLOAD: u64 = SLOTS as u64 * 4096;

fn trace() -> [(&'static str, Vec<u8>); 3] {
    let mixed = |hot: u8, start: u8| -> Vec<u8> {
        (start..start + 12)
            .step_by(4)
            .flat_map(|b| [b, b + 2, b + 1, b + 3])
            .flat_map(|cold| [hot, hot + 1, cold])
            .collect()
    };
    [
        ("hot", mixed(0, 4)),
        ("scan", (16..28).chain([0, 1]).collect()),
        ("changed", mixed(2, 28)),
    ]
}

fn size(id: u8) -> u64 {
    if id.is_multiple_of(2) { 8192 } else { 4096 }
}

fn blob(id: u8) -> Vec<u8> {
    vec![id; size(id) as usize]
}

fn key(id: u8) -> Key {
    Sha256::digest(blob(id)).into()
}

fn action(id: u8) -> Key {
    Sha256::digest([id]).into()
}

// One synthetic action per library object, with a single direct dependency.
fn decode(result: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let Some(&id) = result.first() else {
        return Err(io::ErrorKind::InvalidData.into());
    };
    if id >= 4 || result != [id; 32] {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(vec![(key(id), size(id))])
}

fn open(dir: &Path) -> io::Result<Store> {
    // Action slack is smaller than the smallest payload allocation.
    Store::open(dir, PAYLOAD + 4 * 32, 16, 16)
}

#[derive(Default)]
struct Counts {
    hits: u64,
    hit_bytes: u64,
    admitted_bytes: u64,
    invalidations: u64,
    peak_hole_bytes: u64,
    fragmented_rejections: u64,
    evictions: u64,
    rotations: u64,
}

fn victim(queue: &mut Queue, counts: &mut Counts) -> u8 {
    // Even an entirely visited queue yields a victim after one revolution.
    for _ in 0..=queue.len() {
        let (id, visited) = queue.pop_front().expect("full store has a victim");
        if !visited {
            return id;
        }
        queue.push_back((id, false));
        counts.rotations += 1;
    }
    unreachable!()
}

fn admit(
    dir: &Path,
    mut db: Store,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<Store> {
    let data = blob(id);
    for _ in 0..=queue.len() {
        db.enable_ownership_with_actions(decode)?;
        match db.put_reusing_gap(key(id), &data) {
            Ok(()) => {
                if id < 4 {
                    db.put_action(action(id), 1, &[id; 32])?;
                }
                assert!(queue.len() < SLOTS);
                queue.push_back((id, false));
                counts.admitted_bytes += size(id);
                return Ok(db);
            }
            Err(e) if e.kind() == io::ErrorKind::StorageFull => {}
            Err(e) => return Err(e),
        }
        if db.inventory()?.summary().indexed_bytes.unwrap() + size(id) <= PAYLOAD {
            counts.fragmented_rejections += 1;
        }

        // Offline eviction requires a freshly opened, exclusive store.
        drop(db);
        db = open(dir)?;
        let old = victim(queue, counts);
        let (invalidated, _) = db.evict(key(old), decode)?.expect("resident victim");
        assert_eq!(invalidated, u64::from(old < 4));
        assert!(db.get_action(action(old), 1)?.is_none());
        assert!(db.get(key(old), size(old))?.is_none());
        counts.evictions += 1;
        counts.invalidations += invalidated;
    }
    unreachable!()
}

fn verify(db: &Store, queue: &Queue) -> io::Result<Vec<u8>> {
    let mut residents = Vec::new();
    for id in 0..40 {
        let present = queue.iter().any(|&(k, _)| k == id);
        assert_eq!(db.get(key(id), size(id))?, present.then(|| blob(id)));
        assert_eq!(
            db.get_action(action(id), 1)?,
            (present && id < 4).then(|| vec![id; 32])
        );
        if present {
            residents.push(id);
        }
    }
    assert_eq!(residents.len(), queue.len());
    let audit = db.audit(None)?;
    assert_eq!(audit.parts, residents.len() as u64);
    assert_eq!(
        audit.actions,
        residents.iter().filter(|&&id| id < 4).count() as u64
    );
    assert_eq!(audit.action_bytes, audit.actions * 32);
    Ok(residents)
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    let [_, policy, dir] = args.as_slice() else {
        panic!("expected fifo|second-chance DIR");
    };
    assert!(matches!(policy.as_str(), "fifo" | "second-chance"));
    let dir = Path::new(dir);
    assert!(fs::read_dir(dir)?.next().is_none(), "expected empty DIR");
    let mut db = open(dir)?;
    let mut queue = Queue::with_capacity(SLOTS);
    let mut digest = Sha256::new();
    let mut phases: Vec<Value> = Vec::new();
    for (phase, requests) in trace() {
        digest.update(&requests);
        let mut c = Counts::default();
        for &id in &requests {
            let found = db.get(key(id), size(id))?;
            let entry = queue.iter_mut().find(|(k, _)| *k == id);
            assert_eq!(found.is_some(), entry.is_some());
            if let Some((_, visited)) = entry {
                assert_eq!(found.unwrap(), blob(id));
                *visited = policy == "second-chance";
                c.hits += 1;
                c.hit_bytes += size(id);
            } else {
                db = admit(dir, db, id, &mut queue, &mut c)?;
            }
            let summary = *db.inventory()?.summary();
            let live = queue.iter().map(|&(k, _)| size(k)).sum::<u64>();
            assert_eq!(summary.indexed_bytes, Some(live));
            assert_eq!(
                summary.committed_end,
                fs::metadata(dir.join("payload.v1.seg"))?.len()
            );
            c.peak_hole_bytes = c.peak_hole_bytes.max(summary.committed_end - live);
        }
        phases.push(json!({
            "phase":phase, "requests":requests.len(), "hits":c.hits,
            "hit_bytes":c.hit_bytes, "admitted_bytes":c.admitted_bytes,
            "invalidations":c.invalidations, "peak_hole_bytes":c.peak_hole_bytes,
            "fragmented_rejections":c.fragmented_rejections,
            "evictions":c.evictions, "rotations":c.rotations,
        }));
    }
    drop(db);
    let residents = verify(&open(dir)?, &queue)?;
    println!(
        "{}",
        json!({
            "version":1, "policy":policy, "trace_sha256":format!("{:x}",digest.finalize()),
            "phases":phases, "residents":residents,
        })
    );
    Ok(())
}
