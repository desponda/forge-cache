//! Offline retention v1 and shared-chunk v2. Run each policy with a fresh private directory.
//! Admitted bytes are logical. Trace segment pwrite64 separately for syscall bytes.
use forge_service::store::Store;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::VecDeque, env, fs, io, path::Path, sync::LazyLock};

type Key = [u8; 32];
type Decoder = fn(&[u8]) -> io::Result<Vec<(Key, u64)>>;
type Queue = VecDeque<(u8, bool)>;
const BLOCK: u64 = 256 << 10;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Unique,
    Shared,
}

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

impl Layout {
    fn capacity(self) -> (usize, u64) {
        match self {
            Self::Unique => (12, 12 * 4096),
            Self::Shared => (16, 16 * BLOCK),
        }
    }

    fn open(self, dir: &Path) -> io::Result<Store> {
        // Action slack is smaller than the smallest payload allocation.
        let (_, payload) = self.capacity();
        match self {
            Self::Unique => Store::open(dir, payload + 4 * 32, 16, 16),
            Self::Shared => Store::open(dir, payload + 8 * 32, 32, 64),
        }
    }

    fn parts(self, id: u8) -> u64 {
        match self {
            Self::Unique => 1,
            Self::Shared => 2 + u64::from(id.is_multiple_of(2)),
        }
    }

    fn size(self, id: u8) -> u64 {
        match self {
            Self::Unique if id.is_multiple_of(2) => 8192,
            Self::Unique => 4096,
            Self::Shared => self.parts(id) * BLOCK,
        }
    }

    fn blob(self, id: u8) -> Vec<u8> {
        if self == Self::Unique {
            return vec![id; self.size(id) as usize];
        }
        let mut data = Vec::with_capacity(self.size(id) as usize);
        for byte in [id % 4, id + 16, id + 64]
            .into_iter()
            .take(self.parts(id) as usize)
        {
            data.extend(std::iter::repeat_n(byte, BLOCK as usize));
        }
        assert!(forge_storage::split(&data).eq(data.chunks(BLOCK as usize)));
        data
    }

    fn key(self, id: u8) -> Key {
        // Ownership audits decode every action. Hash each large fixture only once.
        static KEYS: LazyLock<[Key; 40]> = LazyLock::new(|| {
            std::array::from_fn(|i| Sha256::digest(Layout::Shared.blob(i as u8)).into())
        });
        match self {
            Self::Unique => Sha256::digest(self.blob(id)).into(),
            Self::Shared => KEYS[id as usize],
        }
    }

    fn decoder(self) -> Decoder {
        match self {
            Self::Unique => |result| decode(Self::Unique, result),
            Self::Shared => |result| decode(Self::Shared, result),
        }
    }

    fn fanout(self, id: u8) -> u8 {
        match self {
            _ if id >= 4 => 0,
            Self::Unique => 1,
            Self::Shared => [3, 1, 1, 3][id as usize],
        }
    }

    // Only the first block can be shared. Recompute after each eviction,
    // which might have removed the last owner of the requested prefix.
    fn missing(self, queue: &Queue, id: u8) -> u64 {
        if self == Self::Shared && queue.iter().any(|&(other, _)| other % 4 == id % 4) {
            self.size(id) - BLOCK
        } else {
            self.size(id)
        }
    }

    fn live(self, queue: &Queue) -> u64 {
        let mut seen = [false; 4];
        let mut bytes = 0;
        for &(id, _) in queue {
            bytes += self.size(id);
            let prefix = id as usize % 4;
            if self == Self::Shared && seen[prefix] {
                bytes -= BLOCK;
            }
            seen[prefix] = true;
        }
        bytes
    }
}

fn action(id: u8, index: u8) -> Key {
    Sha256::digest([id + 40 * index]).into()
}

// Each synthetic result identifies one direct output by fixture ID.
fn decode(layout: Layout, result: &[u8]) -> io::Result<Vec<(Key, u64)>> {
    let Some(&id) = result.first() else {
        return Err(io::ErrorKind::InvalidData.into());
    };
    if id >= 4 || result != [id; 32] {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(vec![(layout.key(id), layout.size(id))])
}

#[derive(Default)]
struct Counts {
    hits: u64,
    hit_bytes: u64,
    admitted_bytes: u64,
    new_chunk_bytes: u64,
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
    layout: Layout,
    dir: &Path,
    mut db: Store,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<Store> {
    let data = layout.blob(id);
    let (slots, payload) = layout.capacity();
    let decoder = layout.decoder();
    for _ in 0..=queue.len() {
        db.enable_ownership_with_actions(decoder)?;
        let live = layout.live(queue);
        let missing = layout.missing(queue, id);
        assert_eq!(db.inventory()?.summary().indexed_bytes, Some(live));
        match db.put_reusing_gap(layout.key(id), &data) {
            Ok(()) => {
                assert_eq!(
                    db.inventory()?.summary().indexed_bytes,
                    Some(live + missing)
                );
                for i in 0..layout.fanout(id) {
                    db.put_action(action(id, i), 1, &[id; 32])?;
                }
                assert!(queue.len() < slots);
                queue.push_back((id, false));
                counts.admitted_bytes += layout.size(id);
                counts.new_chunk_bytes += missing;
                return Ok(db);
            }
            Err(e) if e.kind() == io::ErrorKind::StorageFull => {}
            Err(e) => return Err(e),
        }
        if live + missing <= payload {
            counts.fragmented_rejections += 1;
        }

        // Offline eviction requires a freshly opened, exclusive store.
        drop(db);
        db = layout.open(dir)?;
        let old = victim(queue, counts);
        let (invalidated, _) = db
            .evict(layout.key(old), decoder)?
            .expect("resident victim");
        assert_eq!(invalidated, u64::from(layout.fanout(old)));
        for i in 0..layout.fanout(old).max(1) {
            assert!(db.get_action(action(old, i), 1)?.is_none());
        }
        assert!(db.get(layout.key(old), layout.size(old))?.is_none());
        counts.evictions += 1;
        counts.invalidations += invalidated;
    }
    unreachable!()
}

fn verify(layout: Layout, mut db: Store, queue: &Queue) -> io::Result<Vec<u8>> {
    db.enable_ownership_with_actions(layout.decoder())?;
    let mut residents = Vec::new();
    for id in 0..40 {
        let present = queue.iter().any(|&(k, _)| k == id);
        let found = db.get(layout.key(id), layout.size(id))?;
        assert!(found == present.then(|| layout.blob(id)), "blob {id}");
        let fanout = layout.fanout(id);
        for i in 0..fanout.max(1) {
            assert_eq!(
                db.get_action(action(id, i), 1)?,
                (present && i < fanout).then(|| vec![id; 32])
            );
        }
        if present {
            let owner = db.ownership(layout.key(id))?.expect("retained owner");
            assert_eq!(owner.dependent_actions, Some(u64::from(fanout)));
            residents.push(id);
        }
    }
    assert_eq!(residents.len(), queue.len());
    let audit = db.audit(None)?;
    assert_eq!(
        audit.parts,
        residents.iter().map(|&id| layout.parts(id)).sum::<u64>()
    );
    assert_eq!(
        audit.actions,
        residents
            .iter()
            .map(|&id| u64::from(layout.fanout(id)))
            .sum::<u64>()
    );
    assert_eq!(audit.action_bytes, audit.actions * 32);
    Ok(residents)
}

fn main() -> io::Result<()> {
    let args: Vec<_> = env::args().collect();
    let (policy, dir, layout) = match args.as_slice() {
        [_, policy, dir] => (policy, dir, Layout::Unique),
        [_, policy, dir, mode] if mode == "shared" => (policy, dir, Layout::Shared),
        _ => panic!("expected fifo|second-chance DIR [shared]"),
    };
    assert!(matches!(policy.as_str(), "fifo" | "second-chance"));
    let dir = Path::new(dir);
    assert!(fs::read_dir(dir)?.next().is_none(), "expected empty DIR");
    let mut db = layout.open(dir)?;
    let mut queue = Queue::with_capacity(layout.capacity().0);
    let mut digest = Sha256::new();
    let mut phases: Vec<Value> = Vec::new();
    for (phase, requests) in trace() {
        digest.update(&requests);
        let mut c = Counts::default();
        for &id in &requests {
            let found = db.get(layout.key(id), layout.size(id))?;
            let entry = queue.iter_mut().find(|(k, _)| *k == id);
            assert_eq!(found.is_some(), entry.is_some());
            if let Some((_, visited)) = entry {
                assert!(found.unwrap() == layout.blob(id), "blob {id}");
                *visited = policy == "second-chance";
                c.hits += 1;
                c.hit_bytes += layout.size(id);
            } else {
                db = admit(layout, dir, db, id, &mut queue, &mut c)?;
            }
            let summary = *db.inventory()?.summary();
            let live = layout.live(&queue);
            assert_eq!(summary.indexed_bytes, Some(live));
            assert_eq!(
                summary.committed_end,
                fs::metadata(dir.join("payload.v1.seg"))?.len()
            );
            c.peak_hole_bytes = c.peak_hole_bytes.max(summary.committed_end - live);
        }
        let mut report = json!({
            "phase":phase, "requests":requests.len(), "hits":c.hits,
            "hit_bytes":c.hit_bytes, "admitted_bytes":c.admitted_bytes,
            "invalidations":c.invalidations, "peak_hole_bytes":c.peak_hole_bytes,
            "fragmented_rejections":c.fragmented_rejections,
            "evictions":c.evictions, "rotations":c.rotations,
        });
        if layout == Layout::Shared {
            report["new_chunk_bytes"] = json!(c.new_chunk_bytes);
        }
        phases.push(report);
    }
    drop(db);
    let residents = verify(layout, layout.open(dir)?, &queue)?;
    println!(
        "{}",
        json!({
            "version": if layout == Layout::Shared { 2 } else { 1 }, "policy":policy,
            "trace_sha256":format!("{:x}",digest.finalize()),
            "phases":phases, "residents":residents,
        })
    );
    Ok(())
}
