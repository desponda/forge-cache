//! Offline v1/v2, tracked v3/v4 and volatile retention v5. Use a fresh private directory per policy.
//! Admitted bytes are logical. Trace segment pwrite64 separately for syscall bytes.
use forge_service::store::{Placement, RetainingStore, RetentionPolicy, RetentionResult, Store};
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

enum Replay {
    Manual(Store),
    Volatile(RetainingStore),
}

impl Replay {
    fn store(&self) -> &Store {
        match self {
            Self::Manual(db) => db,
            Self::Volatile(db) => db.store(),
        }
    }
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
    attempts: u64,
    tail: u64,
    gap: u64,
    bypasses: u64,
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

// Drive candidate selection lazily so an ordinary admission never ages the queue.
// Keep the last candidate pending until the store accepts it or requests another.
fn admit_tracked(
    joined: bool,
    db: &mut Store,
    id: u8,
    data: &[u8],
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<bool> {
    let layout = Layout::Shared;
    let mut pending = None;
    let candidates = (0..queue.len()).map(|_| {
        if let Some(old) = pending.take() {
            queue.push_back((old, false));
        }
        let old = victim(queue, counts);
        pending = Some(old);
        counts.attempts += 1;
        layout.key(old)
    });
    let result = if joined {
        db.put_with_coalescing(layout.key(id), data, candidates)?
    } else {
        db.put_with_reclamation(layout.key(id), data, candidates)?
    };
    record_placement(db, result, pending, id, queue, counts)
}

fn record_placement(
    db: &Store,
    result: Placement,
    pending: Option<u8>,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<bool> {
    let layout = Layout::Shared;
    match result {
        Placement::Stored => assert!(pending.is_none()),
        Placement::Full => {
            if let Some(old) = pending {
                queue.push_back((old, false));
            }
            assert!(db.get(layout.key(id), layout.size(id))?.is_none());
            counts.bypasses += 1;
            return Ok(false);
        }
        Placement::Tail(key) | Placement::Gap(key) => {
            let old = pending.unwrap();
            assert_eq!(layout.key(old), key);
            assert_eq!(layout.fanout(old), 0);
            assert!(db.get(key, layout.size(old))?.is_none());
            counts.evictions += 1;
            counts.tail += u64::from(matches!(result, Placement::Tail(_)));
            counts.gap += u64::from(matches!(result, Placement::Gap(_)));
        }
    }
    Ok(true)
}

fn admit_volatile(
    db: &mut RetainingStore,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<()> {
    let layout = Layout::Shared;
    let fits = layout.live(queue) + layout.missing(queue, id) <= layout.capacity().1;
    let RetentionResult {
        placement,
        attempts,
        rotations,
    } = db.put(layout.key(id), &layout.blob(id))?;
    assert!(attempts <= 4.min(queue.len() as u64));
    assert!(rotations <= 8 - attempts);
    counts.attempts += attempts;
    counts.rotations += rotations;
    // A full pass over hot entries can consume the budget before a cold attempt.
    if fits && !matches!(placement, Placement::Stored) {
        counts.fragmented_rejections += 1;
    }
    // In v5 the queue only mirrors membership. The library chooses the
    // victim and owns all popularity updates and rotations.
    let removed = match placement {
        Placement::Tail(key) | Placement::Gap(key) => {
            assert!(attempts > 0);
            let pos = queue
                .iter()
                .position(|&(k, _)| layout.key(k) == key)
                .expect("resident victim");
            Some(queue.swap_remove_back(pos).unwrap().0)
        }
        Placement::Stored => {
            assert_eq!((attempts, rotations), (0, 0));
            None
        }
        Placement::Full => None,
    };
    if record_placement(db.store(), placement, removed, id, queue, counts)? {
        for i in 0..layout.fanout(id) {
            db.put_action(action(id, i), 1, &[id; 32])?;
        }
        record_admission(layout, db.store(), id, queue, counts)?;
    }
    Ok(())
}

fn record_admission(
    layout: Layout,
    db: &Store,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<()> {
    let missing = layout.missing(queue, id);
    assert_eq!(
        db.inventory()?.summary().indexed_bytes,
        Some(layout.live(queue) + missing)
    );
    assert!(queue.len() < layout.capacity().0);
    queue.push_back((id, false));
    counts.admitted_bytes += layout.size(id);
    counts.new_chunk_bytes += missing;
    Ok(())
}

fn admit(
    layout: Layout,
    version: u8,
    dir: &Path,
    mut db: Store,
    id: u8,
    queue: &mut Queue,
    counts: &mut Counts,
) -> io::Result<Store> {
    let tracked = version >= 3;
    let data = layout.blob(id);
    let (_, payload) = layout.capacity();
    let decoder = layout.decoder();
    for _ in 0..=queue.len() {
        if !tracked {
            db.enable_ownership_with_actions(decoder)?;
        }
        let live = layout.live(queue);
        let fits = live + layout.missing(queue, id) <= payload;
        assert_eq!(db.inventory()?.summary().indexed_bytes, Some(live));
        if tracked {
            let attempts = counts.attempts;
            let stored = admit_tracked(version == 4, &mut db, id, &data, queue, counts)?;
            if fits && counts.attempts != attempts {
                counts.fragmented_rejections += 1;
            }
            if !stored {
                return Ok(db);
            }
        } else if let Err(e) = db.put_reusing_gap(layout.key(id), &data) {
            if e.kind() != io::ErrorKind::StorageFull {
                return Err(e);
            }
            counts.fragmented_rejections += u64::from(fits);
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
            continue;
        }
        for i in 0..layout.fanout(id) {
            db.put_action(action(id, i), 1, &[id; 32])?;
        }
        record_admission(layout, &db, id, queue, counts)?;
        return Ok(db);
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
    let (policy, dir, layout, version) = match args.as_slice() {
        [_, policy, dir] => (policy, dir, Layout::Unique, 1),
        [_, policy, dir, mode] if mode == "shared" => (policy, dir, Layout::Shared, 2),
        [_, policy, dir, mode] if mode == "tracked" => (policy, dir, Layout::Shared, 3),
        [_, policy, dir, mode] if mode == "joined" => (policy, dir, Layout::Shared, 4),
        [_, policy, dir, mode] if mode == "volatile" => (policy, dir, Layout::Shared, 5),
        _ => panic!("expected fifo|second-chance DIR [shared|tracked|joined|volatile]"),
    };
    assert!(matches!(policy.as_str(), "fifo" | "second-chance"));
    let dir = Path::new(dir);
    assert!(fs::read_dir(dir)?.next().is_none(), "expected empty DIR");
    let tracked = version >= 3;
    let mut db = layout.open(dir)?;
    let mut replay = if version == 5 {
        let retention = if policy == "fifo" {
            RetentionPolicy::Fifo
        } else {
            RetentionPolicy::SecondChance
        };
        Replay::Volatile(db.into_retaining(layout.decoder(), retention)?)
    } else {
        if tracked {
            db.enable_ownership_with_actions(layout.decoder())?;
        }
        Replay::Manual(db)
    };
    let mut queue = Queue::with_capacity(layout.capacity().0);
    let mut digest = Sha256::new();
    let mut phases: Vec<Value> = Vec::new();
    for (phase, requests) in trace() {
        digest.update(&requests);
        let mut c = Counts::default();
        for &id in &requests {
            let found = match &replay {
                Replay::Manual(db) => db.get(layout.key(id), layout.size(id))?,
                Replay::Volatile(db) => db.get(layout.key(id), layout.size(id))?,
            };
            let entry = queue.iter_mut().find(|(k, _)| *k == id);
            assert_eq!(found.is_some(), entry.is_some());
            if let Some((_, visited)) = entry {
                assert!(found.unwrap() == layout.blob(id), "blob {id}");
                *visited = version != 5 && policy == "second-chance";
                c.hits += 1;
                c.hit_bytes += layout.size(id);
            } else {
                match replay {
                    Replay::Manual(db) => {
                        replay = Replay::Manual(admit(
                            layout, version, dir, db, id, &mut queue, &mut c,
                        )?);
                    }
                    Replay::Volatile(ref mut db) => admit_volatile(db, id, &mut queue, &mut c)?,
                }
            }
            let summary = *replay.store().inventory()?.summary();
            let live = layout.live(&queue);
            assert_eq!(summary.indexed_bytes, Some(live));
            assert_eq!(summary.objects, queue.len() as u64);
            let actions = queue
                .iter()
                .map(|&(k, _)| u64::from(layout.fanout(k)))
                .sum::<u64>();
            assert_eq!(summary.actions, actions);
            assert_eq!(summary.action_bytes, actions * 32);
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
        if tracked {
            assert_eq!(c.invalidations, 0);
            assert_eq!(c.tail + c.gap, c.evictions);
            report["attempts"] = json!(c.attempts);
            report["tail"] = json!(c.tail);
            report["gap"] = json!(c.gap);
            report["bypasses"] = json!(c.bypasses);
        }
        phases.push(report);
    }
    drop(replay);
    let residents = verify(layout, layout.open(dir)?, &queue)?;
    println!(
        "{}",
        json!({
            "version":version, "policy":policy,
            "trace_sha256":format!("{:x}",digest.finalize()),
            "phases":phases, "residents":residents,
        })
    );
    Ok(())
}
