//! Compare several stopped-owner retirement cycles with a manifest model.
use crate::store::{LargeRetirement, STORE_SEGMENT_FILE, Store, cas_dir::Dir};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fs,
    io::Cursor,
    path::Path,
};

const BLOCK: usize = 4096;
const CHUNK: usize = 256 << 10;
const BYTE_LIMIT: u64 = 1 << 20;
const OBJECT_LIMIT: u64 = 8;
const PART_LIMIT: u64 = 256;
type Key = [u8; 32];

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Extent {
    byte: u8,
    len: usize,
}

impl Extent {
    const fn new(byte: u8, len: usize) -> Self {
        Self { byte, len }
    }
}

struct Blob {
    parts: Vec<Extent>,
    key: Key,
    size: u64,
}

impl Blob {
    fn new(parts: Vec<Extent>) -> Self {
        let size = parts.iter().map(|part| part.len as u64).sum();
        let mut hash = Sha256::new();
        for &Extent { byte, len } in &parts {
            let block = [byte; BLOCK];
            assert_eq!(len % BLOCK, 0);
            for _ in 0..len / BLOCK {
                hash.update(block);
            }
        }
        Self {
            parts,
            key: hash.finalize().into(),
            size,
        }
    }

    fn item(&self) -> (Key, u64) {
        (self.key, self.size)
    }

    fn put(&self, store: &mut Store) {
        let mut bytes = Vec::with_capacity(self.size as usize);
        for part in &self.parts {
            bytes.resize(bytes.len() + part.len, part.byte);
        }
        if self.parts.len() == 1 {
            store.put(self.key, &bytes).unwrap();
        } else {
            store
                .put_large(self.key, self.size, Cursor::new(bytes))
                .unwrap();
        }
    }

    fn check(&self, store: &Store, live: bool) {
        if self.parts.len() == 1 {
            let part = self.parts[0];
            let expected = live.then(|| vec![part.byte; part.len]);
            assert_eq!(store.get(self.key, self.size).unwrap(), expected);
            return;
        }

        let reader = store
            .large_read(self.key, self.size, 0..self.size as usize)
            .unwrap();
        assert_eq!(reader.is_some(), live);
        if let Some(mut reader) = reader {
            let mut hash = Sha256::new();
            let mut total = 0;
            while let Some(frame) = reader.next_chunk().unwrap() {
                assert!(!frame.is_empty());
                total += frame.len() as u64;
                assert!(total <= self.size);
                hash.update(frame);
            }
            assert_eq!(total, self.size);
            assert_eq!(Key::from(hash.finalize()), self.key);
        }
    }
}

struct Model<'a> {
    blobs: &'a [Blob],
    live: BTreeSet<usize>,
    ends: BTreeMap<Extent, u64>,
}

impl Model<'_> {
    fn end(&self) -> u64 {
        self.ends.values().copied().max().unwrap_or(0)
    }

    // This workload appends only on the initial empty store and after all
    // cohorts have been removed. The model needs no gap allocator.
    fn append(&mut self, id: usize) {
        let mut end = self.end();
        assert!(self.live.insert(id));
        for &part in &self.blobs[id].parts {
            if let Entry::Vacant(entry) = self.ends.entry(part) {
                end += part.len as u64;
                entry.insert(end);
            }
        }
    }

    fn retire(&mut self, cohort: &[usize]) -> (usize, u64) {
        let previous_count = self.live.len();
        let previous_end = self.end();
        for id in cohort {
            self.live.remove(id);
        }
        // Recompute liveness from all retained manifests. Repeated references
        // contribute to the part count but occupy only one physical extent.
        let live_extents: BTreeSet<_> = self
            .live
            .iter()
            .flat_map(|&id| self.blobs[id].parts.iter().copied())
            .collect();
        self.ends.retain(|extent, _| live_extents.contains(extent));
        (previous_count - self.live.len(), previous_end - self.end())
    }

    fn check(&self, store: &mut Store, member: Key) {
        assert_eq!(store.member_id().unwrap(), Some(member));
        store.enable_occupancy().unwrap();
        let summary = store.inventory_summary().unwrap();
        let objects = self.live.len() as u64;
        let chunks = self.ends.len() as u64;
        let parts = self
            .live
            .iter()
            .map(|&id| self.blobs[id].parts.len() as u64)
            .sum::<u64>();
        let indexed = self.ends.keys().map(|part| part.len as u64).sum::<u64>();
        let end = self.end();
        assert_eq!(
            (summary.objects, summary.chunks, summary.cas_parts),
            (objects, chunks, parts)
        );
        assert_eq!(
            (summary.actions, summary.action_bytes, summary.tail_bytes),
            (0, 0, 0)
        );
        assert_eq!(summary.indexed_bytes, Some(indexed));
        assert_eq!(summary.committed_end, end);
        assert!(summary.segment_writable);
        for (quota, limit, used) in [
            (summary.bytes_quota, BYTE_LIMIT, end),
            (summary.objects_quota, OBJECT_LIMIT, objects),
            (summary.parts_quota, PART_LIMIT, parts),
        ] {
            assert_eq!(
                (quota.limit, quota.used, quota.remaining),
                (limit, used, limit - used)
            );
        }
        for (id, blob) in self.blobs.iter().enumerate() {
            blob.check(store, self.live.contains(&id));
        }
    }
}

fn open(path: &Path, existing: bool) -> Store {
    Store::open_large(path, BYTE_LIMIT, OBJECT_LIMIT, PART_LIMIT, existing).unwrap()
}

#[test]
fn successive_large_retirements_match_the_live_manifest_model() {
    let dir = Dir::new();
    let path = &dir.0;
    let segment = path.join(STORE_SEGMENT_FILE);
    let seven = Extent::new(7, CHUNK);
    let nine = Extent::new(9, CHUNK);
    let shared_tail = Extent::new(21, 2 * BLOCK);
    // These constant maximal chunks are canonical CDC boundaries. The two
    // large manifests share nine. The mixed manifest also shares its first
    // and final chunks with independently addressable one-part objects.
    let mixed = (0..32).flat_map(|_| [seven, nine]).chain([shared_tail]);
    let uniform = std::iter::repeat_n(nine, 64).chain([Extent::new(22, BLOCK)]);
    let corpus = [
        Blob::new(vec![seven]),
        Blob::new(vec![Extent::new(20, BLOCK)]),
        Blob::new(mixed.collect()),
        Blob::new(vec![shared_tail]),
        Blob::new(uniform.collect()),
        Blob::new(vec![Extent::new(23, BLOCK)]),
    ];
    let mut model = Model {
        blobs: &corpus,
        live: BTreeSet::new(),
        ends: BTreeMap::new(),
    };
    let mut store = open(path, false);
    let member = store.ensure_member_id().unwrap();
    for (id, blob) in corpus.iter().enumerate() {
        blob.put(&mut store);
        model.append(id);
    }
    model.check(&mut store, member);
    drop(store);

    // Remove an interior cohort, retry it, remove the last references to
    // other interior extents, trim to a surviving extent, then empty the
    // owner. Every cycle begins with a fresh locked inspection.
    for cohort in [&[1, 2][..], &[1, 2], &[0, 4], &[5], &[3]] {
        let before_end = model.end();
        let expected = model.retire(cohort);
        let unchanged = (expected == (0, 0)).then(|| fs::read(&segment).unwrap());
        let mut items: Vec<_> = cohort.iter().map(|&id| corpus[id].item()).collect();
        items.sort_unstable();
        let plan =
            LargeRetirement::inspect(path, member, BYTE_LIMIT, OBJECT_LIMIT, PART_LIMIT, &items)
                .unwrap();
        assert_eq!(fs::metadata(&segment).unwrap().len(), before_end);
        assert_eq!(plan.apply().unwrap(), expected);
        assert_eq!(fs::metadata(&segment).unwrap().len(), model.end());
        if let Some(unchanged) = unchanged {
            assert_eq!(fs::read(&segment).unwrap(), unchanged);
        }
        model.check(&mut open(path, true), member);
    }
    assert_eq!(fs::metadata(&segment).unwrap().len(), 0);

    // Refill under the same identity with a previously retired large digest.
    // A new small manifest then reuses one of its surviving extents.
    let mut store = open(path, true);
    for id in [2, 3] {
        corpus[id].put(&mut store);
        model.append(id);
    }
    drop(store);
    assert_eq!(fs::metadata(segment).unwrap().len(), model.end());
    model.check(&mut open(path, true), member);
}
