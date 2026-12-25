#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use forge_service::store::{Placement, RetainingStore, RetentionPolicy, Store, inventory::Kind};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fs, io, path::Path};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

const BLOCK: usize = 256 * 1024;
const OBJECTS: u64 = 16;
const PARTS: u64 = 32;

type Key = [u8; 32];

struct Blob {
    parts: &'static [u8],
    bytes: Vec<u8>,
    key: Key,
}

impl Blob {
    fn new(parts: &'static [u8]) -> Self {
        let bytes: Vec<_> = parts
            .iter()
            .flat_map(|&id| std::iter::repeat_n(id, BLOCK))
            .collect();
        // Check the fixture against CDC. The inventory oracle below uses
        // the declared ordered IDs and never derives expectations from CDC.
        assert!(forge_storage::split(&bytes).eq(bytes.chunks(BLOCK)));
        let key = Sha256::digest(&bytes).into();
        Self { parts, bytes, key }
    }

    fn item(&self) -> (Key, &[u8]) {
        (self.key, &self.bytes)
    }
}

fn chunks(blobs: &[&Blob]) -> BTreeSet<u8> {
    blobs
        .iter()
        .flat_map(|blob| blob.parts.iter().copied())
        .collect()
}

fn bytes(blocks: usize) -> u64 {
    (blocks * BLOCK) as u64
}

fn open(dir: &Path, blocks: usize) -> RetainingStore {
    Store::open(dir, bytes(blocks), OBJECTS, PARTS)
        .unwrap()
        .into_retaining(
            |_| Err(io::Error::other("unexpected action in retained replay")),
            RetentionPolicy::Fifo,
        )
        .unwrap()
}

fn seed(db: &mut RetainingStore, blobs: &[&Blob]) {
    for blob in blobs {
        assert_eq!(
            db.put(blob.key, &blob.bytes).unwrap().placement,
            Placement::Stored
        );
    }
}

fn verify(db: &RetainingStore, live: &[&Blob], absent: &[&Blob], blocks: usize) {
    let store = db.store();
    let size = bytes(blocks);
    let unique = chunks(live).len();
    let parts = live.iter().map(|blob| blob.parts.len() as u64).sum::<u64>();
    let summary = store.inventory_summary().unwrap();
    assert_eq!(summary.objects, live.len() as u64);
    assert_eq!(summary.chunks, unique as u64);
    assert_eq!(summary.cas_parts, parts);
    assert_eq!(summary.actions, 0);
    assert_eq!(summary.action_bytes, 0);
    assert_eq!(summary.indexed_bytes, Some(bytes(unique)));
    assert_eq!(summary.committed_end, size);
    assert_eq!(summary.tail_bytes, 0);
    assert_eq!(
        (summary.bytes_quota.used, summary.bytes_quota.remaining),
        (size, 0)
    );
    assert_eq!(summary.objects_quota.used, live.len() as u64);
    assert_eq!(summary.parts_quota.used, parts);
    assert!(!db.requires_reopen());

    let page = store.cas_page_after(None).unwrap();
    assert!(!page.more);
    let mut expected: Vec<_> = live
        .iter()
        .map(|blob| (blob.key, blob.bytes.len() as u64, blob.parts.len() as u64))
        .collect();
    expected.sort_unstable();
    let actual: Vec<_> = page
        .entries
        .iter()
        .map(|row| {
            assert_eq!(row.kind, Kind::Cas);
            assert_eq!(row.bytes, row.size);
            (row.digest, row.size, row.parts)
        })
        .collect();
    assert_eq!(actual, expected);

    for blob in live {
        let actual = store.get(blob.key, blob.bytes.len() as u64).unwrap();
        assert!(
            actual.as_deref() == Some(blob.bytes.as_slice()),
            "wrong bytes for {:?}",
            blob.parts
        );
    }
    for blob in absent {
        assert!(
            store
                .get(blob.key, blob.bytes.len() as u64)
                .unwrap()
                .is_none(),
            "unexpected object {:?}",
            blob.parts
        );
    }
    store.audit(None).unwrap();
}

#[test]
fn reclaim_rewrites_a_shared_input_chunk_when_its_last_owner_leaves() {
    let victim = Blob::new(&[1, 2, 3]);
    let sibling = Blob::new(&[1, 4]);
    let incoming = Blob::new(&[1, 5, 2, 2]);
    let overflow = Blob::new(&[6]);
    let live = chunks(&[&victim, &sibling]);
    let needed = chunks(&[&incoming]);
    let surviving = chunks(&[&sibling]);
    assert_eq!(needed.difference(&live).copied().collect::<Vec<_>>(), [5]);
    assert_eq!(
        needed.difference(&surviving).copied().collect::<Vec<_>>(),
        [2, 5]
    );

    for grouped in [false, true] {
        let dir = cas_dir::Dir::new();
        let mut db = open(&dir.0, 4);
        // Direct replacement coalesces an interior release. The grouped
        // path puts the sibling first in FIFO order, where its exclusive
        // block would otherwise be a valid gap for just the new chunk.
        let order = if grouped {
            [&sibling, &victim]
        } else {
            [&victim, &sibling]
        };
        seed(&mut db, &order);
        verify(&db, &order, &[&incoming], 4);

        if grouped {
            let results = db
                .put_batch(&[
                    incoming.item(),
                    sibling.item(),
                    sibling.item(),
                    overflow.item(),
                ])
                .unwrap();
            assert_eq!(results.len(), 4);
            assert!(results[..3].iter().all(Result::is_ok), "{results:?}");
            assert_eq!(
                results[3].as_ref().unwrap_err().kind(),
                io::ErrorKind::StorageFull
            );
            let counts = db.monitor().snapshot();
            assert_eq!(
                (
                    counts.tail,
                    counts.gap,
                    counts.candidates,
                    counts.inspections
                ),
                (1, 0, 1, 2)
            );
        } else {
            assert_eq!(
                db.put(incoming.key, &incoming.bytes).unwrap().placement,
                Placement::Gap(victim.key)
            );
        }
        let live = [&sibling, &incoming];
        let absent = [&victim, &overflow];
        verify(&db, &live, &absent, 4);
        drop(db);
        verify(&open(&dir.0, 4), &live, &absent, 4);
    }
}

#[test]
fn insufficient_rewrite_room_preserves_victim_and_protected_sibling() {
    let dir = cas_dir::Dir::new();
    let mut db = open(&dir.0, 3);
    let sibling = Blob::new(&[1, 4]);
    let victim = Blob::new(&[1, 2]);
    let incoming = Blob::new(&[1, 5, 2, 2]);
    let live = [&sibling, &victim];
    seed(&mut db, &live);
    verify(&db, &live, &[&incoming], 3);

    // One new block fits the victim's release. The shared input block that
    // would lose its last owner requires a second block in the same refill.
    let results = db.put_batch(&[incoming.item(), sibling.item()]).unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(
        results[0].as_ref().unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    assert!(results[1].is_ok());
    let counts = db.monitor().snapshot();
    assert_eq!(
        (
            counts.tail,
            counts.gap,
            counts.candidates,
            counts.inspections
        ),
        (0, 0, 1, 2)
    );
    verify(&db, &live, &[&incoming], 3);
    drop(db);
    verify(&open(&dir.0, 3), &live, &[&incoming], 3);
}

#[test]
fn four_candidates_refuse_a_four_mib_refill_without_changing_the_store() {
    const SEGMENT_BLOCKS: usize = 18;
    let dir = cas_dir::Dir::new();
    let mut db = open(&dir.0, SEGMENT_BLOCKS);
    let victims = [
        Blob::new(&[1, 2, 3, 15]),
        Blob::new(&[4, 5, 6, 16]),
        Blob::new(&[7, 8, 9, 10, 17]),
        Blob::new(&[11, 12, 13, 14, 18]),
    ];
    let incoming = Blob::new(&[19, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 20]);
    assert_eq!(incoming.bytes.len(), 4 << 20);
    let live = victims.each_ref();
    let resident = chunks(&live);
    let needed = chunks(&[&incoming]);
    assert_eq!(resident.len(), SEGMENT_BLOCKS);
    assert_eq!(needed.len(), 16);
    let initially_missing = needed.difference(&resident).count();
    assert_eq!(initially_missing, 2);
    for excluded in 0..live.len() {
        let survivors = chunks(&[&live[..excluded], &live[excluded + 1..]].concat());
        let released = resident.difference(&survivors).count();
        let refill = needed.difference(&survivors).count();
        // Every release fits the two new chunks. Losing this victim's
        // exclusive references makes the actual refill one block too large.
        assert!(initially_missing <= released);
        assert_eq!(refill, released + 1);
    }

    seed(&mut db, &live);
    verify(&db, &live, &[&incoming], SEGMENT_BLOCKS);
    let segment = dir.0.join("payload.v1.seg");
    let before = fs::read(&segment).unwrap();
    let result = db.put(incoming.key, &incoming.bytes).unwrap();
    assert_eq!(result.placement, Placement::Full);
    assert_eq!((result.attempts, result.rotations), (4, 0));
    let counts = db.monitor().snapshot();
    assert_eq!((counts.candidates, counts.inspections), (4, 4));
    assert_eq!((counts.full, counts.tail, counts.gap), (1, 0, 0));
    verify(&db, &live, &[&incoming], SEGMENT_BLOCKS);
    assert!(
        fs::read(&segment).unwrap() == before,
        "refusal changed segment bytes"
    );

    drop(db);
    let reopened = open(&dir.0, SEGMENT_BLOCKS);
    verify(&reopened, &live, &[&incoming], SEGMENT_BLOCKS);
    assert!(
        fs::read(&segment).unwrap() == before,
        "reopen changed segment bytes"
    );
}
