#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

use forge_service::store::{Placement, RetainingStore, RetentionPolicy, Store, inventory::Kind};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io, path::Path};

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
