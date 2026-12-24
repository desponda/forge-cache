#![cfg(target_os = "linux")]

use forge_service::store::Store;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, FileTimes},
    io::ErrorKind,
    ops::Range,
    os::unix::fs::FileExt,
    path::Path,
    time::{Duration, UNIX_EPOCH},
};

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

const CHUNK: usize = 256 * 1024;
const TAIL: usize = 4096;
const GAP: usize = CHUNK + TAIL;
const CAPACITY: usize = CHUNK + 2 * GAP;

struct Blob {
    key: [u8; 32],
    data: Vec<u8>,
}

impl Blob {
    fn new(fill: u8, suffix: u32) -> Self {
        let mut data = vec![7; CHUNK];
        data.resize(2 * CHUNK, fill);
        data.resize(2 * CHUNK + TAIL, 0);
        data[2 * CHUNK..][..4].copy_from_slice(&suffix.to_le_bytes());
        Self {
            key: Sha256::digest(&data).into(),
            data,
        }
    }

    fn put(&self, store: &mut Store) {
        store.put(self.key, &self.data).unwrap();
    }

    fn reuse_gap(&self, store: &mut Store) {
        store.put_reusing_gap(self.key, &self.data).unwrap();
    }

    fn get(&self, store: &Store, range: Range<usize>) -> std::io::Result<Option<Vec<u8>>> {
        store.get_range(self.key, self.data.len() as u64, range)
    }

    fn assert_range(&self, store: &Store, range: Range<usize>) {
        let actual = self.get(store, range.clone()).unwrap();
        assert!(
            actual.as_deref() == Some(&self.data[range.clone()]),
            "wrong bytes for {:02x?} at {range:?}",
            &self.key[..4]
        );
    }
}

fn open(dir: &Path) -> Store {
    let mut store = Store::open(dir, CAPACITY as u64, 2, 6).unwrap();
    store
        .enable_ownership_with_actions(|_| unreachable!("fixture has no actions"))
        .unwrap();
    store
}

fn assert_segment(path: &Path, interior: &Blob, last: &Blob) {
    // One shared chunk, then the two exclusive runs in insertion order.
    let actual = fs::read(path).unwrap();
    let expected = [interior.data.as_slice(), &last.data[CHUNK..]].concat();
    assert_eq!(actual.len(), CAPACITY);
    assert!(actual == expected, "unexpected physical payload layout");
}

fn without_payload_writes(file: &File, reads: impl FnOnce()) {
    // Backdate the file so an identical overwrite also changes its mtime.
    let sentinel = UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    file.set_times(FileTimes::new().set_modified(sentinel))
        .unwrap();
    let before = file.metadata().unwrap();
    assert_eq!(before.modified().unwrap(), sentinel);
    reads();
    let after = file.metadata().unwrap();
    assert_eq!(after.len(), before.len());
    assert_eq!(
        after.modified().unwrap(),
        sentinel,
        "range read wrote payload"
    );
}

#[test]
fn warm_ranges_survive_interior_reuse_and_recheck_colliding_proofs() {
    let dir = cas_dir::Dir::new();
    let path = dir.0.join("payload.v1.seg");
    let victim = Blob::new(8, 0);
    // Fixed nonce gives distinct objects the same two-byte slot selector.
    let survivor = Blob::new(9, 41_837);
    let replacement = Blob::new(10, 1);
    assert_ne!(victim.key, survivor.key);
    assert_eq!(victim.key[..2], survivor.key[..2]);

    let mut store = open(&dir.0);
    victim.put(&mut store);
    survivor.put(&mut store);
    assert_segment(&path, &victim, &survivor);
    let payload = File::options().write(true).open(&path).unwrap();
    let across = CHUNK - 7..CHUNK + 11;
    let tail = 2 * CHUNK - 3..2 * CHUNK + 5;

    without_payload_writes(&payload, || {
        victim.assert_range(&store, across.clone());
        victim.assert_range(&store, tail.clone());
        survivor.assert_range(&store, across.clone());
        survivor.assert_range(&store, tail.clone());
    });

    for (old, new) in [(&victim, &replacement), (&replacement, &victim)] {
        // Read the eviction target immediately before retiring its manifest.
        old.assert_range(&store, across.clone());
        assert_eq!(
            store.evict_for_gap(old.key, GAP as u64).unwrap(),
            Some(GAP as u64)
        );
        assert_eq!(old.get(&store, across.clone()).unwrap(), None);
        assert_segment(&path, old, &survivor);
        new.reuse_gap(&mut store);
        assert_segment(&path, new, &survivor);
        without_payload_writes(&payload, || {
            assert_eq!(old.get(&store, tail.clone()).unwrap(), None);
            new.assert_range(&store, across.clone());
            new.assert_range(&store, tail.clone());
            survivor.assert_range(&store, across.clone());
            survivor.assert_range(&store, tail.clone());
        });
    }

    // Offset follows from the checked physical layout. Damage an untouched
    // byte in the reinserted object's exclusive tail to expose proof misses.
    let offset = (2 * CHUNK + 17) as u64;
    let original = [victim.data[offset as usize]];
    victim.assert_range(&store, across.clone());
    payload.write_all_at(&[0xff], offset).unwrap();
    without_payload_writes(&payload, || {
        victim.assert_range(&store, across.clone());
        survivor.assert_range(&store, across.clone());
        assert_eq!(
            victim.get(&store, across.clone()).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    });

    payload.write_all_at(&original, offset).unwrap();
    victim.assert_range(&store, across.clone());
    drop(store);
    // A healthy reopen must serve every live range and preserve the retired miss.
    let store = open(&dir.0);
    without_payload_writes(&payload, || {
        victim.assert_range(&store, across.clone());
        victim.assert_range(&store, tail.clone());
        survivor.assert_range(&store, across);
        survivor.assert_range(&store, tail.clone());
        assert_eq!(replacement.get(&store, tail).unwrap(), None);
    });
    assert_segment(&path, &victim, &survivor);
    let audit = store.audit(None).unwrap();
    assert_eq!((audit.parts, audit.end), (6, CAPACITY as u64));
}
